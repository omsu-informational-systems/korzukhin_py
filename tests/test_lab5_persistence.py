"""
Интеграционные тесты для 5-й лабораторной работы:
PostgreSQL, транзакционное сохранение, идемпотентность по sourceEventId
и восстановление состояния стратегии после перезапуска.
"""

import json
import unittest
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace

from sqlalchemy import text

from app.src.infrastructure.kafka_worker import KafkaWorker
from app.src.infrastructure.repository import StrategyRepository


class _FakeProducer:
    """Перехватывает сообщения, которые воркер отправляет в Kafka."""

    def __init__(self) -> None:
        self.messages: list[dict] = []

    def produce(self, topic: str, key: bytes, value: bytes, on_delivery=None) -> None:
        self.messages.append(
            {
                "topic": topic,
                "key": key.decode("utf-8"),
                "envelope": json.loads(value.decode("utf-8")),
            }
        )
        if on_delivery is not None:
            on_delivery(None, None)

    def flush(self, timeout: float = 5.0) -> int:
        return 0


def _make_cfg() -> SimpleNamespace:
    return SimpleNamespace(
        sma_fast_period=2,
        sma_slow_period=4,
        service_name="sma-crossover-strategy",
        secret_key="test-secret",
        strategy_id="sma-crossover",
        account_id="korzukhin-01",
        group_id="test-group",
        topic_recommendation="strategy.recommendation.created",
        topic_heartbeat="account.service.heartbeat",
        topic_candle_closed="market.candle.internal",
        app_version="1.0.0",
    )


def _make_candle(
    run_id: str,
    ticker: str,
    seq: int,
    close: float,
    trading_date: str = "2026-12-11",
    session_phase: str = "MAIN",
    is_warmup: bool = False,
) -> SimpleNamespace:
    return SimpleNamespace(
        runId=run_id,
        instrument=SimpleNamespace(ticker=ticker),
        sequenceNumber=seq,
        tradingDate=trading_date,
        open=close,
        high=close,
        low=close,
        close=close,
        volume=100.0,
        sessionPhase=session_phase,
        isWarmup=is_warmup,
        closeTime=datetime.now(timezone.utc).isoformat(),
    )


class TestLab5PostgresPersistence(unittest.TestCase):
    repo: StrategyRepository

    @classmethod
    def setUpClass(cls) -> None:
        cls.repo = StrategyRepository()
        try:
            with cls.repo._engine.connect() as conn:
                conn.execute(text("SELECT 1"))
        except Exception as exc:
            cls.repo.close()
            raise unittest.SkipTest(
                f"PostgreSQL недоступен для интеграционного теста: {exc}"
            )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.repo.close()

    def setUp(self) -> None:
        self.run_id = f"test-lab5-{uuid.uuid4()}"
        self.ticker = "SBER"
        self.base_seq = 9_000_000

    def tearDown(self) -> None:
        # Очищаем только записи этого тестового прогона (recommendations удалятся каскадно)
        with self.repo._engine.begin() as conn:
            conn.execute(
                text("DELETE FROM strategy_state WHERE run_id = :run_id"),
                {"run_id": self.run_id},
            )
            conn.execute(
                text("DELETE FROM candles WHERE run_id = :run_id"),
                {"run_id": self.run_id},
            )

    def test_restart_restores_window_state_and_deduplicates_last_candle(self) -> None:
        cfg = _make_cfg()

        # --- 1. Первый запуск воркера: подаём 4 свечи (fast=2, slow=4 => нужно 5 свечей) ---
        worker1 = KafkaWorker(cfg, repo=self.repo)
        producer1 = _FakeProducer()

        initial_prices = [100.0, 100.0, 90.0, 90.0]
        for idx, price in enumerate(initial_prices, start=1):
            ev_id = f"{self.run_id}-ev-{idx}"
            candle = _make_candle(
                run_id=self.run_id,
                ticker=self.ticker,
                seq=self.base_seq + idx,
                close=price,
            )
            worker1._process_candle(
                event_id=ev_id,
                correlation_id=ev_id,
                candle=candle,
                producer=producer1,
            )

        self.assertEqual(len(producer1.messages), 4)
        self.assertTrue(
            all(m["envelope"]["payload"]["signal"] == "HOLD" for m in producer1.messages)
        )

        # --- 2. Имитация перезапуска сервиса: создаём новый KafkaWorker с пустой памятью ---
        worker2 = KafkaWorker(cfg, repo=self.repo)
        producer2 = _FakeProducer()
        worker2.restore_state()

        restored_state = worker2._registry.get(self.run_id, self.ticker)
        self.assertEqual(len(restored_state._prices), 4)
        self.assertEqual(restored_state.position, 0)
        self.assertGreaterEqual(worker2._last_sequence_number or 0, self.base_seq + 4)

        # --- 3. Повторная доставка 4-й свечи (тот же sourceEventId) ---
        dup_event_id = f"{self.run_id}-ev-4"
        dup_candle = _make_candle(
            run_id=self.run_id,
            ticker=self.ticker,
            seq=self.base_seq + 4,
            close=90.0,
        )
        worker2._process_candle(
            event_id=dup_event_id,
            correlation_id=dup_event_id,
            candle=dup_candle,
            producer=producer2,
        )

        # Дубликат отброшен: в Kafka ничего не ушло, окно не раздулось
        self.assertEqual(len(producer2.messages), 0)
        self.assertEqual(len(restored_state._prices), 4)

        # --- 4. Подаём 5-ю свечу (close=120.0): на восстановленном окне сразу сработает BUY ---
        ev5_id = f"{self.run_id}-ev-5"
        candle5 = _make_candle(
            run_id=self.run_id,
            ticker=self.ticker,
            seq=self.base_seq + 5,
            close=120.0,
        )
        worker2._process_candle(
            event_id=ev5_id,
            correlation_id=ev5_id,
            candle=candle5,
            producer=producer2,
        )

        self.assertEqual(len(producer2.messages), 1)
        buy_payload = producer2.messages[0]["envelope"]["payload"]
        self.assertEqual(buy_payload["signal"], "BUY")
        self.assertEqual(buy_payload["sourceEventId"], ev5_id)
        self.assertEqual(buy_payload["metadata"]["targetPosition"], 1)

        # --- 5. Второй перезапуск с открытой позицией + закрытие в фазе FLATTEN ---
        worker3 = KafkaWorker(cfg, repo=self.repo)
        producer3 = _FakeProducer()
        worker3.restore_state()

        state3 = worker3._registry.get(self.run_id, self.ticker)
        self.assertEqual(state3.position, 1)

        ev6_id = f"{self.run_id}-ev-6"
        candle6 = _make_candle(
            run_id=self.run_id,
            ticker=self.ticker,
            seq=self.base_seq + 6,
            close=121.0,
            session_phase="FLATTEN",
        )
        worker3._process_candle(
            event_id=ev6_id,
            correlation_id=ev6_id,
            candle=candle6,
            producer=producer3,
        )

        self.assertEqual(len(producer3.messages), 1)
        close_payload = producer3.messages[0]["envelope"]["payload"]
        self.assertEqual(close_payload["signal"], "SELL")
        self.assertEqual(close_payload["metadata"]["positionEffect"], "CLOSE")
        self.assertEqual(close_payload["metadata"]["targetPosition"], 0)

        # --- 6. Проверка целостности данных и связи 1-к-1 в PostgreSQL ---
        with self.repo._engine.connect() as conn:
            candles_cnt = conn.execute(
                text("SELECT COUNT(*) FROM candles WHERE run_id = :run_id"),
                {"run_id": self.run_id},
            ).scalar_one()
            linked_cnt = conn.execute(
                text(
                    """
                    SELECT COUNT(*)
                    FROM recommendations r
                    JOIN candles c ON r.source_event_id = c.source_event_id
                    WHERE r.run_id = :run_id AND r.published = TRUE
                    """
                ),
                {"run_id": self.run_id},
            ).scalar_one()
            st_row = conn.execute(
                text(
                    """
                    SELECT current_position, last_sequence_number, last_source_event_id
                    FROM strategy_state
                    WHERE run_id = :run_id AND ticker = :ticker
                    """
                ),
                {"run_id": self.run_id, "ticker": self.ticker},
            ).mappings().one()

        self.assertEqual(candles_cnt, 6)
        self.assertEqual(linked_cnt, 6)
        self.assertEqual(st_row["current_position"], 0)
        self.assertEqual(st_row["last_sequence_number"], self.base_seq + 6)
        self.assertEqual(st_row["last_source_event_id"], ev6_id)


if __name__ == "__main__":
    unittest.main()