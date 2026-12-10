"""
Модульные тесты торговой стратегии SMA Crossover (4-я лабораторная).

Покрывают:
- сигналы BUY, SELL, HOLD
- период прогрева (warmup и insufficient data)
- изоляцию состояний по (runId, ticker)
- фильтр sessionPhase (FLATTEN, OUTSIDE_MAIN_SESSION), включая повторный FLATTEN
- сброс окна индикаторов и закрытие внутридневной позиции на новый торговый день
- обработку свечей в календарный выходной
- закрытие открытого лонга по обратному пересечению SELL
- воспроизводимость расчёта на одинаковой последовательности свечей
- metadata.positionEffect, metadata.targetPosition и suggestedQuantity
"""

import unittest
from unittest.mock import MagicMock, patch

from app.src.domain.sma import SmaState, SmaStateRegistry


# ---------------------------------------------------------------------------
# Вспомогательные функции
# ---------------------------------------------------------------------------

DATE_1 = "2026-01-01"
DATE_2 = "2026-01-02"
RUN_ID = "run-001"


def _make_candle_payload(
    ticker: str = "GAZP",
    close: str = "100.0",
    trading_date: str = DATE_1,
    session_phase: str = "MAIN_SESSION",
    is_warmup: bool = False,
    run_id: str = RUN_ID,
    sequence_number: int = 1,
) -> dict:
    return {
        "runId": run_id,
        "groupId": "МИБ-401",
        "instrument": {"ticker": ticker, "figi": "", "currency": "RUB", "lotSize": 1},
        "timeframe": "1d",
        "sequenceNumber": sequence_number,
        "candleTime": f"{trading_date}T10:00:00Z",
        "tradingDate": trading_date,
        "sessionPhase": session_phase,
        "open": close,
        "high": close,
        "low": close,
        "close": close,
        "volume": 1000,
        "isWarmup": is_warmup,
    }


def _make_worker() -> "KafkaWorker":  # noqa: F821
    from app.src.infrastructure.kafka_worker import KafkaWorker

    cfg = MagicMock()
    cfg.sma_fast_period = 2
    cfg.sma_slow_period = 3
    cfg.secret_key = "student-key-03"
    cfg.strategy_id = "sma-crossover"
    cfg.account_id = "korzukhin-01"
    cfg.group_id = "МИБ-401"
    cfg.service_name = "sma-crossover-strategy"
    cfg.topic_recommendation = "strategy.recommendation.created"
    return KafkaWorker(cfg)


def _process(
    worker,
    closes,
    trading_date=DATE_1,
    session_phase="MAIN_SESSION",
    is_warmup=False,
    ticker="GAZP",
    run_id=RUN_ID,
) -> dict:
    """Прогнать список цен через воркер, вернуть последний опубликованный payload."""
    from app.src.domain.entities import CandleClosedPayload

    published = []

    def capture(_, _topic, envelope):
        published.append(envelope.to_dict()["payload"])

    with patch.object(worker, "_publish", side_effect=capture):
        for i, close in enumerate(closes):
            candle = CandleClosedPayload.from_dict(
                _make_candle_payload(
                    ticker=ticker,
                    close=str(close),
                    trading_date=trading_date,
                    session_phase=session_phase,
                    is_warmup=is_warmup,
                    run_id=run_id,
                    sequence_number=i + 1,
                )
            )
            worker._process_candle(
                event_id=f"evt-{i}",
                correlation_id=f"corr-{i}",
                candle=candle,
                producer=MagicMock(),
            )

    return published[-1] if published else {}


# ---------------------------------------------------------------------------
# Тесты SmaState
# ---------------------------------------------------------------------------

class TestSmaState(unittest.TestCase):

    def test_buy_crossover(self):
        state = SmaState(fast=2, slow=3)
        for price in [5.0, 4.0, 3.0]:
            state.push(price, DATE_1)
        self.assertFalse(state.ready())
        state.push(6.0, DATE_1)
        self.assertTrue(state.ready())
        action, confidence, _, _ = state.signal()
        self.assertEqual(action, "BUY")
        self.assertEqual(confidence, 1.0)

    def test_sell_crossover(self):
        state = SmaState(fast=2, slow=3)
        for price in [3.0, 4.0, 5.0]:
            state.push(price, DATE_1)
        state.push(2.0, DATE_1)
        action, confidence, _, _ = state.signal()
        self.assertEqual(action, "SELL")
        self.assertEqual(confidence, 1.0)

    def test_hold_no_crossover(self):
        state = SmaState(fast=2, slow=3)
        for price in [1.0, 2.0, 3.0, 4.0]:
            state.push(price, DATE_1)
        action, confidence, _, _ = state.signal()
        self.assertEqual(action, "HOLD")
        self.assertEqual(confidence, 0.0)

    def test_no_buy_when_already_long(self):
        """Повторный BUY не выдаётся если позиция уже открыта."""
        state = SmaState(fast=2, slow=3)
        for price in [5.0, 4.0, 3.0, 6.0]:
            state.push(price, DATE_1)
        action, _, _, _ = state.signal()
        self.assertEqual(action, "BUY")
        state.apply("BUY")
        # Следующий crossover вверх при уже открытой позиции → HOLD
        for price in [5.0, 4.0, 3.0, 6.0]:
            state.push(price, DATE_1)
        action, _, _, _ = state.signal()
        self.assertEqual(action, "HOLD")

    def test_registry_isolates_by_run_and_ticker(self):
        """Состояния разных прогонов и тикеров не смешиваются."""
        registry = SmaStateRegistry(fast=2, slow=3)
        s1 = registry.get("run-A", "GAZP")
        s2 = registry.get("run-B", "GAZP")
        s3 = registry.get("run-A", "LKOH")
        self.assertIsNot(s1, s2)
        self.assertIsNot(s1, s3)
        # Один и тот же ключ — один объект
        self.assertIs(s1, registry.get("run-A", "GAZP"))

    def test_needs_close_on_new_trading_date(self):
        state = SmaState(fast=2, slow=3)
        state.push(100.0, DATE_1)
        state.set_position(1)
        self.assertTrue(state.needs_close(DATE_2))
        self.assertFalse(state.needs_close(DATE_1))

    def test_no_close_needed_without_position(self):
        state = SmaState(fast=2, slow=3)
        state.push(100.0, DATE_1)
        # Позиции нет — закрытие не нужно
        self.assertFalse(state.needs_close(DATE_2))


# ---------------------------------------------------------------------------
# Тесты _process_candle через воркер
# ---------------------------------------------------------------------------

class TestProcessCandle(unittest.TestCase):

    def test_warmup_candle_produces_hold(self):
        worker = _make_worker()
        payload = _process(worker, [100.0], is_warmup=True)
        self.assertEqual(payload["signal"], "HOLD")
        self.assertEqual(payload["confidence"], 0.0)
        self.assertEqual(payload["suggestedQuantity"], 0)
        self.assertIn("warmup", payload["reason"])

    def test_insufficient_data_produces_hold(self):
        """Менее slow+1 свечей → HOLD с причиной insufficient data."""
        worker = _make_worker()
        # fast=2, slow=3 → нужно 4 свечи, передаём 3
        payload = _process(worker, [1.0, 2.0, 3.0])
        self.assertEqual(payload["signal"], "HOLD")
        self.assertIn("insufficient", payload["reason"])

    def test_buy_signal_metadata(self):
        worker = _make_worker()
        payload = _process(worker, [5.0, 4.0, 3.0, 6.0])
        self.assertEqual(payload["signal"], "BUY")
        self.assertEqual(payload["confidence"], 1.0)
        self.assertEqual(payload["suggestedQuantity"], 1)
        self.assertEqual(payload["metadata"]["positionEffect"], "OPEN")
        self.assertEqual(payload["metadata"]["targetPosition"], 1)

    def test_sell_signal_metadata(self):
        worker = _make_worker()
        payload = _process(worker, [3.0, 4.0, 5.0, 2.0])
        self.assertEqual(payload["signal"], "SELL")
        self.assertEqual(payload["confidence"], 1.0)
        self.assertEqual(payload["suggestedQuantity"], 1)
        self.assertEqual(payload["metadata"]["positionEffect"], "OPEN")
        self.assertEqual(payload["metadata"]["targetPosition"], -1)

    def test_blocked_session_produces_hold_without_position(self):
        """FLATTEN без открытой позиции → HOLD."""
        worker = _make_worker()
        payload = _process(
            worker,
            [5.0, 4.0, 3.0, 6.0],
            session_phase="FLATTEN",
        )
        self.assertEqual(payload["signal"], "HOLD")
        self.assertIn("FLATTEN", payload["reason"])
        self.assertEqual(payload["metadata"]["positionEffect"], "NONE")

    def test_blocked_session_closes_open_position(self):
        """FLATTEN с открытой позицией → один закрывающий сигнал, затем HOLD."""
        worker = _make_worker()
        # Сначала открываем позицию BUY в нормальной сессии
        _process(worker, [5.0, 4.0, 3.0, 6.0])

        # Первая свеча FLATTEN — закрываем лонг в 0
        payload1 = _process(worker, [6.0], session_phase="FLATTEN")
        self.assertEqual(payload1["signal"], "SELL")
        self.assertEqual(payload1["suggestedQuantity"], 1)
        self.assertEqual(payload1["metadata"]["positionEffect"], "CLOSE")
        self.assertEqual(payload1["metadata"]["targetPosition"], 0)

        # Вторая свеча FLATTEN — позиция уже 0, должен быть HOLD
        payload2 = _process(worker, [6.0], session_phase="FLATTEN")
        self.assertEqual(payload2["signal"], "HOLD")
        self.assertEqual(payload2["suggestedQuantity"], 0)
        self.assertEqual(payload2["metadata"]["positionEffect"], "NONE")
        self.assertEqual(payload2["metadata"]["targetPosition"], 0)

    def test_outside_main_session_produces_hold(self):
        worker = _make_worker()
        payload = _process(
            worker,
            [5.0, 4.0, 3.0, 6.0],
            session_phase="OUTSIDE_MAIN_SESSION",
        )
        self.assertEqual(payload["signal"], "HOLD")

    def test_position_closes_on_new_trading_date(self):
        """Открытая позиция явно закрывается при смене торговой даты."""
        from app.src.domain.entities import CandleClosedPayload

        worker = _make_worker()
        published = []

        def capture(_, _topic, envelope):
            published.append(envelope.to_dict()["payload"])

        with patch.object(worker, "_publish", side_effect=capture):
            # День 1 — открываем BUY
            for i, close in enumerate([5.0, 4.0, 3.0, 6.0]):
                candle = CandleClosedPayload.from_dict(
                    _make_candle_payload(
                        close=str(close),
                        trading_date=DATE_1,
                        sequence_number=i + 1,
                    )
                )
                worker._process_candle(f"d1-{i}", f"c1-{i}", candle, MagicMock())

            # День 2 — первая свеча должна явно закрыть оставшийся лонг
            candle = CandleClosedPayload.from_dict(
                _make_candle_payload(
                    close="100.0",
                    trading_date=DATE_2,
                    sequence_number=5,
                )
            )
            worker._process_candle("d2-0", "c2-0", candle, MagicMock())

        self.assertEqual(published[3]["signal"], "BUY")
        last = published[4]
        self.assertEqual(last["signal"], "SELL")
        self.assertEqual(last["suggestedQuantity"], 1)
        self.assertEqual(last["metadata"]["positionEffect"], "CLOSE")
        self.assertEqual(last["metadata"]["targetPosition"], 0)
        self.assertEqual(last["metadata"]["tradingDate"], DATE_2)

    def test_indicator_window_resets_on_new_trading_date(self):
        """Окно индикатора хранится отдельно для каждой торговой даты (п. 8)."""
        worker = _make_worker()
        # В день 1 накапливаем 3 свечи (до пересечения не хватает одной)
        _process(worker, [5.0, 4.0, 3.0], trading_date=DATE_1)
        # В день 2 приходит 6.0 — окно сброшено, данных за новый день недостаточно
        payload = _process(worker, [6.0], trading_date=DATE_2)
        self.assertEqual(payload["signal"], "HOLD")
        self.assertIn("insufficient", payload["reason"])
        self.assertEqual(payload["metadata"]["tradingDate"], DATE_2)

    def test_weekend_candles_are_not_dropped(self):
        """Свечи на календарный выходной (суббота) обрабатываются штатно (п. 8)."""
        worker = _make_worker()
        saturday = "2026-01-03"
        payload = _process(worker, [5.0, 4.0, 3.0, 6.0], trading_date=saturday)
        self.assertEqual(payload["signal"], "BUY")
        self.assertEqual(payload["metadata"]["tradingDate"], saturday)

    def test_sell_crossover_closes_open_long(self):
        """Обратное пересечение вниз при открытом лонге закрывает позицию в 0."""
        worker = _make_worker()
        # [5, 4, 3, 6] открывает лонг (+1), 2.0 → HOLD, 1.0 → пересечение вниз (SELL)
        payload = _process(worker, [5.0, 4.0, 3.0, 6.0, 2.0, 1.0])
        self.assertEqual(payload["signal"], "SELL")
        self.assertEqual(payload["suggestedQuantity"], 1)
        self.assertEqual(payload["metadata"]["positionEffect"], "CLOSE")
        self.assertEqual(payload["metadata"]["targetPosition"], 0)

    def test_reproducibility_on_same_sequence(self):
        """Одинаковая последовательность свечей даёт идентичный результат."""
        sequence = [5.0, 4.0, 3.0, 6.0, 2.0, 1.0]
        p1 = _process(_make_worker(), sequence)
        p2 = _process(_make_worker(), sequence)
        self.assertEqual(p1["signal"], p2["signal"])
        self.assertEqual(p1["confidence"], p2["confidence"])
        self.assertEqual(p1["suggestedQuantity"], p2["suggestedQuantity"])
        self.assertEqual(p1["metadata"], p2["metadata"])

    def test_states_isolated_by_run_id(self):
        """Два прогона не смешивают состояния."""
        worker = _make_worker()
        # Прогон A — накапливаем данные для BUY
        _process(worker, [5.0, 4.0, 3.0, 6.0], run_id="run-A")
        # Прогон B — с нуля, не должен видеть историю прогона A
        payload = _process(worker, [1.0], run_id="run-B")
        self.assertEqual(payload["signal"], "HOLD")
        self.assertIn("insufficient", payload["reason"])


if __name__ == "__main__":
    unittest.main()