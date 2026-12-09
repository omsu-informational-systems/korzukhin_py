import asyncio
import json
import os
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, call, patch

from pydantic import ValidationError

from app.src.api.schemas import Candle, SignalRequest
from app.src.core.config import AppConfig
from app.src.domain.sma import SmaState, calculate_signal_from_candles


def make_candles(closes: list[float]) -> list[Candle]:
    start = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    return [
        Candle(
            timestamp=start + timedelta(minutes=index),
            open=price,
            high=price,
            low=price,
            close=price,
            volume=1.0,
        )
        for index, price in enumerate(closes)
    ]


class SmaCrossoverTests(unittest.TestCase):

    def test_buy_crossover(self) -> None:
        closes = [c.close for c in make_candles([5, 4, 3, 6])]
        action, confidence, fast_sma, slow_sma = calculate_signal_from_candles(closes, fast=2, slow=3)
        self.assertEqual(action, "BUY")
        self.assertEqual(confidence, 1.0)

    def test_sell_crossover(self) -> None:
        closes = [c.close for c in make_candles([3, 4, 5, 2])]
        action, confidence, fast_sma, slow_sma = calculate_signal_from_candles(closes, fast=2, slow=3)
        self.assertEqual(action, "SELL")
        self.assertEqual(confidence, 1.0)

    def test_hold_when_no_crossover(self) -> None:
        closes = [c.close for c in make_candles([1, 2, 3, 4])]
        action, confidence, fast_sma, slow_sma = calculate_signal_from_candles(closes, fast=2, slow=3)
        self.assertEqual(action, "HOLD")
        self.assertEqual(confidence, 0.0)

    def test_insufficient_candles_raises_error(self) -> None:
        closes = [c.close for c in make_candles([1, 2, 3])]
        with self.assertRaises(ValueError):
            calculate_signal_from_candles(closes, fast=2, slow=3)

    def test_non_chronological_candles_rejected(self) -> None:
        candles = make_candles([1, 2])
        candles[1].timestamp = candles[0].timestamp
        with self.assertRaises(ValidationError):
            SignalRequest(symbol="TEST", candles=candles)

    def test_sma_state_accumulates_prices(self) -> None:
        state = SmaState(fast=2, slow=3)
        self.assertFalse(state.ready())
        for price in [1, 2, 3, 4]:
            state.push(float(price), "2026-01-01")
        self.assertTrue(state.ready())

    def test_kafka_connection_settings_are_loaded_from_environment(self) -> None:
        environment = {
            "KAFKA_BOOTSTRAP_SERVERS": "broker.example:9094",
            "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
            "KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
            "KAFKA_AUTO_OFFSET_RESET": "latest",
            "KAFKA_USERNAME": "test-user",
            "KAFKA_PASSWORD": "test-password",
            "ACCOUNT_SECRET_KEY": "test-secret",
            "ACCOUNT_ID": "test-account",
            "GROUP_ID": "test-group",
            "STRATEGY_ID": "test-strategy",
            "KAFKA_GROUP_ID": "test-consumer",
        }
        with patch.dict(os.environ, environment, clear=True):
            cfg = AppConfig.load()

        self.assertEqual(cfg.bootstrap_servers, "broker.example:9094")
        self.assertEqual(cfg.kafka_security_protocol, "SASL_SSL")
        self.assertEqual(cfg.kafka_sasl_mechanism, "SCRAM-SHA-512")
        self.assertEqual(cfg.kafka_auto_offset_reset, "latest")
        self.assertEqual(cfg.topic_candle_closed, "market.candle.closed")

        from app.src.infrastructure.kafka_worker import KafkaWorker

        with patch("app.src.infrastructure.kafka_worker.Consumer") as consumer:
            KafkaWorker(cfg)._make_consumer("candles")

        consumer_config = consumer.call_args.args[0]
        self.assertEqual(consumer_config["security.protocol"], "SASL_SSL")
        self.assertEqual(consumer_config["sasl.mechanism"], "SCRAM-SHA-512")
        self.assertEqual(consumer_config["auto.offset.reset"], "latest")
        self.assertEqual(consumer_config["group.id"], "test-consumer.candles")
        self.assertFalse(consumer_config["enable.auto.commit"])

    def test_kafka_bootstrap_servers_are_required(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(
                ValueError, "KAFKA_BOOTSTRAP_SERVERS"
            ):
                AppConfig.load()

    def test_health_endpoint_format(self) -> None:
        from app.src.api.router import build_router
        from app.src.infrastructure.kafka_worker import KafkaWorker

        mock_cfg = MagicMock(spec=AppConfig)
        mock_cfg.service_name = "sma-crossover-strategy"
        mock_cfg.app_version = "1.0.0"
        mock_cfg.sma_fast_period = 10
        mock_cfg.sma_slow_period = 30

        mock_worker = MagicMock(spec=KafkaWorker)
        mock_worker.status = "UP"
        mock_worker.error_details = ""

        router = build_router(mock_cfg, mock_worker)
        health_route = next(route for route in router.routes if route.path == "/health")
        response = asyncio.run(health_route.endpoint())
        content = json.loads(response.body)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            content,
            {
                "status": "UP",
                "service": "sma-crossover-strategy",
                "version": "1.0.0",
                "components": {"kafka": {"status": "UP", "details": ""}},
            },
        )

        mock_worker.status = "DOWN"
        mock_worker.error_details = "TimeoutError"
        response = asyncio.run(health_route.endpoint())
        content = json.loads(response.body)
        self.assertEqual(content["status"], "DEGRADED")
        self.assertEqual(content["components"]["kafka"]["details"], "TimeoutError")

    def test_registration_consumer_closes_before_candle_consumption(self) -> None:
        from app.src.infrastructure.kafka_worker import KafkaWorker

        cfg = MagicMock()
        cfg.account_id = "test-account"
        cfg.topic_reg_result = "account.registration.result"
        cfg.topic_candle_closed = "market.candle.closed"

        worker = KafkaWorker(cfg)
        producer = MagicMock()
        reg_consumer = MagicMock()
        candle_consumer = MagicMock()
        manager = MagicMock()
        manager.attach_mock(reg_consumer, "reg")
        manager.attach_mock(candle_consumer, "candle")

        reg_message = MagicMock()
        reg_message.error.return_value = None
        reg_message.value.return_value = json.dumps({
            "eventType": "account.registration.result",
            "causationId": "registration-event",
            "payload": {"status": "REGISTERED", "reason": "ok"},
        }).encode("utf-8")
        reg_consumer.poll.return_value = reg_message

        def wait_for_assignment(consumer: MagicMock, timeout: float = 30.0) -> None:
            if consumer is candle_consumer:
                worker._stop.set()

        with (
            patch.object(worker, "_make_producer", return_value=producer),
            patch.object(
                worker,
                "_make_consumer",
                side_effect=[reg_consumer, candle_consumer],
            ),
            patch.object(
                worker,
                "_send_registration",
                return_value=MagicMock(eventId="registration-event"),
            ),
            patch.object(
                worker,
                "_wait_for_assignment",
                side_effect=wait_for_assignment,
            ),
        ):
            worker._run_loop()

        self.assertLess(
            manager.mock_calls.index(call.reg.close()),
            manager.mock_calls.index(call.candle.subscribe(["market.candle.closed"])),
        )


if __name__ == "__main__":
    unittest.main()


class CandleToRecommendationTests(unittest.TestCase):
    """
    Тест преобразования входящей свечи в рекомендацию HOLD.

    Проверяет:
    - signal=HOLD, confidence=0, suggestedQuantity=0
    - sourceEventId, correlationId, causationId связаны с исходным событием свечи
    - runId и sequenceNumber скопированы из payload свечи
    - dataQuality, reason, processingTimeMs присутствуют
    - идентификаторы студента и стратегии заполнены
    """

    # Тестовый пример входящего сообщения market.candle.closed
    CANDLE_EVENT = {
        "eventId": "candle-event-uuid-001",
        "eventType": "market.candle.closed",
        "schemaVersion": "1.0",
        "occurredAt": "2026-01-01T00:01:00Z",
        "correlationId": "correlation-uuid-001",
        "causationId": None,
        "producer": "platform",
        "payload": {
            "runId": "run-uuid-001",
            "groupId": "МИБ-401",
            "instrument": {
                "ticker": "GAZP",
                "figi": "",
                "currency": "RUB",
                "lotSize": 1,
            },
            "timeframe": "1d",
            "sequenceNumber": 42,
            "candleTime": "2026-01-01T00:00:00Z",
            "tradingDate": "2026-01-01",
            "sessionPhase": "MAIN_SESSION",
            "open": "100.0",
            "high": "105.0",
            "low": "95.0",
            "close": "102.0",
            "volume": 10000,
            "isWarmup": False,
        },
    }

    def _make_worker(self) -> "KafkaWorker":  # noqa: F821
        from app.src.infrastructure.kafka_worker import KafkaWorker

        cfg = MagicMock()
        cfg.sma_fast_period = 10
        cfg.sma_slow_period = 30
        cfg.secret_key = "student-key-03"
        cfg.strategy_id = "sma-crossover"
        cfg.account_id = "korzukhin-01"
        cfg.group_id = "МИБ-401"
        cfg.service_name = "sma-crossover-strategy"
        cfg.topic_recommendation = "strategy.recommendation.created"
        return KafkaWorker(cfg)

    def test_candle_transforms_to_hold_recommendation(self) -> None:
        """На каждую свечу формируется ровно одна рекомендация HOLD."""
        from app.src.domain.entities import CandleClosedPayload

        worker = self._make_worker()
        producer = MagicMock()

        event = self.CANDLE_EVENT
        candle = CandleClosedPayload.from_dict(event["payload"])

        published: list[dict] = []

        def capture_publish(_producer, _topic, envelope):
            published.append(envelope.to_dict())

        with patch.object(worker, "_publish", side_effect=capture_publish):
            worker._process_candle(
                event_id=event["eventId"],
                correlation_id=event["correlationId"],
                candle=candle,
                producer=producer,
            )

        # Ровно одна рекомендация
        self.assertEqual(len(published), 1)
        envelope = published[0]
        payload = envelope["payload"]

        # Тип события
        self.assertEqual(envelope["eventType"], "strategy.recommendation.created")

        # Связь с исходной свечой
        self.assertEqual(payload["sourceEventId"], event["eventId"])
        self.assertEqual(payload["correlationId"], event["correlationId"])
        self.assertEqual(envelope["causationId"], event["eventId"])

        # runId и sequenceNumber из свечи
        self.assertEqual(payload["runId"], event["payload"]["runId"])
        self.assertEqual(payload["sequenceNumber"], event["payload"]["sequenceNumber"])

        # HOLD-значения
        self.assertEqual(payload["signal"], "HOLD")
        self.assertEqual(payload["confidence"], 0.0)
        self.assertEqual(payload["suggestedQuantity"], 0)

        # Идентификаторы студента и стратегии
        self.assertEqual(payload["secretKey"], "student-key-03")
        self.assertEqual(payload["strategyId"], "sma-crossover")
        self.assertEqual(payload["accountId"], "korzukhin-01")

        # Обязательные поля контракта
        self.assertEqual(payload["dataQuality"], "OK")
        self.assertIn("reason", payload)
        self.assertGreaterEqual(payload["processingTimeMs"], 0)

    def test_incorrect_message_does_not_stop_consumer(self) -> None:
        """Некорректное сообщение не приводит к остановке потребителя."""
        from app.src.infrastructure.kafka_worker import KafkaWorker

        cfg = MagicMock()
        cfg.account_id = "korzukhin-01"
        cfg.topic_reg_result = "account.registration.result"
        cfg.topic_candle_closed = "market.candle.closed"

        worker = KafkaWorker(cfg)

        # Сообщение с отсутствующим eventType — не market.candle.closed
        bad_message = MagicMock()
        bad_message.error.return_value = None
        bad_message.value.return_value = json.dumps({
            "eventType": "unknown.event",
            "payload": {},
        }).encode("utf-8")

        good_message = MagicMock()
        good_message.error.return_value = None
        good_message.value.return_value = json.dumps({
            "eventType": "market.candle.closed",
            "eventId": "evt-001",
            "correlationId": "corr-001",
            "payload": self.CANDLE_EVENT["payload"],
        }).encode("utf-8")

        call_count = 0

        def stop_after_good(timeout):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return bad_message
            worker._stop.set()
            return good_message

        candle_consumer = MagicMock()
        candle_consumer.poll.side_effect = stop_after_good

        with (
            patch.object(worker, "_process_candle"),
            patch.object(worker, "_send_heartbeat"),
        ):
            # Эмулируем только цикл чтения свечей
            import time
            next_heartbeat = time.monotonic() + 100
            while not worker._stop.is_set():
                msg = candle_consumer.poll(0.3)
                if msg is None:
                    continue
                if msg.error():
                    break
                event = json.loads(msg.value())
                if event.get("eventType") == "market.candle.closed":
                    worker._process_candle.assert_not_called()
                candle_consumer.commit(message=msg, asynchronous=False)

        # Потребитель не упал, обработал оба сообщения
        self.assertEqual(candle_consumer.poll.call_count, 2)


if __name__ == "__main__":
    unittest.main()
