"""
Kafka-воркер: регистрация на платформе, чтение свечей,
расчёт SMA-сигнала, сохранение в PostgreSQL, публикация рекомендаций и heartbeat.
"""

import copy
import json
import logging
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Consumer, Producer

from app.src.core.config import AppConfig
from app.src.domain.entities import (
    CandleClosedPayload,
    HeartbeatPayload,
    MessageEnvelope,
    RecommendationPayload,
    RegistrationRequestPayload,
    RegistrationResultPayload,
)
from app.src.domain.sma import BLOCKED_SESSIONS, SmaStateRegistry
from app.src.infrastructure.repository import (
    CandleRecord,
    RecommendationRecord,
    StrategyRepository,
    StrategyStateRecord,
)

logger = logging.getLogger("kafka_worker")


def _extract_candle_time(candle: CandleClosedPayload) -> datetime:
    for attr in ("closeTime", "closedAt", "openTime", "timestamp", "time", "candleTime"):
        raw = getattr(candle, attr, None)
        if isinstance(raw, datetime):
            return raw if raw.tzinfo else raw.replace(tzinfo=timezone.utc)
        if isinstance(raw, str) and raw:
            try:
                dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
                return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
            except ValueError:
                pass
    return datetime.now(timezone.utc)


class KafkaWorker:
    def __init__(
        self,
        cfg: AppConfig,
        repo: StrategyRepository | None = None,
    ) -> None:
        self.cfg = cfg
        self._repo = repo
        self.instance_id = str(uuid.uuid4())
        self.started_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

        # Состояние для /health
        self.status = "DOWN"
        self.error_details: str = "Not started"

        # Статистика
        self._processed_candles = 0
        self._published_recommendations = 0
        self._last_sequence_number: int | None = None

        # SMA-состояние по (runId, ticker) со сбросом окна на новую торговую дату
        self._registry = SmaStateRegistry(cfg.sma_fast_period, cfg.sma_slow_period)

        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run_loop, daemon=True, name="kafka-worker"
        )

    # ------------------------------------------------------------------
    # Публичный интерфейс
    # ------------------------------------------------------------------

    def restore_state(self) -> int:
        """Восстанавливает окно свечей, позиции и last_sequence_number из PostgreSQL."""
        if self._repo is None:
            return 0

        states = self._repo.load_all_states()
        restored = 0
        max_seq: int | None = None

        for st in states:
            state = self._registry.get(st.run_id, st.ticker)
            if st.last_trading_date:
                state.reset_for_new_day(st.last_trading_date)
                window_size = max(self.cfg.sma_slow_period, st.slow_period) + 1
                candles = self._repo.load_candle_window(
                    run_id=st.run_id,
                    ticker=st.ticker,
                    trading_date=st.last_trading_date,
                    limit=window_size,
                )
                for row in candles:
                    state.push(float(row["close"]), st.last_trading_date)
            state.set_position(st.current_position)

            if max_seq is None or st.last_sequence_number > max_seq:
                max_seq = st.last_sequence_number
            restored += 1

        if max_seq is not None:
            self._last_sequence_number = max_seq

        counters = self._repo.get_counters()
        self._processed_candles = counters["processed_candles"]
        self._published_recommendations = counters["published_recommendations"]

        logger.info(
            "Восстановлено состояний из БД: %d (last_seq=%s, candles=%d, published=%d)",
            restored,
            self._last_sequence_number,
            self._processed_candles,
            self._published_recommendations,
        )
        return restored

    def start(self) -> None:
        if self._repo is not None:
            self.restore_state()
        self._thread.start()
        logger.info("KafkaWorker запущен (instance=%s)", self.instance_id)

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=10)
        logger.info("KafkaWorker остановлен")

    # ------------------------------------------------------------------
    # Построение клиентов
    # ------------------------------------------------------------------

    def _base_kafka_cfg(self) -> dict[str, Any]:
        return {
            "bootstrap.servers": self.cfg.bootstrap_servers,
            "security.protocol": self.cfg.kafka_security_protocol,
            "sasl.mechanism": self.cfg.kafka_sasl_mechanism,
            "sasl.username": self.cfg.kafka_username,
            "sasl.password": self.cfg.kafka_password,
            "enable.ssl.certificate.verification": True,
            "ssl.endpoint.identification.algorithm": "https",
        }

    def _make_producer(self) -> Producer:
        return Producer({**self._base_kafka_cfg(), "enable.idempotence": True})

    def _make_consumer(self, suffix: str) -> Consumer:
        return Consumer({
            **self._base_kafka_cfg(),
            "group.id": f"{self.cfg.kafka_group_id}.{suffix}",
            "auto.offset.reset": self.cfg.kafka_auto_offset_reset,
            "enable.auto.commit": False,
            "allow.auto.create.topics": False,
        })

    # ------------------------------------------------------------------
    # Вспомогательные методы
    # ------------------------------------------------------------------

    def _publish(self, producer: Producer, topic: str, envelope: MessageEnvelope) -> None:
        payload = json.dumps(envelope.to_dict(), ensure_ascii=False).encode("utf-8")
        errors: list[Exception] = []

        def _on_delivery(err, _msg):
            if err:
                errors.append(err)

        producer.produce(
            topic=topic,
            key=self.cfg.service_name.encode("utf-8"),
            value=payload,
            on_delivery=_on_delivery,
        )
        producer.flush(timeout=5.0)
        if errors:
            raise RuntimeError(f"Ошибка доставки в {topic}: {errors[0]}")

    def _send_heartbeat(self, producer: Producer) -> None:
        payload = HeartbeatPayload(
            secretKey=self.cfg.secret_key,
            accountId=self.cfg.account_id,
            groupId=self.cfg.group_id,
            strategyId=self.cfg.strategy_id,
            serviceName=self.cfg.service_name,
            instanceId=self.instance_id,
            status=self.status,
            startedAt=self.started_at,
            sentAt=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            processedCandles=self._processed_candles,
            publishedRecommendations=self._published_recommendations,
            lastProcessedSequenceNumber=self._last_sequence_number,
            metadata={
                "appVersion": self.cfg.app_version,
                "candleTopics": [self.cfg.topic_candle_closed],
            },
        )
        envelope = MessageEnvelope(
            eventType="account.service.heartbeat",
            producer=self.cfg.service_name,
            payload=payload.to_dict(),
        )
        self._publish(producer, self.cfg.topic_heartbeat, envelope)
        logger.debug("Heartbeat отправлен (candles=%d)", self._processed_candles)

    def _send_registration(self, producer: Producer) -> MessageEnvelope:
        payload = RegistrationRequestPayload(
            secretKey=self.cfg.secret_key,
            accountId=self.cfg.account_id,
            accountName=self.cfg.account_name,
            groupId=self.cfg.group_id,
            strategyId=self.cfg.strategy_id,
            strategyName="SMA Crossover Strategy",
            serviceName=self.cfg.service_name,
            description="Стратегия пересечения быстрой и медленной SMA",
        )
        envelope = MessageEnvelope(
            eventType="account.registration.request",
            producer=self.cfg.service_name,
            payload=payload.to_dict(),
        )
        self._publish(producer, self.cfg.topic_reg_request, envelope)
        logger.info(
            "Запрос регистрации отправлен (eventId=%s, accountId=%s)",
            envelope.eventId,
            self.cfg.account_id,
        )
        return envelope

    def _wait_for_assignment(self, consumer: Consumer, timeout: float = 30.0) -> None:
        deadline = time.monotonic() + timeout
        while not consumer.assignment() and not self._stop.is_set():
            if time.monotonic() > deadline:
                raise TimeoutError("Таймаут назначения партиций Kafka")
            consumer.poll(0.2)

    def _process_candle(
        self,
        event_id: str,
        correlation_id: str,
        candle: CandleClosedPayload,
        producer: Producer,
    ) -> None:
        start_ns = time.perf_counter_ns()
        ticker = candle.instrument.ticker

        # Шаг 3: защита от повторной доставки свечи до изменения состояния и публикации
        if self._repo is not None and self._repo.is_event_processed(event_id):
            logger.info(
                "Пропущен дубликат свечи: sourceEventId=%s ticker=%s seq=%d",
                event_id,
                ticker,
                candle.sequenceNumber,
            )
            return

        state = self._registry.get(candle.runId, ticker)
        state_backup = copy.deepcopy(state.__dict__) if hasattr(state, "__dict__") else None

        # Проверка переноса позиции и сброс окна индикатора на новую торговую дату
        new_day_close_needed = state.needs_close(candle.tradingDate)
        state.reset_for_new_day(candle.tradingDate)

        close_val = float(candle.close)
        state.push(close_val, candle.tradingDate)

        # --- Определение сигнала ---
        if new_day_close_needed:
            action = "SELL" if state.position > 0 else "BUY"
            confidence = 1.0
            reason = f"new tradingDate={candle.tradingDate}: closing leftover position"
            position_effect = "CLOSE"
            target_position = 0

        elif candle.isWarmup:
            action, confidence = "HOLD", 0.0
            reason = "warmup period"
            position_effect = "NONE"
            target_position = state.position

        elif candle.sessionPhase in BLOCKED_SESSIONS:
            if state.position != 0:
                action = "SELL" if state.position > 0 else "BUY"
                confidence = 1.0
                reason = f"session={candle.sessionPhase}: closing open position"
                position_effect = "CLOSE"
                target_position = 0
            else:
                action, confidence = "HOLD", 0.0
                reason = f"session={candle.sessionPhase}: no new positions"
                position_effect = "NONE"
                target_position = 0

        elif not state.ready():
            action, confidence = "HOLD", 0.0
            reason = (
                f"insufficient data: {len(state._prices)}/{state.slow + 1} candles"
            )
            position_effect = "NONE"
            target_position = state.position

        else:
            action, confidence, fast_sma, slow_sma = state.signal()
            if action == "BUY":
                reason = (
                    f"SMA crossover UP: fast={fast_sma:.4f} > slow={slow_sma:.4f}"
                )
                if state.position < 0:
                    position_effect = "CLOSE"
                    target_position = 0
                else:
                    position_effect = "OPEN"
                    target_position = 1
            elif action == "SELL":
                reason = (
                    f"SMA crossover DOWN: fast={fast_sma:.4f} < slow={slow_sma:.4f}"
                )
                if state.position > 0:
                    position_effect = "CLOSE"
                    target_position = 0
                else:
                    position_effect = "OPEN"
                    target_position = -1
            else:
                reason = (
                    f"no crossover: fast={fast_sma:.4f} slow={slow_sma:.4f}"
                )
                position_effect = "NONE"
                target_position = state.position

        # Синхронизируем внутреннюю позицию строго с target_position (-1, 0, +1)
        state.set_position(target_position)

        processing_ms = (time.perf_counter_ns() - start_ns) // 1_000_000
        suggested_qty = 1 if action in ("BUY", "SELL") else 0
        recommendation_id = str(uuid.uuid4())

        rec_payload = RecommendationPayload(
            recommendationId=recommendation_id,
            sourceEventId=event_id,
            correlationId=correlation_id,
            runId=candle.runId,
            secretKey=self.cfg.secret_key,
            strategyId=self.cfg.strategy_id,
            accountId=self.cfg.account_id,
            groupId=self.cfg.group_id,
            instrument=ticker,
            sequenceNumber=candle.sequenceNumber,
            signal=action,
            confidence=confidence,
            suggestedQuantity=suggested_qty,
            dataQuality="OK",
            reason=reason,
            processingTimeMs=processing_ms,
            metadata={
                "positionEffect": position_effect,
                "targetPosition": target_position,
                "tradingDate": candle.tradingDate,
                "sessionPhase": candle.sessionPhase,
            },
        )
        envelope = MessageEnvelope(
            eventType="strategy.recommendation.created",
            producer=self.cfg.service_name,
            payload=rec_payload.to_dict(),
            correlationId=correlation_id,
            causationId=event_id,
        )

        # Шаги 3–4: сохраняем свечу, рекомендацию и состояние в одной транзакции ДО публикации
        if self._repo is not None:
            candle_rec = CandleRecord(
                source_event_id=event_id,
                run_id=candle.runId,
                ticker=ticker,
                sequence_number=candle.sequenceNumber,
                trading_date=candle.tradingDate,
                candle_time=_extract_candle_time(candle),
                open=float(getattr(candle, "open", close_val) or close_val),
                high=float(getattr(candle, "high", close_val) or close_val),
                low=float(getattr(candle, "low", close_val) or close_val),
                close=close_val,
                volume=float(getattr(candle, "volume", 0.0) or 0.0),
                session_phase=candle.sessionPhase,
                is_warmup=bool(candle.isWarmup),
            )
            rec_rec = RecommendationRecord(
                event_id=recommendation_id,
                source_event_id=event_id,
                run_id=candle.runId,
                ticker=ticker,
                sequence_number=candle.sequenceNumber,
                action=action,
                confidence=confidence,
                target_position=target_position,
                position_effect=position_effect,
                reason=reason,
            )
            state_rec = StrategyStateRecord(
                run_id=candle.runId,
                ticker=ticker,
                current_position=target_position,
                last_trading_date=candle.tradingDate,
                last_sequence_number=candle.sequenceNumber,
                last_source_event_id=event_id,
                fast_period=self.cfg.sma_fast_period,
                slow_period=self.cfg.sma_slow_period,
            )
            try:
                saved = self._repo.save_candle_recommendation_and_state(
                    candle=candle_rec,
                    recommendation=rec_rec,
                    state=state_rec,
                )
            except Exception:
                if state_backup is not None:
                    state.__dict__.clear()
                    state.__dict__.update(state_backup)
                raise

            if not saved:
                if state_backup is not None:
                    state.__dict__.clear()
                    state.__dict__.update(state_backup)
                logger.info(
                    "Конфликт уникальности sourceEventId=%s — повторная публикация отменена",
                    event_id,
                )
                return

        self._publish(producer, self.cfg.topic_recommendation, envelope)
        if self._repo is not None:
            self._repo.mark_recommendation_published(event_id)

        self._processed_candles += 1
        self._published_recommendations += 1
        self._last_sequence_number = candle.sequenceNumber

        logger.info(
            "ticker=%s runId=%s seq=%d action=%s confidence=%.1f ms=%d reason=%s",
            ticker,
            candle.runId,
            candle.sequenceNumber,
            action,
            confidence,
            processing_ms,
            reason,
        )

    # ------------------------------------------------------------------
    # Основной цикл
    # ------------------------------------------------------------------

    def _run_loop(self) -> None:
        while not self._stop.is_set():
            producer = None
            reg_consumer = None
            candle_consumer = None
            try:
                producer = self._make_producer()

                # --- Регистрация ---
                reg_consumer = self._make_consumer("reg")
                reg_consumer.subscribe([self.cfg.topic_reg_result])
                self._wait_for_assignment(reg_consumer)

                reg_envelope = self._send_registration(producer)

                registered = False
                deadline = time.monotonic() + 45
                while not self._stop.is_set():
                    if time.monotonic() > deadline:
                        raise TimeoutError("Нет ответа регистрации за 45 сек")
                    msg = reg_consumer.poll(0.3)
                    if msg is None:
                        continue
                    if msg.error():
                        raise RuntimeError(f"Ошибка чтения reg_result: {msg.error()}")

                    try:
                        event = json.loads(msg.value())
                        if not isinstance(event, dict):
                            raise ValueError("Сообщение регистрации должно быть JSON-объектом")
                    except (json.JSONDecodeError, UnicodeDecodeError, TypeError, ValueError) as parse_err:
                        logger.warning("Пропущено некорректное сообщение в reg_result: %s", parse_err)
                        reg_consumer.commit(message=msg, asynchronous=False)
                        continue

                    payload_data = event.get("payload")
                    if not isinstance(payload_data, dict):
                        payload_data = {}

                    is_mine = (
                        event.get("eventType") == "account.registration.result"
                        and (
                            event.get("causationId") == reg_envelope.eventId
                            or payload_data.get("accountId") == self.cfg.account_id
                        )
                    )
                    if not is_mine:
                        continue

                    reg_consumer.commit(message=msg, asynchronous=False)
                    result = RegistrationResultPayload.from_dict(payload_data)

                    if result.status == "REGISTERED":
                        logger.info("Регистрация подтверждена (reason=%s)", result.reason)
                        registered = True
                    else:
                        self.status = "DOWN"
                        self.error_details = f"Registration rejected: {result.reason}"
                        logger.error("Регистрация отклонена: %s", result.reason)
                    break

                if not registered:
                    self._stop.wait(30)
                    continue

                reg_consumer.close()
                reg_consumer = None

                self.status = "UP"
                self.error_details = ""

                # --- Чтение свечей ---
                candle_consumer = self._make_consumer("candles")
                candle_consumer.subscribe([self.cfg.topic_candle_closed])
                self._wait_for_assignment(candle_consumer)
                logger.info("Подписка на свечи: %s", self.cfg.topic_candle_closed)

                next_heartbeat = 0.0
                while not self._stop.is_set():
                    if time.monotonic() >= next_heartbeat:
                        try:
                            self._send_heartbeat(producer)
                        except Exception as hb_err:
                            logger.warning("Heartbeat не отправлен: %s", hb_err)
                        next_heartbeat = time.monotonic() + 5.0

                    msg = candle_consumer.poll(0.3)
                    if msg is None:
                        continue
                    if msg.error():
                        raise RuntimeError(f"Ошибка чтения свечей: {msg.error()}")

                    try:
                        event = json.loads(msg.value())
                        if not isinstance(event, dict):
                            raise ValueError("Сообщение должно быть JSON-объектом")
                        event_type = event.get("eventType")
                        candle = None
                        event_id = ""
                        correlation_id = ""
                        if event_type == "market.candle.closed":
                            event_id = event["eventId"]
                            correlation_id = event.get("correlationId") or event_id
                            payload_data = event["payload"]
                            if not isinstance(payload_data, dict):
                                raise ValueError("Поле payload должно быть JSON-объектом")
                            candle = CandleClosedPayload.from_dict(payload_data)
                            float(candle.close)  # проверка корректности цены
                    except (
                        json.JSONDecodeError,
                        UnicodeDecodeError,
                        AttributeError,
                        KeyError,
                        TypeError,
                        ValueError,
                    ) as parse_err:
                        logger.warning("Пропущено некорректное сообщение: %s", parse_err)
                        candle_consumer.commit(message=msg, asynchronous=False)
                        continue

                    if candle is not None:
                        self._process_candle(
                            event_id=event_id,
                            correlation_id=correlation_id,
                            candle=candle,
                            producer=producer,
                        )

                    candle_consumer.commit(message=msg, asynchronous=False)

            except Exception as exc:
                self.status = "DOWN"
                self.error_details = type(exc).__name__
                logger.error(
                    "Сбой воркера [%s]: %s. Повтор через 5 сек.",
                    type(exc).__name__,
                    exc,
                )
            finally:
                if candle_consumer:
                    candle_consumer.close()
                if reg_consumer:
                    reg_consumer.close()
                if producer:
                    producer.flush(2)

            if not self._stop.is_set():
                self._stop.wait(5)