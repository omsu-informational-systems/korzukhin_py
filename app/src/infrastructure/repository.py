import os
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine


def get_database_url() -> str:
    url = os.getenv("DATABASE_URL")
    if url:
        if url.startswith("postgres://"):
            return url.replace("postgres://", "postgresql://", 1)
        return url

    user = os.getenv("POSTGRES_USER") or os.getenv("DB_USER") or "postgres"
    password = os.getenv("POSTGRES_PASSWORD") or os.getenv("DB_PASSWORD") or "postgres"
    host = os.getenv("POSTGRES_HOST") or os.getenv("DB_HOST") or "postgres"
    port = os.getenv("POSTGRES_PORT") or os.getenv("DB_PORT") or "5432"
    db = os.getenv("POSTGRES_DB") or os.getenv("DB_NAME") or "sma_strategy"
    return f"postgresql://{user}:{password}@{host}:{port}/{db}"


@dataclass(frozen=True)
class CandleRecord:
    source_event_id: str
    run_id: str
    ticker: str
    sequence_number: int
    trading_date: str
    candle_time: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0
    session_phase: Optional[str] = None
    is_warmup: bool = False


@dataclass(frozen=True)
class RecommendationRecord:
    event_id: str
    source_event_id: str
    run_id: str
    ticker: str
    sequence_number: int
    action: str
    confidence: float = 0.0
    target_position: Optional[int] = None
    position_effect: Optional[str] = None
    reason: Optional[str] = None


@dataclass(frozen=True)
class StrategyStateRecord:
    run_id: str
    ticker: str
    current_position: int
    last_trading_date: Optional[str]
    last_sequence_number: int
    last_source_event_id: Optional[str]
    fast_period: int
    slow_period: int


class StrategyRepository:
    """Транзакционное хранилище свечей, рекомендаций и состояния стратегии в PostgreSQL."""

    def __init__(self, database_url: Optional[str] = None, engine: Optional[Engine] = None) -> None:
        self._engine = engine or create_engine(
            database_url or get_database_url(),
            pool_pre_ping=True,
        )

    def close(self) -> None:
        self._engine.dispose()

    def is_event_processed(self, source_event_id: str) -> bool:
        """Быстрая проверка, обрабатывалось ли событие с данным sourceEventId."""
        with self._engine.connect() as conn:
            row = conn.execute(
                text("SELECT 1 FROM candles WHERE source_event_id = :source_event_id"),
                {"source_event_id": source_event_id},
            ).first()
            return row is not None

    def save_candle_recommendation_and_state(
        self,
        candle: CandleRecord,
        recommendation: RecommendationRecord,
        state: StrategyStateRecord,
    ) -> bool:
        """
        Атомарно (в одной транзакции) сохраняет:
        1) входную свечу с уникальным source_event_id,
        2) рекомендацию, связанную с source_event_id,
        3) обновлённое состояние стратегии.

        Возвращает True, если событие новое и успешно зафиксировано.
        Возвращает False, если source_event_id уже есть в БД (дубликат).
        """
        with self._engine.begin() as conn:
            inserted = conn.execute(
                text(
                    """
                    INSERT INTO candles (
                        source_event_id, run_id, ticker, sequence_number,
                        trading_date, candle_time, open, high, low, close,
                        volume, session_phase, is_warmup
                    )
                    VALUES (
                        :source_event_id, :run_id, :ticker, :sequence_number,
                        :trading_date, :candle_time, :open, :high, :low, :close,
                        :volume, :session_phase, :is_warmup
                    )
                    ON CONFLICT (source_event_id) DO NOTHING
                    RETURNING id
                    """
                ),
                {
                    "source_event_id": candle.source_event_id,
                    "run_id": candle.run_id,
                    "ticker": candle.ticker,
                    "sequence_number": candle.sequence_number,
                    "trading_date": candle.trading_date,
                    "candle_time": candle.candle_time,
                    "open": candle.open,
                    "high": candle.high,
                    "low": candle.low,
                    "close": candle.close,
                    "volume": candle.volume,
                    "session_phase": candle.session_phase,
                    "is_warmup": candle.is_warmup,
                },
            ).first()

            if inserted is None:
                return False

            conn.execute(
                text(
                    """
                    INSERT INTO recommendations (
                        event_id, source_event_id, run_id, ticker, sequence_number,
                        action, confidence, target_position, position_effect,
                        reason, published
                    )
                    VALUES (
                        :event_id, :source_event_id, :run_id, :ticker, :sequence_number,
                        :action, :confidence, :target_position, :position_effect,
                        :reason, FALSE
                    )
                    """
                ),
                {
                    "event_id": recommendation.event_id,
                    "source_event_id": recommendation.source_event_id,
                    "run_id": recommendation.run_id,
                    "ticker": recommendation.ticker,
                    "sequence_number": recommendation.sequence_number,
                    "action": recommendation.action,
                    "confidence": recommendation.confidence,
                    "target_position": recommendation.target_position,
                    "position_effect": recommendation.position_effect,
                    "reason": recommendation.reason,
                },
            )

            conn.execute(
                text(
                    """
                    INSERT INTO strategy_state (
                        run_id, ticker, current_position, last_trading_date,
                        last_sequence_number, last_source_event_id,
                        fast_period, slow_period, updated_at
                    )
                    VALUES (
                        :run_id, :ticker, :current_position, :last_trading_date,
                        :last_sequence_number, :last_source_event_id,
                        :fast_period, :slow_period, now()
                    )
                    ON CONFLICT (run_id, ticker) DO UPDATE SET
                        current_position = EXCLUDED.current_position,
                        last_trading_date = EXCLUDED.last_trading_date,
                        last_sequence_number = EXCLUDED.last_sequence_number,
                        last_source_event_id = EXCLUDED.last_source_event_id,
                        fast_period = EXCLUDED.fast_period,
                        slow_period = EXCLUDED.slow_period,
                        updated_at = now()
                    """
                ),
                {
                    "run_id": state.run_id,
                    "ticker": state.ticker,
                    "current_position": state.current_position,
                    "last_trading_date": state.last_trading_date,
                    "last_sequence_number": state.last_sequence_number,
                    "last_source_event_id": state.last_source_event_id,
                    "fast_period": state.fast_period,
                    "slow_period": state.slow_period,
                },
            )

            return True

    def mark_recommendation_published(self, source_event_id: str) -> None:
        """Отмечает рекомендацию опубликованной после успешной отправки в Kafka."""
        with self._engine.begin() as conn:
            conn.execute(
                text(
                    """
                    UPDATE recommendations
                    SET published = TRUE
                    WHERE source_event_id = :source_event_id
                    """
                ),
                {"source_event_id": source_event_id},
            )

    def load_all_states(self) -> list[StrategyStateRecord]:
        """Загружает сохранённые состояния всех (run_id, ticker) при старте сервиса."""
        with self._engine.connect() as conn:
            rows = conn.execute(
                text(
                    """
                    SELECT run_id, ticker, current_position, last_trading_date,
                           last_sequence_number, last_source_event_id,
                           fast_period, slow_period
                    FROM strategy_state
                    """
                )
            ).mappings().all()

        return [
            StrategyStateRecord(
                run_id=row["run_id"],
                ticker=row["ticker"],
                current_position=row["current_position"],
                last_trading_date=row["last_trading_date"],
                last_sequence_number=row["last_sequence_number"],
                last_source_event_id=row["last_source_event_id"],
                fast_period=row["fast_period"],
                slow_period=row["slow_period"],
            )
            for row in rows
        ]

    def load_candle_window(
        self,
        run_id: str,
        ticker: str,
        trading_date: str,
        limit: int,
    ) -> list[dict[str, Any]]:
        """Загружает последние N свечей за торговую дату в хронологическом порядке."""
        with self._engine.connect() as conn:
            rows = conn.execute(
                text(
                    """
                    SELECT sequence_number, close, candle_time, is_warmup, session_phase
                    FROM (
                        SELECT sequence_number, close, candle_time, is_warmup, session_phase
                        FROM candles
                        WHERE run_id = :run_id
                          AND ticker = :ticker
                          AND trading_date = :trading_date
                        ORDER BY sequence_number DESC
                        LIMIT :limit
                    ) AS recent
                    ORDER BY sequence_number ASC
                    """
                ),
                {
                    "run_id": run_id,
                    "ticker": ticker,
                    "trading_date": trading_date,
                    "limit": limit,
                },
            ).mappings().all()

        return [dict(row) for row in rows]

    def get_counters(self) -> dict[str, int]:
        """Возвращает количество обработанных свечей и опубликованных рекомендаций."""
        with self._engine.connect() as conn:
            candles_count = conn.execute(
                text("SELECT COUNT(*) FROM candles")
            ).scalar_one()
            published_count = conn.execute(
                text("SELECT COUNT(*) FROM recommendations WHERE published = TRUE")
            ).scalar_one()
        return {
            "processed_candles": int(candles_count),
            "published_recommendations": int(published_count),
        }