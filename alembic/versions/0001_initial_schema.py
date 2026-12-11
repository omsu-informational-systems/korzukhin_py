"""initial schema for candles, recommendations and strategy state

Revision ID: 0001_initial_schema
Revises:
Create Date: 2026-12-11 10:00:00
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "0001_initial_schema"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # 1. Входные свечи (и одновременно журнал обработанных событий)
    op.create_table(
        "candles",
        sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("source_event_id", sa.String(length=128), nullable=False),
        sa.Column("run_id", sa.String(length=128), nullable=False),
        sa.Column("ticker", sa.String(length=32), nullable=False),
        sa.Column("sequence_number", sa.BigInteger(), nullable=False),
        sa.Column("trading_date", sa.String(length=16), nullable=False),
        sa.Column("candle_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("open", sa.Float(), nullable=False),
        sa.Column("high", sa.Float(), nullable=False),
        sa.Column("low", sa.Float(), nullable=False),
        sa.Column("close", sa.Float(), nullable=False),
        sa.Column("volume", sa.Float(), nullable=False, server_default="0"),
        sa.Column("session_phase", sa.String(length=32), nullable=True),
        sa.Column("is_warmup", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.UniqueConstraint("source_event_id", name="uq_candles_source_event_id"),
    )
    op.create_index(
        "ix_candles_run_ticker_date_seq",
        "candles",
        ["run_id", "ticker", "trading_date", "sequence_number"],
    )

    # 2. Торговые рекомендации (связаны 1-к-1 с исходным событием свечи)
    op.create_table(
        "recommendations",
        sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("event_id", sa.String(length=128), nullable=False),
        sa.Column("source_event_id", sa.String(length=128), nullable=False),
        sa.Column("run_id", sa.String(length=128), nullable=False),
        sa.Column("ticker", sa.String(length=32), nullable=False),
        sa.Column("sequence_number", sa.BigInteger(), nullable=False),
        sa.Column("action", sa.String(length=16), nullable=False),
        sa.Column("confidence", sa.Float(), nullable=False, server_default="0"),
        sa.Column("target_position", sa.Integer(), nullable=True),
        sa.Column("position_effect", sa.String(length=32), nullable=True),
        sa.Column("reason", sa.Text(), nullable=True),
        sa.Column("published", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.UniqueConstraint("event_id", name="uq_recommendations_event_id"),
        sa.UniqueConstraint("source_event_id", name="uq_recommendations_source_event_id"),
        sa.ForeignKeyConstraint(
            ["source_event_id"],
            ["candles.source_event_id"],
            name="fk_recommendations_source_event_id",
            ondelete="CASCADE",
        ),
    )
    op.create_index(
        "ix_recommendations_run_ticker_seq",
        "recommendations",
        ["run_id", "ticker", "sequence_number"],
    )

    # 3. Состояние алгоритма для каждой пары (run_id, ticker)
    op.create_table(
        "strategy_state",
        sa.Column("run_id", sa.String(length=128), nullable=False),
        sa.Column("ticker", sa.String(length=32), nullable=False),
        sa.Column("current_position", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_trading_date", sa.String(length=16), nullable=True),
        sa.Column("last_sequence_number", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("last_source_event_id", sa.String(length=128), nullable=True),
        sa.Column("fast_period", sa.Integer(), nullable=False),
        sa.Column("slow_period", sa.Integer(), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.PrimaryKeyConstraint("run_id", "ticker", name="pk_strategy_state"),
    )


def downgrade() -> None:
    op.drop_table("strategy_state")
    op.drop_index("ix_recommendations_run_ticker_seq", table_name="recommendations")
    op.drop_table("recommendations")
    op.drop_index("ix_candles_run_ticker_date_seq", table_name="candles")
    op.drop_table("candles")