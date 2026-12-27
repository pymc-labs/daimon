"""One model list for each self-hosted harness, instead of a copy for every team.

`selfhosted_models` stays, unread: the release still running reads and refreshes it.

downgrade: safe
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0302_selfhosted_harness_models"
down_revision: str | None = "0301_connections_first_use"
branch_labels: str | None = None
depends_on: str | None = None

_TABLE = "selfhosted_harness_models"


def upgrade() -> None:
    op.create_table(
        _TABLE,
        sa.Column("harness_origin", sa.Text(), nullable=False),
        sa.Column("auth_ref", sa.Text(), nullable=False),
        sa.Column("model_id", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("provider", sa.Text(), nullable=False),
        sa.Column("context_window", sa.Integer(), nullable=True),
        sa.Column("max_output_tokens", sa.Integer(), nullable=True),
        sa.Column("input", postgresql.ARRAY(sa.Text()), nullable=False),
        sa.Column("supports", postgresql.ARRAY(sa.Text()), nullable=False),
        sa.Column("price_input", sa.Numeric(), nullable=False),
        sa.Column("price_output", sa.Numeric(), nullable=False),
        sa.Column("price_cache_read", sa.Numeric(), nullable=False),
        sa.Column("price_cache_write", sa.Numeric(), nullable=True),
        sa.Column("price_web_search", sa.Numeric(), nullable=True),
        sa.Column("price_request", sa.Numeric(), server_default=sa.text("0"), nullable=False),
        sa.Column("long_context_above_tokens", sa.Integer(), nullable=True),
        sa.Column("long_context_input_multiplier", sa.Numeric(), nullable=True),
        sa.Column("long_context_output_multiplier", sa.Numeric(), nullable=True),
        sa.Column("price_source", sa.Text(), nullable=False),
        sa.Column("price_as_of", sa.Date(), nullable=False),
        sa.Column("fetched_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("hosts", postgresql.JSONB(), nullable=True),
        sa.CheckConstraint("length(model_id) <= 200", name=f"ck_{_TABLE}_id_length"),
        sa.CheckConstraint(
            "price_source IN ('reported', 'table', 'free')", name=f"ck_{_TABLE}_source"
        ),
        sa.CheckConstraint(
            "(long_context_above_tokens IS NULL) = (long_context_input_multiplier IS NULL)"
            " AND (long_context_above_tokens IS NULL) = (long_context_output_multiplier IS NULL)",
            name=f"ck_{_TABLE}_long_context",
        ),
        sa.PrimaryKeyConstraint("harness_origin", "auth_ref", "model_id"),
    )


def downgrade() -> None:
    op.drop_table(_TABLE)
