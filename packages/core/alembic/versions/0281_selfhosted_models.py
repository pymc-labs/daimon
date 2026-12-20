"""Self-hosted models: a tenant's harness setup, its model catalog and the admin allowlist.

`selfhosted_setups` is one harness per tenant, written by the operator's setup command.
`selfhosted_models` holds the models that harness offers, refreshed by the scheduler from
its `GET /v0/models`; prices are USD per million tokens, per search or per request.
`tenant_access_policies.selfhosted_models` lists the model globs an admin allows (NULL:
every offered model). New tables and a nullable column; the previous release reads none.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0281_selfhosted_models"
down_revision: str | None = "0280_selfhosted_memory"
branch_labels: str | None = None
depends_on: str | None = None

_UUID = postgresql.UUID(as_uuid=True)
_NOW = sa.func.now()


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "selfhosted_setups",
        sa.Column("tenant_id", _UUID, nullable=False),
        sa.Column("environment_id", sa.Text(), nullable=False),
        sa.Column("agent_id", sa.Text(), nullable=False),
        sa.Column("harness_origin", sa.Text(), nullable=False),
        sa.Column("auth_ref", sa.Text(), nullable=False),
        sa.Column("default_model", sa.Text(), nullable=False),
        sa.Column("side_call_model", sa.Text(), nullable=True),
        sa.Column(
            "infrastructure_usd", sa.Numeric(12, 6), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("reply_limit_cents", sa.Integer(), server_default=sa.text("50"), nullable=False),
        sa.Column("max_tool_calls", sa.Integer(), server_default=sa.text("100"), nullable=False),
        sa.Column("deadline_s", sa.Double[float](), server_default=sa.text("300"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=_NOW, nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=_NOW, nullable=False),
        sa.CheckConstraint("infrastructure_usd >= 0", name="ck_selfhosted_setups_infrastructure"),
        sa.CheckConstraint("reply_limit_cents > 0", name="ck_selfhosted_setups_reply_limit"),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["environment_id"], ["selfhosted_environments.id"]),
        sa.PrimaryKeyConstraint("tenant_id"),
    )
    op.create_table(
        "selfhosted_models",
        sa.Column("tenant_id", _UUID, nullable=False),
        sa.Column("environment_id", sa.Text(), nullable=False),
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
        sa.CheckConstraint("length(model_id) <= 200", name="ck_selfhosted_models_id_length"),
        sa.CheckConstraint(
            "price_source IN ('reported', 'table', 'free')", name="ck_selfhosted_models_source"
        ),
        sa.CheckConstraint(
            "(long_context_above_tokens IS NULL) = (long_context_input_multiplier IS NULL)"
            " AND (long_context_above_tokens IS NULL) = (long_context_output_multiplier IS NULL)",
            name="ck_selfhosted_models_long_context",
        ),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("tenant_id", "environment_id", "model_id"),
    )
    op.create_index(
        "ix_selfhosted_models_fetched_at",
        "selfhosted_models",
        ["tenant_id", "environment_id", "fetched_at"],
    )
    op.add_column(
        "tenant_access_policies",
        sa.Column("selfhosted_models", postgresql.JSONB(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("tenant_access_policies", "selfhosted_models")
    op.drop_table("selfhosted_models")
    op.drop_table("selfhosted_setups")
