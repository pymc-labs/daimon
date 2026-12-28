"""Reviews and questions asked on GitHub, and the model runs each one paid for.

Two new tables. `github_asks` holds what a person asked in a pull request comment, its
lease and its cost; `github_ask_runs` holds one row per model run, so cost can be added up
by repository, person, model or month.

downgrade: destructive
schema: expand
"""

from typing import Any

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "0305_github_asks"
down_revision = "0304_workflow_step_calls"
branch_labels = None
depends_on = None


def _id() -> sa.Column[Any]:
    return sa.Column(
        "id", UUID(as_uuid=True), server_default=sa.text("gen_random_uuid()"), nullable=False
    )


def _created() -> sa.Column[Any]:
    return sa.Column(
        "created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False
    )


def _zero(name: str, kind: sa.types.TypeEngine[Any]) -> sa.Column[Any]:
    return sa.Column(name, kind, server_default=sa.text("0"), nullable=False)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "github_asks",
        _id(),
        sa.Column("tenant_id", UUID(as_uuid=True), nullable=False),
        sa.Column("comment_key", sa.Text(), nullable=False),
        sa.Column("installation_id", sa.BigInteger(), nullable=False),
        sa.Column("repo_id", sa.BigInteger(), nullable=False),
        sa.Column("repo_full_name", sa.Text(), nullable=False),
        sa.Column("pr_number", sa.Integer(), nullable=False),
        sa.Column("asker_id", sa.BigInteger(), nullable=False),
        sa.Column("asker_login", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("question", sa.Text(), nullable=False),
        sa.Column("comment_path", sa.Text(), nullable=False),
        sa.Column("reply_to", sa.BigInteger(), nullable=True),
        sa.Column("state", sa.Text(), server_default=sa.text("'queued'"), nullable=False),
        sa.Column("note", sa.Text(), nullable=True),
        sa.Column("head_sha", sa.Text(), nullable=True),
        sa.Column("ran_code", sa.Boolean(), nullable=True),
        _zero("reserved_usd", sa.Numeric()),
        _zero("cost_usd", sa.Numeric()),
        sa.Column("cost_estimated", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("environment_id", sa.Text(), nullable=True),
        sa.Column("run_id", sa.Text(), nullable=True),
        sa.Column("run_context", JSONB(), nullable=True),
        sa.Column("plain_result", JSONB(), nullable=True),
        sa.Column("cleanup_pending", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("cleanup_owner", UUID(as_uuid=True), nullable=True),
        sa.Column("cleanup_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("status_comment_id", sa.BigInteger(), nullable=True),
        sa.Column("result_url", sa.Text(), nullable=True),
        sa.Column("delivery_payload", JSONB(), nullable=True),
        sa.Column("delivery_kind", sa.Text(), nullable=True),
        sa.Column("delivery_result_state", sa.Text(), nullable=True),
        sa.Column("delivery_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("findings", JSONB(), nullable=True),
        sa.Column("stop_requested", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("lease_owner", UUID(as_uuid=True), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        _created(),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.UniqueConstraint("comment_key", name="uq_github_asks_comment_key"),
        sa.CheckConstraint("kind IN ('review', 'question', 'stop')", name="ck_github_asks_kind"),
        sa.CheckConstraint(
            "state IN ('queued', 'running', 'delivering', 'done', 'stopped', 'failed', "
            "'over_budget', 'timed_out', 'refused', 'ignored')",
            name="ck_github_asks_state",
        ),
    )
    op.create_index("ix_github_asks_state_created", "github_asks", ["state", "created_at"])
    op.create_index("ix_github_asks_repo_pr", "github_asks", ["repo_id", "pr_number", "created_at"])
    op.create_index("ix_github_asks_tenant_created", "github_asks", ["tenant_id", "created_at"])
    op.create_table(
        "github_ask_runs",
        _id(),
        sa.Column("tenant_id", UUID(as_uuid=True), nullable=False),
        sa.Column("ask_id", UUID(as_uuid=True), nullable=False),
        sa.Column("step", sa.Text(), nullable=False),
        sa.Column("provider", sa.Text(), nullable=False),
        sa.Column("model", sa.Text(), nullable=False),
        sa.Column("native_id", sa.Text(), nullable=False),
        sa.Column("outcome", sa.Text(), nullable=False),
        _zero("input_tokens", sa.BigInteger()),
        _zero("cached_tokens", sa.BigInteger()),
        _zero("output_tokens", sa.BigInteger()),
        _zero("cost_usd", sa.Numeric()),
        sa.Column("cost_estimated", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        _zero("seconds", sa.Float()),
        _created(),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["ask_id"], ["github_asks.id"], ondelete="CASCADE"),
        sa.UniqueConstraint("ask_id", "native_id", name="uq_github_ask_runs_ask_native"),
        sa.CheckConstraint("step IN ('review', 'answer')", name="ck_github_ask_runs_step"),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_table("github_ask_runs")
    op.drop_table("github_asks")
