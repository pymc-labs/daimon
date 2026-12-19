"""usage_settled_cost: a usage row keeps the cost it settled at when no table can price it.

`usage_events.settled_usd` is a self-hosted request's cost before markup, priced from the
tariff admitted with its turn, which lives only in its receipt. Spend caps and summaries
count it as is; NULL rows are priced from the tables as before. `usage_events.estimated`
marks a row billed at an estimate, cleared when the gateway's record of the request is read
later, and `usage_events.capped` one billed at its bound because its gateway reported more.
A cost stored from that usage keeps its mark beside it: `long_job.cost_estimated`, and
`estimates` on workflow runs and attempts, the requests in their cost still billed at an
estimate. `web_messages.usage_refs` names a web reply's requests, which price its cost again
when read. Columns with no backfill; the previous release ignores them. Downgrading drops
them, so spend reads count self-hosted requests as zero again.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0280_usage_settled_cost"
down_revision: str | None = "0279_backend_no_environment"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("usage_events", sa.Column("settled_usd", sa.Numeric(), nullable=True))
    op.add_column(
        "usage_events",
        sa.Column("estimated", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.add_column(
        "usage_events",
        sa.Column("capped", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.add_column(
        "long_job",
        sa.Column("cost_estimated", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    for table in ("workflow_runs", "workflow_attempts"):
        op.add_column(
            table, sa.Column("estimates", sa.Integer(), nullable=False, server_default="0")
        )
    op.add_column(
        "web_messages",
        sa.Column(
            "usage_refs",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("web_messages", "usage_refs")
    for table in ("workflow_runs", "workflow_attempts"):
        op.drop_column(table, "estimates")
    op.drop_column("long_job", "cost_estimated")
    op.drop_column("usage_events", "capped")
    op.drop_column("usage_events", "estimated")
    op.drop_column("usage_events", "settled_usd")
