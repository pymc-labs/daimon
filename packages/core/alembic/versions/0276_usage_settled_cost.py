"""usage_settled_cost: a usage row keeps the cost it settled at when no table can price it.

`usage_events.settled_usd` is a self-hosted request's cost before markup, priced from the
tariff admitted with its turn, which lives only in its receipt. Spend caps and summaries
count it as is; NULL rows are priced from the tables as before. A nullable column with no
backfill; the previous release ignores it. Downgrading drops it, so spend reads count
self-hosted requests as zero again.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0276_usage_settled_cost"
down_revision: str | None = "0275_backend_no_environment"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("usage_events", sa.Column("settled_usd", sa.Numeric(), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("usage_events", "settled_usd")
