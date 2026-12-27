"""Remember that an agent chat has read company data.

The time is set before the first answer reaches the agent and is never cleared. While it is
set, the MCP server refuses every tool that could write outside the conversation. The column
is nullable with no default: a session that never read, and every session from before this
change, stays as it was.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0291_company_data_read"
down_revision: str | None = "0290_slow_lookup_indexes"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(
        "usage_reconcile_progress",
        sa.Column("agent_chat_company_data_read_at", sa.DateTime(timezone=True)),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("usage_reconcile_progress", "agent_chat_company_data_read_at")
