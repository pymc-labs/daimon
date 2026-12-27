"""A running provider turn can extend its credential's active window.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0296_provider_turn_renewal"
down_revision: str | None = "0295_drop_agent_helpers"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("mcp_tokens", sa.Column("renewed_until", sa.DateTime(timezone=True)))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("mcp_tokens", "renewed_until")
