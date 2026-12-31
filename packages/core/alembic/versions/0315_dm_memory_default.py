"""Default the direct message conversation memory flag to false.

downgrade: safe
schema: contract
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0315_dm_memory_default"
down_revision: str | None = "0314_gemini_pending_deletes"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.alter_column("direct_message_conversations", "memory_read_only", server_default=sa.false())


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.alter_column("direct_message_conversations", "memory_read_only", server_default=None)
