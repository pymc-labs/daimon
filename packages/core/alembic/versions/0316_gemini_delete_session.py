"""Record exclusive session ownership in the provider delete queue.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0316_gemini_delete_session"
down_revision: str | None = "0315_dm_memory_default"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("gemini_pending_deletes", sa.Column("session_id", sa.Text(), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("gemini_pending_deletes", "session_id")
