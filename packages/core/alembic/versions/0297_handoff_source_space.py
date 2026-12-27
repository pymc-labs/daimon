"""Label queued hand-off work with the Space of its source conversation.

Older writers leave this nullable field empty during a rolling release.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0297_handoff_source_space"
down_revision: str | None = "0296_provider_turn_renewal"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("task_continuations", sa.Column("source_space_binding", sa.Text(), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("task_continuations", "source_space_binding")
