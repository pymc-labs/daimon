"""pending_refused: when Discord last refused to read a thread a listing found.

`data.pending_threads.refused_at` is set when the read of a found thread is refused, and the
row goes when a scan finishes the thread, as before. A found thread with it set is held back
by Discord, not merely owed, and the status names it. A nullable column the previous release
never reads, so it only adds.

downgrade: destructive
schema: expand
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision: str = "0259_pending_refused"
down_revision: str | None = "0258_discord_audience_changes"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(
        "pending_threads",
        sa.Column("refused_at", sa.TIMESTAMP(timezone=True), nullable=True),
        schema="data",
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("pending_threads", "refused_at", schema="data")
