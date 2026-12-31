"""Register the processes that admit chat messages, with their mode and heartbeat.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0318_message_workers"
down_revision: str | None = "0317_thread_model_agent"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.create_table(
        "message_workers",
        sa.Column("owner_key", sa.BigInteger(), autoincrement=False, nullable=False),
        sa.Column("platform", sa.Text(), nullable=False),
        sa.Column("mode", sa.Text(), nullable=False),
        sa.Column(
            "started_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("last_seen_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("owner_key"),
        sa.CheckConstraint("mode IN ('reader', 'writer')", name="ck_message_workers_mode"),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_table("message_workers")
