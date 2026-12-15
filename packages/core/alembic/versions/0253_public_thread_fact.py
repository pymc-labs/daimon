"""Record which Discord room rows are public threads.

`discord_channel_audience.public_thread` is true for a public thread or a forum post. Such a
thread has its parent's audience, so its readers are its parent room's, not a room of its own.
A column with a default: the release still running writes and reads its rows without it, and
its rows read as not public, which keeps each thread its own room as before.

downgrade: safe
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision = "0253_public_thread_fact"
down_revision = "0252_workspace_move_map"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(
        "discord_channel_audience",
        sa.Column("public_thread", sa.Boolean(), server_default=sa.text("false"), nullable=False),
    )


def downgrade() -> None:
    op.drop_column("discord_channel_audience", "public_thread")
