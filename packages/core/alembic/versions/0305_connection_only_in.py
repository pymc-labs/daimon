"""Connections: one can be kept to chosen channels.

`connections.only_in` lists the channels, with their threads, that a connection works in: null
is anywhere, which every connection is today, and an empty list is no channel. The release
still running ignores it.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0305_connection_only_in"
down_revision: str | None = "0304_workflow_step_calls"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("connections", sa.Column("only_in", sa.ARRAY(sa.Text()), nullable=True))


def downgrade() -> None:
    op.drop_column("connections", "only_in")
