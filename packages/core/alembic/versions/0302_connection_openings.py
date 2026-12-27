"""Connections: people from outside use one where an admin opened it, channel by channel.

`connection_openings` holds one row per connection and channel, with its threads: `by_move` for
one the move made, which its undo deletes. It holds no person, as the audit event says who. It
replaces `connections.outside`, one switch for the whole workspace, which was off everywhere: the
release still running reads that column, so a later contract migration drops it.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0302_connection_openings"
down_revision: str | None = "0301_connections_first_use"
branch_labels: str | None = None
depends_on: str | None = None

_UUID = postgresql.UUID(as_uuid=True)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "connection_openings",
        sa.Column("connection_id", _UUID, nullable=False),
        sa.Column("platform", sa.Text(), nullable=False),
        sa.Column("channel_id", sa.Text(), nullable=False),
        sa.Column("tenant_id", _UUID, nullable=False),
        sa.Column("by_move", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint(
            "connection_id", "platform", "channel_id", name="pk_connection_openings"
        ),
        sa.ForeignKeyConstraint(
            ["connection_id"],
            ["connections.id"],
            ondelete="CASCADE",
            name="fk_connection_openings_connections",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_id"],
            ["tenants.id"],
            ondelete="CASCADE",
            name="fk_connection_openings_tenants",
        ),
    )
    op.create_index(
        "ix_connection_openings_channel",
        "connection_openings",
        ["tenant_id", "platform", "channel_id"],
    )


def downgrade() -> None:
    op.drop_table("connection_openings")
