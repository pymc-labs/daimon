"""Record how a Slack message ended, and what the pass still owes its sender.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0326_slack_message_endings"
down_revision: str | None = "0325_discord_message_endings"
branch_labels: str | None = None
depends_on: str | None = None

TABLE = "slack_event_dedup"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(TABLE, sa.Column("owner_key", sa.BigInteger(), nullable=True))
    op.add_column(
        TABLE, sa.Column("handled", sa.Boolean(), server_default=sa.true(), nullable=False)
    )
    op.add_column(TABLE, sa.Column("thread_ts", sa.Text(), nullable=True))
    op.add_column(
        TABLE, sa.Column("visible", sa.Boolean(), server_default=sa.true(), nullable=False)
    )
    op.add_column(TABLE, sa.Column("ending", sa.Text(), nullable=True))
    op.add_column(TABLE, sa.Column("decided_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column(TABLE, sa.Column("shown_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column(
        TABLE, sa.Column("offered_intent_id", postgresql.UUID(as_uuid=True), nullable=True)
    )
    op.add_column(TABLE, sa.Column("pass_seen_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column(TABLE, sa.Column("picker_id", postgresql.UUID(as_uuid=True), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    for name in (
        "picker_id",
        "pass_seen_at",
        "offered_intent_id",
        "shown_at",
        "decided_at",
        "ending",
        "visible",
        "thread_ts",
        "handled",
        "owner_key",
    ):
        op.drop_column(TABLE, name)
