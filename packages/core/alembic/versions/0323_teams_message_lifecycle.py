"""Record how a Teams message ended, and who may see a notice about it.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0323_teams_message_lifecycle"
down_revision: str | None = "0322_private_session_place"
branch_labels: str | None = None
depends_on: str | None = None

TABLE = "teams_message_admissions"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(TABLE, sa.Column("ending", sa.Text(), nullable=True))
    op.add_column(TABLE, sa.Column("decided_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column(TABLE, sa.Column("shown_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column(
        TABLE, sa.Column("offered_intent_id", postgresql.UUID(as_uuid=True), nullable=True)
    )
    op.add_column(TABLE, sa.Column("pass_seen_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column(TABLE, sa.Column("picker_id", postgresql.UUID(as_uuid=True), nullable=True))
    op.add_column(TABLE, sa.Column("kind", sa.Text(), nullable=True))
    op.add_column(TABLE, sa.Column("sender_only", sa.Boolean(), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    for name in (
        "sender_only",
        "kind",
        "picker_id",
        "pass_seen_at",
        "offered_intent_id",
        "shown_at",
        "decided_at",
        "ending",
    ):
        op.drop_column(TABLE, name)
