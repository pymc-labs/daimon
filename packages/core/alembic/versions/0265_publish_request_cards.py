"""Where a publish request's cards are in chat, and a request a newer one replaced.

`origin` is the card the member pressed Publish on, `cards` each admin's request card, and
`told_at` when those cards last showed the decision. Requests from before this migration
get no cards (`cards` = []), so a deploy sends no card and no outcome for an old request.
A newer request marks the one it replaces `replaced` instead of deleting it. The release
still running ignores the new columns and never writes `replaced`. Downgrading deletes the
replaced requests.

downgrade: destructive
schema: contract
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0265_publish_request_cards"
down_revision = "0264_history_chat_copy"
branch_labels = None
depends_on = None

TABLE = "workflow_publish_requests"
CHECK = "ck_workflow_publish_requests_status"


def _status(*values: str) -> None:
    op.drop_constraint(CHECK, TABLE, type_="check")
    op.create_check_constraint(CHECK, TABLE, f"status IN ({', '.join(map(repr, values))})")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    for name in ("origin", "cards"):
        op.add_column(TABLE, sa.Column(name, postgresql.JSONB(), nullable=True))
    op.add_column(TABLE, sa.Column("told_at", sa.DateTime(timezone=True), nullable=True))
    op.execute(f"UPDATE {TABLE} SET cards = '[]'::jsonb")
    _status("pending", "approved", "rejected", "replaced")


def downgrade() -> None:
    op.execute(f"DELETE FROM {TABLE} WHERE status = 'replaced'")
    _status("pending", "approved", "rejected")
    for name in ("told_at", "cards", "origin"):
        op.drop_column(TABLE, name)
