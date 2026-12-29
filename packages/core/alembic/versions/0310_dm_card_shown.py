"""Record when a private chat last showed who answers it.

downgrade: safe
schema: expand
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision: str = "0310_dm_card_shown"
down_revision: str | None = "0309_github_person_answers"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(
        "direct_message_conversations",
        sa.Column("card_shown_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("direct_message_conversations", "card_shown_at")
