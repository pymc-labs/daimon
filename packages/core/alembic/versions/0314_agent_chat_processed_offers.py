"""Keep definitive harness receipts across an agent-chat runner restart.

Older workers ignore this column and keep using the scalar waiting queue.

downgrade: destructive
schema: expand
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0314_agent_chat_processed_offers"
down_revision: str | None = "0313_workflow_message_trigger"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(
        "agent_chat_conversation",
        sa.Column(
            "processed_offers",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
    )


def downgrade() -> None:
    op.drop_column("agent_chat_conversation", "processed_offers")
