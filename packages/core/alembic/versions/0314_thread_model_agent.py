"""Record which agent a conversation's model choice was made for.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "0314_thread_model_agent"
down_revision = "0313_workflow_message_trigger"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("thread_model_settings", sa.Column("agent_id", UUID(as_uuid=True), nullable=True))
    op.add_column("pending_carry_overs", sa.Column("agent_id", sa.String(), nullable=True))
    op.add_column("pending_carry_overs", sa.Column("space_binding", sa.String(), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("pending_carry_overs", "space_binding")
    op.drop_column("pending_carry_overs", "agent_id")
    op.drop_column("thread_model_settings", "agent_id")
