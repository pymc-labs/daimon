"""Record which agent a conversation's model choice was made for.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "0312_thread_model_agent"
down_revision = "0311_github_person_request"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("thread_model_settings", sa.Column("agent_id", UUID(as_uuid=True), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("thread_model_settings", "agent_id")
