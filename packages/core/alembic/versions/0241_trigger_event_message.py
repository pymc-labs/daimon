"""Keep the words of a refused trigger event.

A refused delivery, slot or event kept only a reason code; the Deliveries tab and the
owner could not say why. A new nullable column: the release still running ignores it.

downgrade: safe
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision = "0241_trigger_event_message"
down_revision = "0240_agent_toolset_versions"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("workflow_trigger_events", sa.Column("message", sa.Text(), nullable=True))


def downgrade() -> None:
    op.drop_column("workflow_trigger_events", "message")
