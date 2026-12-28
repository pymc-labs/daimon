"""Hold an agent's self-hosted model to chosen hosts.

`agent_backend_revision.hosts` is the agent's rule, null for any host. A downgrade would
drop the rules, and agents would run on any host again.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0306_agent_hosts"
down_revision = "0305_selfhosted_harness_models"
branch_labels = None
depends_on = None

_TABLE = "agent_backend_revision"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(_TABLE, sa.Column("hosts", postgresql.JSONB(), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column(_TABLE, "hosts")
