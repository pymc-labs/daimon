"""Hold an agent's self-hosted model to chosen hosts.

`agent_backend_revision.hosts` is the agent's rule, null for any host.
`selfhosted_models.hosts` is who runs the model, null when its harness can't say. A
downgrade would drop the rules, and agents would run on any host again.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0302_agent_hosts"
down_revision = "0301_connections_first_use"
branch_labels = None
depends_on = None

_TABLES = ("agent_backend_revision", "selfhosted_models")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    for table in _TABLES:
        op.add_column(table, sa.Column("hosts", postgresql.JSONB(), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    for table in _TABLES:
        op.drop_column(table, "hosts")
