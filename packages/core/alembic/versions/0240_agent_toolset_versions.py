"""Remember the newest agent version whose daimon tools were recorded.

A session built from an older version of an agent then never overwrites the tools a
newer version recorded. A new table only: the release still running ignores it.

downgrade: safe
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "0240_agent_toolset_versions"
down_revision = "0239_workflows"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "agent_toolset_versions",
        sa.Column("tenant_id", UUID(as_uuid=True), nullable=False),
        sa.Column("agent_id", UUID(as_uuid=True), nullable=False),
        sa.Column("agent_version", sa.Integer(), nullable=False),
        sa.PrimaryKeyConstraint("tenant_id", "agent_id"),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
    )


def downgrade() -> None:
    op.drop_table("agent_toolset_versions")
