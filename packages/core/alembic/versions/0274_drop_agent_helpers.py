"""Drop `agent_helpers`, the old per-agent helper lists nothing reads any more.

Any agent may ask any other the person may use, so the lists were never consulted after
the ask-any-agent change; the release before it still read them, which is why the drop
ships separately. Downgrading recreates the table empty.

downgrade: destructive
schema: contract
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "0274_drop_agent_helpers"
down_revision = "0273_drop_helper_handoffs"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_table("agent_helpers")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "agent_helpers",
        sa.Column("tenant_id", UUID(as_uuid=True), nullable=False),
        sa.Column("agent_id", sa.Text(), nullable=False),
        sa.Column("helper_agent_id", sa.Text(), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.PrimaryKeyConstraint(
            "tenant_id", "agent_id", "helper_agent_id", name="pk_agent_helpers"
        ),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.CheckConstraint("agent_id <> helper_agent_id", name="ck_agent_helpers_not_self"),
    )
