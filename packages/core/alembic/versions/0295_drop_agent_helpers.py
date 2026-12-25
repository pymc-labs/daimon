"""Drop `agent_helpers`, the old per-agent helper lists.

Any agent may ask any other the person may use. The release before this one reads the
table in one place, `awaits_its_switch`, so while it still runs, a turn in a thread
where someone copied its agent can fail. Downgrading recreates the table empty.

downgrade: destructive
schema: contract
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "0295_drop_agent_helpers"
down_revision = "0294_company_data_calls"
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
