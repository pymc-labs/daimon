"""Let lead intake tell a person itself, once per thing to tell.

`lead_intake_notices` holds each delivery of a notice to a person, claimed before it is sent,
so each is told once. `lead_mailbox_scans` gains the run that scanned, so two failed runs in a
row can be told apart from one. A new table and a nullable column: the release still running
ignores both.

downgrade: safe
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "0244_lead_intake_notices"
down_revision = "0243_lead_intake_mailbox"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "lead_intake_notices",
        sa.Column(
            "tenant_id",
            UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("key", sa.Text(), primary_key=True),
        sa.Column("state", sa.Text(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.add_column(
        "lead_mailbox_scans", sa.Column("execution_id", UUID(as_uuid=True), nullable=True)
    )


def downgrade() -> None:
    op.drop_column("lead_mailbox_scans", "execution_id")
    op.drop_table("lead_intake_notices")
