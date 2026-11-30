"""Record every lead intake submit that stored nothing, and when a scan found each mail.

A refused submit left no trace: lead intake's health could not show it and no one was told.
`lead_intake_failures` keeps a reason code per refusal (never mail or provider text), and
`lead_mailbox_messages.discovered_at` dates the oldest undecided mail. A new table and a
nullable defaulted column: the release still running ignores both.

downgrade: safe
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "0242_lead_intake_failures"
down_revision = "0241_trigger_event_message"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "lead_intake_failures",
        sa.Column(
            "tenant_id",
            UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column("at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("source_digest", sa.Text(), nullable=True),
        sa.Column("reason", sa.Text(), nullable=False),
        sa.Column("routine_id", UUID(as_uuid=True), nullable=True),
        sa.Column("workflow_run_id", UUID(as_uuid=True), nullable=True),
        sa.Column("execution_id", UUID(as_uuid=True), nullable=True),
    )
    op.create_index(
        "ix_lead_intake_failures_tenant_at", "lead_intake_failures", ["tenant_id", "at"]
    )
    op.add_column(
        "lead_mailbox_messages",
        sa.Column(
            "discovered_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=True,
        ),
    )


def downgrade() -> None:
    op.drop_column("lead_mailbox_messages", "discovered_at")
    op.drop_index("ix_lead_intake_failures_tenant_at", table_name="lead_intake_failures")
    op.drop_table("lead_intake_failures")
