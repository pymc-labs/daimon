"""Record every lead intake submit that stored nothing, and when a scan found each mail.

A refused submit left no trace: lead intake's health could not show it and no one was told.
`lead_intake_failures` keeps a reason code per refusal (never mail or provider text),
`lead_mailbox_messages.discovered_at` dates the oldest undecided mail (NULL for rows found
before this migration), and `lead_intakes.needs_person` marks a non-lead a person must see.
A new table and defaulted columns: the release still running ignores them.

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
    # Added without a default, so a row from before stays NULL instead of getting this
    # migration's time; only rows written afterwards get now().
    op.add_column(
        "lead_mailbox_messages",
        sa.Column("discovered_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.alter_column("lead_mailbox_messages", "discovered_at", server_default=sa.func.now())
    op.add_column(
        "lead_intakes",
        sa.Column("needs_person", sa.Boolean(), server_default=sa.false(), nullable=False),
    )


def downgrade() -> None:
    op.drop_column("lead_intakes", "needs_person")
    op.drop_column("lead_mailbox_messages", "discovered_at")
    op.drop_index("ix_lead_intake_failures_tenant_at", table_name="lead_intake_failures")
    op.drop_table("lead_intake_failures")
