"""Let lead intake mark read and archive mail that is not a lead, under a per-tenant policy.

`lead_intake_configs.policy` holds who is told and which senders' mail stays in the inbox,
apart from `config`, whose strict schema the release before would refuse on a new key.
`lead_intakes.archive_due` marks a non-lead whose mail the service still has to archive, so
a failed archive is retried (`archive_tried_at` rotates the retries) and mail recorded before
this release is never touched. Columns with defaults or nullable: the release still running
ignores them.

downgrade: safe
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0243_lead_intake_mailbox"
down_revision = "0242_lead_intake_failures"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(
        "lead_intake_configs",
        sa.Column("policy", JSONB(), server_default=sa.text("'{}'::jsonb"), nullable=False),
    )
    op.add_column(
        "lead_intakes",
        sa.Column("archive_due", sa.Boolean(), server_default=sa.false(), nullable=False),
    )
    op.add_column(
        "lead_intakes", sa.Column("archive_tried_at", sa.DateTime(timezone=True), nullable=True)
    )


def downgrade() -> None:
    op.drop_column("lead_intakes", "archive_tried_at")
    op.drop_column("lead_intakes", "archive_due")
    op.drop_column("lead_intake_configs", "policy")
