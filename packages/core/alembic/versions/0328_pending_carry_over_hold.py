"""Record the credential hold a replacement's unsent framing was made under.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision = "0328_pending_carry_over_hold"
down_revision = "0327_slack_open_messages_idx"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("pending_carry_overs", sa.Column("credential_hold", sa.String(), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("pending_carry_overs", "credential_hold")
