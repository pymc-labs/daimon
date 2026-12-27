"""Private routines: `routines.private`, and what a run's session was limited to.

A private routine reads as its owner and can send to nobody else.
`lead_intake_executions.tools_digest` names the tool list a private run's session took.
Every routine starts shared and nothing can save a private one yet, so a release still
running reads and writes as before.

downgrade: safe
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0301_private_routines"
down_revision: str | None = "0300_message_choices_publish"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(
        "routines",
        sa.Column("private", sa.Boolean(), server_default=sa.text("false"), nullable=False),
    )
    op.add_column("lead_intake_executions", sa.Column("tools_digest", sa.Text(), nullable=True))


def downgrade() -> None:
    op.drop_column("lead_intake_executions", "tools_digest")
    op.drop_column("routines", "private")
