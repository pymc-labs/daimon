"""Remember a settled direct-message request until its card is delivered.

downgrade: safe
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0314_github_dm_settlement"
down_revision: str | None = "0313_workflow_message_trigger"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(
        "github_access_requests", sa.Column("dm_settled_outcome", sa.Text(), nullable=True)
    )
    op.add_column(
        "github_access_requests",
        sa.Column("dm_settled_delivered_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("github_access_requests", "dm_settled_delivered_at")
    op.drop_column("github_access_requests", "dm_settled_outcome")
