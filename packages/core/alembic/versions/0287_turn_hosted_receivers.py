"""Remember the receiver addresses offered to a hosted turn.

A removed receiver can answer with empty discovery while that turn is still
running. The nullable list is advisory and never grants receiver access.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0287_turn_hosted_receivers"
down_revision: str | None = "0286_skill_version_created_at"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("turn_origins", sa.Column("hosted_receivers", sa.ARRAY(sa.Text())))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("turn_origins", "hosted_receivers")
