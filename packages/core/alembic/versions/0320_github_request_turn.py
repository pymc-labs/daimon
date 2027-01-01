"""Keep which turn last asked for a GitHub request.

downgrade: safe
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0320_github_request_turn"
down_revision: str | None = "0319_contained_mcp_grant"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("github_access_requests", sa.Column("turn_origin_id", sa.Uuid, nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("github_access_requests", "turn_origin_id")
