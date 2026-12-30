"""Keep one contained tool grant with the credential that carries it.

downgrade: safe
schema: contract
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "0315_contained_mcp_grant"
down_revision: str | None = "0314_gemini_pending_deletes"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("mcp_tokens", sa.Column("contained", JSONB, nullable=True))
    op.create_check_constraint(
        "ck_mcp_tokens_contained",
        "mcp_tokens",
        "contained IS NULL OR (kind = 'agent' AND surface IS NOT NULL "
        "AND surface = 'provider_turn')",
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_constraint("ck_mcp_tokens_contained", "mcp_tokens", type_="check")
    op.drop_column("mcp_tokens", "contained")
