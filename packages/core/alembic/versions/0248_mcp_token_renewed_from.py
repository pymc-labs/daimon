"""mcp_token_renewed_from: which operator token a renewed one replaced.

`mcp_tokens.renewed_from` holds the jti of the predecessor when an operator token
renewed itself (`renew_operator_token`). It records the chain and finds the earlier
successor a repeated renewal revokes, which happens about once per token per renewal
and so needs no index. It is not a foreign key: it is provenance, and the predecessor
may be purged first. A new nullable column: the release still running never reads it.

downgrade: safe
schema: expand
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision: str = "0248_mcp_token_renewed_from"
down_revision: str | None = "0247_delivered_files"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("mcp_tokens", sa.Column("renewed_from", UUID(as_uuid=True), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("mcp_tokens", "renewed_from")
