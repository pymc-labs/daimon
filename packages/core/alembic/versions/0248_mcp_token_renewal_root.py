"""mcp_token_renewal_root: the renewal family an operator token belongs to.

`mcp_tokens.renewal_root` holds the jti of the first token of a family of operator
tokens that renewed themselves (`renew_operator_token`); the first token has none. A
family is the root and every token with that root. Revoking or narrowing any token of a
family applies to the whole family, and a renewal revokes the rest of the family, which
happens about once per token per renewal and so needs no index. It is not a foreign key:
it is provenance, and the root may be purged first. A new nullable column: the release
still running never reads it.

downgrade: safe
schema: expand
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision: str = "0248_mcp_token_renewal_root"
down_revision: str | None = "0247_delivered_files"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("mcp_tokens", sa.Column("renewal_root", UUID(as_uuid=True), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("mcp_tokens", "renewal_root")
