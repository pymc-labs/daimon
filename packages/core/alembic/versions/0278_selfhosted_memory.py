"""Self-hosted memory: Daimon-owned memory stores and their files.

Each agent has one memory: an agent whose record is self-hosted keeps it here and never
calls Anthropic for it; every other agent keeps its memory on Anthropic, even when a
self-hosted model replies. One live store per (tenant, agent, scope); `scope` is
`shared`, `personal:<account id>` or `channel:<platform>:<channel id>`. A personal store
carries its `account_id` with no foreign key, so erasure finds archived ones too.
New tables only; the previous release never reads them.

downgrade: destructive
schema: expand
"""

from datetime import datetime

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0278_selfhosted_memory"
down_revision: str | None = "0277_turn_origin_read_author"
branch_labels: str | None = None
depends_on: str | None = None

_UUID = postgresql.UUID(as_uuid=True)


def _now(name: str) -> sa.Column[datetime]:
    return sa.Column(name, sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "selfhosted_memory_stores",
        sa.Column("id", _UUID, server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column("tenant_id", _UUID, nullable=False),
        sa.Column("agent_id", _UUID, nullable=False),
        sa.Column("scope", sa.Text(), nullable=False),
        sa.Column("account_id", _UUID, nullable=True),
        _now("created_at"),
        sa.Column("archived_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "uq_selfhosted_memory_stores_live",
        "selfhosted_memory_stores",
        ["tenant_id", "agent_id", "scope"],
        unique=True,
        postgresql_where=sa.text("archived_at IS NULL"),
    )
    op.create_index(
        "ix_selfhosted_memory_stores_account_id", "selfhosted_memory_stores", ["account_id"]
    )
    op.create_table(
        "selfhosted_memories",
        sa.Column("id", _UUID, server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column("store_id", _UUID, nullable=False),
        sa.Column("tenant_id", _UUID, nullable=False),
        sa.Column("path", sa.Text(), nullable=False),
        sa.Column("content", sa.Text(), nullable=False),
        sa.Column("content_sha256", sa.Text(), nullable=False),
        _now("created_at"),
        _now("updated_at"),
        sa.ForeignKeyConstraint(["store_id"], ["selfhosted_memory_stores.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("store_id", "path", name="uq_selfhosted_memories_path"),
    )
    op.create_index("ix_selfhosted_memories_tenant_id", "selfhosted_memories", ["tenant_id"])


def downgrade() -> None:
    op.drop_table("selfhosted_memories")
    op.drop_table("selfhosted_memory_stores")
