"""What GitHub says each linked person may open, kept for a short time.

`github_account_access` holds GitHub's answer for one person's linked GitHub account and one
repository (`none`, `read` or `write`), with the ETag that keeps the next ask off GitHub's
primary rate limit when nothing changed, and until when it counts. `github_access_queue`
lists the answers a session lacked, for the next refresh. `github_repo_facts` holds each
repository's visibility, with its ETag. All three are per workspace. New tables: the
release still running never reads them.

downgrade: safe
schema: expand
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0261_github_user_access_cache"
down_revision: str | None = "0260_history_store"
branch_labels: str | None = None
depends_on: str | None = None


def _tenant(table: str) -> sa.ForeignKeyConstraint:
    return sa.ForeignKeyConstraint(
        ["tenant_id"], ["tenants.id"], ondelete="CASCADE", name=f"fk_{table}_tenants"
    )


def _account(table: str) -> sa.ForeignKeyConstraint:
    return sa.ForeignKeyConstraint(
        ["account_id"], ["accounts.id"], ondelete="CASCADE", name=f"fk_{table}_accounts"
    )


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "github_repo_facts",
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("repo_id", sa.BigInteger(), nullable=False),
        sa.Column("visibility", sa.Text(), nullable=True),
        sa.Column("etag", sa.Text(), nullable=True),
        sa.Column("checked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("fresh_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "wanted_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        _tenant("github_repo_facts"),
        sa.CheckConstraint(
            "visibility IN ('public', 'private', 'internal')",
            name="ck_github_repo_facts_visibility",
        ),
        sa.PrimaryKeyConstraint("tenant_id", "repo_id", name="pk_github_repo_facts"),
    )
    op.create_index("ix_github_repo_facts_due", "github_repo_facts", ["tenant_id", "fresh_until"])
    op.create_table(
        "github_account_access",
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("account_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("repo_id", sa.BigInteger(), nullable=False),
        sa.Column("github_user_id", sa.BigInteger(), nullable=False),
        sa.Column("login", sa.Text(), nullable=True),
        sa.Column("level", sa.Text(), nullable=False),
        sa.Column("etag", sa.Text(), nullable=True),
        sa.Column("checked_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("fresh_until", sa.DateTime(timezone=True), nullable=False),
        _tenant("github_account_access"),
        _account("github_account_access"),
        sa.CheckConstraint(
            "level IN ('none', 'read', 'write')", name="ck_github_account_access_level"
        ),
        sa.PrimaryKeyConstraint(
            "tenant_id", "account_id", "repo_id", name="pk_github_account_access"
        ),
    )
    op.create_index(
        "ix_github_account_access_due", "github_account_access", ["tenant_id", "fresh_until"]
    )
    op.create_index("ix_github_account_access_account", "github_account_access", ["account_id"])
    op.create_table(
        "github_access_queue",
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("account_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("repo_id", sa.BigInteger(), nullable=False),
        sa.Column(
            "wanted_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        _tenant("github_access_queue"),
        _account("github_access_queue"),
        sa.PrimaryKeyConstraint(
            "tenant_id", "account_id", "repo_id", name="pk_github_access_queue"
        ),
    )
    op.create_index("ix_github_access_queue_account", "github_access_queue", ["account_id"])


def downgrade() -> None:
    op.drop_table("github_access_queue")
    op.drop_table("github_account_access")
    op.drop_table("github_repo_facts")
