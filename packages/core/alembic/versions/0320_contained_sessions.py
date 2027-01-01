"""Keep which provider sessions belong to one contained run.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0320_contained_sessions"
down_revision: str | None = "0319_contained_mcp_grant"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "contained_sessions",
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("session_id", sa.Text(), nullable=False),
        sa.Column("account_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("run_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("replaces", sa.Text(), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("request_posted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("surface", postgresql.JSONB(), nullable=True),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["account_id"], ["accounts.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("tenant_id", "session_id"),
    )
    # One first session in a run, and one successor of each, whoever registers it first.
    op.create_index(
        "uq_contained_sessions_run",
        "contained_sessions",
        ["tenant_id", "run_id", "replaces"],
        unique=True,
        postgresql_nulls_not_distinct=True,
    )
    # A deleted account finds its rows by it.
    op.create_index("ix_contained_sessions_account_id", "contained_sessions", ["account_id"])


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_index("ix_contained_sessions_account_id", table_name="contained_sessions")
    op.drop_index("uq_contained_sessions_run", table_name="contained_sessions")
    op.drop_table("contained_sessions")
