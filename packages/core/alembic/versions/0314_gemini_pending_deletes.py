"""Queue provider objects whose deletion is still owed.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0314_gemini_pending_deletes"
down_revision: str | None = "0313_workflow_message_trigger"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "gemini_pending_deletes",
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("account_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("project", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("provider_id", sa.Text(), nullable=False),
        sa.Column("key_digest", sa.Text(), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("attempts", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("left_to_retention_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("tenant_id", "account_id", "project", "kind", "provider_id"),
        sa.CheckConstraint(
            "kind IN ('interaction', 'environment')", name="ck_gemini_pending_deletes_kind"
        ),
    )
    op.create_index("ix_gemini_pending_deletes_due", "gemini_pending_deletes", ["next_attempt_at"])


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    if (
        op.get_bind()
        .execute(sa.text("SELECT EXISTS (SELECT 1 FROM gemini_pending_deletes)"))
        .scalar()
    ):
        raise RuntimeError("pending provider deletes must not be discarded")
    op.drop_index("ix_gemini_pending_deletes_due", table_name="gemini_pending_deletes")
    op.drop_table("gemini_pending_deletes")
