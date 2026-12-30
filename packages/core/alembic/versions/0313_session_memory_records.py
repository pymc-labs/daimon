"""Keep local memory attachment snapshots for continued conversations.

downgrade: destructive
schema: expand
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0313_session_memory_records"
down_revision: str | None = "0312_named_mail_holds"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.create_table(
        "session_memory_records",
        sa.Column("session_id", sa.Text(), primary_key=True),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("agent_id", sa.Text(), nullable=False),
        sa.Column("account_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("snapshot", postgresql.JSONB(), nullable=True),
        sa.Column("successor_result", postgresql.JSONB(), nullable=True),
        sa.Column("turn_state", sa.Text(), server_default="unknown", nullable=False),
        sa.Column("archived_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
    )
    op.create_index("ix_session_memory_records_tenant", "session_memory_records", ["tenant_id"])


def downgrade() -> None:
    op.drop_index("ix_session_memory_records_tenant", table_name="session_memory_records")
    op.drop_table("session_memory_records")
