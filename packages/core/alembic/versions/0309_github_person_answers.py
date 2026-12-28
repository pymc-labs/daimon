"""Share GitHub call limits and mark when personal access was switched on.

downgrade: safe
schema: expand
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0309_github_person_answers"
down_revision: str | None = "0308_github_asks"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "github_installation_budget",
        sa.Column("installation_id", sa.BigInteger(), nullable=False),
        sa.Column("minute_start", sa.DateTime(timezone=True), nullable=False),
        sa.Column("minute_sent", sa.Integer(), nullable=False),
        sa.Column("hour_limit", sa.Integer(), nullable=True),
        sa.Column("hour_remaining", sa.Integer(), nullable=True),
        sa.Column("hour_reset_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("blocked_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("refusals", sa.Integer(), nullable=False),
        sa.PrimaryKeyConstraint("installation_id", name="pk_github_installation_budget"),
    )
    op.create_table(
        "github_person_switch",
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("agent_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("on_since", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["tenant_id"],
            ["tenants.id"],
            ondelete="CASCADE",
            name="fk_github_person_switch_tenants",
        ),
        sa.PrimaryKeyConstraint("tenant_id", "agent_id", name="pk_github_person_switch"),
    )


def downgrade() -> None:
    op.drop_table("github_person_switch")
    op.drop_table("github_installation_budget")
