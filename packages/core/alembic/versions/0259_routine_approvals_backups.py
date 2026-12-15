"""A routine's approvals to use a built-in integration's tool, and the rewording backups.

`routine_tool_approvals` holds an admin's approval for one routine to use one tool while the
routine stays as approved: it names the routine's revision (`mcp_identity.routine_revision`),
so a new prompt, agent, owner or destination needs a new approval. A routine has at most one
live approval per tool. `prompt_rewrite_backups`
holds what the rewording step changed, place by place, so the step can resume and be undone.
New tables only: the release still running never reads them.

downgrade: safe
schema: expand
"""

from __future__ import annotations

from datetime import datetime

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision: str = "0259_routine_approvals_backups"
down_revision: str | None = "0258_spaces_stage_a"
branch_labels: str | None = None
depends_on: str | None = None


def _tenant(table: str) -> sa.ForeignKeyConstraint:
    return sa.ForeignKeyConstraint(
        ["tenant_id"], ["tenants.id"], ondelete="CASCADE", name=f"fk_{table}_tenants"
    )


def _now(name: str) -> sa.Column[datetime]:
    return sa.Column(name, sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False)


def upgrade() -> None:
    # The foreign keys lock `tenants`, `routines` and `accounts`: wait at most 5 s for them.
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "routine_tool_approvals",
        sa.Column("id", UUID(as_uuid=True), server_default=sa.func.gen_random_uuid()),
        sa.Column("tenant_id", UUID(as_uuid=True), nullable=False),
        sa.Column("routine_id", UUID(as_uuid=True), nullable=False),
        sa.Column("tool", sa.Text(), nullable=False),
        sa.Column("routine_revision", sa.Text(), nullable=False),
        sa.Column("approved_by_account_id", UUID(as_uuid=True), nullable=True),
        _now("approved_at"),
        sa.Column("vendor_account", sa.Text(), nullable=True),
        sa.Column("imported_from", sa.Text(), nullable=True),
        sa.Column("removed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("removed_by_account_id", UUID(as_uuid=True), nullable=True),
        sa.PrimaryKeyConstraint("id", name="pk_routine_tool_approvals"),
        _tenant("routine_tool_approvals"),
        sa.ForeignKeyConstraint(
            ["routine_id"],
            ["routines.id"],
            ondelete="CASCADE",
            name="fk_routine_tool_approvals_routines",
        ),
        sa.ForeignKeyConstraint(
            ["approved_by_account_id"],
            ["accounts.id"],
            ondelete="SET NULL",
            name="fk_routine_tool_approvals_approved_by",
        ),
        sa.ForeignKeyConstraint(
            ["removed_by_account_id"],
            ["accounts.id"],
            ondelete="SET NULL",
            name="fk_routine_tool_approvals_removed_by",
        ),
    )
    op.create_index(
        "uq_routine_tool_approvals_live",
        "routine_tool_approvals",
        ["tenant_id", "routine_id", "tool"],
        unique=True,
        postgresql_where=sa.text("removed_at IS NULL"),
    )
    op.create_index(
        "uq_routine_tool_approvals_imported",
        "routine_tool_approvals",
        ["tenant_id", "imported_from"],
        unique=True,
        postgresql_where=sa.text("imported_from IS NOT NULL"),
    )
    op.create_table(
        "prompt_rewrite_backups",
        sa.Column("tenant_id", UUID(as_uuid=True), nullable=False),
        sa.Column("run_id", UUID(as_uuid=True), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("place", sa.Text(), nullable=False),
        sa.Column("before_text", sa.Text(), nullable=False),
        sa.Column("after_text", sa.Text(), nullable=False),
        sa.Column("undo_facts", JSONB(), server_default=sa.text("'{}'::jsonb"), nullable=False),
        sa.Column("status", sa.Text(), server_default="planned", nullable=False),
        sa.Column("owner_account_id", UUID(as_uuid=True), nullable=True),
        _now("made_at"),
        _now("updated_at"),
        sa.PrimaryKeyConstraint("run_id", "position", name="pk_prompt_rewrite_backups"),
        sa.UniqueConstraint("run_id", "place", name="uq_prompt_rewrite_backups_place"),
        _tenant("prompt_rewrite_backups"),
        sa.ForeignKeyConstraint(
            ["owner_account_id"],
            ["accounts.id"],
            ondelete="CASCADE",
            name="fk_prompt_rewrite_backups_owner",
        ),
        sa.CheckConstraint("position >= 0", name="ck_prompt_rewrite_backups_position"),
        sa.CheckConstraint(
            "status IN ('planned', 'written', 'undone', 'kept')",
            name="ck_prompt_rewrite_backups_status",
        ),
    )
    op.create_index(
        "ix_prompt_rewrite_backups_tenant_made_at",
        "prompt_rewrite_backups",
        ["tenant_id", "made_at"],
    )
    op.create_index(
        "ix_prompt_rewrite_backups_owner",
        "prompt_rewrite_backups",
        ["owner_account_id"],
        postgresql_where=sa.text("owner_account_id IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_prompt_rewrite_backups_owner", table_name="prompt_rewrite_backups")
    op.drop_index("ix_prompt_rewrite_backups_tenant_made_at", table_name="prompt_rewrite_backups")
    op.drop_table("prompt_rewrite_backups")
    op.drop_index("uq_routine_tool_approvals_imported", table_name="routine_tool_approvals")
    op.drop_index("uq_routine_tool_approvals_live", table_name="routine_tool_approvals")
    op.drop_table("routine_tool_approvals")
