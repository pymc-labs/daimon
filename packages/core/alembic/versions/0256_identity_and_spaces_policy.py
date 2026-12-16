"""Identity links and the access policy's revisions.

`account_external_ids` holds a person's accounts elsewhere (a company email, a GitHub
account) tied to their Daimon account; `pending_identity_links` holds ties made for a chat
user with no account yet; `access_policy_revisions` numbers each write of a tenant's access
policy, with why and who approved it. New tables only: the release still running never
reads them. `0257_copy_github_links` fills the GitHub links.

downgrade: safe
schema: expand
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision: str = "0256_identity_and_spaces_policy"
down_revision: str | None = "0255_watch_root_channel_ids"
branch_labels: str | None = None
depends_on: str | None = None

_KIND = "kind ~ '^[a-z][a-z0-9_]*$'"


def _tenant(table: str) -> sa.ForeignKeyConstraint:
    return sa.ForeignKeyConstraint(
        ["tenant_id"], ["tenants.id"], ondelete="CASCADE", name=f"fk_{table}_tenants"
    )


def _made_by(table: str, column: str) -> sa.ForeignKeyConstraint:
    return sa.ForeignKeyConstraint(
        [column], ["accounts.id"], ondelete="SET NULL", name=f"fk_{table}_{column}"
    )


def upgrade() -> None:
    # The foreign keys lock `tenants` and `accounts`: wait at most 5 s for them.
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "account_external_ids",
        sa.Column("tenant_id", UUID(as_uuid=True), nullable=False),
        sa.Column("account_id", UUID(as_uuid=True), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("value", sa.Text(), nullable=False),
        sa.Column("label", sa.Text(), nullable=True),
        sa.Column("how", sa.Text(), nullable=False),
        sa.Column("platform", sa.Text(), nullable=True),
        sa.Column("platform_user_id", sa.Text(), nullable=True),
        sa.Column("status", sa.Text(), server_default="active", nullable=False),
        sa.Column("token_generation", sa.Integer(), server_default="1", nullable=False),
        sa.Column("link_generation", sa.Integer(), server_default="1", nullable=False),
        sa.Column("encrypted_access_token", sa.LargeBinary(), nullable=True),
        sa.Column("encrypted_refresh_token", sa.LargeBinary(), nullable=True),
        sa.Column("access_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("refresh_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("made_by_account_id", UUID(as_uuid=True), nullable=True),
        sa.Column("made_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        _tenant("account_external_ids"),
        sa.ForeignKeyConstraint(
            ["account_id"],
            ["accounts.id"],
            ondelete="CASCADE",
            name="fk_account_external_ids_accounts",
        ),
        _made_by("account_external_ids", "made_by_account_id"),
        sa.CheckConstraint(_KIND, name="ck_account_external_ids_kind"),
        sa.CheckConstraint("status IN ('active', 'broken')", name="ck_account_external_ids_status"),
        sa.PrimaryKeyConstraint("account_id", "kind", name="pk_account_external_ids"),
    )
    op.create_index(
        "ix_account_external_ids_value",
        "account_external_ids",
        ["tenant_id", "kind", sa.text("lower(value)")],
    )
    op.create_table(
        "pending_identity_links",
        sa.Column("tenant_id", UUID(as_uuid=True), nullable=False),
        sa.Column("platform", sa.Text(), nullable=False),
        sa.Column("platform_user_id", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("value", sa.Text(), nullable=False),
        sa.Column("label", sa.Text(), nullable=True),
        sa.Column("how", sa.Text(), nullable=False),
        sa.Column("made_by_account_id", UUID(as_uuid=True), nullable=True),
        sa.Column("made_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        _tenant("pending_identity_links"),
        _made_by("pending_identity_links", "made_by_account_id"),
        sa.CheckConstraint(_KIND, name="ck_pending_identity_links_kind"),
        sa.PrimaryKeyConstraint(
            "tenant_id", "platform", "platform_user_id", "kind", name="pk_pending_identity_links"
        ),
    )
    op.create_index(
        "ix_pending_identity_links_value",
        "pending_identity_links",
        ["tenant_id", "kind", sa.text("lower(value)")],
    )
    op.create_table(
        "access_policy_revisions",
        sa.Column("tenant_id", UUID(as_uuid=True), nullable=False),
        sa.Column("rev", sa.Integer(), nullable=False),
        sa.Column("parent", sa.Integer(), nullable=True),
        sa.Column("written_by_account_id", UUID(as_uuid=True), nullable=True),
        sa.Column("why", sa.Text(), nullable=True),
        sa.Column("approved_by", sa.Text(), nullable=True),
        sa.Column("written_at", sa.DateTime(timezone=True), server_default=sa.func.now()),
        _tenant("access_policy_revisions"),
        _made_by("access_policy_revisions", "written_by_account_id"),
        sa.CheckConstraint("rev > 0", name="ck_access_policy_revisions_rev"),
        sa.PrimaryKeyConstraint("tenant_id", "rev", name="pk_access_policy_revisions"),
    )


def downgrade() -> None:
    op.drop_table("access_policy_revisions")
    op.drop_index("ix_pending_identity_links_value", table_name="pending_identity_links")
    op.drop_table("pending_identity_links")
    op.drop_index("ix_account_external_ids_value", table_name="account_external_ids")
    op.drop_table("account_external_ids")
