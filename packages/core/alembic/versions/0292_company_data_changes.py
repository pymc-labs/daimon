"""Changes to company data that wait for a person's own app, and the switch for them.

A change is one row from the moment an agent prepares it until 30 days after it ended. The
switch is one row, and none means off. Turning it off adds one to its number; a change made under
an older number can never be sent.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0292_company_data_changes"
down_revision: str | None = "0291_company_data_read"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    when = sa.DateTime(timezone=True)
    op.create_table(
        "company_data_switch",
        sa.Column("singleton", sa.Boolean(), server_default=sa.text("true"), primary_key=True),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.Column("generation", sa.Integer(), nullable=False),
        sa.Column("changed_at", when, server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("singleton", name="ck_company_data_switch_singleton"),
    )
    op.create_table(
        "company_data_changes",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("account_id", sa.Uuid(), nullable=False),
        sa.Column("platform_user_id", sa.Text(), nullable=False),
        sa.Column("agent_id", sa.Uuid(), nullable=False),
        sa.Column("conversation", sa.Text(), nullable=False),
        sa.Column("server", sa.Text(), nullable=False),
        sa.Column("registration", sa.Text(), nullable=False),
        sa.Column("tool", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("arguments", sa.Text(), nullable=False),
        sa.Column("match_hash", sa.Text(), nullable=False),
        sa.Column("change", sa.Text(), nullable=False),
        sa.Column("details", sa.Text()),
        sa.Column("code", sa.Text(), nullable=False),
        sa.Column("generation", sa.Integer(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("created_at", when, nullable=False),
        sa.Column("expires_at", when, nullable=False),
        sa.Column("claimed_at", when),
        sa.Column("claim_id", sa.Uuid()),
        sa.Column("dispatch_started_at", when),
        sa.Column("finished_at", when),
        sa.Column("result", sa.Text()),
        sa.Column("data", sa.Text()),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["account_id"], ["accounts.id"], ondelete="CASCADE"),
        sa.UniqueConstraint("code", name="uq_company_data_changes_code"),
        sa.CheckConstraint(
            "status IN ('waiting','expired','claimed','changed','unchanged','needs_input',"
            "'partial','refused','not_sent','unknown')",
            name="ck_company_data_changes_status",
        ),
        sa.CheckConstraint(
            "kind IN ('everyday','sensitive','file')", name="ck_company_data_changes_kind"
        ),
        sa.CheckConstraint(
            "(claimed_at IS NULL) = (claim_id IS NULL)"
            " AND (dispatch_started_at IS NULL OR claimed_at IS NOT NULL)",
            name="ck_company_data_changes_claim",
        ),
    )
    op.create_index(
        "uq_company_data_changes_waiting",
        "company_data_changes",
        [
            "platform_user_id",
            "tenant_id",
            "agent_id",
            "conversation",
            "server",
            "tool",
            "match_hash",
        ],
        unique=True,
        postgresql_where=sa.text("status = 'waiting'"),
    )
    op.create_index("ix_company_data_changes_account_id", "company_data_changes", ["account_id"])
    op.create_index("ix_company_data_changes_tenant_id", "company_data_changes", ["tenant_id"])
    op.create_index(
        "ix_company_data_changes_person", "company_data_changes", ["platform_user_id", "created_at"]
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_table("company_data_changes")
    op.drop_table("company_data_switch")
