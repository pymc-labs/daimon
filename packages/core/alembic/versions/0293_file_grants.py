"""file_grants: a person's permission to edit one file for a while, and each edit under it.

New tables; the previous release reads and writes nothing here. They already hold what the card
in a private chat needs, so that adding the card changes no rule of the database.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0293_file_grants"
down_revision: str | None = "0292_company_data_changes"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    when = sa.DateTime(timezone=True)
    op.create_table(
        "file_grants",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("account_id", sa.Uuid(), nullable=False),
        sa.Column("conversation", sa.Text(), nullable=False),
        sa.Column("agent_id", sa.Uuid(), nullable=False),
        sa.Column("server", sa.Text(), nullable=False),
        sa.Column("platform_user_id", sa.Text(), nullable=False),
        sa.Column("origin", sa.Text(), nullable=False),
        sa.Column("tool", sa.Text()),
        sa.Column("file_id", sa.Text(), nullable=False),
        sa.Column("file_kind", sa.Text(), nullable=False),
        sa.Column("title", sa.Text(), nullable=False),
        sa.Column("title_asked_at", when),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("end_reason", sa.Text()),
        sa.Column("created_at", when, nullable=False),
        sa.Column("ask_until", when),
        sa.Column("answered_at", when),
        sa.Column("expires_at", when),
        sa.Column("ended_at", when),
        sa.Column("opened_by", sa.Text()),
        sa.Column("setup", sa.Text()),
        sa.Column("generation", sa.Integer()),
        sa.Column("workspace_id", sa.Text()),
        sa.Column("channel_id", sa.Text()),
        sa.Column("ask_message_id", sa.Text()),
        sa.Column("message_id", sa.Text()),
        sa.Column("asked_by", sa.Text()),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("shown_version", sa.Integer(), nullable=False),
        sa.Column("refresh_failures", sa.Integer(), nullable=False),
        sa.Column("next_refresh_at", when),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["account_id"], ["accounts.id"], ondelete="CASCADE"),
        sa.CheckConstraint("status IN ('asking','live','ended')", name="ck_file_grants_status"),
        sa.CheckConstraint(
            "(status = 'ended') = (ended_at IS NOT NULL)"
            " AND (status = 'ended') = (end_reason IS NOT NULL)"
            " AND (status <> 'live' OR expires_at IS NOT NULL)"
            " AND (status <> 'asking' OR expires_at IS NULL)",
            name="ck_file_grants_times",
        ),
        sa.CheckConstraint(
            "end_reason IN ('cancelled','unanswered','not_shown','stopped','expired','limit',"
            "'card_lost','switched_off','agent_changed','agent_gone','access_lost')",
            name="ck_file_grants_end_reason",
        ),
        sa.CheckConstraint(
            "(origin = 'chat' AND tool IS NOT NULL AND channel_id IS NOT NULL"
            " AND asked_by IS NOT NULL AND ask_until IS NOT NULL"
            " AND setup IS NULL AND generation IS NULL)"
            " OR (origin = 'app' AND status <> 'asking' AND tool IS NULL"
            " AND num_nonnulls(workspace_id, channel_id, ask_message_id, message_id, asked_by,"
            " ask_until, next_refresh_at) = 0"
            " AND setup IS NOT NULL AND generation IS NOT NULL)",
            name="ck_file_grants_origin",
        ),
    )
    op.create_index(
        "uq_file_grants_open",
        "file_grants",
        [
            "tenant_id",
            "account_id",
            "platform_user_id",
            "conversation",
            "agent_id",
            "server",
            "origin",
            "file_id",
            sa.text("coalesce(tool, '')"),
        ],
        unique=True,
        postgresql_where=sa.text("status <> 'ended'"),
    )
    op.create_index("ix_file_grants_account_id", "file_grants", ["account_id"])
    op.create_index("ix_file_grants_tenant_id", "file_grants", ["tenant_id"])
    op.create_table(
        "file_grant_attempts",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("grant_id", sa.Uuid(), nullable=False),
        sa.Column("state", sa.Text(), nullable=False),
        sa.Column("started_at", when, nullable=False),
        sa.Column("settled_at", when),
        sa.ForeignKeyConstraint(["grant_id"], ["file_grants.id"], ondelete="CASCADE"),
        sa.CheckConstraint(
            "state IN ('open','confirmed','failed','uncertain')"
            " AND (state = 'open') = (settled_at IS NULL)",
            name="ck_file_grant_attempts_state",
        ),
    )
    op.create_index("ix_file_grant_attempts_grant_id", "file_grant_attempts", ["grant_id"])


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_table("file_grant_attempts")
    op.drop_table("file_grants")
