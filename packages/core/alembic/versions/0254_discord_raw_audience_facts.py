"""Discord's own facts about a server: roles, channels, overwrites and members.

`discord_guild_facts` names the server, its owner and the `discord_audience_state`
generation the raw facts were written with. `discord_role_facts` keeps each role's
permission bits, `discord_channel_facts` each channel's type and parent,
`discord_overwrite_facts` each channel's permission overwrites and `discord_member_facts`
each member's role ids. Who may read a room is worked out from these, by Discord's own rule.
New tables: the release still running never reads them.

downgrade: safe
schema: expand
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0254_discord_raw_audience_facts"
down_revision: str | None = "0253_public_thread_fact"
branch_labels: str | None = None
depends_on: str | None = None


def _tenant(table: str) -> sa.ForeignKeyConstraint:
    return sa.ForeignKeyConstraint(
        ["tenant_id"], ["tenants.id"], ondelete="CASCADE", name=f"fk_{table}_tenants"
    )


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "discord_guild_facts",
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("guild_id", sa.Text(), nullable=False),
        sa.Column("owner_id", sa.Text(), nullable=False),
        sa.Column("generation", sa.BigInteger(), nullable=False),
        sa.Column("written_at", sa.DateTime(timezone=True), nullable=False),
        _tenant("discord_guild_facts"),
        sa.PrimaryKeyConstraint("tenant_id", name="pk_discord_guild_facts"),
    )
    op.create_table(
        "discord_role_facts",
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("role_id", sa.Text(), nullable=False),
        sa.Column("permissions", sa.BigInteger(), nullable=False),
        _tenant("discord_role_facts"),
        sa.PrimaryKeyConstraint("tenant_id", "role_id", name="pk_discord_role_facts"),
    )
    op.create_table(
        "discord_channel_facts",
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("channel_id", sa.Text(), nullable=False),
        sa.Column("type", sa.SmallInteger(), nullable=False),
        sa.Column("parent_id", sa.Text(), nullable=True),
        sa.Column("name", sa.Text(), server_default=sa.text("''"), nullable=False),
        _tenant("discord_channel_facts"),
        sa.PrimaryKeyConstraint("tenant_id", "channel_id", name="pk_discord_channel_facts"),
    )
    op.create_table(
        "discord_overwrite_facts",
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("channel_id", sa.Text(), nullable=False),
        sa.Column("target_type", sa.SmallInteger(), nullable=False),
        sa.Column("target_id", sa.Text(), nullable=False),
        sa.Column("allow", sa.BigInteger(), nullable=False),
        sa.Column("deny", sa.BigInteger(), nullable=False),
        sa.ForeignKeyConstraint(
            ["tenant_id", "channel_id"],
            ["discord_channel_facts.tenant_id", "discord_channel_facts.channel_id"],
            ondelete="CASCADE",
            name="fk_discord_overwrite_facts_channel",
        ),
        sa.CheckConstraint("target_type IN (0, 1)", name="ck_discord_overwrite_facts_target_type"),
        sa.PrimaryKeyConstraint(
            "tenant_id", "channel_id", "target_type", "target_id", name="pk_discord_overwrite_facts"
        ),
    )
    op.create_table(
        "discord_member_facts",
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("user_id", sa.Text(), nullable=False),
        sa.Column("role_ids", postgresql.ARRAY(sa.Text()), nullable=False),
        sa.Column("is_bot", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("timed_out_until", sa.DateTime(timezone=True), nullable=True),
        _tenant("discord_member_facts"),
        sa.PrimaryKeyConstraint("tenant_id", "user_id", name="pk_discord_member_facts"),
    )


def downgrade() -> None:
    op.drop_table("discord_member_facts")
    op.drop_table("discord_overwrite_facts")
    op.drop_table("discord_channel_facts")
    op.drop_table("discord_role_facts")
    op.drop_table("discord_guild_facts")
