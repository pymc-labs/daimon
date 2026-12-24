"""agent_chat_conversations: agent keys and the hub talk to agents on another provider.

`agent_chat_conversation` is one conversation an agent key, the hub or the CLI opened with
an agent on OpenAI, Gemini or a self-hosted harness: whose it is, its billing posture, the
channel seal it started under, the agent revision and provider session it runs on, and its
current turn (status, message, its sender and their role facts, cost, a cancel request, the
runner's last sign of life) plus one follow-up queued behind it, with its sender's.
`agent_chat_bundle` holds a report bundle uploaded for such an agent until it expires; the
conversation's `bundle_id` names the one its turns carry until one ends, and `isolated` marks
a conversation started with one, which runs isolated for its whole life. New tables; the
previous release reads neither.

downgrade: destructive
schema: expand
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0285_agent_chat_conversations"
down_revision: str | None = "0284_usage_settled_cost"
branch_labels: str | None = None
depends_on: str | None = None

_UUID = postgresql.UUID(as_uuid=True)
_TS = sa.DateTime(timezone=True)
_NOW = sa.func.now()


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "agent_chat_conversation",
        sa.Column("id", _UUID, nullable=False),
        sa.Column("tenant_id", _UUID, nullable=False),
        sa.Column("account_id", _UUID, nullable=False),
        sa.Column("external_user_id", sa.Text(), nullable=False),
        sa.Column("agent_id", sa.Text(), nullable=False),
        sa.Column("agent_name", sa.Text(), nullable=False),
        sa.Column("platform", sa.Text(), nullable=False),
        sa.Column("channel_id", sa.Text(), nullable=False),
        sa.Column("surface", sa.Text(), nullable=False),
        sa.Column("personal_memory", sa.Boolean(), server_default=sa.false(), nullable=False),
        sa.Column("billing_exempt", sa.Text(), nullable=True),
        sa.Column("seal_ids", sa.Text(), server_default="", nullable=False),
        sa.Column("bundle_id", _UUID, nullable=True),
        sa.Column("isolated", sa.Boolean(), server_default=sa.false(), nullable=False),
        sa.Column("agent_revision", sa.Text(), nullable=False),
        sa.Column("title", sa.Text(), nullable=True),
        sa.Column("session_id", sa.Text(), nullable=True),
        sa.Column("status", sa.Text(), server_default="idle", nullable=False),
        sa.Column("turn_id", sa.Text(), nullable=True),
        sa.Column("message", sa.Text(), nullable=True),
        sa.Column("role", sa.Text(), nullable=True),
        sa.Column("role_ids", postgresql.ARRAY(sa.Text()), server_default="{}", nullable=False),
        sa.Column("sender", postgresql.JSONB(), nullable=True),
        sa.Column("turn_started_at", _TS, nullable=True),
        sa.Column("next_turn_id", sa.Text(), nullable=True),
        sa.Column("next_message", sa.Text(), nullable=True),
        sa.Column("next_role", sa.Text(), nullable=True),
        sa.Column(
            "next_role_ids", postgresql.ARRAY(sa.Text()), server_default="{}", nullable=False
        ),
        sa.Column("next_sender", postgresql.JSONB(), nullable=True),
        sa.Column("cancel_requested", sa.Boolean(), server_default=sa.false(), nullable=False),
        sa.Column("cost_usd", sa.Numeric(), nullable=True),
        sa.Column(
            "turn_costs",
            postgresql.JSONB(),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("runner_seen_at", _TS, nullable=True),
        sa.Column("created_at", _TS, server_default=_NOW, nullable=False),
        sa.Column("updated_at", _TS, server_default=_NOW, nullable=False),
        sa.Column("archived_at", _TS, nullable=True),
        sa.CheckConstraint(
            "status IN ('running', 'idle', 'failed')", name="ck_agent_chat_conversation_status"
        ),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["account_id"], ["accounts.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_agent_chat_conversation_owner",
        "agent_chat_conversation",
        ["tenant_id", "account_id", "agent_id", "created_at"],
    )
    # The housekeeping pass's stale-runner lookup (`list_stale`) reads running turns only.
    op.create_index(
        "ix_agent_chat_conversation_running",
        "agent_chat_conversation",
        ["runner_seen_at"],
        postgresql_where=sa.text("status = 'running'"),
    )
    op.create_table(
        "agent_chat_bundle",
        sa.Column("id", _UUID, server_default=sa.func.gen_random_uuid(), nullable=False),
        sa.Column("tenant_id", _UUID, nullable=False),
        sa.Column("agent_id", sa.Text(), nullable=False),
        sa.Column("sha256", sa.Text(), nullable=False),
        sa.Column("content", sa.LargeBinary(), nullable=False),
        sa.Column("expires_at", _TS, nullable=False),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_agent_chat_bundle_expires_at", "agent_chat_bundle", ["expires_at"])


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_index("ix_agent_chat_bundle_expires_at", table_name="agent_chat_bundle")
    op.drop_table("agent_chat_bundle")
    op.drop_index("ix_agent_chat_conversation_running", table_name="agent_chat_conversation")
    op.drop_index("ix_agent_chat_conversation_owner", table_name="agent_chat_conversation")
    op.drop_table("agent_chat_conversation")
