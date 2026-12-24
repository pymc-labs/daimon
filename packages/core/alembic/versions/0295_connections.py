"""Connections: outside servers of tools, skills and knowledge, reached through Daimon.

`connections` is one server (its sign-in kind, its stored key, the changes people may make
through it); `connection_shares` says who reaches a connection or an agent, and waits for an
admin's approval; `connection_tools` (one row per wording of a tool) and `connection_skills`
hold what a server lists, each with a digest so a changed one goes back to waiting;
`connection_agents` records the agents a connection was given to, each with its own name for it;
`connection_agent_people` who lets such an agent use their own sign-in; `connection_requests`
holds the decisions admins are asked for; `connection_consents` records that a person let an
agent use their connections in one conversation; `connection_moves` keeps each server taken out
of an agent's definition and made a connection, exact enough to put back.
`tenants.servers_open_until` is until when a server found in a definition is moved with its tools
approved as they are: a week for the workspaces that exist now, never for later ones.
The credential form gains the `connection_key` and `connection_sign_in` kinds, and the
`connection_id` they are for. Contract only for
the replaced check on `credential_requests.kind`: it accepts every kind the release still
running writes.

downgrade: destructive
schema: contract
"""

import uuid
from datetime import datetime

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0295_connections"
down_revision: str | None = "0294_company_data_calls"
branch_labels: str | None = None
depends_on: str | None = None

_UUID = postgresql.UUID(as_uuid=True)
_KINDS = "'env', 'env_file', 'mcp', 'mcp_oauth', 'repo', 'skill_repo', 'watch_credential'"


def _now(name: str) -> sa.Column[datetime]:
    return sa.Column(name, sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False)


def _id() -> sa.Column[uuid.UUID]:
    return sa.Column("id", _UUID, server_default=sa.text("gen_random_uuid()"), nullable=False)


def _tenant(table: str) -> tuple[sa.Column[uuid.UUID], sa.ForeignKeyConstraint]:
    return (
        sa.Column("tenant_id", _UUID, nullable=False),
        sa.ForeignKeyConstraint(
            ["tenant_id"], ["tenants.id"], ondelete="CASCADE", name=f"fk_{table}_tenants"
        ),
    )


def _account(table: str, column: str, ondelete: str = "SET NULL") -> sa.ForeignKeyConstraint:
    return sa.ForeignKeyConstraint(
        [column], ["accounts.id"], ondelete=ondelete, name=f"fk_{table}_{column}"
    )


def _connection(table: str) -> sa.ForeignKeyConstraint:
    return sa.ForeignKeyConstraint(
        ["connection_id"],
        ["connections.id"],
        ondelete="CASCADE",
        name=f"fk_{table}_connections",
    )


def _one_of(table: str, column: str, values: str, *, nullable: bool = False) -> sa.CheckConstraint:
    rule = f"{column} IN ({values})"
    return sa.CheckConstraint(
        f"{column} IS NULL OR {rule}" if nullable else rule, name=f"ck_{table}_{column}"
    )


def upgrade() -> None:
    # The foreign keys lock `tenants`, `accounts` and `spaces`: wait at most 5 s for them.
    op.execute("SET LOCAL lock_timeout = '5s'")
    tenant_column, tenant_key = _tenant("connections")
    op.create_table(
        "connections",
        _id(),
        tenant_column,
        sa.Column("key", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column("sign_in", sa.Text(), nullable=False),
        sa.Column("signed_server", sa.Text(), nullable=True),
        sa.Column("key_ciphertext", sa.LargeBinary(), nullable=True),
        sa.Column("changes", sa.Text(), server_default="reads", nullable=False),
        sa.Column("skills", sa.Text(), server_default="review", nullable=False),
        sa.Column("paused", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("reviewed", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("added_by", _UUID, nullable=True),
        sa.Column("for_agents", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("approve_until", sa.DateTime(timezone=True), nullable=True),
        _now("created_at"),
        sa.PrimaryKeyConstraint("id", name="pk_connections"),
        tenant_key,
        _account("connections", "added_by"),
        sa.UniqueConstraint("tenant_id", "key", name="uq_connections_key"),
        sa.CheckConstraint("key ~ '^[a-z0-9][a-z0-9-]{0,30}$'", name="ck_connections_key"),
        _one_of("connections", "sign_in", "'none', 'key', 'person', 'signed'"),
        _one_of("connections", "changes", "'reads', 'ask', 'allowed'"),
        _one_of("connections", "skills", "'review', 'free'"),
        sa.CheckConstraint(
            "sign_in != 'signed' OR signed_server IS NOT NULL",
            name="ck_connections_signed_server",
        ),
    )

    tenant_column, tenant_key = _tenant("connection_shares")
    op.create_table(
        "connection_shares",
        _id(),
        tenant_column,
        sa.Column("connection_id", _UUID, nullable=True),
        sa.Column("agent_id", _UUID, nullable=True),
        sa.Column("audience", sa.Text(), nullable=False),
        sa.Column("person_id", _UUID, nullable=True),
        sa.Column("audience_space_id", _UUID, nullable=True),
        sa.Column("state", sa.Text(), server_default="pending", nullable=False),
        sa.Column("requested_by", _UUID, nullable=True),
        sa.Column("decided_by", _UUID, nullable=True),
        sa.Column("decided_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("told_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("retry_at", sa.DateTime(timezone=True), nullable=True),
        _now("created_at"),
        sa.PrimaryKeyConstraint("id", name="pk_connection_shares"),
        tenant_key,
        _connection("connection_shares"),
        _account("connection_shares", "person_id", "CASCADE"),
        _account("connection_shares", "requested_by"),
        _account("connection_shares", "decided_by"),
        sa.UniqueConstraint(
            "connection_id",
            "agent_id",
            "audience",
            "person_id",
            "audience_space_id",
            name="uq_connection_shares_target",
            postgresql_nulls_not_distinct=True,
        ),
        sa.CheckConstraint(
            "num_nonnulls(connection_id, agent_id) = 1", name="ck_connection_shares_subject"
        ),
        _one_of("connection_shares", "audience", "'person', 'everyone', 'space'"),
        _one_of("connection_shares", "state", "'pending', 'approved'"),
        sa.CheckConstraint(
            "(audience = 'person') = (person_id IS NOT NULL)"
            " AND (audience = 'space') = (audience_space_id IS NOT NULL)",
            name="ck_connection_shares_audience_ids",
        ),
    )
    op.create_index("ix_connection_shares_state", "connection_shares", ["tenant_id", "state"])

    tenant_column, tenant_key = _tenant("connection_tools")
    op.create_table(
        "connection_tools",
        tenant_column,
        sa.Column("connection_id", _UUID, nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("digest", sa.Text(), nullable=False),
        sa.Column("suggested", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=True),
        sa.Column("state", sa.Text(), server_default="waiting", nullable=False),
        sa.Column("snapshot", postgresql.JSONB(), nullable=False),
        sa.Column("reviewed_by", _UUID, nullable=True),
        sa.Column("reviewed_at", sa.DateTime(timezone=True), nullable=True),
        _now("noted_at"),
        sa.PrimaryKeyConstraint("connection_id", "name", "digest", name="pk_connection_tools"),
        tenant_key,
        _connection("connection_tools"),
        _account("connection_tools", "reviewed_by"),
        _one_of("connection_tools", "suggested", "'read', 'change'"),
        _one_of("connection_tools", "kind", "'read', 'change'", nullable=True),
        _one_of("connection_tools", "state", "'waiting', 'approved', 'off'"),
        sa.CheckConstraint(
            "state <> 'approved' OR kind IS NOT NULL", name="ck_connection_tools_approved_kind"
        ),
    )

    tenant_column, tenant_key = _tenant("connection_skills")
    op.create_table(
        "connection_skills",
        tenant_column,
        sa.Column("connection_id", _UUID, nullable=False),
        sa.Column("uri", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("digest", sa.Text(), nullable=False),
        sa.Column("state", sa.Text(), server_default="waiting", nullable=False),
        _now("noted_at"),
        sa.PrimaryKeyConstraint("connection_id", "uri", name="pk_connection_skills"),
        tenant_key,
        _connection("connection_skills"),
        _one_of("connection_skills", "state", "'waiting', 'approved'"),
    )

    tenant_column, tenant_key = _tenant("connection_agents")
    op.create_table(
        "connection_agents",
        tenant_column,
        sa.Column("connection_id", _UUID, nullable=False),
        sa.Column("agent_id", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("outside", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("own_first", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column(
            "asks", postgresql.ARRAY(sa.Text()), server_default=sa.text("'{}'"), nullable=False
        ),
        sa.Column("given_by", _UUID, nullable=True),
        _now("given_at"),
        sa.PrimaryKeyConstraint("connection_id", "agent_id", name="pk_connection_agents"),
        tenant_key,
        _connection("connection_agents"),
        _account("connection_agents", "given_by"),
        sa.UniqueConstraint(
            "tenant_id", "agent_id", "name", "own_first", name="uq_connection_agents_name"
        ),
    )

    tenant_column, tenant_key = _tenant("connection_agent_people")
    op.create_table(
        "connection_agent_people",
        tenant_column,
        sa.Column("connection_id", _UUID, nullable=False),
        sa.Column("agent_id", sa.Text(), nullable=False),
        sa.Column("account_id", _UUID, nullable=False),
        _now("allowed_at"),
        sa.PrimaryKeyConstraint(
            "connection_id", "agent_id", "account_id", name="pk_connection_agent_people"
        ),
        tenant_key,
        _connection("connection_agent_people"),
        _account("connection_agent_people", "account_id", "CASCADE"),
    )

    tenant_column, tenant_key = _tenant("connection_requests")
    op.create_table(
        "connection_requests",
        _id(),
        tenant_column,
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("connection_id", _UUID, nullable=True),
        sa.Column("share_id", _UUID, nullable=True),
        sa.Column("agent_id", sa.Text(), nullable=True),
        sa.Column("form_id", sa.Text(), nullable=True),
        sa.Column(
            "payload", postgresql.JSONB(), server_default=sa.text("'{}'::jsonb"), nullable=False
        ),
        sa.Column("requested_by", _UUID, nullable=True),
        sa.Column("requester_platform", sa.Text(), nullable=True),
        sa.Column("requester_platform_user_id", sa.Text(), nullable=True),
        sa.Column("state", sa.Text(), server_default="open", nullable=False),
        sa.Column("decided_by", _UUID, nullable=True),
        sa.Column("decided_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("carded_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("told_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("retry_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("no_admin_at", sa.DateTime(timezone=True), nullable=True),
        _now("created_at"),
        sa.PrimaryKeyConstraint("id", name="pk_connection_requests"),
        tenant_key,
        _connection("connection_requests"),
        sa.ForeignKeyConstraint(
            ["share_id"],
            ["connection_shares.id"],
            ondelete="CASCADE",
            name="fk_connection_requests_connection_shares",
        ),
        sa.ForeignKeyConstraint(
            ["form_id"],
            ["credential_requests.token"],
            ondelete="SET NULL",
            name="fk_connection_requests_credential_requests",
        ),
        _account("connection_requests", "requested_by"),
        _account("connection_requests", "decided_by"),
        _one_of("connection_requests", "kind", "'share', 'changes', 'tools', 'skills', 'agent'"),
        _one_of("connection_requests", "state", "'open', 'approved', 'declined'"),
        sa.CheckConstraint(
            "(kind = 'share' OR share_id IS NULL)"
            " AND (kind <> 'share' OR share_id IS NOT NULL OR state = 'declined')"
            " AND (kind = 'share' OR connection_id IS NOT NULL)"
            " AND (kind = 'agent') = (agent_id IS NOT NULL)",
            name="ck_connection_requests_subject",
        ),
    )
    op.create_index(
        "uq_connection_requests_open",
        "connection_requests",
        ["connection_id", "kind", "share_id"],
        unique=True,
        postgresql_where=sa.text("state = 'open' AND kind <> 'agent'"),
        postgresql_nulls_not_distinct=True,
    )
    op.create_index(
        "uq_connection_requests_agent",
        "connection_requests",
        ["connection_id", "agent_id", "requested_by"],
        unique=True,
        postgresql_where=sa.text("state = 'open' AND kind = 'agent'"),
    )
    op.create_index("ix_connection_requests_state", "connection_requests", ["tenant_id", "state"])

    tenant_column, tenant_key = _tenant("connection_consents")
    op.create_table(
        "connection_consents",
        tenant_column,
        sa.Column("account_id", _UUID, nullable=False),
        sa.Column("agent_id", sa.Text(), nullable=False),
        sa.Column("platform", sa.Text(), nullable=False),
        sa.Column("thread_id", sa.Text(), nullable=False),
        _now("allowed_at"),
        sa.PrimaryKeyConstraint(
            "tenant_id",
            "account_id",
            "agent_id",
            "platform",
            "thread_id",
            name="pk_connection_consents",
        ),
        tenant_key,
        _account("connection_consents", "account_id", "CASCADE"),
    )

    tenant_column, tenant_key = _tenant("connection_moves")
    op.create_table(
        "connection_moves",
        tenant_column,
        sa.Column("agent_id", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("agent_name", sa.Text(), nullable=False),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column("entry", postgresql.JSONB(), nullable=False),
        sa.Column("connection_id", _UUID, nullable=True),
        sa.Column("own_connection_id", _UUID, nullable=True),
        sa.Column("needs", sa.Text(), nullable=True),
        sa.Column("told_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("undone_at", sa.DateTime(timezone=True), nullable=True),
        _now("moved_at"),
        sa.PrimaryKeyConstraint("tenant_id", "agent_id", "name", name="pk_connection_moves"),
        tenant_key,
        *(
            sa.ForeignKeyConstraint(
                [column], ["connections.id"], ondelete="SET NULL", name=f"fk_connection_moves_{to}"
            )
            for column, to in (("connection_id", "shared"), ("own_connection_id", "own"))
        ),
        _one_of("connection_moves", "needs", "'https', 'key'", nullable=True),
    )
    # The default fills only the workspaces that exist now, without rewriting the table.
    op.execute(
        "ALTER TABLE tenants ADD COLUMN servers_open_until timestamptz "
        "DEFAULT (now() + interval '7 days')"
    )
    op.execute("ALTER TABLE tenants ALTER COLUMN servers_open_until DROP DEFAULT")

    op.execute("ALTER TABLE credential_requests DROP CONSTRAINT ck_credential_requests_kind")
    op.execute(
        "ALTER TABLE credential_requests ADD CONSTRAINT ck_credential_requests_kind "
        f"CHECK (kind IN ({_KINDS}, 'connection_key', 'connection_sign_in'))"
    )
    op.add_column("credential_requests", sa.Column("connection_id", _UUID, nullable=True))


def downgrade() -> None:
    op.execute(
        "DELETE FROM credential_requests WHERE kind IN ('connection_key', 'connection_sign_in')"
    )
    op.drop_column("credential_requests", "connection_id")
    op.execute("ALTER TABLE credential_requests DROP CONSTRAINT ck_credential_requests_kind")
    op.execute(
        "ALTER TABLE credential_requests ADD CONSTRAINT ck_credential_requests_kind "
        f"CHECK (kind IN ({_KINDS}))"
    )
    op.drop_column("tenants", "servers_open_until")
    op.drop_table("connection_moves")
    op.drop_table("connection_consents")
    op.drop_table("connection_requests")
    op.drop_table("connection_agent_people")
    op.drop_table("connection_agents")
    op.drop_table("connection_skills")
    op.drop_table("connection_tools")
    op.drop_table("connection_shares")
    op.drop_table("connections")
