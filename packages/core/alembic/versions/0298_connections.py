"""Connections: outside servers of tools, skills and knowledge, reached through Daimon.

`connections` is one server (its sign-in kind, its stored key); `connection_shares` says who
reaches a connection or an agent, and waits for an admin's approval; `connection_tools` (one row
per wording of a tool) and `connection_skills` hold what a server lists, each with a digest so a
changed one goes back to waiting, a tool with what it may do (`level`, empty while an admin has not
said); `connection_requests` holds the decisions admins are asked for; `connection_run_asks`
records that a routine, watch or workflow was refused a connection for want of its owner's yes, so
the owner is asked once and told if they cannot use it any more; `connection_consents` records that
a person let an agent use one of their connections in one place: a conversation, a routine, a
watch, a workflow, a channel or all their private chats with it. `connections.outside` lets one be
used where people from outside read; a signed connection copies what the operator's settings say of
its server (`answers_per_person`, `kept_to_spaces`, `withdrawn`). `workspace_members.is_guest`
records whether Slack or Teams lists a member as a guest (empty: not recorded), so "everyone here"
can leave out a guest of the same workspace. `connection_moves` keeps each server an agent had that
became a connection, exact enough to put back, and `connections.approve_until` lets the first
listing of one in. `tenants.servers_held` keeps the servers of the workspaces that exist now where
they are until an operator starts the move, and `tenants.servers_open_until` is until when, from
then on, one is moved with its tools approved as they are. `agent_owner.owner_account_id` may be
empty, so a deleted owner leaves a member's agent without an owner instead of an admin-only one.
The credential form gains the `connect` and `connection_sign_in` kinds, the `connection_id` they
are for and what a `connect` card showed. It and `task_continuations` record whether the person's
own turn began them (`own_turn`). `write_proofs.allowed_by` marks a write an admin's full access
allowed, with no card; `company_data_changes` and `file_grants` leave out the agent and
conversation of what a person's own app does itself. Contract only for the replaced checks on
`credential_requests.kind` and `write_proofs`, which accept everything the release still running
writes, and the columns that may now be empty, which that release reads as no owner or never looks
for. The downgrade refuses while a moved server is not back on its agent.

downgrade: destructive
schema: contract
"""

import uuid
from datetime import datetime

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0298_connections"
down_revision: str | None = "0297_handoff_source_space"
branch_labels: str | None = None
depends_on: str | None = None

_UUID = postgresql.UUID(as_uuid=True)
_KINDS = "'env', 'env_file', 'mcp', 'mcp_oauth', 'repo', 'skill_repo', 'watch_credential'"
_OWN_TURN = ("credential_requests", "task_continuations")
_PROOF_STATES = """
status IN ('pending','approved','denied','expired','retired',
           'claimed','done','failed','unconfirmed')
AND ((claimed_at IS NOT NULL) = (status IN ('claimed','done','failed','unconfirmed')))
AND ((finished_at IS NOT NULL)
     = (status IN ('denied','expired','retired','done','failed','unconfirmed')))
AND (status != 'pending' OR answered_at IS NULL)
AND (status NOT IN ('approved','denied','claimed','done','failed','unconfirmed')
     OR (answered_at IS NOT NULL AND {posted}))
"""
_POSTED = "card->'posted' = 'true'::jsonb"
_BY_AGENT = [
    (table, column)
    for table in ("company_data_changes", "file_grants")
    for column in ("agent_id", "conversation")
]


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


def _flag(name: str) -> sa.Column[bool]:
    return sa.Column(name, sa.Boolean(), server_default=sa.text("false"), nullable=False)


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


def _proof_states(posted: str) -> None:
    op.drop_constraint("ck_write_proofs_states", "write_proofs", type_="check")
    op.create_check_constraint(
        "ck_write_proofs_states", "write_proofs", _PROOF_STATES.format(posted=posted)
    )


def allow_by_rule() -> None:
    op.add_column("write_proofs", sa.Column("allowed_by", sa.Text(), nullable=True))
    op.create_check_constraint(
        "ck_write_proofs_allowed_by", "write_proofs", "allowed_by IS NULL OR allowed_by IN ('rule')"
    )
    _proof_states(f"({_POSTED} OR allowed_by IS NOT NULL)")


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
        sa.Column("skills", sa.Text(), server_default="review", nullable=False),
        sa.Column("paused", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("reviewed", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("outside", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        _flag("answers_per_person"),
        _flag("kept_to_spaces"),
        _flag("withdrawn"),
        sa.Column("approve_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("added_by", _UUID, nullable=True),
        _now("created_at"),
        sa.PrimaryKeyConstraint("id", name="pk_connections"),
        tenant_key,
        _account("connections", "added_by"),
        sa.UniqueConstraint("tenant_id", "key", name="uq_connections_key"),
        sa.UniqueConstraint("tenant_id", "signed_server", name="uq_connections_signed_server"),
        sa.CheckConstraint("key ~ '^[a-z0-9][a-z0-9-]{0,62}$'", name="ck_connections_key"),
        _one_of("connections", "sign_in", "'none', 'key', 'person', 'signed'"),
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
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("level", sa.Text(), nullable=True),
        sa.Column("snapshot", postgresql.JSONB(), nullable=False),
        sa.Column("reviewed_by", _UUID, nullable=True),
        sa.Column("reviewed_at", sa.DateTime(timezone=True), nullable=True),
        _now("noted_at"),
        sa.PrimaryKeyConstraint("connection_id", "name", "digest", name="pk_connection_tools"),
        tenant_key,
        _connection("connection_tools"),
        _account("connection_tools", "reviewed_by"),
        _one_of("connection_tools", "kind", "'read', 'change'"),
        _one_of("connection_tools", "level", "'none', 'ask', 'full'", nullable=True),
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

    tenant_column, tenant_key = _tenant("connection_requests")
    op.create_table(
        "connection_requests",
        _id(),
        tenant_column,
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("connection_id", _UUID, nullable=True),
        sa.Column("share_id", _UUID, nullable=True),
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
        _account("connection_requests", "requested_by"),
        _account("connection_requests", "decided_by"),
        _one_of("connection_requests", "kind", "'share', 'tools', 'skills'"),
        _one_of("connection_requests", "state", "'open', 'approved', 'declined'"),
        sa.CheckConstraint(
            "(kind = 'share' OR share_id IS NULL)"
            " AND (kind <> 'share' OR share_id IS NOT NULL OR state = 'declined')"
            " AND (kind = 'share' OR connection_id IS NOT NULL)",
            name="ck_connection_requests_subject",
        ),
    )
    op.create_index(
        "uq_connection_requests_open",
        "connection_requests",
        ["connection_id", "kind", "share_id"],
        unique=True,
        postgresql_where=sa.text("state = 'open'"),
        postgresql_nulls_not_distinct=True,
    )
    op.create_index("ix_connection_requests_state", "connection_requests", ["tenant_id", "state"])

    tenant_column, tenant_key = _tenant("connection_run_asks")
    op.create_table(
        "connection_run_asks",
        _id(),
        tenant_column,
        sa.Column("account_id", _UUID, nullable=True),
        sa.Column("agent_id", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("place_id", sa.Text(), nullable=False),
        sa.Column("connection_id", _UUID, nullable=False),
        sa.Column("state", sa.Text(), server_default="pending", nullable=False),
        _now("created_at"),
        sa.Column("carded_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("retry_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id", name="pk_connection_run_asks"),
        tenant_key,
        _account("connection_run_asks", "account_id"),
        _connection("connection_run_asks"),
        sa.UniqueConstraint(
            "tenant_id", "agent_id", "kind", "place_id", "connection_id",
            name="uq_connection_run_asks_task",
        ),
        _one_of("connection_run_asks", "kind", "'routine', 'watch', 'workflow'"),
        _one_of("connection_run_asks", "state", "'pending', 'allowed', 'declined', 'failed'"),
    )  # fmt: skip
    op.create_index("ix_connection_run_asks_place", "connection_run_asks", ["kind", "place_id"])

    tenant_column, tenant_key = _tenant("connection_consents")
    op.create_table(
        "connection_consents",
        _id(),
        tenant_column,
        sa.Column("account_id", _UUID, nullable=True),
        sa.Column("agent_id", sa.Text(), nullable=False),
        sa.Column("connection_id", _UUID, nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("platform", sa.Text(), server_default="", nullable=False),
        sa.Column("place_id", sa.Text(), nullable=False),
        _now("allowed_at"),
        sa.PrimaryKeyConstraint("id", name="pk_connection_consents"),
        tenant_key,
        _account("connection_consents", "account_id", "CASCADE"),
        _connection("connection_consents"),
        sa.UniqueConstraint(
            "tenant_id",
            "account_id",
            "agent_id",
            "connection_id",
            "kind",
            "platform",
            "place_id",
            name="uq_connection_consents_place",
            postgresql_nulls_not_distinct=True,
        ),
        _one_of(
            "connection_consents",
            "kind",
            "'conversation', 'routine', 'watch', 'workflow', 'channel', 'private'",
        ),
        sa.CheckConstraint(
            "account_id IS NOT NULL OR kind = 'channel'", name="ck_connection_consents_person"
        ),
        sa.CheckConstraint(
            "(kind IN ('conversation', 'channel')) = (platform <> '')",
            name="ck_connection_consents_platform",
        ),
        sa.CheckConstraint(
            "(kind = 'private') = (place_id = '')", name="ck_connection_consents_place"
        ),
    )

    tenant_column, tenant_key = _tenant("connection_moves")
    op.create_table(
        "connection_moves",
        tenant_column,
        sa.Column("agent_id", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("agent_name", sa.Text(), nullable=False),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column("entry", postgresql.JSONB(), nullable=True),
        sa.Column("safety", postgresql.JSONB(), nullable=False),
        sa.Column("connection_id", _UUID, nullable=True),
        sa.Column("own_connection_id", _UUID, nullable=True),
        sa.Column(
            "stopped", postgresql.JSONB(), server_default=sa.text("'[]'::jsonb"), nullable=False
        ),
        sa.Column("needs", sa.Text(), nullable=True),
        sa.Column("told_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("retry_at", sa.DateTime(timezone=True), nullable=True),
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
    # The first default fills only the workspaces that exist now, without rewriting the table.
    op.execute("ALTER TABLE tenants ADD COLUMN servers_held boolean NOT NULL DEFAULT true")
    op.execute("ALTER TABLE tenants ALTER COLUMN servers_held SET DEFAULT false")
    op.add_column("tenants", sa.Column("servers_open_until", sa.DateTime(timezone=True)))

    op.alter_column("agent_owner", "owner_account_id", nullable=True)
    op.drop_constraint("fk_agent_owner_accounts", "agent_owner", type_="foreignkey")
    op.create_foreign_key(
        "fk_agent_owner_accounts", "agent_owner", "accounts", ["owner_account_id"], ["id"],
        ondelete="SET NULL",
    )  # fmt: skip

    op.execute("ALTER TABLE credential_requests DROP CONSTRAINT ck_credential_requests_kind")
    op.execute(
        "ALTER TABLE credential_requests ADD CONSTRAINT ck_credential_requests_kind "
        f"CHECK (kind IN ({_KINDS}, 'connect', 'connection_sign_in'))"
    )
    op.add_column("credential_requests", sa.Column("connection_id", _UUID, nullable=True))
    op.add_column("credential_requests", sa.Column("shown", postgresql.JSONB(), nullable=True))
    for table in _OWN_TURN:
        op.add_column(
            table,
            sa.Column("own_turn", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        )
    op.add_column("workspace_members", sa.Column("is_guest", sa.Boolean(), nullable=True))

    allow_by_rule()
    for table, column in _BY_AGENT:
        op.alter_column(table, column, nullable=True)


def downgrade() -> None:
    # Those rows are all that says what to put back on the agents.
    if op.get_bind().scalar(
        sa.text(
            "SELECT count(*) FROM connection_moves WHERE entry IS NOT NULL AND undone_at IS NULL"
        )
    ):
        raise RuntimeError("Run `daimon connections move --undo` before this downgrade.")
    for table, column in _BY_AGENT:
        op.execute(f"DELETE FROM {table} WHERE {column} IS NULL")
        op.alter_column(table, column, nullable=False)
    op.execute("DELETE FROM write_proofs WHERE allowed_by IS NOT NULL")
    _proof_states(_POSTED)
    op.drop_column("write_proofs", "allowed_by")
    op.drop_column("workspace_members", "is_guest")
    op.execute("DELETE FROM agent_owner WHERE owner_account_id IS NULL")
    op.drop_constraint("fk_agent_owner_accounts", "agent_owner", type_="foreignkey")
    op.create_foreign_key(
        "fk_agent_owner_accounts", "agent_owner", "accounts", ["owner_account_id"], ["id"],
        ondelete="CASCADE",
    )  # fmt: skip
    op.alter_column("agent_owner", "owner_account_id", nullable=False)
    op.execute("DELETE FROM credential_requests WHERE kind IN ('connect', 'connection_sign_in')")
    for table in _OWN_TURN:
        op.drop_column(table, "own_turn")
    op.drop_column("credential_requests", "shown")
    op.drop_column("credential_requests", "connection_id")
    op.execute("ALTER TABLE credential_requests DROP CONSTRAINT ck_credential_requests_kind")
    op.execute(
        "ALTER TABLE credential_requests ADD CONSTRAINT ck_credential_requests_kind "
        f"CHECK (kind IN ({_KINDS}))"
    )
    op.drop_column("tenants", "servers_open_until")
    op.drop_column("tenants", "servers_held")
    op.drop_table("connection_moves")
    op.drop_table("connection_run_asks")
    op.drop_table("connection_consents")
    op.drop_table("connection_requests")
    op.drop_table("connection_skills")
    op.drop_table("connection_tools")
    op.drop_table("connection_shares")
    op.drop_table("connections")
