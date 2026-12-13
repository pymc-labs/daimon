"""Spaces beside agents: the tables, the new key and the triggers that keep both in step.

A workspace's keys, sign-ins, tool rules, GitHub grants, `.env` values, and the requests and
tokens that lead to them, are keyed by agent today. This adds their Space key next to the
agent key and moves no row: every new column stays NULL until a workspace is prepared, so
every read is today's and the `spaces` switch stays Off.

- `spaces` (one `workspace` Space per workspace, made here for those that exist and by a
  trigger for new ones), `space_rooms`, `space_status`, `space_switch_decisions`, and, while
  both keys live, `space_agents` and `space_move_agents`.
- `space_release_seen` and `space_schema_floor`: which release each running process is, so
  the later change that drops the agent key waits for the last process that reads it.
- `space_id` (`scope_space_id` on `tenant_github_repos`) on the 17 agent-keyed tables, with
  a BEFORE trigger on each that fills whichever key a writer left out: an older release
  writes only the agent, a newer one may write only the Space. `shared_across_spaces` on
  keys, grants and `.env` values; `space_id` on imported skills; where a live session runs
  on `thread_sessions` and `github_app_session_vaults`.
- `sync_github_grant_visibility()` records no "App mode" for a grant written by Space, whose
  agent id is a stand-in (the Space's own id) that names no agent.
- A room an older release pins to an agent, and a new default agent, keep a prepared
  workspace's Spaces right, or mark it as needing preparing again.

Contract by the repository's rule (triggers on existing tables, rows written); it removes or
changes nothing the release still running reads or writes.

Revision ID: 0258_spaces_stage_a
Revises: 0257_copy_github_links

downgrade: safe
schema: contract
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision: str = "0258_spaces_stage_a"
down_revision: str | None = "0257_copy_github_links"
branch_labels: str | None = None
depends_on: str | None = None

# Tables keyed by an agent's uuid, rewritten in place (INSERT OR UPDATE).
_KEPT = (
    "agent_mcp_credentials",
    "connector_tokens",
    "agent_github_grants",
    "agent_files",
    "mcp_oauth_flows",
    "agent_github_grant_removals",
    "agent_github_grant_drafts",
)
# Requests and tokens: each records the Space it was asked or issued in, on INSERT only (an
# older release fills the agent; newer code names the Space of the place it was asked in,
# which for a helper is not the helper's own).
_ASKED = (
    "credential_requests",
    "github_connect_invitations",
    "github_connect_click_intents",
    "github_connect_requests",
    "github_access_requests",
    "github_grant_proposals",
    "github_issued_tokens",
)
_SHARED = ("agent_mcp_credentials", "agent_github_grants", "agent_files")
_SESSIONS = ("thread_sessions", "github_app_session_vaults")

# (table, columns, WHERE for a partial unique index or None for a plain one)
_INDEXES = (
    ("ix_agent_mcp_credentials_space", "agent_mcp_credentials", "tenant_id, space_id", None),
    (
        "uq_agent_mcp_credentials_space_url",
        "agent_mcp_credentials",
        "tenant_id, space_id, mcp_server_url",
        "space_id IS NOT NULL",
    ),
    ("ix_connector_tokens_space", "connector_tokens", "tenant_id, space_id, account_id", None),
    (
        "uq_connector_tokens_space_person",
        "connector_tokens",
        "tenant_id, space_id, account_id, server_url",
        "account_id IS NOT NULL AND space_id IS NOT NULL",
    ),
    (
        "uq_connector_tokens_space_shared",
        "connector_tokens",
        "tenant_id, space_id, server_url",
        "account_id IS NULL AND space_id IS NOT NULL",
    ),
    ("ix_agent_tool_rules_space", "agent_tool_rules", "tenant_id, space_id", None),
    (
        "uq_agent_tool_rules_space",
        "agent_tool_rules",
        "tenant_id, space_id, tool_key",
        "channel_id IS NULL AND space_id IS NOT NULL",
    ),
    (
        "uq_agent_tool_rules_space_room",
        "agent_tool_rules",
        "tenant_id, space_id, tool_key, channel_id",
        "channel_id IS NOT NULL AND space_id IS NOT NULL",
    ),
    ("ix_agent_github_grants_space", "agent_github_grants", "tenant_id, space_id", None),
    (
        "uq_agent_github_grants_space_repo",
        "agent_github_grants",
        "tenant_id, space_id, repo_id",
        "space_id IS NOT NULL",
    ),
    ("ix_agent_files_space", "agent_files", "tenant_id, space_id", None),
    (
        "uq_agent_files_space_key",
        "agent_files",
        "tenant_id, space_id, key",
        "space_id IS NOT NULL",
    ),
)

# The trigger functions. On UPDATE, a writer that changed one key and not the other gets the
# other filled again from it; a writer that names neither changes neither.
_FILL_BY_AGENT_UUID = """
CREATE FUNCTION space_fill_by_agent_uuid() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF NEW.agent_id IS DISTINCT FROM OLD.agent_id
           AND NEW.space_id IS NOT DISTINCT FROM OLD.space_id THEN
            NEW.space_id := NULL;
        ELSIF NEW.space_id IS DISTINCT FROM OLD.space_id
              AND NEW.agent_id IS NOT DISTINCT FROM OLD.agent_id THEN
            NEW.agent_id := NULL;
        END IF;
    END IF;
    IF NEW.space_id IS NULL AND NEW.agent_id IS NOT NULL THEN
        SELECT m.space_id INTO NEW.space_id FROM space_agents m
         WHERE m.tenant_id = NEW.tenant_id AND m.agent_uuid = NEW.agent_id;
        IF NEW.space_id IS NULL THEN
            SELECT s.id INTO NEW.space_id FROM spaces s
             WHERE s.id = NEW.agent_id AND s.tenant_id = NEW.tenant_id;
        END IF;
    ELSIF NEW.agent_id IS NULL AND NEW.space_id IS NOT NULL THEN
        SELECT m.agent_uuid INTO NEW.agent_id FROM space_agents m
         WHERE m.space_id = NEW.space_id;
        IF NEW.agent_id IS NULL THEN
            NEW.agent_id := NEW.space_id;
        END IF;
    END IF;
    RETURN NEW;
END $$
"""

# Tool rules name the provider's agent id and its name; a Space with no agent stands in as
# `space:<id>`.
_FILL_BY_RULE_AGENT = """
CREATE FUNCTION space_fill_by_rule_agent() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF NEW.agent_id IS DISTINCT FROM OLD.agent_id
           AND NEW.space_id IS NOT DISTINCT FROM OLD.space_id THEN
            NEW.space_id := NULL;
        ELSIF NEW.space_id IS DISTINCT FROM OLD.space_id
              AND NEW.agent_id IS NOT DISTINCT FROM OLD.agent_id THEN
            NEW.agent_id := NULL;
        END IF;
    END IF;
    IF NEW.space_id IS NULL AND NEW.agent_id IS NOT NULL THEN
        SELECT m.space_id INTO NEW.space_id FROM space_agents m
         WHERE m.tenant_id = NEW.tenant_id AND m.ma_agent_id = NEW.agent_id;
        IF NEW.space_id IS NULL AND NEW.agent_id LIKE 'space:%' THEN
            NEW.space_id := substr(NEW.agent_id, 7)::uuid;
        END IF;
    ELSIF NEW.agent_id IS NULL AND NEW.space_id IS NOT NULL THEN
        SELECT m.ma_agent_id, m.agent_name INTO NEW.agent_id, NEW.agent_name
          FROM space_agents m WHERE m.space_id = NEW.space_id;
        IF NEW.agent_id IS NULL THEN
            NEW.agent_id := 'space:' || NEW.space_id;
            NEW.agent_name := coalesce(NEW.agent_name, 'space');
        END IF;
    END IF;
    RETURN NEW;
END $$
"""

# The rules' history has no agent name and is only inserted: fill the Space, nothing else.
_FILL_HISTORY = """
CREATE FUNCTION space_fill_rule_history() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.space_id IS NULL THEN
        SELECT m.space_id INTO NEW.space_id FROM space_agents m
         WHERE m.tenant_id = NEW.tenant_id AND m.ma_agent_id = NEW.agent_id;
    END IF;
    RETURN NEW;
END $$
"""

# A repository connected "for one agent only" is for that agent's Space; NULL (any agent)
# stays NULL.
_FILL_REPO = """
CREATE FUNCTION space_fill_repo() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.scope_agent_id IS NOT NULL AND NEW.scope_space_id IS NULL THEN
        SELECT m.space_id INTO NEW.scope_space_id FROM space_agents m
         WHERE m.tenant_id = NEW.tenant_id AND m.agent_uuid = NEW.scope_agent_id;
    END IF;
    RETURN NEW;
END $$
"""

# Main's trigger keeps `staged` and `app_visible` in step for older workers and records "App
# mode" per agent. A grant written by Space carries the Space's own id as a stand-in agent id
# that names no agent, so it records no mode; a real agent's grant records it as before.
_VISIBILITY = """
CREATE OR REPLACE FUNCTION sync_github_grant_visibility() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' OR NEW.staged IS DISTINCT FROM OLD.staged THEN
        NEW.app_visible := NOT NEW.staged;
    ELSE
        NEW.staged := NOT NEW.app_visible;
    END IF;
    IF NEW.app_visible AND NOT EXISTS (SELECT 1 FROM spaces s WHERE s.id = NEW.agent_id) THEN
        INSERT INTO agent_github_mode (tenant_id, agent_id, mode)
        VALUES (NEW.tenant_id, NEW.agent_id, 'app')
        ON CONFLICT (tenant_id, agent_id) DO UPDATE SET mode = 'app';
    END IF;
    RETURN NEW;
END $$
"""

# `0105_github_app_only`'s body, put back by the downgrade.
_VISIBILITY_BEFORE = """
CREATE OR REPLACE FUNCTION sync_github_grant_visibility() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' OR NEW.staged IS DISTINCT FROM OLD.staged THEN
        NEW.app_visible := NOT NEW.staged;
    ELSE
        NEW.staged := NOT NEW.app_visible;
    END IF;
    IF NEW.app_visible THEN
        INSERT INTO agent_github_mode (tenant_id, agent_id, mode)
        VALUES (NEW.tenant_id, NEW.agent_id, 'app')
        ON CONFLICT (tenant_id, agent_id) DO UPDATE SET mode = 'app';
    END IF;
    RETURN NEW;
END $$
"""

# The one list of an agent's rows a Space takes over: used by a pin made after its workspace
# was prepared (a room given to an agent that had none), and by the step that prepares a
# workspace. Live GitHub tokens only: a closed one is never swept.
_CLAIM_ROWS = """
CREATE FUNCTION space_claim_rows(t uuid, set_id uuid, a_uuid uuid, a_ma text) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    writer text;
BEGIN
    UPDATE agent_mcp_credentials SET space_id = set_id
     WHERE tenant_id = t AND agent_id = a_uuid AND space_id IS NULL;
    UPDATE connector_tokens SET space_id = set_id
     WHERE tenant_id = t AND agent_id = a_uuid AND space_id IS NULL;
    -- The `.env` encoding guard relabels a write made without `daimon.agent_env_writer = v1`
    -- as plain, which would serve a sealed value as its ciphertext. This UPDATE never touches
    -- `encoding`: say v1 for it, then put the caller's setting back.
    writer := current_setting('daimon.agent_env_writer', true);
    PERFORM set_config('daimon.agent_env_writer', 'v1', true);
    UPDATE agent_files SET space_id = set_id
     WHERE tenant_id = t AND agent_id = a_uuid AND space_id IS NULL;
    PERFORM set_config('daimon.agent_env_writer', coalesce(writer, ''), true);
    UPDATE agent_github_grants SET space_id = set_id
     WHERE tenant_id = t AND agent_id = a_uuid AND space_id IS NULL;
    UPDATE agent_github_grant_removals SET space_id = set_id
     WHERE tenant_id = t AND agent_id = a_uuid AND space_id IS NULL;
    UPDATE agent_github_grant_drafts SET space_id = set_id
     WHERE tenant_id = t AND agent_id = a_uuid AND space_id IS NULL;
    UPDATE mcp_oauth_flows SET space_id = set_id
     WHERE tenant_id = t AND agent_id = a_uuid AND space_id IS NULL;
    UPDATE agent_tool_rules SET space_id = set_id
     WHERE tenant_id = t AND agent_id = a_ma AND space_id IS NULL;
    UPDATE agent_tool_rule_history SET space_id = set_id
     WHERE tenant_id = t AND agent_id = a_ma AND space_id IS NULL;
    UPDATE github_issued_tokens SET space_id = set_id
     WHERE tenant_id = t AND agent_id = a_uuid AND space_id IS NULL
       AND status IN ('pending', 'stored', 'delivered');
    UPDATE tenant_github_repos SET scope_space_id = set_id
     WHERE tenant_id = t AND scope_agent_id = a_uuid AND scope_space_id IS NULL;
    UPDATE credential_requests SET space_id = set_id
     WHERE tenant_id = t AND agent_id = a_uuid AND space_id IS NULL;
    UPDATE github_connect_invitations SET space_id = set_id
     WHERE tenant_id = t AND agent_id = a_uuid AND space_id IS NULL;
    UPDATE github_connect_click_intents SET space_id = set_id
     WHERE tenant_id = t AND agent_id = a_uuid AND space_id IS NULL;
    UPDATE github_connect_requests SET space_id = set_id
     WHERE tenant_id = t AND agent_id = a_uuid AND space_id IS NULL;
    UPDATE github_access_requests SET space_id = set_id
     WHERE tenant_id = t AND agent_id = a_uuid AND space_id IS NULL;
    UPDATE github_grant_proposals SET space_id = set_id
     WHERE tenant_id = t AND agent_id = a_uuid AND space_id IS NULL;
END $$
"""

# Put one room where its pin says, in a prepared workspace. A pin to a name the preparing
# step never listed gets a room set of its own with nothing in it, so the room sees no
# workspace key, and marks the workspace as needing preparing again.
_PLACE_ROOM = """
CREATE FUNCTION space_place_room(t uuid, room text, name text) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    st space_status;
    agent space_move_agents;
    set_id uuid;
BEGIN
    SELECT * INTO st FROM space_status WHERE tenant_id = t;
    IF st.prepared_at IS NULL THEN
        RETURN;
    END IF;
    DELETE FROM space_rooms WHERE tenant_id = t AND channel_id = room;
    IF name IS NULL OR name = st.default_agent_name THEN
        RETURN;
    END IF;
    set_id := md5('set:' || t || ':name:' || name)::uuid;
    INSERT INTO spaces (id, tenant_id, kind, label, pinned_agent_name)
    VALUES (set_id, t, 'room_set', 'rooms of ' || name, name)
    ON CONFLICT DO NOTHING;
    INSERT INTO space_rooms (tenant_id, channel_id, space_id) VALUES (t, room, set_id);
    SELECT * INTO agent FROM space_move_agents a WHERE a.tenant_id = t AND a.agent_name = name;
    IF agent.agent_uuid IS NULL THEN
        UPDATE space_status
           SET stale_reason = 'room ' || room || ' pinned to unlisted agent ' || name
         WHERE tenant_id = t;
        RETURN;
    END IF;
    INSERT INTO space_agents (tenant_id, agent_uuid, ma_agent_id, agent_name, space_id)
    VALUES (t, agent.agent_uuid, agent.ma_agent_id, agent.agent_name, set_id)
    ON CONFLICT DO NOTHING;
    PERFORM space_claim_rows(t, set_id, agent.agent_uuid, agent.ma_agent_id);
END $$
"""

# A room's pin, made or changed by any release. Deleting an agent in a workspace with Spaces
# on clears its rooms' pins while the rooms keep their room set (`daimon.space_agent_deleted`).
_PIN_CHANGED = """
CREATE FUNCTION space_pin_changed() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF current_setting('daimon.space_agent_deleted', true) = 'on' THEN
        RETURN NULL;
    END IF;
    IF TG_OP = 'DELETE' THEN
        DELETE FROM space_rooms WHERE tenant_id = OLD.tenant_id AND channel_id = OLD.channel_id;
        RETURN NULL;
    END IF;
    PERFORM space_place_room(NEW.tenant_id, NEW.channel_id, NEW.agent_name);
    RETURN NULL;
END $$
"""

# Every DM and ordinary room follows a new default agent; the workspace Space does not.
_DEFAULT_CHANGED = """
CREATE FUNCTION space_default_changed() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    UPDATE space_status
       SET stale_reason = 'default agent changed to ' || NEW.agent_name
     WHERE tenant_id = NEW.tenant_id AND prepared_at IS NOT NULL
       AND default_agent_name IS DISTINCT FROM NEW.agent_name AND NEW.agent_name IS NOT NULL;
    RETURN NULL;
END $$
"""

_NEW_TENANT = """
CREATE FUNCTION space_new_tenant() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO spaces (id, tenant_id, kind, label)
    VALUES (md5('ws:' || NEW.id)::uuid, NEW.id, 'workspace', 'workspace')
    ON CONFLICT DO NOTHING;
    RETURN NULL;
END $$
"""

_FUNCTIONS = (
    ("space_fill_by_agent_uuid()", _FILL_BY_AGENT_UUID),
    ("space_fill_by_rule_agent()", _FILL_BY_RULE_AGENT),
    ("space_fill_rule_history()", _FILL_HISTORY),
    ("space_fill_repo()", _FILL_REPO),
    ("space_claim_rows(uuid, uuid, uuid, text)", _CLAIM_ROWS),
    ("space_place_room(uuid, text, text)", _PLACE_ROOM),
    ("space_pin_changed()", _PIN_CHANGED),
    ("space_default_changed()", _DEFAULT_CHANGED),
    ("space_new_tenant()", _NEW_TENANT),
)


def fill_trigger(table: str) -> str:
    """The name of a table's key-filling trigger. `trg_fill_` sorts before
    `trg_github_grant_visibility`, so on grants the agent is filled before that trigger
    reads it (Postgres fires a table's BEFORE triggers in name order)."""
    return f"trg_fill_space_{table}"


# (table, events, function)
_TRIGGERS = (
    *((t, "INSERT OR UPDATE", "space_fill_by_agent_uuid") for t in _KEPT),
    ("agent_tool_rules", "INSERT OR UPDATE", "space_fill_by_rule_agent"),
    ("tenant_github_repos", "INSERT OR UPDATE", "space_fill_repo"),
    ("agent_tool_rule_history", "INSERT", "space_fill_rule_history"),
    *((t, "INSERT", "space_fill_by_agent_uuid") for t in _ASKED),
)
_ROW_TRIGGERS = (
    ("trg_space_new_tenant", "tenants", "AFTER INSERT", "space_new_tenant"),
    (
        "trg_space_pins",
        "channel_config",
        "AFTER INSERT OR UPDATE OF agent_name OR DELETE",
        "space_pin_changed",
    ),
    (
        "trg_space_default",
        "tenant_config",
        "AFTER INSERT OR UPDATE OF agent_name",
        "space_default_changed",
    ),
)


def _tenant(table: str) -> sa.ForeignKeyConstraint:
    return sa.ForeignKeyConstraint(
        ["tenant_id"], ["tenants.id"], ondelete="CASCADE", name=f"fk_{table}_tenants"
    )


def _space(table: str, column: str = "space_id") -> sa.ForeignKeyConstraint:
    return sa.ForeignKeyConstraint(
        [column], ["spaces.id"], ondelete="CASCADE", name=f"fk_{table}_{column}"
    )


def _schema() -> str:
    """The schema migrated, named on each function so a test's own schema never reaches
    another's."""
    bind = op.get_bind()
    return bind.dialect.identifier_preparer.quote_schema(
        bind.scalar(sa.text("SELECT current_schema()"))
    )


def _in(schema: str, body: str) -> str:
    return body.replace("CREATE FUNCTION ", f"CREATE FUNCTION {schema}.").replace(
        "CREATE OR REPLACE FUNCTION ", f"CREATE OR REPLACE FUNCTION {schema}."
    )


def upgrade() -> None:
    # Columns, foreign keys and triggers lock existing tables: wait at most 5 s for each.
    op.execute("SET LOCAL lock_timeout = '5s'")
    schema = _schema()
    op.create_table(
        "spaces",
        sa.Column("id", UUID(as_uuid=True), nullable=False),
        sa.Column("tenant_id", UUID(as_uuid=True), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("label", sa.Text(), nullable=False),
        sa.Column("pinned_agent_name", sa.Text(), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.PrimaryKeyConstraint("id", name="pk_spaces"),
        _tenant("spaces"),
        sa.CheckConstraint("kind IN ('workspace', 'space', 'room_set')", name="ck_spaces_kind"),
    )
    op.create_index("ix_spaces_tenant_id", "spaces", ["tenant_id"])
    op.create_index(
        "uq_spaces_one_workspace",
        "spaces",
        ["tenant_id"],
        unique=True,
        postgresql_where=sa.text("kind = 'workspace'"),
    )
    op.create_index(
        "uq_spaces_label",
        "spaces",
        ["tenant_id", "label"],
        unique=True,
        postgresql_where=sa.text("kind = 'space'"),
    )
    op.create_index(
        "uq_spaces_pinned_agent",
        "spaces",
        ["tenant_id", "pinned_agent_name"],
        unique=True,
        postgresql_where=sa.text("pinned_agent_name IS NOT NULL"),
    )
    op.create_table(
        "space_rooms",
        sa.Column("tenant_id", UUID(as_uuid=True), nullable=False),
        sa.Column("channel_id", sa.Text(), nullable=False),
        sa.Column("space_id", UUID(as_uuid=True), nullable=False),
        sa.PrimaryKeyConstraint("tenant_id", "channel_id", name="pk_space_rooms"),
        _tenant("space_rooms"),
        _space("space_rooms"),
    )
    op.create_index("ix_space_rooms_space_id", "space_rooms", ["space_id"])
    op.create_table(
        "space_agents",
        sa.Column("tenant_id", UUID(as_uuid=True), nullable=False),
        sa.Column("agent_uuid", UUID(as_uuid=True), nullable=False),
        sa.Column("ma_agent_id", sa.Text(), nullable=False),
        sa.Column("agent_name", sa.Text(), nullable=False),
        sa.Column("space_id", UUID(as_uuid=True), nullable=False),
        sa.PrimaryKeyConstraint("tenant_id", "agent_uuid", name="pk_space_agents"),
        sa.UniqueConstraint("tenant_id", "ma_agent_id", name="uq_space_agents_ma_agent"),
        sa.UniqueConstraint("space_id", name="uq_space_agents_space"),
        _tenant("space_agents"),
        _space("space_agents"),
    )
    op.create_table(
        "space_move_agents",
        sa.Column("tenant_id", UUID(as_uuid=True), nullable=False),
        sa.Column("agent_uuid", UUID(as_uuid=True), nullable=False),
        sa.Column("agent_name", sa.Text(), nullable=False),
        sa.Column("ma_agent_id", sa.Text(), nullable=False),
        sa.Column("is_default", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.PrimaryKeyConstraint("tenant_id", "agent_uuid", name="pk_space_move_agents"),
        _tenant("space_move_agents"),
    )
    op.create_table(
        "space_status",
        sa.Column("tenant_id", UUID(as_uuid=True), nullable=False),
        sa.Column("default_agent_name", sa.Text(), nullable=True),
        sa.Column("prepared_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("verified_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("stale_reason", sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint("tenant_id", name="pk_space_status"),
        _tenant("space_status"),
    )
    op.create_table(
        "space_switch_decisions",
        sa.Column("tenant_id", UUID(as_uuid=True), nullable=False),
        sa.Column("difference_key", sa.Text(), nullable=False),
        sa.Column("decision", sa.Text(), nullable=False),
        sa.Column("target_space_id", UUID(as_uuid=True), nullable=True),
        sa.Column("decided_by", sa.Text(), nullable=False),
        sa.Column(
            "decided_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.PrimaryKeyConstraint("tenant_id", "difference_key", name="pk_space_switch_decisions"),
        _tenant("space_switch_decisions"),
        _space("space_switch_decisions", "target_space_id"),
        sa.CheckConstraint(
            "decision IN ('keep', 'move', 'copy', 'share_across_spaces', 'drop')",
            name="ck_space_switch_decisions_decision",
        ),
    )
    op.create_table(
        "space_release_seen",
        sa.Column("process", sa.Text(), nullable=False),
        sa.Column("release", sa.Text(), nullable=False),
        sa.Column("level", sa.Integer(), nullable=False),
        sa.Column(
            "booted_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column(
            "seen_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.PrimaryKeyConstraint("process", name="pk_space_release_seen"),
    )
    op.create_table(
        "space_schema_floor",
        sa.Column("one", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column("min_level", sa.Integer(), nullable=False),
        sa.PrimaryKeyConstraint("one", name="pk_space_schema_floor"),
        sa.CheckConstraint("one", name="ck_space_schema_floor_one"),
    )
    op.execute("INSERT INTO space_schema_floor (one, min_level) VALUES (true, 1)")

    for table in (*_KEPT, "agent_tool_rules", "agent_tool_rule_history", *_ASKED, "user_skills"):
        op.add_column(table, sa.Column("space_id", UUID(as_uuid=True), nullable=True))
    op.add_column("tenant_github_repos", sa.Column("scope_space_id", UUID(as_uuid=True)))
    for table in _SHARED:
        op.add_column(
            table,
            sa.Column(
                "shared_across_spaces",
                sa.Boolean(),
                server_default=sa.text("false"),
                nullable=False,
            ),
        )
    for table in _SESSIONS:
        op.add_column(table, sa.Column("origin_platform", sa.Text(), nullable=True))
        op.add_column(table, sa.Column("origin_channel_id", sa.Text(), nullable=True))
        op.add_column(table, sa.Column("origin_thread_id", sa.Text(), nullable=True))
        op.add_column(
            table,
            sa.Column(
                "public_thread", sa.Boolean(), server_default=sa.text("false"), nullable=False
            ),
        )
    # Every row is NULL on the new key, so these hold now and after each workspace is
    # prepared: one agent per Space keeps the new key as unique as the old.
    for name, table, columns, where in _INDEXES:
        unique = "UNIQUE " if where else ""
        partial = f" WHERE {where}" if where else ""
        op.execute(f"CREATE {unique}INDEX {name} ON {table} ({columns}){partial}")

    for _, body in _FUNCTIONS:
        op.execute(_in(schema, body))
    op.execute(_in(schema, _VISIBILITY))
    for table, events, function in _TRIGGERS:
        op.execute(
            f"CREATE TRIGGER {fill_trigger(table)} BEFORE {events} ON {table}"
            f" FOR EACH ROW EXECUTE FUNCTION {schema}.{function}()"
        )
    for name, table, events, function in _ROW_TRIGGERS:
        op.execute(
            f"CREATE TRIGGER {name} {events} ON {table}"
            f" FOR EACH ROW EXECUTE FUNCTION {schema}.{function}()"
        )
    # The workspaces that exist get their workspace Space; new ones get it from the trigger.
    op.execute(
        "INSERT INTO spaces (id, tenant_id, kind, label)"
        " SELECT md5('ws:' || t.id)::uuid, t.id, 'workspace', 'workspace' FROM tenants t"
        " ON CONFLICT DO NOTHING"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    schema = _schema()
    for name, table, _, _ in _ROW_TRIGGERS:
        op.execute(f"DROP TRIGGER IF EXISTS {name} ON {table}")
    for table, _, _ in _TRIGGERS:
        op.execute(f"DROP TRIGGER IF EXISTS {fill_trigger(table)} ON {table}")
    op.execute(_in(schema, _VISIBILITY_BEFORE))
    for signature, _ in reversed(_FUNCTIONS):
        op.execute(f"DROP FUNCTION IF EXISTS {schema}.{signature}")
    for name, _, _, _ in _INDEXES:
        op.execute(f"DROP INDEX IF EXISTS {name}")
    for table in _SESSIONS:
        for column in ("public_thread", "origin_thread_id", "origin_channel_id", "origin_platform"):
            op.drop_column(table, column)
    for table in _SHARED:
        op.drop_column(table, "shared_across_spaces")
    op.drop_column("tenant_github_repos", "scope_space_id")
    for table in (*_KEPT, "agent_tool_rules", "agent_tool_rule_history", *_ASKED, "user_skills"):
        op.drop_column(table, "space_id")
    for table in (
        "space_schema_floor",
        "space_release_seen",
        "space_switch_decisions",
        "space_status",
        "space_move_agents",
        "space_agents",
        "space_rooms",
        "spaces",
    ):
        op.drop_table(table)
