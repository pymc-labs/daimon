"""Spaces beside agents: the migration matches the models, puts a key-filling trigger on every
agent-keyed table that has a Space key, changes nothing while no workspace is prepared, and
keeps both keys in step for an older and a newer writer once one is, whatever the caller's
`search_path`. Its indexes are built concurrently, and a retry after a cut-short build ends
with all of them valid."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from types import ModuleType
from typing import Any

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import AgentToolRuleRecord, Base
from daimon.core.authz import Subject
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import agent_tool_rules, github_access
from daimon.core.stores.agent_rekey import rekey_agent
from daimon.core.stores.spaces import room_set_id, workspace_space_id
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import (
    Column,
    Connection,
    PrimaryKeyConstraint,
    Table,
    UniqueConstraint,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

pytestmark = pytest.mark.fresh_schema

NEW_TABLES = {
    "spaces",
    "space_rooms",
    "space_agents",
    "space_move_agents",
    "space_status",
    "space_switch_decisions",
    "space_release_seen",
    "space_schema_floor",
}
AGENT_KEYS = {"agent_id": "space_id", "scope_agent_id": "scope_space_id"}


def _space_keyed() -> dict[str, Table]:
    """Every modelled table with an agent key and its Space key beside it."""
    return {
        name: table
        for name, table in Base.metadata.tables.items()
        if any(agent in table.c and space in table.c for agent, space in AGENT_KEYS.items())
    }


# Tables whose rows record the Space they were asked or issued in: a helper's request is in
# the Space of the place it was asked, not the helper's own.
ASKED = {
    "credential_requests",
    "github_connect_invitations",
    "github_connect_click_intents",
    "github_connect_requests",
    "github_access_requests",
    "github_grant_proposals",
    "github_issued_tokens",
}
# A table no writer updates after the insert, by its reason; its trigger fills on INSERT only.
NEVER_UPDATED = {
    "agent_tool_rule_history": "history: only inserted, kept as written by a rekey"
    " (`agent_rekey.KEPT`), and given its Space only by the step that claims rows",
}


def _fill_function(table: Table) -> str:
    """The trigger function a table needs, from the type of its agent key."""
    if "scope_agent_id" in table.c:
        return "space_fill_repo"
    if table.c.agent_id.type.python_type is uuid.UUID:
        return "space_fill_asked" if table.name in ASKED else "space_fill_by_agent_uuid"
    return "space_fill_by_rule_agent" if "agent_name" in table.c else "space_fill_rule_history"


def _keys(table: Table) -> tuple[str, str]:
    return next((a, s) for a, s in AGENT_KEYS.items() if a in table.c)


MIGRATION = load_migration("spaces_stage_a")


def _run(step: Callable[[], None]) -> Callable[[Connection], None]:
    def inner(sync: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            step()

    return inner


def _upgrade_in_this_transaction() -> None:
    """The upgrade in the test's own transaction: its concurrent index step cannot run in
    one, so the same indexes are built plainly (`test_a_retry_...` runs the real step)."""
    MIGRATION.create()
    MIGRATION.build_indexes(concurrently=False)


# The later migration that replaces this one's room-pin function bodies. The pin tests run on
# both: with no named Space, a workspace behaves exactly as before it.
LATER = load_migration("named_space_pins_stay")
THEN = pytest.mark.parametrize(
    "then", [(), (LATER,)], ids=["spaces_stage_a", "named_space_pins_stay"]
)


async def _migrated(db_session: AsyncSession, *, then: tuple[ModuleType, ...] = ()) -> None:
    """The schema as the migration leaves it: the models' schema has its tables and
    columns but none of its triggers, so take them away and put them back. `then`: later
    migrations run after it, in order."""
    connection = await db_session.connection()
    await connection.run_sync(_run(MIGRATION.downgrade))
    await connection.run_sync(_run(_upgrade_in_this_transaction))
    for later in then:
        await connection.run_sync(_run(later.upgrade))


async def _with_triggers(db_session: AsyncSession) -> str:
    """Only the migration's functions and triggers on the models' schema, which has its
    tables, columns and indexes already: a case's own transaction, no per-case migration."""
    schema = await _one(db_session, "SELECT quote_ident(current_schema())")
    connection = await db_session.connection()
    await connection.run_sync(_run(lambda: MIGRATION.install_triggers(schema)))
    return schema


async def _all(db_session: AsyncSession, sql: str, **params: Any) -> list[tuple[Any, ...]]:
    return [tuple(r) for r in await db_session.execute(text(sql), params)]


async def _one(db_session: AsyncSession, sql: str, **params: Any) -> Any:
    return (await db_session.execute(text(sql), params)).scalar_one()


async def test_the_migration_matches_the_models_and_undoes_cleanly(
    db_session: AsyncSession,
) -> None:
    connection = await db_session.connection()
    await connection.run_sync(_run(MIGRATION.downgrade))
    present = await _all(
        db_session,
        "SELECT table_name FROM information_schema.tables"
        " WHERE table_schema = current_schema() AND table_name = ANY(:n)",
        n=sorted(NEW_TABLES),
    )
    assert present == []
    await connection.run_sync(_run(_upgrade_in_this_transaction))
    compared = (
        NEW_TABLES
        | set(_space_keyed())
        | {
            "user_skills",
            "thread_sessions",
            "github_app_session_vaults",
        }
    )

    def included(_obj: object, name: str | None, kind: str, _r: bool, _c: object) -> bool:
        return kind != "table" or name in compared

    def diff(sync: Connection) -> list[Any]:
        context = MigrationContext.configure(sync, opts={"include_object": included})
        return compare_metadata(context, Base.metadata)

    assert await connection.run_sync(diff) == []
    assert await _one(db_session, "SELECT min_level FROM space_schema_floor") == 1


async def test_every_agent_keyed_table_with_a_space_key_has_its_fill_trigger(
    db_session: AsyncSession,
) -> None:
    tables = _space_keyed()
    assert len(tables) == 17, sorted(tables)
    await _migrated(db_session)
    rows = await _all(
        db_session,
        "SELECT c.relname, p.proname, t.tgtype FROM pg_trigger t"
        " JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_proc p ON p.oid = t.tgfoid"
        " WHERE c.relnamespace = current_schema()::regnamespace AND t.tgname LIKE 'trg_fill_space_%'",
    )
    found = {table: (function, bool(tgtype & 16)) for table, function, tgtype in rows}
    assert found == {
        name: (_fill_function(table), name not in NEVER_UPDATED) for name, table in tables.items()
    }, "each fills on UPDATE too, but a table no writer updates"
    # tgtype bits: 1 row, 2 before, 4 insert, 16 update.
    assert all(tgtype & 7 == 7 for _, _, tgtype in rows), "BEFORE INSERT, for each row"


@THEN
async def test_with_no_workspace_prepared_writes_keep_today_s_shape(
    db_session: AsyncSession, then: tuple[ModuleType, ...]
) -> None:
    before = await make_tenant(db_session, workspace_id="g-1")
    await _migrated(db_session, then=then)
    after = await make_tenant(db_session, workspace_id="g-2")
    spaces = await _all(db_session, "SELECT id, tenant_id, kind FROM spaces ORDER BY label, id")
    assert sorted(spaces) == sorted(
        (workspace_space_id(t.id), t.id, "workspace") for t in (before, after)
    ), "a workspace Space for the workspaces there were and for a new one"
    agent = uuid.uuid4()
    await db_session.execute(
        text(
            "INSERT INTO agent_mcp_credentials (id, tenant_id, agent_id, mcp_server_url,"
            " encrypted_token) VALUES (gen_random_uuid(), :t, :a, 'https://x', 'k')"
        ),
        {"t": after.id, "a": agent},
    )
    await db_session.execute(
        text("UPDATE agent_mcp_credentials SET agent_id = :b WHERE tenant_id = :t"),
        {"t": after.id, "b": uuid.uuid4()},
    )
    await db_session.execute(
        text(
            "INSERT INTO channel_config (tenant_id, channel_id, agent_name) VALUES (:t, '1', 'x')"
        ),
        {"t": after.id},
    )
    assert await _all(db_session, "SELECT space_id FROM agent_mcp_credentials") == [(None,)]
    assert await _all(db_session, "SELECT * FROM space_rooms") == []


async def _prepared(
    db_session: AsyncSession, *, then: tuple[ModuleType, ...] = ()
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    """A prepared workspace whose `helper` agent was given a room set: (tenant, agent, set)."""
    tenant = await make_tenant(db_session)
    await _migrated(db_session, then=then)
    agent, room_set = uuid.uuid4(), room_set_id(tenant.id, "helper")
    for sql in (
        "INSERT INTO spaces (id, tenant_id, kind, label, pinned_agent_name)"
        " VALUES (:s, :t, 'room_set', 'rooms of helper', 'helper')",
        "INSERT INTO space_agents (tenant_id, agent_uuid, ma_agent_id, agent_name, space_id)"
        " VALUES (:t, :a, 'agent_helper', 'helper', :s)",
        "INSERT INTO space_status (tenant_id, default_agent_name, prepared_at)"
        " VALUES (:t, 'main', now())",
    ):
        await db_session.execute(text(sql), {"t": tenant.id, "a": agent, "s": room_set})
    return tenant.id, agent, room_set


async def test_a_grant_written_by_space_records_no_app_mode_for_its_stand_in(
    db_session: AsyncSession,
) -> None:
    tenant, agent, room_set = await _prepared(db_session)
    # Main's App-mode table, the grants' unmapped `staged` column and the trigger come from
    # its own migrations, not from the models.
    await db_session.execute(
        text(
            "CREATE TABLE agent_github_mode (tenant_id uuid, agent_id uuid, mode text,"
            " PRIMARY KEY (tenant_id, agent_id))"
        )
    )
    await db_session.execute(
        text("ALTER TABLE agent_github_grants ADD COLUMN staged boolean NOT NULL DEFAULT false")
    )
    await db_session.execute(
        text(
            "CREATE TRIGGER trg_github_grant_visibility"
            " BEFORE INSERT OR UPDATE OF staged, app_visible ON agent_github_grants"
            " FOR EACH ROW EXECUTE FUNCTION sync_github_grant_visibility()"
        )
    )
    grant = (
        "INSERT INTO agent_github_grants (tenant_id, agent_id, space_id, repo_id,"
        " baseline_access, ceiling_access) VALUES (:t, :a, :s, :r, 'read', 'read')"
    )
    workspace = workspace_space_id(tenant)
    await db_session.execute(text(grant), {"t": tenant, "a": None, "s": workspace, "r": 1})
    await db_session.execute(text(grant), {"t": tenant, "a": agent, "s": None, "r": 2})
    assert await _all(
        db_session,
        "SELECT repo_id, agent_id, space_id, app_visible FROM agent_github_grants ORDER BY 1",
    ) == [
        (1, workspace, workspace, True),
        (2, agent, room_set, True),
    ]
    assert await _all(db_session, "SELECT agent_id, mode FROM agent_github_mode") == [
        (agent, "app")
    ], "the agent is filled before the visibility trigger reads it, and a stand-in is no agent"


@THEN
async def test_pins_made_by_any_release_keep_a_prepared_workspace_s_rooms(
    db_session: AsyncSession, then: tuple[ModuleType, ...]
) -> None:
    tenant, _, _ = await _prepared(db_session, then=then)
    late, late_set = uuid.uuid4(), room_set_id(tenant, "late")
    for sql in (
        "INSERT INTO space_move_agents (tenant_id, agent_uuid, agent_name, ma_agent_id)"
        " VALUES (:t, :a, 'late', 'agent_late')",
        "INSERT INTO agent_files (tenant_id, agent_id, key, content, encoding)"
        " VALUES (:t, :a, 'API_KEY', 'sealed', 'fernet_v1')",
        "INSERT INTO github_issued_tokens (tenant_id, agent_id, session_id, installation_id,"
        " repo_ids, permissions, grant_versions, expires_at, status)"
        " VALUES (:t, :a, 'open', 1, '{}', '{}', '{}', now(), 'delivered'),"
        " (:t, :a, 'closed', 1, '{}', '{}', '{}', now(), 'revoked')",
    ):
        await db_session.execute(text(sql), {"t": tenant, "a": late})
    # Main's `.env` guard (from its own migration): a write that does not say v1 is plain.
    await db_session.execute(
        text(
            "CREATE TRIGGER daimon_agent_env_encoding_guard BEFORE INSERT OR UPDATE ON agent_files"
            " FOR EACH ROW EXECUTE FUNCTION daimon_agent_env_encoding_guard()"
        )
    )
    pin = "INSERT INTO channel_config (tenant_id, channel_id, agent_name) VALUES (:t, :c, :n)"
    await db_session.execute(text(pin), {"t": tenant, "c": "10", "n": "late"})
    await db_session.execute(text(pin), {"t": tenant, "c": "11", "n": "main"})
    assert await _all(db_session, "SELECT channel_id, space_id FROM space_rooms") == [
        ("10", late_set)
    ], "a pin to the default agent is an ordinary room"
    assert await _all(db_session, "SELECT space_id, encoding FROM agent_files") == [
        (late_set, "fernet_v1")
    ], "the claimed .env value keeps its encoding"
    assert await _all(
        db_session, "SELECT session_id, space_id FROM github_issued_tokens ORDER BY 1"
    ) == [("closed", None), ("open", late_set)]
    await db_session.execute(text(pin), {"t": tenant, "c": "12", "n": "ghost"})
    assert "unlisted agent ghost" in await _one(db_session, "SELECT stale_reason FROM space_status")
    await db_session.execute(
        text("DELETE FROM channel_config WHERE tenant_id = :t AND channel_id = '10'"),
        {"t": tenant},
    )
    assert ("10",) not in await _all(db_session, "SELECT channel_id FROM space_rooms")
    await db_session.execute(
        text("UPDATE space_status SET stale_reason = NULL WHERE tenant_id = :t"), {"t": tenant}
    )
    await db_session.execute(
        text("INSERT INTO tenant_config (tenant_id, agent_name) VALUES (:t, 'other')"),
        {"t": tenant},
    )
    assert await _one(db_session, "SELECT stale_reason FROM space_status") == (
        "default agent changed to other"
    )


async def test_an_agent_moved_to_another_provider_keeps_its_rows_space(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    await _migrated(db_session)
    old = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_old")
    room_set = room_set_id(tenant.id, "helper")
    for sql in (
        "INSERT INTO spaces (id, tenant_id, kind, label, pinned_agent_name)"
        " VALUES (:s, :t, 'room_set', 'rooms of helper', 'helper')",
        "INSERT INTO space_agents (tenant_id, agent_uuid, ma_agent_id, agent_name, space_id)"
        " VALUES (:t, :a, 'agent_old', 'helper', :s)",
        "INSERT INTO agent_mcp_credentials (id, tenant_id, agent_id, mcp_server_url,"
        " encrypted_token) VALUES (gen_random_uuid(), :t, :a, 'https://x', 'k')",
        "INSERT INTO agent_tool_rules (tenant_id, agent_id, agent_name, tool_key, server_url,"
        " rule, scope, revision, set_by, set_at)"
        " VALUES (:t, 'agent_old', 'helper', 'a/x', '', 'deny', 'chat', 1, 'admin', now())",
    ):
        await db_session.execute(text(sql), {"t": tenant.id, "a": old, "s": room_set})
    await rekey_agent(db_session, tenant_id=tenant.id, old_id="agent_old", new_id="agent_new")
    new = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_new")
    assert await _all(db_session, "SELECT agent_id, space_id FROM agent_mcp_credentials") == [
        (new, room_set)
    ]
    assert await _all(db_session, "SELECT agent_id, space_id FROM agent_tool_rules") == [
        ("agent_new", room_set)
    ]


# Values the tables' checks accept, by column name.
_CHECKED: dict[str, Any] = {
    "operation": "upsert",
    "baseline_access": "read",
    "ceiling_access": "read",
    "scope": "chat",
    "refresh_owner": "ma",
    "kind": "env",
    "max_access": "read",
}


class _Writer:
    """Writes rows of one agent-keyed table the way any release would: every column it
    must name, a fresh value in each, and the keys the caller gives."""

    def __init__(self, session: AsyncSession, table: Table, tenant: uuid.UUID) -> None:
        self.session, self.table, self.tenant, self.n = session, table, tenant, 0
        self.agent_key, self.space_key = _keys(table)
        self.request_token: str | None = None

    async def _value(self, column: Column[Any]) -> Any:
        self.n += 1
        if column.name == "tenant_id":
            return self.tenant
        if column.name in _CHECKED:
            return _CHECKED[column.name]
        if column.name == "tool_key":
            return f"a/{self.n}"
        if column.name == "request_token":
            assert self.request_token is not None
            return self.request_token
        if any(fk.target_fullname == "accounts.id" for fk in column.foreign_keys):
            tenant = type("T", (), {"id": self.tenant})()
            return (await make_account(self.session, tenant=tenant)).id  # pyright: ignore[reportArgumentType]
        kind = column.type.python_type
        values: dict[type, Any] = {
            uuid.UUID: uuid.uuid4(),
            str: f"v{self.n}",
            bytes: b"k",
            int: self.n,
            datetime: datetime.now(UTC),
            dict: {},
            list: [],
            bool: False,
        }
        return values[kind]

    async def row(self, agent: Any, space: Any) -> dict[str, Any]:
        values = {
            c.name: await self._value(c)
            for c in self.table.c
            if not c.nullable
            and c.server_default is None
            and c.default is None
            and c.identity is None
            and c.name not in (self.agent_key, self.space_key)
        }
        return values | {self.agent_key: agent, self.space_key: space}

    async def insert(self, *rows: dict[str, Any], upsert: str | None = None) -> list[Any]:
        statement = insert(self.table).values(list(rows))
        if upsert is not None:
            target = self.conflict_target()
            statement = statement.on_conflict_do_update(
                index_elements=target, set_={upsert: statement.excluded[upsert]}
            )
        result = await self.session.execute(statement.returning(*self.table.c))
        return [r._mapping for r in result]  # pyright: ignore[reportPrivateUsage]

    def conflict_target(self) -> list[str]:
        """A unique key without the agent where there is one: an upsert there can name
        another agent, as `github_grant_proposals.upsert` does."""
        keys = [
            [c.name for c in constraint.columns]
            for constraint in self.table.constraints
            if isinstance(constraint, PrimaryKeyConstraint | UniqueConstraint)
        ]
        return next((k for k in keys if self.agent_key not in k), keys[0])

    async def change(self, row: Any, *, agent: Any = None, space: Any = None) -> Any:
        """An UPDATE of one row's agent key (an older writer) or Space key (a newer one)."""
        key = self.conflict_target()
        values = {self.agent_key: agent} if space is None else {self.space_key: space}
        result = await self.session.execute(
            self.table.update()
            .where(*(self.table.c[c] == row[c] for c in key))
            .values(values)
            .returning(*self.table.c)
        )
        return result.one()._mapping  # pyright: ignore[reportPrivateUsage]

    def pair(self, row: Any) -> tuple[Any, Any]:
        return row[self.agent_key], row[self.space_key]


@pytest.mark.parametrize("name", sorted(_space_keyed()))
async def test_both_keys_stay_in_step_for_older_and_newer_writers(
    db_session: AsyncSession, name: str
) -> None:
    table = Base.metadata.tables[name]
    tenant = (await make_tenant(db_session)).id
    write = _Writer(db_session, table, tenant)
    if "request_token" in table.c:
        requests = _Writer(db_session, Base.metadata.tables["credential_requests"], tenant)
        made = await requests.insert(await requests.row(uuid.uuid4(), None))
        write.request_token = made[0]["token"]
    text_agent = table.c[write.agent_key].type.python_type is str
    a, b = ("agent_a", "agent_b") if text_agent else (uuid.uuid4(), uuid.uuid4())
    set_a, set_b, workspace = (
        room_set_id(tenant, "a"),
        room_set_id(tenant, "b"),
        workspace_space_id(tenant),
    )
    stand_in = f"space:{workspace}" if text_agent else workspace
    columns = [c.name for c in table.c if c.identity is None and c.name not in ("id", "token_id")]

    # No workspace prepared: an older writer's row is exactly what main writes.
    older = await write.row(a, None)
    savepoint = await db_session.begin_nested()
    (as_main,) = await write.insert(older)
    await savepoint.rollback()
    await _with_triggers(db_session)
    (written,) = await write.insert(older)
    assert {c: written[c] for c in columns} == {c: as_main[c] for c in columns}
    assert write.pair(written) == (a, None)

    for sql in (
        "INSERT INTO spaces (id, tenant_id, kind, label) VALUES (:w, :t, 'workspace', 'workspace')",
        "INSERT INTO spaces (id, tenant_id, kind, label, pinned_agent_name)"
        " VALUES (:sa, :t, 'room_set', 'rooms of a', 'a'), (:sb, :t, 'room_set', 'rooms of b', 'b')",
        "INSERT INTO space_agents (tenant_id, agent_uuid, ma_agent_id, agent_name, space_id)"
        " VALUES (:t, :ua, 'agent_a', 'a', :sa), (:t, :ub, 'agent_b', 'b', :sb)",
        "INSERT INTO space_status (tenant_id, default_agent_name, prepared_at)"
        " VALUES (:t, 'main', now())",
    ):
        await db_session.execute(
            text(sql),
            {
                "t": tenant,
                "w": workspace,
                "sa": set_a,
                "sb": set_b,
                "ua": uuid.uuid4() if text_agent else a,
                "ub": uuid.uuid4() if text_agent else b,
            },
        )

    (old,) = await write.insert(await write.row(a, None))
    assert write.pair(old) == (a, set_a), "an older writer's agent gets its Space"
    (new,) = await write.insert(await write.row(None, set_b))
    assert write.pair(new) == (b, set_b), "a newer writer's Space gets its agent"
    (agentless,) = await write.insert(await write.row(None, workspace))
    assert write.pair(agentless) == (stand_in, workspace), "a Space with no agent stands in"
    if name == "agent_tool_rules":
        assert (new["agent_name"], agentless["agent_name"]) == ("b", "space")

    many = await write.insert(await write.row(b, None), await write.row(None, set_a))
    assert [write.pair(r) for r in many] == [(b, set_b), (a, set_a)], "a multi-row insert"

    if table.c[write.agent_key].nullable:
        (unscoped,) = await write.insert(await write.row(None, None))
        assert write.pair(unscoped) == (None, None), "no agent and no Space stays so"

    target = write.conflict_target()
    again = await write.row(b, None) | {c: old[c] for c in target}
    moves = write.agent_key not in target and name not in NEVER_UPDATED
    (upserted,) = await write.insert(again, upsert=write.agent_key if moves else "tenant_id")
    assert write.pair(upserted) == ((b, set_b) if moves else (a, set_a)), "an upsert"

    if name in NEVER_UPDATED:
        return
    moved = await write.change(new, agent=a)
    assert write.pair(moved) == (a, set_a), "an agent changed by an older writer takes its Space"

    # A newer writer changes only the Space: an agent's own row takes the Space's agent (or
    # its stand-in); a request or token keeps the agent that asked.
    to_b = await write.change(moved, space=set_b)
    to_workspace = await write.change(to_b, space=workspace)
    if name in ASKED:
        assert write.pair(to_b) == (a, set_b), "a request keeps its asker in another Space"
        assert write.pair(to_workspace) == (a, workspace)
    else:
        assert write.pair(to_b) == (b, set_b), "an agent's row takes the new Space's agent"
        assert write.pair(to_workspace) == (stand_in, workspace)
    if name == "agent_tool_rules":
        assert (to_b["agent_name"], to_workspace["agent_name"]) == ("b", "space"), (
            "the name follows the agent, as on insert"
        )

    if name in ASKED:
        (helper,) = await write.insert(await write.row(a, set_b))
        other = "agent_c" if text_agent else uuid.uuid4()
        kept = await write.change(helper, agent=other)
        assert write.pair(kept) == (other, set_b), "a Space named for the place stays"


@THEN
async def test_the_triggers_read_and_write_the_migrated_schema_whatever_the_search_path(
    db_session: AsyncSession, then: tuple[ModuleType, ...]
) -> None:
    tenant, agent, room_set = await _prepared(db_session, then=then)
    schema = await _one(db_session, "SELECT quote_ident(current_schema())")
    path = await _one(db_session, "SHOW search_path")
    # `public` holds the same tables and functions, migrated to head, without these rows.
    await db_session.execute(text("SET LOCAL search_path = public"))
    await db_session.execute(
        text(
            f"INSERT INTO {schema}.agent_mcp_credentials (id, tenant_id, agent_id, mcp_server_url,"
            " encrypted_token) VALUES (gen_random_uuid(), :t, :a, 'https://x', 'k')"
        ),
        {"t": tenant, "a": agent},
    )
    await db_session.execute(
        text(
            f"INSERT INTO {schema}.space_move_agents (tenant_id, agent_uuid, agent_name,"
            " ma_agent_id) VALUES (:t, :a, 'late', 'agent_late')"
        ),
        {"t": tenant, "a": uuid.uuid4()},
    )
    await db_session.execute(
        text(
            f"INSERT INTO {schema}.channel_config (tenant_id, channel_id, agent_name)"
            " VALUES (:t, '10', 'late')"
        ),
        {"t": tenant},
    )
    await db_session.execute(text(f"SET LOCAL search_path = {path}"))
    assert await _one(db_session, "SELECT space_id FROM agent_mcp_credentials") == room_set
    assert await _all(db_session, "SELECT channel_id, space_id FROM space_rooms") == [
        ("10", room_set_id(tenant, "late"))
    ]


async def test_a_repository_confirmation_is_never_wider_for_either_release_s_reader(
    db_session: AsyncSession,
) -> None:
    tenant, agent, room_set = await _prepared(db_session)
    workspace, other = workspace_space_id(tenant), uuid.uuid4()
    repo = (
        "INSERT INTO tenant_github_repos (tenant_id, repo_id, owner_id, installation_id,"
        " repo_full_name, max_access, authorized_by_github_user_id, scope_agent_id,"
        " scope_space_id) VALUES (:t, :r, 1, 1, :n, 'read', 1, :a, :s)"
    )
    for repo_id, scope_agent, scope_space in (
        (1, agent, None),  # an older writer, for one agent
        (2, None, room_set),  # a newer writer, for that agent's room set
        (3, None, workspace),  # a newer writer, for the workspace Space
        (4, None, None),  # either, for everyone
    ):
        await db_session.execute(
            text(repo),
            {"t": tenant, "r": repo_id, "n": f"o/r{repo_id}", "a": scope_agent, "s": scope_space},
        )
    assert await _all(
        db_session,
        "SELECT repo_id, scope_agent_id, scope_space_id FROM tenant_github_repos ORDER BY 1",
    ) == [
        (1, agent, room_set),
        (2, agent, room_set),
        (3, workspace, workspace),
        (4, None, None),
    ]

    async def seen(by: uuid.UUID | None) -> list[int]:
        rows = await github_access.list_authorized_repos(db_session, tenant_id=tenant, agent_id=by)
        return sorted(r.repo_id for r in rows)

    assert await seen(agent) == [1, 2, 4]
    assert await seen(other) == [4], "the workspace Space's stand-in names no agent"
    assert await seen(None) == [4]
    assert (
        await github_access.repo_for_agent(db_session, tenant_id=tenant, repo_id=2, agent_id=other)
        is None
    )

    change = "UPDATE tenant_github_repos SET {set} WHERE tenant_id = :t AND repo_id = :r"
    await db_session.execute(
        text(change.format(set="scope_agent_id = :a")), {"t": tenant, "r": 1, "a": other}
    )
    await db_session.execute(
        text(change.format(set="scope_agent_id = NULL")), {"t": tenant, "r": 2}
    )
    await db_session.execute(
        text(change.format(set="scope_space_id = NULL")), {"t": tenant, "r": 3}
    )
    await db_session.execute(
        text(change.format(set="scope_space_id = :s")), {"t": tenant, "r": 4, "s": room_set}
    )
    assert await _all(
        db_session,
        "SELECT repo_id, scope_agent_id, scope_space_id FROM tenant_github_repos ORDER BY 1",
    ) == [
        (1, other, None),
        (2, None, None),
        (3, None, None),
        (4, agent, room_set),
    ], "a changed or cleared key changes or clears the other"


async def test_a_retry_after_a_cut_short_index_build_ends_with_every_index_valid(
    db_session: AsyncSession,
) -> None:
    """The transactional part commits before the concurrent build, so a retry finds it and
    builds only the indexes: one missing, one left invalid by a failed build. It commits
    DDL, so the worker's schema is rebuilt once after it."""
    connection = await db_session.connection()
    valid = (
        "SELECT c.relname, i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid"
        " WHERE c.relnamespace = current_schema()::regnamespace AND c.relname = ANY(:n)"
    )
    names = [name for name, _, _, _ in MIGRATION._INDEXES]  # pyright: ignore[reportPrivateUsage]

    def cut_short_then_retried(sync: Connection) -> None:
        sync.commit()
        context = MigrationContext.configure(sync)
        with context.begin_transaction(), Operations.context(context):
            MIGRATION.downgrade()
            MIGRATION.create()
            tenant = uuid.uuid4()
            with context.autocommit_block():
                sync.execute(
                    text(
                        "INSERT INTO tenants (id, platform, external_id) VALUES (:t, 'discord', 'g')"
                    ),
                    {"t": tenant},
                )
                sync.execute(
                    text(
                        "INSERT INTO agent_files (tenant_id, agent_id, space_id, key, content)"
                        " VALUES (:t, :a, :s, 'K', 'v'), (:t, :b, :s, 'K', 'v')"
                    ),
                    {"t": tenant, "a": uuid.uuid4(), "b": uuid.uuid4(), "s": uuid.uuid4()},
                )
                with pytest.raises(IntegrityError):
                    sync.execute(
                        text(
                            "CREATE UNIQUE INDEX CONCURRENTLY uq_agent_files_space_key"
                            " ON agent_files (tenant_id, space_id, key) WHERE space_id IS NOT NULL"
                        )
                    )
                sync.execute(text("DELETE FROM agent_files WHERE tenant_id = :t"), {"t": tenant})
                assert dict(sync.execute(text(valid), {"n": names}).tuples().all()) == {
                    "uq_agent_files_space_key": False
                }
            assert MIGRATION.created()
            MIGRATION.upgrade()
            assert dict(sync.execute(text(valid), {"n": names}).tuples().all()) == dict.fromkeys(
                names, True
            )

    await connection.run_sync(cut_short_then_retried)


async def test_rule_insert_preflight_reads_the_same_space_key_as_the_trigger(
    db_session: AsyncSession,
) -> None:
    await _with_triggers(db_session)
    tenant = (await make_tenant(db_session)).id
    space = workspace_space_id(tenant)
    agent = f"space:{space}"
    key = "source/write"
    assert (
        await agent_tool_rules.rule_writer_space(db_session, tenant_id=tenant, agent_id=agent)
        == space
    )
    await agent_tool_rules.set_rule(
        db_session,
        tenant_id=tenant,
        agent_id=agent,
        agent_name="Space",
        tool_key=key,
        server_url="https://source.example/mcp",
        rule=None,
        actor=Subject(is_admin=True),
        set_by="admin",
        expected_revision=0,
    )
    saved = await agent_tool_rules.get_space_rule(
        db_session,
        tenant_id=tenant,
        space_id=space,
        tool_key=key,
    )
    assert saved is not None
    assert (saved.agent_id, saved.space_id, saved.rule, saved.revision) == (agent, space, None, 1)

    await db_session.execute(
        text(
            "INSERT INTO space_agents (tenant_id, agent_uuid, ma_agent_id, agent_name, space_id)"
            " VALUES (:tenant, :agent, 'agent-mapped', 'example', :space)"
        ),
        {"tenant": tenant, "agent": uuid.uuid4(), "space": space},
    )
    assert (
        await agent_tool_rules.rule_writer_space(
            db_session, tenant_id=tenant, agent_id="agent-mapped"
        )
        == space
    )
    assert (
        await agent_tool_rules.rule_writer_space(
            db_session, tenant_id=tenant, agent_id="agent-unmapped"
        )
        is None
    )
    await agent_tool_rules.set_rule(
        db_session,
        tenant_id=tenant,
        agent_id="agent-unmapped",
        agent_name="example",
        tool_key=key,
        channel_id="room-one",
        server_url="https://source.example/mcp",
        rule="deny",
        actor=Subject(is_admin=True),
        set_by="admin",
        expected_revision=0,
    )
    room_key = dict(tenant_id=tenant, space_id=space, tool_key=key, channel_id="room-one")
    assert await agent_tool_rules.get_space_rule(db_session, **room_key) is None
    cached = await db_session.scalar(
        select(AgentToolRuleRecord).where(AgentToolRuleRecord.channel_id == "room-one")
    )
    assert cached is not None and cached.space_id is None
    await db_session.execute(
        text("UPDATE agent_tool_rules SET space_id = :space WHERE id = :id"),
        {"space": space, "id": cached.id},
    )
    occupied = await agent_tool_rules.get_space_rule(db_session, **room_key)
    assert occupied is not None
    assert (
        occupied.agent_id,
        occupied.space_id,
        occupied.channel_id,
        occupied.rule,
        occupied.revision,
    ) == ("agent-mapped", space, "room-one", "deny", 1)
