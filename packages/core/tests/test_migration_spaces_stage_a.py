"""Spaces beside agents: the migration matches the models, puts a key-filling trigger on every
agent-keyed table that has a Space key, changes nothing while no workspace is prepared, and
keeps both keys in step for an older and a newer writer once one is."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from typing import Any

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import Base
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.agent_rekey import rekey_agent
from daimon.core.stores.spaces import room_set_id, workspace_space_id
from daimon.testing.factories import make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, Table, text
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


def _fill_function(table: Table) -> str:
    """The trigger function a table needs, from the type of its agent key."""
    if "scope_agent_id" in table.c:
        return "space_fill_repo"
    if table.c.agent_id.type.python_type is uuid.UUID:
        return "space_fill_by_agent_uuid"
    return "space_fill_by_rule_agent" if "agent_name" in table.c else "space_fill_rule_history"


def _run(step: str) -> Callable[[Connection], None]:
    migration = load_migration("spaces_stage_a")

    def inner(sync: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            getattr(migration, step)()

    return inner


async def _migrated(db_session: AsyncSession) -> None:
    """The schema as the migration leaves it: the models' schema has its tables and
    columns but none of its triggers, so take them away and put them back."""
    connection = await db_session.connection()
    await connection.run_sync(_run("downgrade"))
    await connection.run_sync(_run("upgrade"))


async def _all(db_session: AsyncSession, sql: str, **params: Any) -> list[tuple[Any, ...]]:
    return [tuple(r) for r in await db_session.execute(text(sql), params)]


async def _one(db_session: AsyncSession, sql: str, **params: Any) -> Any:
    return (await db_session.execute(text(sql), params)).scalar_one()


async def test_the_migration_matches_the_models_and_undoes_cleanly(
    db_session: AsyncSession,
) -> None:
    connection = await db_session.connection()
    await connection.run_sync(_run("downgrade"))
    present = await _all(
        db_session,
        "SELECT table_name FROM information_schema.tables"
        " WHERE table_schema = current_schema() AND table_name = ANY(:n)",
        n=sorted(NEW_TABLES),
    )
    assert present == []
    await connection.run_sync(_run("upgrade"))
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
    found = {table: function for table, function, _ in rows}
    assert found == {name: _fill_function(table) for name, table in tables.items()}
    # tgtype bits: 1 row, 2 before, 4 insert.
    assert all(tgtype & 7 == 7 for _, _, tgtype in rows), "BEFORE INSERT, for each row"


async def test_with_no_workspace_prepared_writes_keep_today_s_shape(
    db_session: AsyncSession,
) -> None:
    before = await make_tenant(db_session, workspace_id="g-1")
    await _migrated(db_session)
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


async def _prepared(db_session: AsyncSession) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    """A prepared workspace whose `helper` agent was given a room set: (tenant, agent, set)."""
    tenant = await make_tenant(db_session)
    await _migrated(db_session)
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


async def test_an_older_writer_s_agent_and_a_newer_writer_s_space_each_fill_the_other(
    db_session: AsyncSession,
) -> None:
    tenant, agent, room_set = await _prepared(db_session)
    insert = (
        "INSERT INTO agent_mcp_credentials (id, tenant_id, agent_id, space_id, mcp_server_url,"
        " encrypted_token) VALUES (gen_random_uuid(), :t, :a, :s, :u, 'k')"
    )
    await db_session.execute(text(insert), {"t": tenant, "a": agent, "s": None, "u": "https://old"})
    await db_session.execute(
        text(insert), {"t": tenant, "a": None, "s": room_set, "u": "https://new"}
    )
    workspace = workspace_space_id(tenant)
    await db_session.execute(
        text(insert), {"t": tenant, "a": None, "s": workspace, "u": "https://ws"}
    )
    rows = await _all(
        db_session,
        "SELECT mcp_server_url, agent_id, space_id FROM agent_mcp_credentials ORDER BY 1",
    )
    assert rows == [
        ("https://new", agent, room_set),
        ("https://old", agent, room_set),
        ("https://ws", workspace, workspace),
    ], "a Space with no agent stands in as the agent id, which the older release never reads"
    other = uuid.uuid4()
    await db_session.execute(
        text("UPDATE agent_mcp_credentials SET agent_id = :o WHERE mcp_server_url = 'https://old'"),
        {"o": other},
    )
    assert (
        await _one(
            db_session,
            "SELECT space_id FROM agent_mcp_credentials WHERE mcp_server_url = 'https://old'",
        )
        is None
    ), "an agent moved by an older writer loses the Space it no longer has"

    rule = (
        "INSERT INTO agent_tool_rules (tenant_id, agent_id, agent_name, space_id, tool_key,"
        " server_url, rule, scope, revision, set_by, set_at)"
        " VALUES (:t, :a, :n, :s, :k, '', 'deny', 'chat', 1, 'admin', now())"
    )
    await db_session.execute(
        text(rule), {"t": tenant, "a": "agent_helper", "n": "helper", "s": None, "k": "a/x"}
    )
    await db_session.execute(
        text(rule), {"t": tenant, "a": None, "n": None, "s": workspace, "k": "a/y"}
    )
    assert await _all(
        db_session,
        "SELECT tool_key, agent_id, agent_name, space_id FROM agent_tool_rules ORDER BY 1",
    ) == [
        ("a/x", "agent_helper", "helper", room_set),
        ("a/y", f"space:{workspace}", "space", workspace),
    ]
    await db_session.execute(
        text(
            "INSERT INTO agent_tool_rule_history (tenant_id, agent_id, tool_key, after_server_url,"
            " after_agent_name, revision, set_by, set_at)"
            " VALUES (:t, 'agent_helper', 'a/x', '', 'helper', 1, 'admin', now())"
        ),
        {"t": tenant},
    )
    assert await _one(db_session, "SELECT space_id FROM agent_tool_rule_history") == room_set
    await db_session.execute(
        text(
            "INSERT INTO github_issued_tokens (tenant_id, agent_id, session_id, installation_id,"
            " repo_ids, permissions, grant_versions, expires_at)"
            " VALUES (:t, :a, 's-1', 1, '{}', '{}', '{}', now())"
        ),
        {"t": tenant, "a": agent},
    )
    await db_session.execute(text("UPDATE github_issued_tokens SET agent_id = :o"), {"o": other})
    assert await _one(db_session, "SELECT space_id FROM github_issued_tokens") == room_set, (
        "a token keeps the Space it was issued in"
    )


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


async def test_pins_made_by_any_release_keep_a_prepared_workspace_s_rooms(
    db_session: AsyncSession,
) -> None:
    tenant, _, _ = await _prepared(db_session)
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
