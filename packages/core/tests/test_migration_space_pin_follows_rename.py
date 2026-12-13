"""A renamed agent's rooms stay in its room set in a workspace prepared for Spaces.

A rename moves the workspace's listing to the new name (`stores.agent_rename`), then the room
pins, whose trigger (`space_place_room`) finds the agent there by name and its room set by
the agent's uuid. Its rooms, old and new, keep its room set, so its Space rules and keys still
reach them, and the workspace needs no preparing again. A workspace not prepared pays one
read and changes nothing. The downgrade puts back `0263_named_space_pins_stay`'s body and
marks a workspace with a renamed agent for preparing again.
"""

from __future__ import annotations

import uuid
from typing import Any, cast

import pytest
from daimon.core.stores import agent_rename
from daimon.core.stores.agent_rename import count_agent_references, rename_agent_references
from daimon.core.stores.spaces import room_set_id
from daimon.testing.factories import make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession

from .test_migration_spaces_stage_a import (
    LATER,
    _all,  # pyright: ignore[reportPrivateUsage]  # the 0258 harness
    _migrated,  # pyright: ignore[reportPrivateUsage]
    _one,  # pyright: ignore[reportPrivateUsage]
    _prepared,  # pyright: ignore[reportPrivateUsage]
    _run,  # pyright: ignore[reportPrivateUsage]
)

pytestmark = pytest.mark.fresh_schema

FOLLOWS = load_migration("space_pin_follows_rename")
ROOM, OTHER_ROOM, THIRD_ROOM = "600", "601", "602"
PIN = "INSERT INTO channel_config (tenant_id, channel_id, agent_name) VALUES (:t, :c, :n)"
REPIN = "UPDATE channel_config SET agent_name = :n WHERE tenant_id = :t AND channel_id = :c"


async def _listed(db_session: AsyncSession, tenant: uuid.UUID, name: str) -> uuid.UUID:
    """An agent in the workspace's listing, with no room yet; its uuid."""
    agent = uuid.uuid4()
    await db_session.execute(
        text("INSERT INTO space_move_agents (tenant_id, agent_uuid, agent_name, ma_agent_id)"
             " VALUES (:t, :a, :n, :m)"),
        {"t": tenant, "a": agent, "n": name, "m": f"agent_{name}"},
    )  # fmt: skip
    return agent


async def _workspace(db_session: AsyncSession) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    """A prepared workspace on this migration whose listed agent `helper` holds `ROOM` in
    its room set: (tenant, helper, its room set)."""
    tenant, helper, room_set = await _prepared(db_session, then=(LATER, FOLLOWS))
    await db_session.execute(
        text("INSERT INTO space_move_agents (tenant_id, agent_uuid, agent_name, ma_agent_id)"
             " VALUES (:t, :a, 'helper', 'agent_helper')"),
        {"t": tenant, "a": helper},
    )  # fmt: skip
    await db_session.execute(text(PIN), {"t": tenant, "c": ROOM, "n": "helper"})
    return tenant, helper, room_set


async def _rename(db_session: AsyncSession, tenant: uuid.UUID, old: str, new: str) -> None:
    await rename_agent_references(db_session, tenant_id=tenant, old=old, new=new)


async def _rooms(db_session: AsyncSession) -> dict[str, uuid.UUID]:
    return {r: s for r, s in await _all(db_session, "SELECT channel_id, space_id FROM space_rooms")}


async def _stale(db_session: AsyncSession) -> str | None:
    return await _one(db_session, "SELECT stale_reason FROM space_status")


async def test_a_renamed_agent_keeps_its_rooms_and_a_room_pinned_after_joins_them(
    db_session: AsyncSession,
) -> None:
    """Its room stays in its room set, a room pinned to the new name joins it, a row it writes
    unclaimed goes there, and the workspace is not marked for preparing again."""
    tenant, helper, room_set = await _workspace(db_session)

    await _rename(db_session, tenant, "helper", "aide")
    await db_session.execute(text(PIN), {"t": tenant, "c": OTHER_ROOM, "n": "aide"})
    await db_session.execute(
        text("INSERT INTO agent_mcp_credentials (id, tenant_id, agent_id, mcp_server_url,"
             " encrypted_token) VALUES (gen_random_uuid(), :t, :a, 'https://after', 'k')"),
        {"t": tenant, "a": helper},
    )  # fmt: skip

    assert await _rooms(db_session) == {ROOM: room_set, OTHER_ROOM: room_set}
    assert await _stale(db_session) is None
    assert await _all(db_session, "SELECT space_id FROM agent_mcp_credentials") == [(room_set,)]
    assert await _all(
        db_session, "SELECT agent_name FROM space_move_agents UNION ALL"
        " SELECT agent_name FROM space_agents"
    ) == [("aide",), ("aide",)]  # fmt: skip
    assert await _all(db_session, "SELECT pinned_agent_name, count(*) FROM spaces"
                      " WHERE kind = 'room_set' GROUP BY 1") == [("helper", 1)], (
        "no new room set; the set keeps the name it was made from"
    )  # fmt: skip


async def test_a_pin_changed_after_a_rename_follows_the_agent(db_session: AsyncSession) -> None:
    """A room moved from the default agent to the renamed one joins its set; moved on to
    another listed agent, it leaves for that agent's own set. A renamed default agent stays
    the default, so the workspace is not marked for preparing again."""
    tenant, _, room_set = await _workspace(db_session)
    await _listed(db_session, tenant, "late")
    await db_session.execute(text(PIN), {"t": tenant, "c": OTHER_ROOM, "n": "main"})
    await db_session.execute(
        text("INSERT INTO tenant_config (tenant_id, agent_name) VALUES (:t, 'main')"),
        {"t": tenant},
    )

    await _rename(db_session, tenant, "helper", "aide")
    await _rename(db_session, tenant, "main", "chief")
    assert await _rooms(db_session) == {ROOM: room_set}, "the default's room has no set"
    await db_session.execute(text(REPIN), {"t": tenant, "c": OTHER_ROOM, "n": "aide"})
    assert await _rooms(db_session) == {ROOM: room_set, OTHER_ROOM: room_set}
    await db_session.execute(text(REPIN), {"t": tenant, "c": ROOM, "n": "late"})
    assert await _rooms(db_session) == {ROOM: room_set_id(tenant, "late"), OTHER_ROOM: room_set}
    assert await _one(db_session, "SELECT default_agent_name FROM space_status") == "chief"
    assert await _stale(db_session) is None


async def test_an_agent_renamed_twice_keeps_its_room_set(db_session: AsyncSession) -> None:
    tenant, _, room_set = await _workspace(db_session)

    await _rename(db_session, tenant, "helper", "aide")
    await _rename(db_session, tenant, "aide", "assistant")
    await db_session.execute(text(PIN), {"t": tenant, "c": OTHER_ROOM, "n": "assistant"})

    assert await _rooms(db_session) == {ROOM: room_set, OTHER_ROOM: room_set}
    assert await _one(db_session, "SELECT agent_name FROM space_move_agents") == "assistant"
    assert await _stale(db_session) is None


async def test_a_name_another_agent_had_never_reaches_that_agent_s_rooms(
    db_session: AsyncSession,
) -> None:
    """`late` is renamed `gone`; `helper` then takes `late`, and `fresh`, listed with no
    room yet, takes `helper`. Each keeps its own rooms; a room pinned to a name later gets
    the agent that holds the name now, never the set made from it. A new set whose name-made
    id another agent holds gets one made from the agent's uuid, with no name of its own."""
    tenant, helper, helper_set = await _workspace(db_session)
    late = await _listed(db_session, tenant, "late")
    fresh = await _listed(db_session, tenant, "fresh")
    await db_session.execute(text(PIN), {"t": tenant, "c": OTHER_ROOM, "n": "late"})
    late_set = room_set_id(tenant, "late")

    await _rename(db_session, tenant, "late", "gone")
    await _rename(db_session, tenant, "helper", "late")
    await _rename(db_session, tenant, "fresh", "helper")
    await db_session.execute(text(PIN), {"t": tenant, "c": THIRD_ROOM, "n": "late"})
    await db_session.execute(text(PIN), {"t": tenant, "c": "603", "n": "helper"})
    await db_session.execute(text(PIN), {"t": tenant, "c": "604", "n": "gone"})

    fresh_set = uuid.UUID(await _one(db_session, "SELECT md5(:k)", k=f"set:{tenant}:agent:{fresh}"))
    assert await _rooms(db_session) == {
        ROOM: helper_set,
        THIRD_ROOM: helper_set,
        OTHER_ROOM: late_set,
        "604": late_set,
        "603": fresh_set,
    }
    assert await _one(
        db_session, "SELECT pinned_agent_name FROM spaces WHERE id = :s", s=fresh_set
    ) is None  # fmt: skip
    agents = await _all(db_session, "SELECT agent_uuid, space_id FROM space_agents")
    assert {a: s for a, s in agents} == {helper: helper_set, late: late_set, fresh: fresh_set}
    assert await _stale(db_session) is None


async def test_a_name_no_listed_agent_or_two_hold_is_kept_out_of_every_agent_s_set(
    db_session: AsyncSession,
) -> None:
    """A pin to a name the listing lacks, or one two listed agents hold, never joins a set
    another agent holds, and records why the workspace must be prepared again."""
    tenant, _, helper_set = await _workspace(db_session)
    await _rename(db_session, tenant, "helper", "aide")
    await db_session.execute(text(PIN), {"t": tenant, "c": OTHER_ROOM, "n": "helper"})
    assert await _rooms(db_session) == {ROOM: helper_set}, "the old name's set is helper's"
    assert await _stale(db_session) == (
        f"room {OTHER_ROOM} pinned to agent helper, a name another agent's room set was made from"
    )
    await db_session.execute(text("UPDATE space_status SET stale_reason = NULL"))
    await _listed(db_session, tenant, "twin")
    await _listed(db_session, tenant, "twin")
    await db_session.execute(text(PIN), {"t": tenant, "c": THIRD_ROOM, "n": "twin"})
    assert await _stale(db_session) == (
        f"room {THIRD_ROOM} pinned to agent twin, a name more than one listed agent holds"
    )
    assert await _all(db_session, "SELECT count(*) FROM space_agents") == [(1,)]


async def test_a_workspace_not_prepared_changes_nothing_for_one_read_more(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With Spaces Off and the workspace not prepared, a rename writes no Space row, and
    reads one row more than it did; prepared, it writes the three listing names. The
    confirmation a person reads first counts those names only where the rename moves them."""
    tenant = (await make_tenant(db_session)).id
    await _migrated(db_session, then=(LATER, FOLLOWS))
    await _listed(db_session, tenant, "helper")
    statements: list[str] = []

    def count(*args: Any) -> None:
        statements.append(str(args[2]))

    async def counted(old: str, new: str, *, follow: bool) -> int:
        statements.clear()
        connection = cast("Any", db_session.bind).sync_connection
        event.listen(connection, "before_cursor_execute", count)
        try:
            with monkeypatch.context() as patched:
                if not follow:
                    patched.setattr(agent_rename, "_rename_space_agent", _nothing)
                await _rename(db_session, tenant, old, new)
        finally:
            event.remove(connection, "before_cursor_execute", count)
        return len(statements)

    async def preview() -> dict[str, int]:
        counts = await count_agent_references(
            db_session, tenant_id=tenant, old="helper", new="aide"
        )
        return {k: n for k, n in counts.items() if k.startswith("space_")}

    assert await preview() == {}, "not prepared: no Space row is counted"
    without = await counted("helper", "aide", follow=False)
    assert await counted("helper", "aide", follow=True) == without + 1
    assert await _one(db_session, "SELECT agent_name FROM space_move_agents") == "helper"
    await db_session.execute(
        text("INSERT INTO space_status (tenant_id, default_agent_name, prepared_at)"
             " VALUES (:t, 'helper', now())"), {"t": tenant},
    )  # fmt: skip
    assert await preview() == {
        "space_move_agents.agent_name": 1,
        "space_agents.agent_name": 0,
        "space_status.default_agent_name": 1,
    }, "prepared: each listing name the rename moves is counted"
    assert await counted("helper", "aide", follow=True) == without + 1 + 3
    assert await _one(db_session, "SELECT agent_name FROM space_move_agents") == "aide"
    assert await _one(db_session, "SELECT default_agent_name FROM space_status") == "aide"


async def _nothing(*_a: object, **_k: object) -> None:
    return None


async def test_the_downgrade_puts_back_the_earlier_body_and_marks_a_renamed_workspace(
    db_session: AsyncSession,
) -> None:
    """Down, the earlier body would find a renamed agent by its new name and claim its rows
    into a new set: a workspace whose agent was renamed is marked for preparing again.
    Up again, pins follow the agent once more."""
    assert FOLLOWS._PLACE_ROOM_BEFORE.strip() == LATER._PLACE_ROOM.strip()
    tenant, _, room_set = await _workspace(db_session)
    await _rename(db_session, tenant, "helper", "aide")
    connection = await db_session.connection()

    await connection.run_sync(_run(FOLLOWS.downgrade))
    body = "SELECT prosrc FROM pg_proc WHERE proname = 'space_place_room'" \
        " AND pronamespace = current_schema()::regnamespace"  # fmt: skip
    assert "':agent:'" not in await _one(db_session, body)
    assert await _stale(db_session) == "agent aide was renamed after the workspace was prepared"

    await connection.run_sync(_run(FOLLOWS.upgrade))
    assert "':agent:'" in await _one(db_session, body)
    await db_session.execute(text(PIN), {"t": tenant, "c": OTHER_ROOM, "n": "aide"})
    assert await _rooms(db_session) == {ROOM: room_set, OTHER_ROOM: room_set}


async def test_the_migration_runs_as_a_restricted_migrating_login(
    db_session: AsyncSession,
) -> None:
    """As a managed database runs it: a login that is no superuser and owns the function
    (it made it) replaces it both ways, and a pin then follows the agent."""
    tenant, _, room_set = await _workspace(db_session)
    schema = await _one(db_session, "SELECT quote_ident(current_schema())")
    role = f"migrator_{uuid.uuid4().hex[:12]}"
    for sql in (
        f'CREATE ROLE "{role}" NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS',
        f'GRANT USAGE, CREATE ON SCHEMA {schema} TO "{role}"',
        f'ALTER FUNCTION {schema}.space_place_room(uuid, text, text) OWNER TO "{role}"',
        f'GRANT SELECT, UPDATE ON {schema}.space_status TO "{role}"',
        f'GRANT SELECT ON {schema}.space_agents, {schema}.spaces TO "{role}"',
        f'SET LOCAL ROLE "{role}"',
    ):
        await db_session.execute(text(sql))
    assert await _one(db_session, "SELECT rolsuper FROM pg_roles WHERE rolname = current_user") is False  # fmt: skip
    connection = await db_session.connection()
    await connection.run_sync(_run(FOLLOWS.downgrade))
    await connection.run_sync(_run(FOLLOWS.upgrade))
    await db_session.execute(text("RESET ROLE"))

    await _rename(db_session, tenant, "helper", "aide")
    await db_session.execute(text(PIN), {"t": tenant, "c": OTHER_ROOM, "n": "aide"})
    assert await _rooms(db_session) == {ROOM: room_set, OTHER_ROOM: room_set}
