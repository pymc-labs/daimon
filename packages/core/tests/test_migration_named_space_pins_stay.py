"""A room pinned to a named Space keeps that pin whatever happens to an agent's pin on it.

Spaces staged before switch day (`daimon spaces apply --stage-only`) pin rooms to named
Spaces. An agent's pin made, changed or removed on such a room afterwards succeeds as it
always did, with the switch Off, at Report only or On, and leaves the named pin. The agent
still gets its room set, mapping and rows exactly as a pin elsewhere gives them. In a prepared
workspace a pin to an agent other than the default records a stale reason that only preparing
again clears and that the check before switching refuses. A workspace with no named Space
behaves as before: `test_migration_spaces_stage_a` runs its pin tests with this migration on
top. The downgrade puts back `0258_spaces_stage_a`'s bodies.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import ModuleType

import pytest
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.spaces import mark_prepared, mark_verified, ready, room_set_id, status_of
from daimon.testing.db import (
    _create_schema_with_tables,  # pyright: ignore[reportPrivateUsage]
    _drop_schema,  # pyright: ignore[reportPrivateUsage]
    _new_schema_name,  # pyright: ignore[reportPrivateUsage]
    _require_test_dsn,  # pyright: ignore[reportPrivateUsage]
    build_test_engine,
)
from daimon.testing.eventually import eventually
from daimon.testing.factories import make_tenant
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_migration_spaces_stage_a import (
    LATER,
    MIGRATION,
    _all,  # pyright: ignore[reportPrivateUsage]  # the 0258 harness
    _migrated,  # pyright: ignore[reportPrivateUsage]
    _one,  # pyright: ignore[reportPrivateUsage]
    _prepared,  # pyright: ignore[reportPrivateUsage]
    _run,  # pyright: ignore[reportPrivateUsage]
    _upgrade_in_this_transaction,  # pyright: ignore[reportPrivateUsage]
)

pytestmark = pytest.mark.fresh_schema

ROOM, OTHER_ROOM = "500", "501"
PIN = "INSERT INTO channel_config (tenant_id, channel_id, agent_name) VALUES (:t, :c, :n)"
TO_LATE = "UPDATE channel_config SET agent_name = 'late' WHERE tenant_id = :t AND channel_id = :c"
TO_DEFAULT = (
    "UPDATE channel_config SET agent_name = 'main' WHERE tenant_id = :t AND channel_id = :c"
)
UNPIN = "DELETE FROM channel_config WHERE tenant_id = :t AND channel_id = :c"


async def _late(db_session: AsyncSession, tenant: uuid.UUID) -> uuid.UUID:
    """The listed agent `late`, given no room yet; its agent uuid."""
    agent = uuid.uuid4()
    await db_session.execute(
        text("INSERT INTO space_move_agents (tenant_id, agent_uuid, agent_name, ma_agent_id)"
             " VALUES (:t, :a, 'late', 'agent_late')"),
        {"t": tenant, "a": agent},
    )  # fmt: skip
    return agent


async def _named(db_session: AsyncSession, tenant: uuid.UUID) -> uuid.UUID:
    """The `Finance` Space the policy names, with `ROOM` pinned to it; its id."""
    named = uuid.uuid4()
    await db_session.execute(
        text("INSERT INTO spaces (id, tenant_id, kind, label) VALUES (:s, :t, 'space', 'Finance')"),
        {"s": named, "t": tenant},
    )
    await db_session.execute(
        text("INSERT INTO space_rooms (tenant_id, channel_id, space_id) VALUES (:t, :c, :s)"),
        {"t": tenant, "c": ROOM, "s": named},
    )
    return named


async def _staged(
    db_session: AsyncSession, tenant: uuid.UUID, switch: str, *, pinned: bool = True
) -> uuid.UUID:
    """`Finance` staged while the `spaces` switch is `switch`, beside the agent `late`.
    `pinned`: `ROOM` had an agent pin before, to the default agent (an ordinary room). The
    named Space's id."""
    await set_feature_value(
        db_session,
        tenant_id=tenant,
        target=FeatureTarget("workspace"),
        key="spaces",
        value=switch,
        set_by=None,
        surface="cli",
    )
    await _late(db_session, tenant)
    if pinned:
        await db_session.execute(text(PIN), {"t": tenant, "c": ROOM, "n": "main"})
    return await _named(db_session, tenant)


@pytest.mark.parametrize("switch", ["off", "shadow", "on"], ids=["off", "report-only", "on"])
@pytest.mark.parametrize(
    ("change", "stale"),
    [
        (PIN.replace(":n)", "'late')"), True),
        (TO_LATE, True),
        (TO_DEFAULT, False),
        (UNPIN, False),
    ],
    ids=["insert", "replace", "back-to-default", "delete"],
)
async def test_an_agent_pin_change_after_staging_leaves_the_named_pin(
    db_session: AsyncSession, switch: str, change: str, stale: bool
) -> None:
    tenant, _, _ = await _prepared(db_session, then=(LATER,))
    named = await _staged(db_session, tenant, switch, pinned=not change.startswith("INSERT"))

    await db_session.execute(text(change), {"t": tenant, "c": ROOM})
    await db_session.execute(text(PIN), {"t": tenant, "c": OTHER_ROOM, "n": "late"})

    assert await _all(db_session, "SELECT channel_id, space_id FROM space_rooms ORDER BY 1") == [
        (ROOM, named),
        (OTHER_ROOM, room_set_id(tenant, "late")),
    ], "the named pin stays; another room follows its agent as before"
    reason = await _one(db_session, "SELECT stale_reason FROM space_status")
    if stale:
        assert reason is not None and f"room {ROOM} is pinned to a named Space" in reason
    else:
        assert reason is None, "no agent but the default is pinned there: nothing to see"


@pytest.mark.parametrize("prepared", [True, False], ids=["prepared", "not-prepared"])
@pytest.mark.parametrize(
    ("then", "named"),
    [((), False), ((LATER,), False), ((LATER,), True)],
    ids=["before-no-named-space", "after-no-named-space", "after-room-in-named-space"],
)
async def test_the_agent_s_rows_get_the_space_a_pin_anywhere_gives_it(
    db_session: AsyncSession, then: tuple[ModuleType, ...], named: bool, prepared: bool
) -> None:
    """An agent pinned to a room kept by a named Space keeps its own keys in its room set,
    exactly as before this migration: none moves into the named Space, none is left with no
    Space. Its rows written before the pin are claimed; its rows written after, in that room
    or not, are filled from the agent. With no workspace prepared every row keeps no Space."""
    if prepared:
        tenant, _, _ = await _prepared(db_session, then=then)
    else:
        tenant = (await make_tenant(db_session)).id
        await _migrated(db_session, then=then)
    late = await _late(db_session, tenant)
    key = (
        "INSERT INTO agent_mcp_credentials (id, tenant_id, agent_id, mcp_server_url,"
        " encrypted_token) VALUES (gen_random_uuid(), :t, :a, :u, 'k')"
    )
    await db_session.execute(text(key), {"t": tenant, "a": late, "u": "https://before"})
    kept = await _named(db_session, tenant) if named else None

    await db_session.execute(text(PIN), {"t": tenant, "c": ROOM, "n": "late"})
    await db_session.execute(text(key), {"t": tenant, "a": late, "u": "https://after"})
    await db_session.execute(
        text("INSERT INTO agent_tool_rules (tenant_id, agent_id, agent_name, tool_key,"
             " server_url, channel_id, rule, scope, revision, set_by, set_at)"
             " VALUES (:t, 'agent_late', 'late', 'a/x', '', :c, 'deny', 'chat', 1, 'admin', now())"),
        {"t": tenant, "c": ROOM},
    )  # fmt: skip

    room_set = room_set_id(tenant, "late") if prepared else None
    assert await _all(
        db_session, "SELECT mcp_server_url, space_id FROM agent_mcp_credentials ORDER BY 1"
    ) == [("https://after", room_set), ("https://before", room_set)]
    assert await _all(db_session, "SELECT channel_id, space_id FROM agent_tool_rules") == [
        (ROOM, room_set)
    ], "a rule for that room is the agent's, in its room set"
    rooms = await _all(db_session, "SELECT channel_id, space_id FROM space_rooms")
    if named:
        assert rooms == [(ROOM, kept)], "the room stays in its named Space"
    else:
        assert rooms == ([(ROOM, room_set)] if prepared else [])


@pytest.mark.parametrize("resolved_by", [TO_DEFAULT, UNPIN], ids=["back-to-default", "removed"])
async def test_the_stale_reason_lasts_until_the_workspace_is_prepared_again(
    db_session: AsyncSession, resolved_by: str
) -> None:
    """The conflict changed what preparing gave the workspace (the agent was given a room set
    and its rows), so undoing the pin does not undo the reason: only preparing again does.
    Until then the check before switching refuses."""
    tenant, _, _ = await _prepared(db_session, then=(LATER,))
    await _staged(db_session, tenant, "off")
    now = datetime.now(UTC)

    async def verified() -> bool:
        db_session.expire_all()  # the trigger wrote `space_status` behind the session
        return await mark_verified(db_session, tenant_id=tenant, now=now)

    assert await verified(), "prepared and nothing since: the check may record itself"
    await db_session.execute(text(TO_LATE), {"t": tenant, "c": ROOM})
    reason = f"room {ROOM} is pinned to a named Space and to agent late"
    assert await _one(db_session, "SELECT stale_reason FROM space_status") == reason
    assert not await verified()

    await db_session.execute(text(resolved_by), {"t": tenant, "c": ROOM})
    assert await _one(db_session, "SELECT stale_reason FROM space_status") == reason
    assert not await verified(), "the conflict is gone, what it changed is not"
    assert not ready(await status_of(db_session, tenant_id=tenant))

    await mark_prepared(db_session, tenant_id=tenant, default_agent_name="main", now=now)
    db_session.expire_all()
    assert await _one(db_session, "SELECT stale_reason FROM space_status") is None
    assert await verified()
    assert ready(await status_of(db_session, tenant_id=tenant))


async def test_removing_an_agent_pin_in_an_unprepared_workspace_keeps_a_named_pin(
    db_session: AsyncSession,
) -> None:
    """`0258`'s removal ran before its prepared check, so it took a named pin away even in a
    workspace never prepared."""
    tenant = (await make_tenant(db_session)).id
    await _migrated(db_session, then=(LATER,))
    named = await _staged(db_session, tenant, "off")

    await db_session.execute(
        text("DELETE FROM channel_config WHERE tenant_id = :t AND channel_id = :c"),
        {"t": tenant, "c": ROOM},
    )

    assert await _all(db_session, "SELECT channel_id, space_id FROM space_rooms") == [(ROOM, named)]


async def test_the_downgrade_puts_back_the_earlier_bodies_and_the_upgrade_runs_again(
    db_session: AsyncSession,
) -> None:
    assert LATER._PLACE_ROOM_BEFORE.replace("CREATE OR REPLACE", "CREATE").strip() == (
        MIGRATION._PLACE_ROOM.strip()
    )
    assert LATER._PIN_CHANGED_BEFORE.replace("CREATE OR REPLACE", "CREATE").strip() == (
        MIGRATION._PIN_CHANGED.strip()
    )
    tenant, _, _ = await _prepared(db_session, then=(LATER,))
    named = await _staged(db_session, tenant, "off")
    connection = await db_session.connection()

    await connection.run_sync(_run(LATER.downgrade))
    assert (
        await _all(
            db_session,
            "SELECT proname FROM pg_proc WHERE proname = 'space_room_named'"
            " AND pronamespace = current_schema()::regnamespace",
        )
        == []
    )
    await db_session.execute(
        text("UPDATE channel_config SET agent_name = 'late' WHERE tenant_id = :t AND channel_id = :c"),
        {"t": tenant, "c": ROOM},
    )  # fmt: skip
    assert await _one(db_session, "SELECT space_id FROM space_rooms WHERE channel_id = :c", c=ROOM) == (
        room_set_id(tenant, "late")
    ), "the earlier body moves the room, as it did"  # fmt: skip

    await connection.run_sync(_run(LATER.upgrade))
    await db_session.execute(
        text("UPDATE space_rooms SET space_id = :s WHERE tenant_id = :t AND channel_id = :c"),
        {"s": named, "t": tenant, "c": ROOM},
    )
    await db_session.execute(
        text("DELETE FROM channel_config WHERE tenant_id = :t AND channel_id = :c"),
        {"t": tenant, "c": ROOM},
    )
    assert await _one(db_session, "SELECT space_id FROM space_rooms WHERE channel_id = :c", c=ROOM) == (
        named
    )  # fmt: skip


# ---- A pin change and a writer of named pins, in two transactions ----------------------------

Sessions = async_sessionmaker[AsyncSession]


@asynccontextmanager
async def _committed() -> AsyncIterator[tuple[Sessions, uuid.UUID, uuid.UUID]]:
    """A committed private schema at this migration with a prepared workspace, the listed
    agent `late` and the named Space `Finance` with no room yet: (sessions, tenant, Space)."""
    url = _require_test_dsn()
    schema = _new_schema_name("f")
    engine = build_test_engine(url, schema)
    try:
        await _create_schema_with_tables(engine, schema)
        try:
            async with engine.connect() as conn:
                for step in (MIGRATION.downgrade, _upgrade_in_this_transaction, LATER.upgrade):
                    await conn.run_sync(_run(step))
                await conn.commit()
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            tenant, named = uuid.uuid4(), uuid.uuid4()
            async with sessions.begin() as s:
                for sql in (
                    "INSERT INTO tenants (id, platform, external_id) VALUES (:t, 'discord', :x)",
                    "INSERT INTO space_status (tenant_id, default_agent_name, prepared_at)"
                    " VALUES (:t, 'main', now())",
                    "INSERT INTO spaces (id, tenant_id, kind, label)"
                    " VALUES (:s, :t, 'space', 'Finance')",
                ):
                    await s.execute(text(sql), {"t": tenant, "s": named, "x": f"g-{tenant}"})
                await _late(s, tenant)
            yield sessions, tenant, named
        finally:
            await _drop_schema(engine, schema)
    finally:
        await engine.dispose()


async def _stage(sessions: Sessions, tenant: uuid.UUID, named: uuid.UUID) -> str:
    """What a writer of named pins must do for `ROOM`: lock the rooms it changes, then look
    at who holds them, then write. "refused" when an agent's room set holds the room."""
    async with sessions.begin() as s:
        await s.execute(text("SELECT space_lock_rooms(:t, :r)"), {"t": tenant, "r": [ROOM]})
        held = await s.scalar(
            text("SELECT x.kind FROM space_rooms r JOIN spaces x ON x.id = r.space_id"
                 " WHERE r.tenant_id = :t AND r.channel_id = :c"),
            {"t": tenant, "c": ROOM},
        )  # fmt: skip
        if held == "room_set":
            return "refused"
        await s.execute(
            text("INSERT INTO space_rooms (tenant_id, channel_id, space_id) VALUES (:t, :c, :s)"),
            {"t": tenant, "c": ROOM, "s": named},
        )
        return "pinned"


async def _until_waiting_on(sessions: Sessions, pid: object) -> None:
    """Return once another backend waits for `pid`'s lock."""
    async with sessions() as watcher:

        async def blocked() -> bool:
            return bool(
                await watcher.scalar(
                    text(
                        "SELECT count(*) FROM pg_stat_activity WHERE :p = ANY(pg_blocking_pids(pid))"
                    ),
                    {"p": pid},
                )
            )

        assert await eventually(blocked), "nothing waited for the pin change"


async def test_a_pin_change_while_staging_holds_the_room_leaves_it_and_never_waits() -> None:
    """Staging locked `ROOM` and pinned it, not yet committed; an agent pin on the room, in
    its own transaction, commits at once without touching the room. The named pin lands."""
    async with _committed() as (sessions, tenant, named):
        async with sessions() as stage:
            await stage.execute(text("SELECT space_lock_rooms(:t, :r)"), {"t": tenant, "r": [ROOM]})
            await stage.execute(
                text("INSERT INTO space_rooms (tenant_id, channel_id, space_id)"
                     " VALUES (:t, :c, :s)"),
                {"t": tenant, "c": ROOM, "s": named},
            )  # fmt: skip
            async with sessions.begin() as pin:
                # A guard, not a wait: the pin change must not block on the staging writer.
                await asyncio.wait_for(
                    pin.execute(text(PIN), {"t": tenant, "c": ROOM, "n": "late"}), timeout=5
                )
            await stage.commit()

        async with sessions() as s:
            assert [tuple(r) for r in await s.execute(
                text("SELECT channel_id, space_id FROM space_rooms"))] == [(ROOM, named)]  # fmt: skip
            assert await s.scalar(text("SELECT stale_reason FROM space_status")) == (
                f"room {ROOM} changed while its Space was being staged"
            )
            assert await s.scalar(text("SELECT space_id FROM space_agents")) == room_set_id(
                tenant, "late"
            ), "the agent still gets its room set"


async def test_staging_waits_for_a_pin_change_that_holds_the_room_then_sees_it() -> None:
    """An agent pin on `ROOM`, not yet committed, holds the room: staging waits for it, then
    finds the room in the agent's room set and refuses, instead of being overwritten by it."""
    async with _committed() as (sessions, tenant, named):
        async with sessions() as pin:
            await pin.execute(text(PIN), {"t": tenant, "c": ROOM, "n": "late"})
            pid = await pin.scalar(text("SELECT pg_backend_pid()"))
            staging = asyncio.ensure_future(_stage(sessions, tenant, named))
            await _until_waiting_on(sessions, pid)
            await pin.commit()
        assert await staging == "refused"

        async with sessions() as s:
            assert [tuple(r) for r in await s.execute(
                text("SELECT channel_id, space_id FROM space_rooms"))] == [
                (ROOM, room_set_id(tenant, "late"))
            ]  # fmt: skip
            assert await s.scalar(text("SELECT stale_reason FROM space_status")) is None
