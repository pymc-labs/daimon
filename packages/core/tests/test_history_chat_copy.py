"""The history store's chat writes: only the worker's login runs them, a message is stored
forward only, what must never be stored is refused, a search window is rebuilt only from its
latest change and never with an erased person in it, and cursors and passes move forward.

Each case builds the store in a schema of its own inside the test's transaction, as
`test_history_store` does.
"""

# pyright: reportPrivateUsage=false
from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from daimon.testing.factories import make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from .test_history_store import _all, _as, _install, _make_roles, _names, _one, _run

STORE = load_migration("history_store")
CHAT = load_migration("history_chat_copy")
UPKEEP = load_migration("history_chat_upkeep")
SENT = datetime(2026, 3, 2, 9, 0, tzinfo=UTC)
WRITES = {
    "put_message",
    "part_inputs",
    "dirty_parts",
    "put_part",
    "cursors",
    "put_cursor",
    "end_pass",
}


async def _store(db: AsyncSession, *, roles: bool = False) -> tuple[str, Any, uuid.UUID]:
    """A store with the chat writes, a workspace, and this transaction as its writer."""
    schema, names = _names()
    if roles:
        await _make_roles(db, names)
    await _install(db, schema, names)
    connection = await db.connection()
    await connection.run_sync(_run(lambda: CHAT.install(schema, names)))
    tenant = (await make_tenant(db, workspace_id=f"g-{uuid.uuid4().hex[:8]}")).id
    await db.execute(text("SELECT set_config('daimon.history_sync_protocol', '1', true)"))
    await db.execute(
        text(f"SELECT pg_advisory_xact_lock({schema}.lock_key(:t, 'discord'))"), {"t": tenant}
    )
    return schema, names, tenant


async def _put(
    db: AsyncSession, schema: str, tenant: uuid.UUID, msg_id: str = "1", **given: Any
) -> bool:
    args: dict[str, Any] = {
        "unit": "discord:g:10",
        "room": "discord:g:10",
        "thread": None,
        "sent": SENT,
        "author": "500",
        "mentions": [],
        "text": "hello",
        "edited": None,
        "deleted": False,
        "stamp": 1,
        "part": uuid.UUID(int=1),
        "files": [],
        "thread_type": None,
        **given,
    }
    return await _one(
        db,
        f"SELECT {schema}.put_message(:t, :id, :unit, :room, :thread, :sent, :author, false,"
        " CAST(:mentions AS text[]), :text, :edited, :deleted, :stamp, :part, '#general',"
        " CAST(:files AS text[]), CAST(:thread_type AS smallint))",
        t=tenant,
        id=msg_id,
        **args,
    )


async def _erase(db: AsyncSession, schema: str, tenant: uuid.UUID, key: str) -> None:
    """Record `key` as erased from the workspace, as an erasure would."""
    await db.execute(
        text(
            f"INSERT INTO {schema}.erased_salts VALUES (:t, decode('0102', 'hex'))"
            " ON CONFLICT DO NOTHING"
        ),
        {"t": tenant},
    )
    await db.execute(
        text(
            f"INSERT INTO {schema}.erased (tenant_id, digest) SELECT :t,"
            f" sha256(salt || convert_to(:k, 'UTF8')) FROM {schema}.erased_salts"
            " WHERE tenant_id = :t"
        ),
        {"t": tenant, "k": key},
    )


async def _message(db: AsyncSession, schema: str, tenant: uuid.UUID, msg_id: str = "1") -> Any:
    return (
        await db.execute(
            text(
                f"SELECT text, mentions, deleted, stamp FROM {schema}.messages"
                " WHERE tenant_id = :t AND id = :id"
            ),
            {"t": tenant, "id": msg_id},
        )
    ).one_or_none()


async def _part(db: AsyncSession, schema: str, part: uuid.UUID) -> Any:
    return (
        await db.execute(
            text(f"SELECT text, version, need, hidden FROM {schema}.parts WHERE id = :p"),
            {"p": part},
        )
    ).one()


async def test_only_the_workers_login_runs_the_chat_writes(db_session: AsyncSession) -> None:
    schema, names, _ = await _store(db_session, roles=True)
    for login, allowed in (
        (names.sync_writer, WRITES),
        (names.reader, set[str]()),
        (names.replayer, set[str]()),
    ):
        granted = {
            name
            for (name,) in await _all(
                db_session,
                "SELECT p.proname FROM pg_proc p WHERE p.pronamespace = CAST(:s AS regnamespace)"
                " AND has_function_privilege(:r, p.oid, 'EXECUTE')",
                s=schema,
                r=login,
            )
        }
        assert granted & (WRITES | {"_erased"}) == allowed, login
    assert await _as(db_session, names.sync_writer, f"SELECT count(*) FROM {schema}.parts") == (
        "denied"
    )
    owners = dict(
        await _all(
            db_session,
            "SELECT proname, pg_get_userbyid(proowner) FROM pg_proc"
            " WHERE pronamespace = CAST(:s AS regnamespace)",
            s=schema,
        )
    )
    assert {owners[name] for name in WRITES | {"_erased"}} == {names.definer}


async def test_a_message_is_stored_forward_only(db_session: AsyncSession) -> None:
    schema, _, tenant = await _store(db_session)
    part = uuid.UUID(int=1)
    assert await _put(db_session, schema, tenant, stamp=5)
    assert not await _put(db_session, schema, tenant, stamp=6), "seen again unchanged"
    assert not await _put(db_session, schema, tenant, text="older", stamp=4), "an older read"
    later = SENT + timedelta(minutes=5)
    assert await _put(db_session, schema, tenant, text="edited", edited=later, stamp=7)
    assert (await _message(db_session, schema, tenant)).text == "edited"
    assert (await _part(db_session, schema, part)).hidden, "text left it, so it hides at once"
    assert await _put(db_session, schema, tenant, deleted=True, stamp=8)
    assert not await _put(
        db_session, schema, tenant, text="back", edited=later + timedelta(minutes=1), stamp=9
    ), "a deletion sticks"
    stored = await _message(db_session, schema, tenant)
    assert (stored.text, stored.deleted, stored.stamp) == ("", True, 8)
    assert (await _part(db_session, schema, part)).need == 8


async def test_what_must_never_be_stored_is_refused(db_session: AsyncSession) -> None:
    schema, _, tenant = await _store(db_session)
    thread = {"room": "discord:g:11", "thread": "discord:g:11"}
    assert not await _put(db_session, schema, tenant, "1", thread_type=12, **thread), "private"
    assert not await _put(db_session, schema, tenant, "2", **thread), "a thread of no known kind"
    assert await _put(db_session, schema, tenant, "3", thread_type=11, **thread)
    await _erase(db_session, schema, tenant, "discord::500")
    assert not await _put(db_session, schema, tenant, "4"), "an erased author"
    await _erase(db_session, schema, tenant, "discord::77")
    assert await _put(
        db_session, schema, tenant, "5", author="501", text="ask <@77> and <@!78>", mentions=["78"]
    )
    stored = await _message(db_session, schema, tenant, "5")
    assert (stored.text, stored.mentions) == ("ask @former member and <@!78>", ["78"])
    await db_session.execute(
        text(
            f"INSERT INTO {schema}.passes (tenant_id, origin, unit, gone_at)"
            " VALUES (:t, 'discord', 'discord:g:12', now())"
        ),
        {"t": tenant},
    )
    assert not await _put(db_session, schema, tenant, "6", author="501", unit="discord:g:12")
    assert await _one(db_session, f"SELECT count(*) FROM {schema}.messages") == 2


async def test_a_window_is_rebuilt_only_from_its_latest_change(db_session: AsyncSession) -> None:
    schema, _, tenant = await _store(db_session)
    part = uuid.UUID(int=1)
    assert await _put(db_session, schema, tenant, "1", text="first", stamp=3, mentions=["600"])
    assert await _put(
        db_session, schema, tenant, "2", text="", files=["plan.pdf"], stamp=4, author="501"
    )
    dirty = f"SELECT id FROM {schema}.dirty_parts(:t, 'discord', 10)"
    assert [r[0] for r in await _all(db_session, dirty, t=tenant)] == [part]
    need, body, keys = (
        await db_session.execute(
            text(f"SELECT * FROM {schema}.part_inputs(:t, 'discord', :p)"),
            {"t": tenant, "p": part},
        )
    ).one()
    assert (need, body) == (4, "first\nplan.pdf")
    assert sorted(keys) == ["discord::500", "discord::501", "discord::600"]

    async def rebuild(version: int, key_list: list[str]) -> bool:
        return await _one(
            db_session,
            f"SELECT {schema}.put_part(:t, 'discord', :p, :b, NULL, :v, CAST(:k AS text[]))",
            t=tenant,
            p=part,
            b=body,
            v=version,
            k=key_list,
        )

    assert not await rebuild(3, keys), "built before the latest change"
    await _erase(db_session, schema, tenant, "discord::600")
    assert not await rebuild(4, keys), "someone it names was erased meanwhile"
    assert await rebuild(4, ["discord::500"])
    assert tuple(await _part(db_session, schema, part)) == (body, 4, 4, False)
    assert await _all(db_session, dirty, t=tenant) == []


async def test_cursors_and_passes_move_forward(db_session: AsyncSession) -> None:
    schema, _, tenant = await _store(db_session)

    async def cursor(token: str, stamp: int) -> bool:
        return await _one(
            db_session,
            f"SELECT {schema}.put_cursor(:t, 'discord', 'discord:g:10', :c, :s)",
            t=tenant,
            c=token,
            s=stamp,
        )

    async def end(pass_: int, complete: bool) -> bool:
        return await _one(
            db_session,
            f"SELECT {schema}.end_pass(:t, 'discord', 'discord:g:10', :p, :c, :s, NULL)",
            t=tenant,
            p=pass_,
            c=complete,
            s=SENT,
        )

    assert await cursor('{"10": "5"}', 2)
    assert not await cursor('{"10": "3"}', 1), "an older cursor"
    cursors = f"SELECT unit_key, token FROM {schema}.cursors(:t, 'discord')"
    assert await _all(db_session, cursors, t=tenant) == [("discord:g:10", '{"10": "5"}')]
    assert await end(3, complete=True)
    assert not await end(2, complete=False), "an older pass"
    assert await end(4, complete=False)
    row = (
        await db_session.execute(
            text(f"SELECT complete_at, first_copy_done, pass, cursor FROM {schema}.passes"),
        )
    ).one()
    assert tuple(row) == (SENT, True, 4, '{"10": "5"}')
    worst = f"SELECT worst_pass IS NOT NULL FROM {schema}.origins WHERE origin = 'discord'"
    assert await _one(db_session, worst)


async def test_the_migration_undoes_and_redoes_cleanly(db_session: AsyncSession) -> None:
    connection = await db_session.connection()
    if await _one(db_session, "SELECT to_regnamespace('history') IS NULL"):
        await connection.run_sync(_run(STORE.upgrade))
    if await _one(db_session, "SELECT to_regprocedure('history.end_pass(uuid,text,text,bigint,boolean,timestamptz,text)') IS NULL"):  # fmt: skip
        await connection.run_sync(_run(CHAT.upgrade))
    # The migrations after this one go first, as a downgrade would take them.
    later = await _one(
        db_session, "SELECT to_regprocedure('history.drop_room(uuid,text)') IS NOT NULL"
    )
    if later:
        await connection.run_sync(_run(UPKEEP.downgrade))
    callers = await _one(db_session, "SELECT count(*) FROM history.callers")
    await connection.run_sync(_run(CHAT.downgrade))
    names = (
        "SELECT count(*) FROM pg_proc"
        " WHERE pronamespace = 'history'::regnamespace AND proname = ANY(:n)"
    )
    assert await _one(db_session, names, n=[*WRITES, "_erased"]) == 0
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers - len(WRITES)
    await connection.run_sync(_run(CHAT.upgrade))
    assert await _one(db_session, names, n=[*WRITES, "_erased"]) == len(WRITES) + 1
    if later:
        await connection.run_sync(_run(UPKEEP.upgrade))
