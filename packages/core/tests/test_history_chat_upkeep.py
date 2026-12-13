"""The history store's chat upkeep and erasure: the worker's login runs the upkeep and only
Daimon's own login erases; a range read again removes what it no longer holds until it comes
back; a room is hidden, then dropped, for the reason given; erasure removes a person, keeps
every later write from bringing them back, waits for a write under way, and leaves the
caller's own workspace setting alone; and erasure says so when the store is behind.

Each case builds the store in a schema of its own inside the test's transaction, as
`test_history_store` does.
"""

# pyright: reportPrivateUsage=false
from __future__ import annotations

import uuid
from typing import Any

import pytest
from daimon.core._models import Account, PlatformPrincipal
from daimon.core.purge import purge_account
from daimon.core.stores import history as history_store
from daimon.core.stores.history import HistoryStoreBehind
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_history_chat_copy import _erase, _message, _part, _put, _store
from .test_history_store import _all, _one, _run

UPKEEP = load_migration("history_chat_upkeep")
WORKER = {"put_seen", "drop_room", "mark_unit", "drop_unit", "clear_marks"}
DAIMON = {"erase_preview", "erase_person"}


async def _upkeep(db: AsyncSession, *, roles: bool = False) -> tuple[str, Any, uuid.UUID]:
    schema, names, tenant = await _store(db, roles=roles)
    connection = await db.connection()
    await connection.run_sync(_run(lambda: UPKEEP.install(schema, names)))
    return schema, names, tenant


async def test_the_worker_runs_the_upkeep_and_only_daimon_erases(db_session: AsyncSession) -> None:
    schema, names, _ = await _upkeep(db_session, roles=True)
    for login, allowed in (
        (names.sync_writer, WORKER),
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
        assert granted & (WORKER | DAIMON) == allowed, login
    callers = await _all(
        db_session,
        f"SELECT split_part(routine, '(', 1), login FROM {schema}.callers WHERE login = 'daimon'",
    )
    assert sorted(callers) == sorted((f"{schema}.{name}", "daimon") for name in DAIMON)


@pytest.mark.parametrize("roles", [False, True], ids=["no-roles", "roles"])
async def test_the_index_is_built_as_the_owner_of_its_table(
    db_session: AsyncSession, roles: bool
) -> None:
    """With the store's roles, the table belongs to the owner role and the index is built as
    it; without them, as the migrating login. Either way the login's role is as it was."""
    schema, names, _ = await _upkeep(db_session, roles=roles)
    owner = await _one(
        db_session,
        "SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = to_regclass(:i)",
        i=f"{schema}.messages_room_id",
    )
    assert owner == (names.definer if roles else await _one(db_session, "SELECT current_user"))
    assert await _one(db_session, "SELECT current_setting('role')") == "none"


async def test_a_range_read_again_removes_what_it_no_longer_holds_until_it_returns(
    db_session: AsyncSession,
) -> None:
    """Ids compare as numbers; the range is (after, through], open-ended without through. A
    message removed so comes back when Discord returns it again, unless its author was
    erased."""
    schema, _, tenant = await _upkeep(db_session)
    part = uuid.UUID(int=1)
    for msg_id in ("9", "10", "30", "40"):
        assert await _put(db_session, schema, tenant, msg_id, text=f"message {msg_id}")
    assert await _put(db_session, schema, tenant, "41", author="501", text="by 501")
    seen = (
        f"SELECT {schema}.put_seen(:t, 'discord:g:10', :after, :through, CAST(:seen AS text[]), 50)"
    )
    assert await _one(db_session, seen, t=tenant, after="9", through="30", seen=["10"]) == 1
    assert await _one(db_session, seen, t=tenant, after="30", through=None, seen=[]) == 2
    stored = [await _message(db_session, schema, tenant, i) for i in ("9", "10", "30", "40")]
    assert [m and m.text for m in stored] == ["message 9", "message 10", None, None]
    window = await _part(db_session, schema, part)
    assert (window.text, window.need, window.hidden) == ("", 50, True)

    assert await _put(db_session, schema, tenant, "30", text="message 30", stamp=51)
    assert (await _message(db_session, schema, tenant, "30")).text == "message 30"
    await _erase(db_session, schema, tenant, "discord::501")
    assert not await _put(db_session, schema, tenant, "41", author="501", text="by 501")
    assert await _message(db_session, schema, tenant, "41") is None
    nested = await db_session.begin_nested()
    with pytest.raises(DBAPIError, match="required"):
        await db_session.execute(
            text(seen), {"t": tenant, "after": None, "through": None, "seen": []}
        )
    await nested.rollback()


async def test_a_room_is_hidden_then_dropped_for_the_reason_given(
    db_session: AsyncSession,
) -> None:
    schema, _, tenant = await _upkeep(db_session)
    marks = (
        f"SELECT unit, gone_at IS NOT NULL, no_access_since IS NOT NULL FROM {schema}.passes"
        " ORDER BY unit"
    )
    for unit in ("discord:g:10", "discord:g:11", "discord:g:12"):
        assert await _put(db_session, schema, tenant, unit[-2:], unit=unit, room=unit)
        await db_session.execute(
            text(f"SELECT {schema}.put_cursor(:t, 'discord', :u, '{{}}', 1)"),
            {"t": tenant, "u": unit},
        )
    count = f"SELECT count(*) FROM {schema}.messages"
    mark = f"SELECT {schema}.mark_unit(:t, 'discord', :u, :why)"
    assert await _one(db_session, mark, t=tenant, u="discord:g:10", why="gone")
    assert await _one(db_session, mark, t=tenant, u="discord:g:11", why="no_access")
    assert not await _one(db_session, mark, t=tenant, u="discord:g:11", why="no_access")
    assert await _one(db_session, count) == 3, "a mark keeps the copy"
    assert await _all(db_session, marks) == [
        ("discord:g:10", True, False),
        ("discord:g:11", False, True),
        ("discord:g:12", False, False),
    ]
    clear = f"SELECT {schema}.clear_marks(:t, 'discord', :u)"
    assert await _one(db_session, clear, t=tenant, u="discord:g:10")
    assert await _put(db_session, schema, tenant, "13", unit="discord:g:10"), "shown again"

    drop = f"SELECT {schema}.drop_unit(:t, 'discord', :u, :why)"
    assert await _one(db_session, drop, t=tenant, u="discord:g:10", why="gone") == 2
    assert await _one(db_session, drop, t=tenant, u="discord:g:11", why="no_access") == 1
    assert await _one(db_session, drop, t=tenant, u="discord:g:12", why="left_out") == 1
    assert await _all(db_session, marks) == [
        ("discord:g:10", True, False),
        ("discord:g:11", False, True),
    ]
    assert await _one(db_session, count) == 0
    assert not await _put(db_session, schema, tenant, "14", unit="discord:g:10"), "gone"
    assert await _one(db_session, clear, t=tenant, u="discord:g:11")
    assert not await _one(db_session, clear, t=tenant, u="discord:g:11"), "nothing to lift"
    for sql, args, refusal in (
        (drop, {"u": "discord:g:10", "why": "bored"}, "unknown reason bored"),
        (drop, {"u": "discord:g:10", "why": None}, "unknown reason NULL"),
        (mark, {"u": "discord:g:10", "why": "left_out"}, "unknown reason left_out"),
        (
            f"SELECT {schema}.drop_unit(:t, NULL, :u, :why)",
            {"u": "discord:g:10", "why": "gone"},
            "a source and a room are required",
        ),
        (
            f"SELECT {schema}.clear_marks(:t, 'discord', NULL)",
            {},
            "a source and a room are required",
        ),
    ):
        nested = await db_session.begin_nested()
        with pytest.raises(DBAPIError, match=refusal):
            await db_session.execute(text(sql), {"t": tenant, **args})
        await nested.rollback()


async def test_erasure_removes_a_person_and_keeps_them_out(db_session: AsyncSession) -> None:
    schema, _, tenant = await _upkeep(db_session)
    account, part, other = uuid.uuid4(), uuid.UUID(int=1), uuid.UUID(int=2)
    assert await _put(db_session, schema, tenant, "1", text="my salary is 90k")
    assert await _put(
        db_session,
        schema,
        tenant,
        "2",
        author="501",
        text="ask <@500> and <@!500>",
        mentions=["500"],
    )
    assert await _put(db_session, schema, tenant, "3", author="502", text="unrelated", part=other)
    await db_session.execute(
        text(
            f"INSERT INTO {schema}.receipts (id, tenant_id, account_id, place, tool, outcome)"
            " VALUES (:id, :t, :a, 'discord:g:10', 'history_search', 'released')"
        ),
        {"id": uuid.uuid4(), "t": tenant, "a": account},
    )
    need = (await _part(db_session, schema, part)).need
    # The writes above took stamps by hand; the worker's come from the store's sequence.
    await db_session.execute(text(f"SELECT setval('{schema}.stamps', 10)"))
    person: dict[str, Any] = {
        "account_id": account,
        "chat_users": ((tenant, "discord", "500"),),
        "external": (("email", " Ana@Example.com"),),
        "schema": schema,
    }
    await db_session.execute(text("SELECT set_config('daimon.tenant_id', 'mine', true)"))

    assert await history_store.count_person(db_session, **person) == 2
    assert await history_store.erase_person(db_session, **person) == 2

    assert await _message(db_session, schema, tenant, "1") is None
    cut = await _message(db_session, schema, tenant, "2")
    assert (cut.text, cut.mentions) == ("ask @former member and @former member", [])
    assert (await _message(db_session, schema, tenant, "3")).text == "unrelated"
    window = await _part(db_session, schema, part)
    assert (window.text, window.hidden) == ("", True) and window.need > need
    assert not (await _part(db_session, schema, other)).hidden
    erased = f"SELECT {schema}._erased(:t, :k)"
    for key in ("discord::500", "email::ana@example.com"):
        assert await _one(db_session, erased, t=tenant, k=key), key
    assert await _one(db_session, f"SELECT count(*) FROM {schema}.erased") == 2
    assert await _one(db_session, f"SELECT count(*) FROM {schema}.receipts") == 1
    assert (
        await _one(
            db_session, f"SELECT count(*) FROM {schema}.receipts WHERE account_id IS NOT NULL"
        )
        == 0
    )
    # It holds the workspace's erasure lock exclusively, and leaves the caller's setting.
    held = await _all(
        db_session,
        "SELECT mode FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()"
        " AND objsubid = 1"
        f" AND ((classid::bigint << 32) | objid::bigint) = {schema}.lock_key(:t, '*erasure*')",
        t=tenant,
    )
    assert ("ExclusiveLock",) in held, "beside the shared one this test's own writes took"
    assert await _one(db_session, "SELECT current_setting('daimon.tenant_id')") == "mine"

    assert not await _put(db_session, schema, tenant, "1", text="copied again"), "kept out"
    assert await history_store.count_person(db_session, **person) == 0
    assert await history_store.erase_person(db_session, **person) == 0
    unknown: dict[str, Any] = {**person, "chat_users": ((uuid.uuid4(), "discord", "500"),)}
    assert await history_store.erase_person(db_session, **unknown) == 0, "no such workspace"


async def test_erasure_unlinks_a_receipt_from_a_workspace_with_no_chat_account(
    db_session: AsyncSession,
) -> None:
    """A person searching from a command line or an AI app has an account in a workspace and
    no chat account there: their receipts are unlinked all the same."""
    schema, _, tenant = await _upkeep(db_session)
    account = Account(tenant_id=tenant)
    db_session.add(account)
    await db_session.flush()
    receipt = (
        f"INSERT INTO {schema}.receipts (id, tenant_id, account_id, place, tool, outcome)"
        " VALUES (:id, :t, :a, 'handle:mcp:personal:', 'search_history', 'released')"
    )
    await db_session.execute(text(receipt), {"id": uuid.uuid4(), "t": tenant, "a": account.id})
    person: dict[str, Any] = {
        "account_id": account.id,
        "chat_users": (),
        "external": (),
        "schema": schema,
    }
    assert await history_store.erase_person(db_session, **person) == 0
    linked = f"SELECT count(*) FROM {schema}.receipts WHERE account_id IS NOT NULL"
    assert await _one(db_session, linked) == 0


async def test_the_migration_undoes_and_redoes_cleanly(db_session: AsyncSession) -> None:
    connection = await db_session.connection()
    if await _one(db_session, "SELECT to_regprocedure('history.drop_room(uuid,text)') IS NULL"):
        pytest.skip("the test database is not at this migration")
    names = (
        "SELECT count(*) FROM pg_proc"
        " WHERE pronamespace = 'history'::regnamespace AND proname = ANY(:n)"
    )
    callers = await _one(db_session, "SELECT count(*) FROM history.callers")
    await connection.run_sync(_run(UPKEEP.downgrade))
    assert await _one(db_session, names, n=[*WORKER, *DAIMON]) == 0
    assert await _one(db_session, "SELECT to_regclass('history.messages_room_id')") is None
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers - 7
    await connection.run_sync(_run(UPKEEP.upgrade))
    assert await _one(db_session, names, n=[*WORKER, *DAIMON]) == len(WORKER | DAIMON)


async def test_erasure_says_when_the_store_is_behind_and_counts_nothing_without_one(
    db_session: AsyncSession,
) -> None:
    person: dict[str, Any] = {
        "account_id": uuid.uuid4(),
        "chat_users": ((uuid.uuid4(), "discord", "500"),),
        "external": (),
    }
    empty = f"h_{uuid.uuid4().hex[:10]}"
    await db_session.execute(text(f"CREATE SCHEMA {empty}"))
    for schema in (f"h_{uuid.uuid4().hex[:10]}", empty):  # no store; a store with no table
        assert await history_store.count_person(db_session, **person, schema=schema) == 0
        assert await history_store.erase_person(db_session, **person, schema=schema) == 0
    schema, _, _ = await _store(db_session)  # the copy, without this migration's functions
    for call in (history_store.count_person, history_store.erase_person):
        with pytest.raises(HistoryStoreBehind, match="run the database migrations"):
            await call(db_session, **person, schema=schema)


async def test_an_account_purge_against_a_store_behind_rolls_back_whole(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema, _, _ = await _store(db_session)
    monkeypatch.setattr(history_store, "SCHEMA", schema)
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    principal = await make_platform_principal(
        db_session, platform="discord", external_id="u-behind", tenant=tenant, account=account
    )
    await db_session.commit()

    with pytest.raises(HistoryStoreBehind):
        await purge_account(sm=db_session_factory, account_id=account.id)

    await db_session.rollback()
    kept = await db_session.scalar(select(Account.id).where(Account.id == account.id))
    assert kept == account.id, "the account stays until its history can go with it"
    still = select(PlatformPrincipal.id).where(PlatformPrincipal.id == principal.id)
    assert await db_session.scalar(still) == principal.id
