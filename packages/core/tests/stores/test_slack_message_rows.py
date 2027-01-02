"""What a claim, a receipt and a prune do to a Slack message's row, in both modes."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from daimon.core._models import SlackEventDedup
from daimon.core.stores.message_endings import Key, decide, fail_dead, scan
from daimon.core.stores.message_workers import beat_worker, prune_workers
from daimon.core.stores.slack_event_dedup import (
    SLACK_ROWS,
    claim_event,
    delete_event_dedup_for_team,
    delete_event_dedup_older_than,
    event_recorded,
    insert_if_new,
    record_receipt,
    slack_events_in_scope,
    slack_key,
)
from daimon.testing.factories import make_tenant
from daimon.testing.message_processes import LONG_DEAD_S, new_owner_key, register_process
from sqlalchemy import event, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from .row_lock_race import Step, run_behind

TEAM, CHANNEL = "T1", "C1"
NOW = datetime.now(UTC)
DEBTS: dict[str, dict[str, Any]] = {
    "waiting": {"handled": False},
    "not told": {"handled": True, "ending": "failed"},
}
SETTLED: dict[str, dict[str, Any]] = {
    "told": {"handled": True, "ending": "failed", "shown_at": NOW},
    "card": {"handled": True, "ending": "card"},
    "taken": {"handled": True, "ending": "taken"},
    "reader's": {"handled": True},
}


async def _writer(session: AsyncSession, silent_for_s: float | None = 0.0) -> int:
    return await register_process(
        session, platform="slack", mode="writer", silent_for_s=silent_for_s
    )


async def _claim(session: AsyncSession, me: int, ts: str = "1.1", **given: Any) -> str:
    values: dict[str, Any] = {"thread_ts": "0.9", "visible": True, **given}
    return await claim_event(
        session, team_id=TEAM, channel=CHANNEL, event_ts=ts, owner_key=me, **values
    )


async def _receipt(
    session: AsyncSession, me: int, ts: str = "1.1", *, visible: bool = True
) -> bool:
    return await record_receipt(
        session,
        team_id=TEAM,
        channel=CHANNEL,
        event_ts=ts,
        thread_ts="0.9",
        visible=visible,
        owner_key=me,
    )


async def _put(session: AsyncSession, ts: str = "1.1", **columns: Any) -> None:
    place = {"team_id": TEAM, "channel": CHANNEL, "event_ts": ts}
    await session.execute(SLACK_ROWS.table.insert().values(**{**place, **columns}))


async def _row(session: AsyncSession, ts: str = "1.1") -> Any:
    """(handled, ending, shown, owner, thread, visible)."""
    c = SlackEventDedup
    found = await session.execute(
        select(
            c.handled, c.ending, c.shown_at.is_not(None), c.owner_key, c.thread_ts, c.visible
        ).where(c.event_ts == ts, c.channel == CHANNEL)
    )
    one = found.one_or_none()
    return None if one is None else tuple(one)


async def _installed(session: AsyncSession, **tenant: Any) -> None:
    await make_tenant(session, platform="slack", workspace_id=TEAM, **tenant)
    await session.execute(
        text("INSERT INTO slack_bot_tokens (team_id, encrypted_token) VALUES (:team, '\\x00')"),
        {"team": TEAM},
    )


# --- Claims ---


async def test_a_readers_insert_and_an_earlier_releases_look_the_same(
    db_session: AsyncSession,
) -> None:
    assert await insert_if_new(db_session, team_id=TEAM, channel=CHANNEL, event_ts="1.1")
    await db_session.execute(
        text(
            "INSERT INTO slack_event_dedup (team_id, channel, event_ts) VALUES ('T1', 'C1', '1.2')"
        )
    )
    seen = (True, None, False, None, None, True)
    assert [await _row(db_session, ts) for ts in ("1.1", "1.2")] == [seen, seen]


async def test_a_claim_says_that_this_process_has_to_finish_the_message(
    db_session: AsyncSession,
) -> None:
    me = await _writer(db_session)
    assert await _claim(db_session, me, visible=False) == "new"
    assert await _row(db_session) == (False, None, False, me, "0.9", False)
    assert await _claim(db_session, me) == "duplicate"


@pytest.mark.parametrize("silent_for_s", [None, LONG_DEAD_S])
async def test_a_dead_processes_claim_is_kept_for_the_next_one(
    db_session: AsyncSession, silent_for_s: float | None
) -> None:
    me = await _writer(db_session, silent_for_s)
    assert await _claim(db_session, me) == "fenced"
    assert await _row(db_session) == (False, None, False, me, "0.9", True)


async def test_a_claim_without_a_registration_gets_a_stopped_one(db_session: AsyncSession) -> None:
    """So somebody finishes the message, and no heartbeat revives the process."""
    me = await _writer(db_session, LONG_DEAD_S)
    await db_session.execute(text("DELETE FROM message_workers"))
    assert await _claim(db_session, me) == "fenced"
    registered = text("SELECT platform, mode, last_seen_at FROM message_workers WHERE owner_key=:k")
    assert (await db_session.execute(registered, {"k": me})).all() == [("slack", "writer", None)]
    assert not await beat_worker(db_session, owner_key=me, silent_for_s=LONG_DEAD_S)
    assert (await db_session.execute(registered, {"k": me})).all() == [("slack", "writer", None)]
    other, key = await _writer(db_session), slack_key(TEAM, CHANNEL, "1.1")
    assert await fail_dead(db_session, SLACK_ROWS, [key], me=other, owner=me) == [key]


async def test_a_reader_cannot_claim(db_session: AsyncSession) -> None:
    me = await register_process(db_session, platform="slack", mode="reader")
    with pytest.raises(RuntimeError, match="only a writer"):
        await _claim(db_session, me)


@pytest.mark.parametrize("columns", [*DEBTS.values(), *SETTLED.values()])
async def test_a_repeat_takes_no_row_over(
    db_session: AsyncSession, columns: dict[str, Any]
) -> None:
    dead, me = await _writer(db_session, None), await _writer(db_session)
    await _put(db_session, owner_key=dead, **columns)
    before = await _row(db_session)
    assert await _claim(db_session, me) == "duplicate"
    assert await _receipt(db_session, me) is False
    assert await _row(db_session) == before
    event_key = {"team_id": TEAM, "channel": CHANNEL, "event_ts": "1.1"}
    assert await event_recorded(db_session, **event_key)
    assert not await event_recorded(db_session, **{**event_key, "channel": "C2"})


async def test_a_receipt_is_ended_and_told(db_session: AsyncSession) -> None:
    me = await _writer(db_session)
    assert await _receipt(db_session, me, visible=False)
    assert await _row(db_session) == (True, "failed", True, me, "0.9", False)
    assert await _claim(db_session, me) == "duplicate"


# --- Two transactions ---


@pytest.fixture
def sessions(db_committing_engine: AsyncEngine, db_clean: None) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(db_committing_engine, expire_on_commit=False)


@pytest.mark.parametrize("lands", [True, False])
async def test_a_receipt_waits_for_a_claim_that_is_still_open(
    sessions: async_sessionmaker[AsyncSession], lands: bool
) -> None:
    async with sessions.begin() as session:
        me = await _writer(session)

    async def end(claiming: AsyncSession) -> None:
        if not lands:
            await claiming.rollback()

    written = await run_behind(
        sessions, hold=lambda s: _claim(s, me), run=lambda s: _receipt(s, me), meanwhile=end
    )
    assert written is not lands
    async with sessions() as session:
        row = await _row(session)
    assert row[:3] == ((False, None, False) if lands else (True, "failed", True))


async def test_two_claims_at_once_give_the_message_to_one(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    async with sessions.begin() as session:
        owners = [await _writer(session), await _writer(session)]

    async def claim(me: int) -> str:
        async with sessions.begin() as session:
            return await _claim(session, me)

    assert sorted(await asyncio.gather(*map(claim, owners))) == ["duplicate", "new"]


async def test_a_prune_of_registrations_waits_for_an_open_claim(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    async with sessions.begin() as session:
        me = await _writer(session)
        await session.execute(
            text("UPDATE message_workers SET last_seen_at = now() - interval '30 days'")
        )
    await run_behind(
        sessions,
        hold=lambda s: _claim(s, me),
        run=lambda s: prune_workers(s, platform="slack", rows=SLACK_ROWS),
    )
    async with sessions() as session:
        assert await session.scalar(text("SELECT count(*) FROM message_workers")) == 1


async def test_a_prune_and_a_decision_do_not_lock_each_other_out(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    keys = [slack_key(TEAM, CHANNEL, ts) for ts in ("1.1", "1.2")]
    async with sessions.begin() as session:
        me = await _writer(session)
        for _, _, ts in keys:
            old = NOW - timedelta(days=8)
            await _put(session, str(ts), owner_key=me, handled=False, created_at=old)
    async with sessions() as deciding, sessions.begin() as pruning:
        assert await decide(deciding, SLACK_ROWS, [keys[1]], me=me, ending="failed") == [keys[1]]
        assert await delete_event_dedup_older_than(pruning, cutoff=NOW - timedelta(days=7)) == 0
        await deciding.commit()


async def test_an_uninstall_and_a_decision_do_not_lock_each_other_out(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    keys = [slack_key(TEAM, CHANNEL, ts) for ts in ("1.1", "1.2")]
    async with sessions.begin() as session:
        me = await _writer(session)
        for _, _, ts in reversed(keys):
            await _put(session, str(ts), owner_key=me, handled=False)

    def end(key: Key) -> Step[object]:
        return lambda s: decide(s, SLACK_ROWS, [key], me=me, ending="failed")

    removed = await run_behind(
        sessions,
        hold=end(keys[0]),
        run=lambda s: delete_event_dedup_for_team(s, team_id=TEAM),
        meanwhile=end(keys[1]),
    )
    assert removed == 2


async def test_an_uninstall_brings_no_key_out_of_the_database(db_session: AsyncSession) -> None:
    for n in range(3):
        await _put(db_session, f"{n}.1")
    await db_session.execute(
        text("INSERT INTO slack_event_dedup (team_id, channel, event_ts) VALUES ('T2', 'C1', '1')")
    )
    connection = await db_session.connection()
    asked: list[tuple[bool, str]] = []  # whether rows came back, and the statement

    def note(_c: object, cursor: Any, sql: str, *_: object) -> None:
        asked.append((cursor.description is not None, sql))

    event.listen(connection.sync_connection, "after_cursor_execute", note)
    try:
        assert await delete_event_dedup_for_team(db_session, team_id=TEAM) == 3
        assert await delete_event_dedup_for_team(db_session, team_id=TEAM) == 0
    finally:
        event.remove(connection.sync_connection, "after_cursor_execute", note)
    assert [rows for rows, _ in asked] == [False, False]
    assert all("FOR UPDATE" in sql and "ORDER BY" in sql for _, sql in asked)
    assert await db_session.scalar(text("SELECT team_id FROM slack_event_dedup")) == "T2"


# --- Scope and prune ---


@pytest.mark.parametrize(
    ("change", "within"),
    [
        (None, True),
        ("DELETE FROM slack_bot_tokens", False),
        ("UPDATE tenants SET archived_at = now()", False),
        ("UPDATE tenants SET retired_at = now()", False),
        ("UPDATE tenants SET external_id = 'T9'", False),
    ],
)
async def test_the_recovery_looks_at_installed_living_workspaces_only(
    db_session: AsyncSession, change: str | None, within: bool
) -> None:
    await _installed(db_session)
    await _put(db_session, owner_key=await _writer(db_session, None), handled=False)
    if change is not None:
        await db_session.execute(text(change))
    found = await scan(
        db_session, SLACK_ROWS, me=new_owner_key(), scope=slack_events_in_scope(), window_s=600
    )
    assert bool(found) is within


@pytest.mark.parametrize("installed", [True, False])
@pytest.mark.parametrize("columns", [*DEBTS, *SETTLED])
async def test_an_old_row_goes_unless_somebody_is_still_owed_something(
    db_session: AsyncSession, installed: bool, columns: str
) -> None:
    if installed:
        await _installed(db_session)
    old = NOW - timedelta(days=8)
    owner = await _writer(db_session, None)
    await _put(db_session, owner_key=owner, created_at=old, **{**DEBTS, **SETTLED}[columns])
    with capture_logs() as logs:
        gone = await delete_event_dedup_older_than(db_session, cutoff=NOW - timedelta(days=7))
    owes = columns in DEBTS
    assert gone == (0 if owes and installed else 1)
    counted = [line["count"] for line in logs if line["event"] == "slack.event_dedup.pruned_owing"]
    assert counted == ([1] if owes and not installed else [])


async def test_a_living_processes_and_a_just_decided_row_stay(db_session: AsyncSession) -> None:
    old = NOW - timedelta(days=8)
    alive, dead = await _writer(db_session), await _writer(db_session, None)
    await _put(db_session, "1.1", owner_key=alive, handled=False, created_at=old)
    just_now: dict[str, Any] = {"ending": "card", "decided_at": datetime.now(UTC)}
    await _put(db_session, "1.2", owner_key=dead, handled=True, created_at=old, **just_now)
    cutoff = NOW - timedelta(days=7)
    assert await delete_event_dedup_older_than(db_session, cutoff=cutoff) == 0
    await _put(db_session, "1.3", created_at=old)
    gone = await delete_event_dedup_older_than(db_session, cutoff=cutoff, limit=2)
    assert gone == 1, "what stays takes no place among the few of one sweep"


async def test_a_prune_sends_the_same_few_values_however_many_rows(
    db_session: AsyncSession,
) -> None:
    connection = await db_session.connection()
    sizes: list[int] = []

    def count(_c: object, _k: object, sql: str, given: Any, *_: object) -> None:
        if sql.startswith("DELETE FROM slack_event_dedup"):
            sizes.append(len(given))

    event.listen(connection.sync_connection, "before_cursor_execute", count)
    try:
        for rows in (1, 500):
            for n in range(rows):
                await _put(db_session, f"{n}.1")
            await db_session.execute(
                update(SlackEventDedup).values(created_at=NOW - timedelta(days=8))
            )
            pruned = await delete_event_dedup_older_than(db_session, cutoff=NOW - timedelta(days=7))
            assert pruned == rows
    finally:
        event.remove(connection.sync_connection, "before_cursor_execute", count)
    assert len(sizes) == 2 and sizes[0] == sizes[1]
