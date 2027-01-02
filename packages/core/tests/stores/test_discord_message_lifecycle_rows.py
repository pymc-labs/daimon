"""What a claim, a reopening and a prune do to a Discord message's row, in both modes."""

from __future__ import annotations

import re
from collections.abc import Collection
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from daimon.core.stores.discord_message_admissions import (
    DISCORD_ROWS,
    MessageClaim,
    Mode,
    Pruned,
    claim_message,
    discord_key,
    finish_messages,
    has_released_messages,
    prune_old_messages,
    release_unposted_messages,
    replay_channels,
    routed_as_chat,
)
from daimon.core.stores.message_endings import (
    adopt,
    clear_offer,
    confirm,
    decide,
    decide_at_card,
    live_failure,
    record_taken,
    reserve_offer,
    scan,
)
from daimon.core.stores.message_workers import beat_worker, prune_workers, stop_worker
from daimon.testing.builders import new_thread_session
from daimon.testing.factories import make_tenant
from daimon.testing.hang_limit import hang_limit
from daimon.testing.message_processes import LONG_DEAD_S, new_owner_key, register_process
from sqlalchemy import event, text, true
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .row_lock_race import run_behind

CHANNEL = "100"
#: The columns a claim that takes a row over must clear.
CLEARED = ("ending", "decided_at", "shown_at", "offered_intent_id", "pass_seen_at")


async def _process(session: AsyncSession, name: str) -> int:
    """`W` a writer, `R` a reader, `O` a process without a registration; lower case is dead."""
    if name.upper() == "O":
        key = new_owner_key()
        if name == "O":
            await _beat_like_an_old_release(session, key)
        return key
    return await register_process(
        session,
        platform="discord",
        mode="writer" if name.upper() == "W" else "reader",
        silent_for_s=0.0 if name.isupper() else LONG_DEAD_S,
    )


async def _beat_like_an_old_release(
    session: AsyncSession, owner_key: int, silent_for_s: float = 0.0
) -> None:
    await session.execute(
        text(
            "INSERT INTO discord_worker_heartbeats (owner_key, seen_at) VALUES "
            "(:key, clock_timestamp() - make_interval(secs => :silent))"
        ),
        {"key": owner_key, "silent": silent_for_s},
    )


async def _put(
    session: AsyncSession,
    tenant_id: UUID,
    message_id: str,
    owner_key: int,
    *,
    age: timedelta = timedelta(0),
    decided: timedelta | None = None,
    channel_id: str = CHANNEL,
    **columns: object,
) -> None:
    """A row as some process left it; `age` and `decided` are how long ago."""
    row: dict[str, Any] = {"handled": False, "created_at": datetime.now(UTC) - age, **columns}
    if row.get("ending") is not None:
        row["decided_at"] = datetime.now(UTC) - (age if decided is None else decided)
    names = ["tenant_id", "message_id", "channel_id", "owner_key", *row]
    await session.execute(
        text(
            f"INSERT INTO discord_message_admissions ({', '.join(names)}) "
            f"VALUES ({', '.join(':' + name for name in names)})"
        ),
        {
            "tenant_id": tenant_id,
            "message_id": message_id,
            "channel_id": channel_id,
            "owner_key": owner_key,
            **row,
        },
    )


async def _full(session: AsyncSession, message_id: str) -> dict[str, Any]:
    found = await session.execute(
        text("SELECT * FROM discord_message_admissions WHERE message_id = :id"), {"id": message_id}
    )
    return dict(found.mappings().one())


async def _row(session: AsyncSession, message_id: str) -> tuple[bool, str | None, bool, int]:
    """(handled, ending, shown, owner)."""
    row = await _full(session, message_id)
    return row["handled"], row["ending"], row["shown_at"] is not None, row["owner_key"]


async def _ids(session: AsyncSession) -> set[str]:
    return set(await session.scalars(text("SELECT message_id FROM discord_message_admissions")))


async def _registration(session: AsyncSession, owner_key: int) -> tuple[str, str, bool] | None:
    """(platform, mode, stopped)."""
    row = (
        await session.execute(
            text("SELECT platform, mode, last_seen_at FROM message_workers WHERE owner_key = :k"),
            {"k": owner_key},
        )
    ).one_or_none()
    return None if row is None else (row[0], row[1], row[2] is None)


async def _intent(session: AsyncSession, tenant_id: UUID, status: str) -> UUID:
    intent = uuid4()
    await session.execute(
        text(
            "INSERT INTO turn_card_intents (id, tenant_id, platform, thread_id, turn_token, "
            "status, message_id) VALUES (:id, :tenant, 'discord', '100', :token, :status, :posted)"
        ),
        {
            "id": intent,
            "tenant": tenant_id,
            "token": uuid4(),
            "status": status,
            "posted": "900" if status == "posted" else None,
        },
    )
    return intent


async def _claim(
    session: AsyncSession, tenant_id: UUID, message_id: str, me: int, mode: Mode, **more: Any
) -> MessageClaim | None:
    return await claim_message(
        session,
        tenant_id=tenant_id,
        channel_id=CHANNEL,
        message_id=message_id,
        owner_key=me,
        mode=mode,
        **more,
    )


@pytest.fixture
async def tenant_id(db_session: AsyncSession) -> UUID:
    return (await make_tenant(db_session)).id


# --- Claims -----------------------------------------------------------------------------


async def test_a_live_writer_claims_a_new_message(
    db_session: AsyncSession, tenant_id: UUID
) -> None:
    me = await _process(db_session, "W")
    assert await _claim(db_session, tenant_id, "1", me, "writer") is MessageClaim.NEW
    assert await _row(db_session, "1") == (False, None, False, me)


@pytest.mark.parametrize("silent_for_s", [LONG_DEAD_S, None], ids=["silent", "stopped"])
async def test_a_writer_others_count_as_dead_leaves_the_message_waiting(
    db_session: AsyncSession, tenant_id: UUID, silent_for_s: float | None
) -> None:
    me = await register_process(
        db_session, platform="discord", mode="writer", silent_for_s=silent_for_s
    )
    assert await _claim(db_session, tenant_id, "1", me, "writer") is None
    assert await _row(db_session, "1") == (False, None, False, me), "the next process finds it"
    assert await _registration(db_session, me) == ("discord", "writer", silent_for_s is None)


async def test_a_message_kept_by_a_forgotten_writer_names_a_stopped_one(
    db_session: AsyncSession, tenant_id: UUID
) -> None:
    me = new_owner_key()
    await _beat_like_an_old_release(db_session, me)  # its other heartbeat is no registration
    assert await _claim(db_session, tenant_id, "1", me, "writer") is None
    assert await _row(db_session, "1") == (False, None, False, me)
    assert await _registration(db_session, me) == ("discord", "writer", True)
    assert not await beat_worker(db_session, owner_key=me, silent_for_s=180), "nothing revives it"


async def test_a_writer_that_may_not_act_any_more_keeps_a_new_message_waiting(
    db_session: AsyncSession, tenant_id: UUID
) -> None:
    me = await _process(db_session, "W")
    claimed = await _claim(db_session, tenant_id, "1", me, "writer", may_act=lambda: False)
    assert claimed is None
    assert await _row(db_session, "1") == (False, None, False, me)


async def test_a_writer_that_may_not_act_leaves_a_dead_ones_message_to_others(
    db_session: AsyncSession, tenant_id: UUID
) -> None:
    dead, me = await _process(db_session, "w"), await _process(db_session, "W")
    await _put(db_session, tenant_id, "1", dead)
    assert await _claim(db_session, tenant_id, "1", me, "writer", may_act=lambda: False) is None
    assert await _row(db_session, "1") == (False, None, False, dead)


async def test_a_reader_claims_however_old_its_heartbeat_is(
    db_session: AsyncSession, tenant_id: UUID
) -> None:
    for message_id, who in (("1", "r"), ("2", "o")):
        me = await _process(db_session, who)
        assert await _claim(db_session, tenant_id, message_id, me, "reader") is MessageClaim.NEW
        assert await _row(db_session, message_id) == (False, None, False, me)


@pytest.mark.parametrize("mode", ["reader", "writer"])
@pytest.mark.parametrize("left_by", ["o", "r"])
async def test_what_a_dead_reader_left_is_taken_over_clean(
    db_session: AsyncSession, tenant_id: UUID, left_by: str, mode: Mode
) -> None:
    dead, me = await _process(db_session, left_by), await _process(db_session, mode[0].upper())
    await _put(
        db_session,
        tenant_id,
        "1",
        dead,
        ending="failed",
        offered_intent_id=uuid4(),
        pass_seen_at=datetime.now(UTC),
    )
    assert await _claim(db_session, tenant_id, "1", me, mode) is MessageClaim.RECLAIMED
    row = await _full(db_session, "1")
    assert (row["handled"], row["owner_key"]) == (False, me)
    assert {name: row[name] for name in CLEARED} == dict.fromkeys(CLEARED)


@pytest.mark.parametrize("left_by", ["o", "r"])
@pytest.mark.parametrize("column", ["shown_at", "picker_id"])
async def test_a_reader_does_not_answer_what_was_told_or_waits_for_a_pick(
    db_session: AsyncSession, tenant_id: UUID, left_by: str, column: str
) -> None:
    """An old release can reopen a message after its sender was told that it failed."""
    dead, me = await _process(db_session, left_by), await _process(db_session, "R")
    given: Any = datetime.now(UTC) if column == "shown_at" else uuid4()
    await _put(db_session, tenant_id, "1", dead, **{column: given})
    before = await _full(db_session, "1")
    assert await _claim(db_session, tenant_id, "1", me, "reader") is None
    assert await _full(db_session, "1") == before


@pytest.mark.parametrize(
    ("mode", "marked", "taken"),
    [("reader", False, False), ("writer", False, True), ("writer", True, False)],
)
async def test_only_a_writer_runs_what_a_dead_writer_left_unoffered(
    db_session: AsyncSession, tenant_id: UUID, mode: Mode, marked: bool, taken: bool
) -> None:
    dead, me = await _process(db_session, "w"), await _process(db_session, mode[0].upper())
    offer = uuid4() if marked else None
    await _put(db_session, tenant_id, "1", dead, offered_intent_id=offer)
    claimed = await _claim(db_session, tenant_id, "1", me, mode)
    assert claimed is (MessageClaim.RECLAIMED if taken else None)
    row = await _full(db_session, "1")
    assert (row["owner_key"], row["offered_intent_id"]) == (me if taken else dead, offer)


@pytest.mark.parametrize(
    ("row", "claimed"),
    [
        ({}, MessageClaim.RECLAIMED),
        ({"offered_intent_id": uuid4()}, None),
        ({"picker_id": uuid4()}, None),
        ({"handled": True}, None),
    ],
    ids=["waiting", "offered", "picking", "handled"],
)
async def test_a_writer_resumes_only_its_plain_waiting_message(
    db_session: AsyncSession, tenant_id: UUID, row: dict[str, Any], claimed: MessageClaim | None
) -> None:
    me = await _process(db_session, "W")
    await _put(db_session, tenant_id, "1", me, **row)
    assert await _claim(db_session, tenant_id, "1", me, "writer", resume_owned=True) is claimed
    assert await _claim(db_session, tenant_id, "1", me, "writer") is None, "a repeat is no resume"


async def test_an_opening_mention_waiting_in_its_own_thread_is_resumed_by_a_writer(
    db_session: AsyncSession, tenant_id: UUID
) -> None:
    await new_thread_session(
        db_session, tenant_id=tenant_id, thread_id="1", account_id=uuid4(), ma_session_id="sesn_1"
    )
    writer, reader = await _process(db_session, "W"), await _process(db_session, "R")
    await _put(db_session, tenant_id, "1", writer)
    resumed = await _claim(db_session, tenant_id, "1", writer, "writer", resume_owned=True)
    assert resumed is MessageClaim.RECLAIMED
    await db_session.execute(
        text("UPDATE discord_message_admissions SET owner_key = :me"), {"me": reader}
    )
    assert await _claim(db_session, tenant_id, "1", reader, "reader", resume_owned=True) is None


async def test_a_message_has_a_row_only_once_a_claim_let_it_pass(
    db_session: AsyncSession, tenant_id: UUID
) -> None:
    other = (await make_tenant(db_session, workspace_id="other")).id
    await _put(db_session, tenant_id, "1", new_owner_key())
    for tenant, message_id, routed in (
        (tenant_id, "1", True),
        (tenant_id, "2", False),
        (other, "1", False),
    ):
        found = await routed_as_chat(db_session, tenant_id=tenant, message_id=message_id)
        assert found is routed


# --- Claims that race -------------------------------------------------------------------


async def _insert_and_wait(session: AsyncSession, tenant_id: UUID, owner: int) -> None:
    await _put(session, tenant_id, "1", owner)


@pytest.fixture
def three_sessions(
    db_committing_engine: AsyncEngine, db_clean: None
) -> async_sessionmaker[AsyncSession]:
    """For the two sides of a race and whoever watches them wait."""
    return async_sessionmaker(db_committing_engine, expire_on_commit=False)


async def _committed_tenant(sessions: async_sessionmaker[AsyncSession]) -> UUID:
    async with sessions.begin() as session:
        return (await make_tenant(session)).id


async def test_a_writer_stopped_while_its_claim_waits_keeps_the_row_but_does_not_run_it(
    three_sessions: async_sessionmaker[AsyncSession],
) -> None:
    sessions = three_sessions
    tenant_id = await _committed_tenant(sessions)
    async with sessions.begin() as session:
        me = await _process(session, "W")

    async def stop_then_give_up(holder: AsyncSession) -> None:
        async with sessions.begin() as session:
            await stop_worker(session, owner_key=me)
        await holder.rollback()

    claimed = await run_behind(
        sessions,
        hold=lambda holder: _insert_and_wait(holder, tenant_id, new_owner_key()),
        run=lambda session: _claim(session, tenant_id, "1", me, "writer"),
        meanwhile=stop_then_give_up,
    )
    assert claimed is None
    async with sessions() as session:
        assert await _row(session, "1") == (False, None, False, me)


@pytest.mark.parametrize("first_commits", [True, False])
async def test_asking_again_waits_for_the_claim_whose_answer_was_lost(
    three_sessions: async_sessionmaker[AsyncSession], first_commits: bool
) -> None:
    sessions = three_sessions
    tenant_id = await _committed_tenant(sessions)
    async with sessions.begin() as session:
        me = await _process(session, "W")

    async def give_up(holder: AsyncSession) -> None:
        if not first_commits:
            await holder.rollback()

    again = await run_behind(
        sessions,
        hold=lambda holder: _claim(holder, tenant_id, "1", me, "writer"),
        run=lambda session: _claim(session, tenant_id, "1", me, "writer"),
        meanwhile=give_up,
    )
    assert again is (None if first_commits else MessageClaim.NEW)


async def test_a_prune_waits_for_the_registration_a_claim_pinned(
    three_sessions: async_sessionmaker[AsyncSession],
) -> None:
    sessions = three_sessions
    tenant_id = await _committed_tenant(sessions)
    async with sessions.begin() as session:
        me = await _process(session, "w")
    removed = await run_behind(
        sessions,
        hold=lambda holder: _claim(holder, tenant_id, "1", me, "writer"),
        run=lambda session: prune_workers(session, platform="discord", rows=DISCORD_ROWS),
    )
    assert removed == 0
    async with sessions() as session:
        assert await _registration(session, me) == ("discord", "writer", False)
        assert await _row(session, "1") == (False, None, False, me)


async def test_a_claim_that_waits_for_its_own_registration_to_be_pruned(
    three_sessions: async_sessionmaker[AsyncSession],
) -> None:
    sessions = three_sessions
    tenant_id = await _committed_tenant(sessions)
    async with sessions.begin() as session:
        me = await _process(session, "w")
    claimed = await run_behind(
        sessions,
        hold=lambda holder: prune_workers(holder, platform="discord", rows=DISCORD_ROWS),
        run=lambda session: _claim(session, tenant_id, "1", me, "writer"),
    )
    assert claimed is None
    async with sessions.begin() as session:
        assert await _registration(session, me) == ("discord", "writer", True)
        assert not await beat_worker(session, owner_key=me, silent_for_s=180)
        assert await prune_workers(session, platform="discord", rows=DISCORD_ROWS) == 0
        reader = await _process(session, "R")
        [owed] = await scan(session, DISCORD_ROWS, scope=true(), me=reader, window_s=600)
        assert (owed.key, owed.waiting, owed.owner_writer) == ((tenant_id, "1"), True, True)


# --- Finishing and reopening -------------------------------------------------------------


async def test_finishing_changes_only_the_callers_own_rows(
    db_session: AsyncSession, tenant_id: UUID
) -> None:
    me, successor = new_owner_key(), new_owner_key()
    await _put(db_session, tenant_id, "1", me)
    await _put(db_session, tenant_id, "2", successor)
    await finish_messages(db_session, tenant_id=tenant_id, message_ids=("2", "1"), owner_key=me)
    assert await _row(db_session, "1") == (True, None, False, me)
    assert await _row(db_session, "2") == (False, None, False, successor)


@pytest.mark.parametrize(
    ("row", "reopened"),
    [
        ({"handled": True, "ending": "card"}, True),
        ({"handled": True}, True),
        ({"handled": True, "ending": "failed"}, False),
        ({"handled": True, "ending": "taken"}, False),
        ({"offered_intent_id": uuid4()}, False),
    ],
    ids=["at its card", "by a reader", "failed", "taken", "waiting"],
)
async def test_a_card_that_was_never_posted_reopens_only_its_own_messages(
    db_session: AsyncSession, tenant_id: UUID, row: dict[str, Any], reopened: bool
) -> None:
    owner = new_owner_key()
    intent = await _intent(db_session, tenant_id, "retired")
    await _put(db_session, tenant_id, "1", owner, turn_card_intent_id=intent, **row)
    before = await _full(db_session, "1")
    await release_unposted_messages(db_session, intent_id=intent)
    after = await _full(db_session, "1")
    if not reopened:
        assert after == before
        return
    assert (after["handled"], after["owner_key"]) == (False, owner)
    assert {name: after[name] for name in CLEARED} == dict.fromkeys(CLEARED)
    assert await has_released_messages(db_session, intent_ids=(uuid4(), intent))


_BY_ITS_CARD = {"handled": True, "ending": "card"}
_TOLD = {"handled": True, "ending": "failed", "shown_at": datetime(2026, 1, 1, tzinfo=UTC)}


@pytest.mark.parametrize(
    ("row", "card", "open_"),
    [
        ({}, None, True),
        ({"handled": True, "ending": "failed"}, None, True),
        (_BY_ITS_CARD, "prepared", True),
        (_TOLD, "prepared", True),
        ({"handled": True}, "prepared", True),
        (_BY_ITS_CARD, "posted", False),
        (_TOLD, "retired", False),
        ({"handled": True}, None, False),
    ],
    ids=[
        "waiting",
        "failed, not told",
        "its card may not be up",
        "told, its card may not be up",
        "a reader's card may not be up",
        "answered",
        "told",
        "finished by a reader",
    ],
)
async def test_the_documented_query_counts_what_an_older_release_would_lose_or_repeat(
    db_session: AsyncSession, tenant_id: UUID, row: dict[str, Any], card: str | None, open_: bool
) -> None:
    page = (Path(__file__).parents[4] / "docs/discord-restarts.md").read_text()
    [query] = re.findall(r"```sql\n(.*?)```", page, re.DOTALL)
    intent = None if card is None else await _intent(db_session, tenant_id, card)
    await _put(db_session, tenant_id, "1", new_owner_key(), turn_card_intent_id=intent, **row)
    assert await db_session.scalar(text(query)) == int(open_)


# --- Pruning ------------------------------------------------------------------------------

HOUR = timedelta(minutes=61)
DAY = timedelta(hours=24)
MINUTE = timedelta(minutes=1)


async def _prune(session: AsyncSession, tenant_id: UUID, *, departed: bool = False) -> Pruned:
    cutoff = datetime.now(UTC) - timedelta(minutes=60)
    return await prune_old_messages(session, tenant_id=tenant_id, cutoff=cutoff, departed=departed)


async def _anchor(session: AsyncSession, tenant_id: UUID) -> None:
    """The channel's oldest row, which every prune keeps."""
    await _put(session, tenant_id, "0", 1, age=timedelta(days=9), handled=True)


@pytest.mark.parametrize(
    ("owner", "intent", "row", "kept"),
    [
        ("w", "posted", {"handled": True, "ending": "card"}, False),
        ("w", None, {"handled": True, "ending": "card"}, False),
        ("w", "retired", {"handled": True, "ending": "card"}, False),
        ("W", None, {"handled": True, "ending": "failed", "shown_at": datetime.now(UTC)}, False),
        ("w", None, {"handled": True, "ending": "expired"}, False),
        ("w", None, {"handled": True, "ending": "taken"}, False),
        ("o", None, {"handled": True}, False),
        ("o", None, {}, False),
        ("r", None, {}, False),
        ("O", None, {}, True),
        ("w", "prepared", {"handled": True, "ending": "card"}, True),
        ("w", None, {"handled": True, "ending": "failed"}, True),
        ("w", None, {"handled": True, "ending": "refused"}, True),
        ("w", None, {}, True),
    ],
)
async def test_an_hour_later_only_what_is_settled_goes(
    db_session: AsyncSession,
    tenant_id: UUID,
    owner: str,
    intent: str | None,
    row: dict[str, Any],
    kept: bool,
) -> None:
    await _anchor(db_session, tenant_id)
    link = None if intent is None else await _intent(db_session, tenant_id, intent)
    key = await _process(db_session, owner)
    await _put(db_session, tenant_id, "1", key, age=HOUR, turn_card_intent_id=link, **row)
    pruned = await _prune(db_session, tenant_id)
    assert pruned == Pruned(deleted=0 if kept else 1, debts=0, reopened=0)
    assert await _ids(db_session) == ({"0", "1"} if kept else {"0"})


async def test_a_card_that_may_never_have_been_posted_keeps_its_message_for_recovery(
    db_session: AsyncSession, tenant_id: UUID
) -> None:
    await _anchor(db_session, tenant_id)
    dead, intent = await _process(db_session, "w"), await _intent(db_session, tenant_id, "prepared")
    await _put(
        db_session,
        tenant_id,
        "1",
        dead,
        age=HOUR,
        handled=True,
        ending="card",
        turn_card_intent_id=intent,
    )
    await _prune(db_session, tenant_id)
    await db_session.execute(text("UPDATE turn_card_intents SET status = 'retired'"))
    await release_unposted_messages(db_session, intent_id=intent)
    assert await _row(db_session, "1") == (False, None, False, dead)


DEBTS = pytest.mark.parametrize(
    "row", [{}, {"handled": True, "ending": "failed"}], ids=["waiting", "untold"]
)


@DEBTS
@pytest.mark.parametrize(
    ("owner", "age", "departed", "gone"),
    [
        ("w", DAY - MINUTE, True, False),
        ("w", DAY + MINUTE, True, True),
        ("w", DAY + HOUR, False, False),
        ("W", DAY + HOUR, True, False),
    ],
    ids=["too young", "given up", "still a member", "owner alive"],
)
async def test_a_debt_goes_only_with_its_server_its_process_and_a_day(
    db_session: AsyncSession,
    tenant_id: UUID,
    row: dict[str, Any],
    owner: str,
    age: timedelta,
    departed: bool,
    gone: bool,
) -> None:
    await _anchor(db_session, tenant_id)
    await _put(db_session, tenant_id, "1", await _process(db_session, owner), age=age, **row)
    pruned = await _prune(db_session, tenant_id, departed=departed)
    assert pruned == (Pruned(1, 1, 0) if gone else Pruned(0, 0, 0))
    assert await _ids(db_session) == ({"0"} if gone else {"0", "1"})


@DEBTS
@pytest.mark.parametrize("departed", [True, False])
async def test_a_debt_that_marks_how_far_the_ledger_goes_expires_in_place(
    db_session: AsyncSession, tenant_id: UUID, row: dict[str, Any], departed: bool
) -> None:
    dead = await _process(db_session, "w")
    await _put(db_session, tenant_id, "1", dead, age=DAY + MINUTE, **row)
    before = await _full(db_session, "1")
    window = {"cutoff": datetime.now(UTC) - timedelta(days=2), "limit": 9}
    channels = await replay_channels(db_session, tenant_id=tenant_id, **window)  # pyright: ignore[reportArgumentType]

    pruned = await _prune(db_session, tenant_id, departed=departed)

    after = await _full(db_session, "1")
    assert await replay_channels(db_session, tenant_id=tenant_id, **window) == channels  # pyright: ignore[reportArgumentType]
    if not departed:
        assert (pruned, after) == (Pruned(0, 0, 0), before)
        return
    assert pruned == Pruned(deleted=0, debts=1, reopened=0)
    assert await _row(db_session, "1") == (True, "expired", False, dead)
    assert after["created_at"] == before["created_at"]


async def test_a_decided_message_ages_from_its_decision(
    db_session: AsyncSession, tenant_id: UUID
) -> None:
    await _anchor(db_session, tenant_id)
    me = await _process(db_session, "W")
    await _put(
        db_session, tenant_id, "1", me, age=HOUR, decided=MINUTE, handled=True, ending="taken"
    )
    assert await _prune(db_session, tenant_id) == Pruned(0, 0, 0)


async def test_a_failure_an_old_release_reopened_after_its_notice_goes_after_an_hour(
    db_session: AsyncSession, tenant_id: UUID
) -> None:
    await _anchor(db_session, tenant_id)
    dead, shown = await _process(db_session, "w"), datetime.now(UTC) - HOUR
    await _put(db_session, tenant_id, "1", dead, age=HOUR, ending="failed", shown_at=shown)
    assert await _prune(db_session, tenant_id) == Pruned(deleted=1, debts=0, reopened=1)


async def test_a_prune_leaves_a_row_another_transaction_holds(
    three_sessions: async_sessionmaker[AsyncSession],
) -> None:
    sessions = three_sessions
    tenant_id = await _committed_tenant(sessions)
    async with sessions.begin() as session:
        await _anchor(session, tenant_id)
        for message_id in ("1", "2"):
            await _put(session, tenant_id, message_id, 1, age=HOUR)
    async with sessions() as holder, sessions() as pruner:
        await finish_messages(holder, tenant_id=tenant_id, message_ids=("1",), owner_key=1)
        async with hang_limit("the prune"):
            assert await _prune(pruner, tenant_id) == Pruned(1, 0, 0)
        await pruner.commit()
        await holder.commit()
    async with sessions() as session:
        assert await _ids(session) == {"0", "1"}


async def _parameters(
    session: AsyncSession, engine: AsyncEngine, ids: Collection[str], tenant_id: UUID
) -> list[int]:
    """How many values each statement binds when it is given `ids`."""
    counts: list[int] = []

    def record(_c: object, _cur: object, _sql: str, values: Any, *_more: object) -> None:
        counts.append(len(values))

    event.listen(engine.sync_engine, "before_cursor_execute", record)
    try:
        await finish_messages(session, tenant_id=tenant_id, message_ids=ids, owner_key=5)
        await has_released_messages(session, intent_ids=[uuid4() for _ in ids])
        await _prune(session, tenant_id)
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", record)
    return counts


async def test_no_statement_grows_with_the_number_of_messages(
    committing_sessionmaker: async_sessionmaker[AsyncSession], db_engine: AsyncEngine
) -> None:
    counts: list[list[int]] = []
    tenant_id = await _committed_tenant(committing_sessionmaker)
    for size in (1, 5000):
        async with committing_sessionmaker.begin() as session:
            await session.execute(text("DELETE FROM discord_message_admissions"))
            await session.execute(
                text(
                    "INSERT INTO discord_message_admissions "
                    "(tenant_id, message_id, channel_id, owner_key, handled, created_at) "
                    "SELECT :tenant, n::text, '100', n, false, clock_timestamp() - interval '2 h' "
                    "FROM generate_series(0, CAST(:size AS int)) n"
                ),
                {"tenant": tenant_id, "size": size},
            )
            ids = [str(n) for n in range(size)]
            counts.append(await _parameters(session, db_engine, ids, tenant_id))
            assert await _ids(session) == {"0"}, "only the channel's oldest row is left"
    assert counts[0] == counts[1]


# --- The shared transitions, over this table -----------------------------------------------


async def test_the_shared_transitions_work_over_this_table(
    db_session: AsyncSession, tenant_id: UUID
) -> None:
    me, dead = await _process(db_session, "W"), await _process(db_session, "w")
    offer, intent = uuid4(), await _intent(db_session, tenant_id, "prepared")

    async def after(message_id: str) -> tuple[bool, str | None, bool]:
        return (await _row(db_session, message_id))[:3]

    for message_id in ("1", "2", "3", "4", "5"):
        await _put(db_session, tenant_id, message_id, me)
    await _put(db_session, tenant_id, "6", dead, handled=True, ending="failed")
    one, two, three, four, five, six = (discord_key(tenant_id, n) for n in range(1, 7))

    assert await decide(db_session, DISCORD_ROWS, [one], me=me, ending="refused") == [one]
    assert await after("1") == (True, "refused", False)
    assert await confirm(db_session, DISCORD_ROWS, [one], me=me) == [one]
    assert await after("1") == (True, "refused", True)

    assert await decide_at_card(db_session, DISCORD_ROWS, [one, two], me=me, intent_id=intent) == {
        one
    }, "all of a turn's messages or none"
    assert await after("2") == (False, None, False)
    assert not await decide_at_card(db_session, DISCORD_ROWS, [two, three], me=me, intent_id=intent)
    assert (await _full(db_session, "2"))["turn_card_intent_id"] == intent

    assert await reserve_offer(db_session, DISCORD_ROWS, four, me=me, intent_id=offer)
    assert await clear_offer(db_session, DISCORD_ROWS, four, me=me, intent_id=offer)
    assert await reserve_offer(db_session, DISCORD_ROWS, four, me=me, intent_id=offer)
    assert await record_taken(db_session, DISCORD_ROWS, four, intent_id=offer)
    assert await after("4") == (True, "taken", False)

    failed = await live_failure(db_session, DISCORD_ROWS, [two, three, five], me=me)
    assert sorted(failed.decided) == [two, three, five]
    assert await after("5") == (True, "failed", False)

    assert await adopt(db_session, DISCORD_ROWS, [six], me=me, owner=dead) == [six]
    [*_, last] = await scan(db_session, DISCORD_ROWS, scope=true(), me=me, window_s=600)
    assert last.extra == {"channel_id": CHANNEL}
