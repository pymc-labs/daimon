"""Teams admissions against a real database: once per message, across processes."""

import asyncio
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, nullcontext
from datetime import UTC, datetime, timedelta
from secrets import randbits
from typing import cast

import pytest
from daimon.core._models import TeamsMessageAdmission
from daimon.core.stores.message_endings import MessageRows
from daimon.core.stores.message_workers import (
    beat_worker,
    prune_workers,
    register_worker,
    stop_worker,
)
from daimon.core.stores.teams_message_admissions import (
    ReclaimedRows,
    claim_teams_message,
    count_teams_messages_for_user,
    finish_teams_messages,
    forget_teams_messages_for_user,
    list_unhandled_teams_messages,
    mark_restart_notice,
    prune_teams_messages,
    reclaim_teams_messages,
    record_settled_teams_message,
)
from daimon.core.stores.worker_ownership import owner_is_alive
from daimon.testing.factories import make_tenant
from daimon.testing.hang_limit import hang_limit
from pydantic import JsonValue
from sqlalchemy import Table, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from ..conftest import wait_for_pg_blocker
from .row_lock_race import backend, run_behind

CHANNEL = "19:abc@thread.tacv2"
NOW = datetime(2026, 1, 1, tzinfo=UTC)


async def _claim(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    owner: int,
    message_id: str = "1",
    *,
    payload: bool = True,
    user_id: str = "u-9",
    conversation: str | None = None,
) -> bool:
    """A claim by a process that registers with its first one and lives until `_exits`."""
    await register_worker(session, owner_key=owner, platform="teams", mode="reader")
    return await claim_teams_message(
        session,
        tenant_id=tenant_id,
        channel_id=CHANNEL,
        message_id=message_id,
        conversation_id=conversation or f"{CHANNEL};messageid={message_id}",
        owner_key=owner,
        sent_at=NOW,
        user_id=user_id if payload else None,
        message={"text": "hi"} if payload else None,
    )


async def _exits(session: AsyncSession, *owners: int) -> None:
    for owner in owners:
        await stop_worker(session, owner_key=owner)


async def _reclaim(session: AsyncSession, tenant_id: uuid.UUID, owner: int) -> ReclaimedRows:
    """What `owner` takes, whatever the registry says about it."""
    now = datetime.now(UTC)
    return await reclaim_teams_messages(
        session,
        tenant_id=tenant_id,
        owner_key=owner,
        replay_after=now - timedelta(minutes=10),
        horizon=now - timedelta(days=1),
    )


async def _starts(session: AsyncSession, owner: int) -> None:
    await register_worker(session, owner_key=owner, platform="teams", mode="reader")


async def _finish(session: AsyncSession, tenant_id: uuid.UUID, owner: int, *ids: str) -> set[str]:
    return await finish_teams_messages(
        session, tenant_id=tenant_id, channel_id=CHANNEL, message_ids=ids or ("1",), owner_key=owner
    )


@asynccontextmanager
async def _alive(engine: AsyncEngine, owner: int) -> AsyncIterator[None]:
    """A running process: it holds its owner lock on its own connection."""
    async with async_sessionmaker(engine)() as holder:
        await holder.execute(text("SELECT pg_advisory_lock(:key)"), {"key": owner})
        try:
            yield
        finally:
            await holder.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": owner})


async def _age(session: AsyncSession, by: timedelta) -> None:
    await session.execute(
        update(TeamsMessageAdmission).values(created_at=TeamsMessageAdmission.created_at - by)
    )
    await session.commit()


async def test_two_processes_admit_a_message_once_and_redeliveries_never(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine
) -> None:
    """A Bot Framework and a Graph delivery of one message race: one wins, then none."""
    factory = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    await db_session.commit()
    a, b = randbits(30), randbits(30) + 2**31

    async def worker(owner: int) -> bool:
        async with factory.begin() as session:
            return await _claim(session, tenant.id, owner)

    async with _alive(db_nullpool_engine, a), _alive(db_nullpool_engine, b):
        won = await asyncio.gather(worker(a), worker(b))
        assert sorted(won) == [False, True], "exactly one process admits the message"
        assert not await worker(a) and not await worker(b), "a redelivery is refused"
    winner = a if won[0] else b
    async with factory.begin() as session:
        assert await _finish(session, tenant.id, winner), "the winner finishes it"
    assert not await worker(randbits(30)), "a handled message is never admitted again"


async def test_an_unhandled_message_is_reclaimed_only_once_its_process_exits(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    old, new = randbits(30), randbits(30) + 2**31
    await _starts(db_session, new)

    async with _alive(db_nullpool_engine, old):
        assert await _claim(db_session, tenant.id, old)
        await _exits(db_session, old)
        await db_session.commit()
        live = await _reclaim(db_session, tenant.id, new)
        assert live.replay == [] and live.stale == [], "a live owner keeps its message"
        assert not await _claim(db_session, tenant.id, new), "nor can a redelivery take it"
        await db_session.commit()

    taken = await _reclaim(db_session, tenant.id, new)
    await db_session.commit()
    assert [row.message for row in taken.replay] == [{"text": "hi"}], "the payload replays"
    third = randbits(30) + 2**32
    await _starts(db_session, third)
    again = await _reclaim(db_session, tenant.id, third)
    assert again.replay == [], "another boot gets nothing while the reclaimer runs"
    assert not await _finish(db_session, tenant.id, old), "the exited owner lost its fence"
    assert await _finish(db_session, tenant.id, new), "the reclaimer holds it now"


async def test_a_stale_message_is_handled_before_anyone_is_told(
    db_session: AsyncSession,
) -> None:
    """A lost 'send it again' is never repeated: the row is closed as it is taken."""
    tenant = await make_tenant(db_session)
    dead, one, two = randbits(30), randbits(30) + 2**31, randbits(30) + 2**32
    assert await _claim(db_session, tenant.id, dead)
    await _exits(db_session, dead)
    await _age(db_session, timedelta(minutes=30))
    for owner in (one, two):
        await _starts(db_session, owner)

    first = await _reclaim(db_session, tenant.id, one)
    await _exits(db_session, one)
    second = await _reclaim(db_session, tenant.id, two)

    assert [row.message_id for row in first.stale] == ["1"], "the stale row is taken once"
    assert first.replay == [] and second.stale == [], "and never again, nor replayed"


async def test_the_restart_notice_is_marked_once_per_chat(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    owner = randbits(30)
    chat = f"{CHANNEL};messageid=0"
    for message_id in ("1", "2", "3"):
        assert await _claim(db_session, tenant.id, owner, message_id, conversation=chat)

    async def mark(*ids: str) -> bool:
        return await mark_restart_notice(
            db_session,
            tenant_id=tenant.id,
            channel_id=CHANNEL,
            conversation_id=chat,
            message_ids=ids,
            owner_key=owner,
        )

    assert await mark("1", "2"), "the first drain owes the notice"
    assert not await mark("1", "2"), "a second drain does not"
    assert not await mark("3"), "nor a message joining a chat already told"
    assert await _finish(db_session, tenant.id, owner, "1", "2", "3")
    assert await _claim(db_session, tenant.id, owner, "4", conversation=chat)
    assert await mark("4"), "once the chat's held messages ran, a later one owes its own"


async def test_a_reclaimed_message_owes_its_new_owners_drain_a_notice(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    dead, new = randbits(30), randbits(30) + 2**31
    chat = f"{CHANNEL};messageid=0"
    for message_id in ("1", "2"):
        assert await _claim(db_session, tenant.id, dead, message_id, conversation=chat)

    async def mark(owner: int, *ids: str) -> bool:
        return await mark_restart_notice(
            db_session,
            tenant_id=tenant.id,
            channel_id=CHANNEL,
            conversation_id=chat,
            message_ids=ids,
            owner_key=owner,
        )

    assert await mark(dead, "1", "2"), "the exiting process told the chat"
    await _exits(db_session, dead)
    await _starts(db_session, new)
    taken = await _reclaim(db_session, tenant.id, new)
    assert [row.message_id for row in taken.replay] == ["1", "2"]
    assert await mark(new, "1", "2"), "a boot's reclaim owes its own drain the notice"

    await _exits(db_session, new)
    other = randbits(30) + 2**32
    assert await _claim(db_session, tenant.id, other, "2", conversation=chat), "a redelivery"
    assert await mark(other, "2"), "taken by a redelivery, it is owed one again"


async def test_a_batch_fence_finishes_its_own_rows_and_leaves_another_owners(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    owner, other = randbits(30), randbits(30) + 2**31
    assert await _claim(db_session, tenant.id, owner, "1")
    assert await _claim(db_session, tenant.id, other, "2")

    held = await _finish(db_session, tenant.id, owner, "1", "2", "form")

    assert held == {"1", "form"}, "its own row and a rowless form submit, not the other's"
    unhandled = await list_unhandled_teams_messages(
        db_session, tenant_id=tenant.id, channel_id=CHANNEL, message_ids=("1", "2"), owner_key=other
    )
    assert unhandled == {"2"}, "the other owner's row is left as it was"


async def test_a_message_answered_at_once_keeps_no_payload(db_session: AsyncSession) -> None:
    """Participation and refusals store a receipt only: nothing for a restart to replay."""
    tenant = await make_tenant(db_session)
    first, taker = randbits(30), randbits(30) + 2**31
    assert await _claim(db_session, tenant.id, first, payload=False)
    await _exits(db_session, first)
    await _starts(db_session, taker)
    taken = await _reclaim(db_session, tenant.id, taker)
    assert taken.replay == [] and taken.stale == [], "a receipt is already handled"


async def test_prune_keeps_recent_rows_and_a_live_owners(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    me, live, dead = randbits(30), randbits(30) + 2**31, randbits(30) + 2**32
    async with _alive(db_nullpool_engine, live):
        assert await _claim(db_session, tenant.id, me, "handled", payload=False)
        assert await _claim(db_session, tenant.id, live, "live")
        assert await _claim(db_session, tenant.id, dead, "dead")
        await _exits(db_session, live, dead)
        await _age(db_session, timedelta(days=2))
        assert await _claim(db_session, tenant.id, me, "recent", payload=False)
        await db_session.commit()

        pruned = await prune_teams_messages(
            db_session,
            tenant_id=tenant.id,
            before=datetime.now(UTC) - timedelta(days=1),
            owner_key=me,
        )
        await db_session.commit()

        assert pruned == 2, "the old receipt and the dead owner's row go"
        assert not await _claim(db_session, tenant.id, me, "recent"), "a recent receipt stays"
        assert not await _claim(db_session, tenant.id, me, "live"), "a live owner's row stays"


async def test_a_persons_rows_are_forgotten_but_keep_their_key(db_session: AsyncSession) -> None:
    """A purge leaves a content-free receipt, or a catch-up would run the message again."""
    tenant = await make_tenant(db_session)
    owner = randbits(30)
    assert await _claim(db_session, tenant.id, owner, "1", user_id="u-1")
    assert await _claim(db_session, tenant.id, owner, "2", user_id="u-2")

    counted = await count_teams_messages_for_user(db_session, tenant_id=tenant.id, user_id="u-1")
    forgotten = await forget_teams_messages_for_user(db_session, tenant_id=tenant.id, user_id="u-1")

    assert (counted, forgotten) == (1, 1), "only that person's row, counted as cleared"
    assert await count_teams_messages_for_user(db_session, tenant_id=tenant.id, user_id="u-1") == 0
    assert await forget_teams_messages_for_user(db_session, tenant_id=tenant.id, user_id="u-1") == 0
    forgotten_row = await db_session.get(TeamsMessageAdmission, (tenant.id, CHANNEL, "1"))
    assert forgotten_row is not None, "the row stays"
    assert (forgotten_row.user_id, forgotten_row.message, forgotten_row.handled) == (
        None,
        None,
        True,
    ), "with no person, no words, and nothing left to replay"
    other = await db_session.get(TeamsMessageAdmission, (tenant.id, CHANNEL, "2"))
    assert other is not None and other.user_id == "u-2" and other.message is not None
    assert not await _claim(db_session, tenant.id, owner + 1, "1"), (
        "the message is not admitted again"
    )
    assert not await _claim(db_session, tenant.id, owner + 1, "1", user_id="u-1")


async def test_a_message_for_a_tenant_not_yet_provisioned_is_let_through(
    db_session: AsyncSession,
) -> None:
    """No receipt can be kept; admission refuses the message instead."""
    assert await _claim(db_session, uuid.uuid4(), randbits(30)), "not refused as a duplicate"


ME, GONE, LATER = 2**40 + 1, 2**40 + 2, 2**40 + 3
MESSAGE: dict[str, JsonValue] = {"text": "hi"}


async def _claim_as_is(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    owner: int = ME,
    *,
    message_id: str = "1",
    message: dict[str, JsonValue] | None = MESSAGE,
) -> bool:
    """The claim as production makes it: whatever the registry says about `owner`."""
    return await claim_teams_message(
        session,
        tenant_id=tenant_id,
        channel_id=CHANNEL,
        message_id=message_id,
        conversation_id=CHANNEL,
        owner_key=owner,
        sent_at=NOW,
        message=message,
    )


async def _register(session: AsyncSession, *, silent_for: int | None = 0) -> None:
    """Register ME, last seen `silent_for` seconds ago; None is a clean stop."""
    await register_worker(session, owner_key=ME, platform="teams", mode="reader")
    await session.execute(
        text(
            "UPDATE message_workers SET last_seen_at = "
            "clock_timestamp() - CAST(:age AS integer) * interval '1 second' WHERE owner_key = :key"
        ),
        {"age": silent_for, "key": ME},
    )


async def _owner(session: AsyncSession) -> tuple[int, bool] | None:
    row = (
        await session.execute(
            text("SELECT owner_key, notice_sent FROM teams_message_admissions WHERE NOT handled")
        )
    ).one_or_none()
    return None if row is None else (row[0], row[1])


@pytest.mark.parametrize("taken", [False, True], ids=["new-message", "dead-owners-message"])
@pytest.mark.parametrize(
    ("fenced", "expected_claim", "owner_after_takeover_attempt"),
    [
        ("unregistered", False, (GONE, True)),
        ("stopped", False, (GONE, True)),
        ("silent", False, (GONE, True)),
        ("recent", True, (ME, False)),
    ],
)
async def test_only_a_process_that_counts_as_alive_claims(
    db_session: AsyncSession,
    fenced: str,
    expected_claim: bool,
    owner_after_takeover_attempt: tuple[int, bool],
    taken: bool,
) -> None:
    tenant = await make_tenant(db_session)
    if taken:
        assert await _claim(db_session, tenant.id, GONE)
        await _exits(db_session, GONE)
        await db_session.execute(text("UPDATE teams_message_admissions SET notice_sent = true"))
    if fenced != "unregistered":
        ages = {"stopped": None, "silent": 181, "recent": 120}
        await _register(db_session, silent_for=ages[fenced])

    claimed = await _claim_as_is(db_session, tenant.id)

    assert bool(claimed) is expected_claim, "a recent heartbeat is enough, without the lock"
    assert await _owner(db_session) == (owner_after_takeover_attempt if taken else (ME, False))


async def test_a_message_a_dead_process_receives_is_left_for_a_live_one(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    await _register(db_session, silent_for=181)

    assert not await _claim_as_is(db_session, tenant.id), "it does nothing with it itself"
    row = await db_session.get(TeamsMessageAdmission, (tenant.id, CHANNEL, "1"))
    assert row is not None
    assert (row.handled, row.owner_key, row.message) == (False, ME, {"text": "hi"})
    await db_session.commit()

    await _starts(db_session, GONE)
    taken = await _reclaim(db_session, tenant.id, GONE)
    assert [(r.message_id, r.message) for r in taken.replay] == [("1", {"text": "hi"})]
    assert taken.stale == []


@pytest.mark.parametrize("taker", ["unregistered", "stopped", "silent"])
async def test_a_process_that_counts_as_dead_reclaims_nothing(
    db_session: AsyncSession, taker: str
) -> None:
    """Paused past the grace, it could take rows and close old ones without a word."""
    tenant = await make_tenant(db_session)
    assert await _claim(db_session, tenant.id, GONE, "old")
    await _age(db_session, timedelta(minutes=11))
    assert await _claim(db_session, tenant.id, GONE, "fresh")
    await _exits(db_session, GONE)
    if taker != "unregistered":
        await _register(db_session, silent_for={"stopped": None, "silent": 181}[taker])

    async def rows() -> list[tuple[object, ...]]:
        found = await db_session.execute(
            text(
                "SELECT message_id, owner_key, handled, notice_sent, message "
                "FROM teams_message_admissions ORDER BY message_id"
            )
        )
        return [tuple(row) for row in found]

    left = [
        ("fresh", GONE, False, False, {"text": "hi"}),
        ("old", GONE, False, False, {"text": "hi"}),
    ]
    assert await rows() == left
    assert await _reclaim(db_session, tenant.id, ME) == ReclaimedRows(replay=[], stale=[])
    assert await rows() == left, "neither taken nor closed"

    await _starts(db_session, LATER)
    taken = await _reclaim(db_session, tenant.id, LATER)
    assert [r.message_id for r in taken.replay] == ["fresh"]
    assert [r.message_id for r in taken.stale] == ["old"], "a live one takes both"


@pytest.mark.parametrize(
    ("silent_for", "holds_lock", "taken"),
    [(141, False, []), (181, False, ["1"]), (251, False, ["1"]), (251, True, [])],
)
async def test_what_a_successor_takes_from_a_silent_process(
    db_session: AsyncSession,
    db_nullpool_engine: AsyncEngine,
    silent_for: int,
    holds_lock: bool,
    taken: list[str],
) -> None:
    """At 141 s the first process has given up, at 181 s it counts as dead, and at 251 s its
    own exit is due. A lock that the server still holds for it outweighs all three."""
    tenant = await make_tenant(db_session)
    await _register(db_session)
    assert await _claim_as_is(db_session, tenant.id)
    await _register(db_session, silent_for=silent_for)
    await _starts(db_session, GONE)
    await db_session.commit()

    async with _alive(db_nullpool_engine, ME) if holds_lock else nullcontext():
        assert not await beat_worker(db_session, owner_key=ME, silent_for_s=140)
        reclaimed = await _reclaim(db_session, tenant.id, GONE)
        await db_session.commit()
        assert [row.message_id for row in reclaimed.replay] == taken
        assert await _finish(db_session, tenant.id, ME) == (set() if taken else {"1"})


async def test_a_beat_that_commits_after_a_takeover_gives_nothing_back(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine
) -> None:
    """The process reads as alive again, so what it left waits longer; what was taken stays."""
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    await _register(db_session)
    assert await _claim_as_is(db_session, tenant.id)
    # The beat went out in time. This much later its commit still has not arrived, so
    # the limit it met then is stated as one that it meets now.
    await _register(db_session, silent_for=181)
    await _starts(db_session, GONE)
    await db_session.commit()
    async with sessions() as late, sessions() as other:
        assert await beat_worker(late, owner_key=ME, silent_for_s=182)
        assert [r.message_id for r in (await _reclaim(other, tenant.id, GONE)).replay] == ["1"]
        await other.commit()
        await late.commit()

        assert await owner_is_alive(other, ME)
        assert await _finish(late, tenant.id, ME) == set(), "it may not act on the taken one"
        await late.commit()
        assert await _finish(other, tenant.id, GONE) == {"1"}
        await other.commit()
        assert await _claim(late, tenant.id, ME, "2")
        await late.commit()
        assert await _reclaim(other, tenant.id, GONE) == ReclaimedRows(replay=[], stale=[])


@pytest.mark.parametrize("pruned", [True, False])
async def test_a_message_a_dead_process_keeps_always_has_a_registered_owner(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine, pruned: bool
) -> None:
    """Without one, nothing that finishes a dead process's rows would ever find it."""
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    rows = MessageRows(
        table=cast(Table, TeamsMessageAdmission.__table__),
        key=("tenant_id", "channel_id", "message_id"),
    )
    tenant = await make_tenant(db_session)
    await _register(db_session, silent_for=181)
    await db_session.commit()
    async with sessions() as mine, sessions() as other:
        if pruned:
            assert await prune_workers(other, platform="teams", rows=rows) == 1
            await other.commit()
        assert not await _claim_as_is(mine, tenant.id)
        await mine.commit()

        assert await _owner(other) == (ME, False), "the message waits under the dead key"
        registered = await other.execute(
            text("SELECT owner_key, platform, mode, last_seen_at IS NULL FROM message_workers")
        )
        assert [tuple(row) for row in registered] == [(ME, "teams", "reader", pruned)]
        assert not await owner_is_alive(other, ME)
        assert not await beat_worker(mine, owner_key=ME, silent_for_s=140), "nor ever again"
        await mine.commit()
        assert await prune_workers(other, platform="teams", rows=rows) == 0, "a row names it"


async def _settle(session: AsyncSession, tenant_id: uuid.UUID) -> None:
    await record_settled_teams_message(
        session,
        tenant_id=tenant_id,
        channel_id=CHANNEL,
        message_id="1",
        conversation_id=CHANNEL,
        owner_key=ME,
        sent_at=NOW,
    )


@pytest.mark.parametrize("silent_for", [0, 181, None])
async def test_a_receipt_for_an_answered_message_is_kept_even_by_a_dead_process(
    db_session: AsyncSession, silent_for: int | None
) -> None:
    """Its answer is out: without the receipt a restart's catch-up runs it as a turn."""
    tenant = await make_tenant(db_session)
    await _register(db_session, silent_for=silent_for)
    await _settle(db_session, tenant.id)
    assert not await _claim(db_session, tenant.id, GONE), "nobody may run it"
    row = await db_session.get(TeamsMessageAdmission, (tenant.id, CHANNEL, "1"))
    assert row is not None
    assert (row.handled, row.owner_key, row.message) == (True, ME, None)


async def test_a_settled_message_still_waiting_for_a_turn_is_closed(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    await _register(db_session, silent_for=181)
    assert await _claim(db_session, tenant.id, GONE)
    await _settle(db_session, tenant.id)
    assert await _finish(db_session, tenant.id, GONE) == set(), "its owner starts no turn"
    await _exits(db_session, GONE)
    assert not await _claim(db_session, tenant.id, LATER), "nor does anyone after it"


async def test_settling_a_message_of_an_unknown_tenant_records_nothing(
    db_session: AsyncSession,
) -> None:
    await _settle(db_session, uuid.uuid4())
    assert await db_session.scalar(text("SELECT count(*) FROM teams_message_admissions")) == 0


async def test_a_receipt_from_a_dead_process_is_not_kept(db_session: AsyncSession) -> None:
    """Its answer was never sent, and "handled" would hide the message from a catch-up."""
    tenant = await make_tenant(db_session)
    await _register(db_session, silent_for=181)
    assert not await _claim_as_is(db_session, tenant.id, message=None)
    assert await db_session.scalar(text("SELECT count(*) FROM teams_message_admissions")) == 0


@pytest.mark.parametrize("known_by", ["itself", "others"])
async def test_a_message_waits_for_the_next_process_when_this_one_is_lost_before_its_turn(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine, known_by: str
) -> None:
    """The loss comes while the fence waits for the row: marked handled, nobody would answer."""
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    await _register(db_session)
    assert await _claim_as_is(db_session, tenant.id)
    await db_session.commit()
    lost = asyncio.Event()

    async def lose(_holder: AsyncSession) -> None:
        if known_by == "itself":
            lost.set()
        else:
            async with sessions.begin() as session:
                await stop_worker(session, owner_key=ME)

    async def finish(session: AsyncSession) -> set[str]:
        return await finish_teams_messages(
            session,
            tenant_id=tenant.id,
            channel_id=CHANNEL,
            message_ids=["1", "a form"],
            owner_key=ME,
            lost=lost.is_set,
        )

    may_act_on = await run_behind(
        sessions,
        hold=lambda s: s.execute(text("SELECT 1 FROM teams_message_admissions FOR UPDATE")),
        run=finish,
        meanwhile=lose,
    )

    assert may_act_on == {"a form"}
    row = await db_session.get(TeamsMessageAdmission, (tenant.id, CHANNEL, "1"))
    assert row is not None
    assert (row.handled, row.owner_key, row.message) == (False, ME, {"text": "hi"})
    await _exits(db_session, ME)
    await _starts(db_session, GONE)
    assert [r.message_id for r in (await _reclaim(db_session, tenant.id, GONE)).replay] == ["1"]
    assert await _finish(db_session, tenant.id, GONE) == {"1"}, "one process answers it"


@pytest.mark.parametrize("already", ["answered", "handled"])
async def test_a_lost_process_still_closes_what_it_answered(
    db_session: AsyncSession, already: str
) -> None:
    """By a running reply, or a turn that then failed: left waiting, it would run again."""
    tenant = await make_tenant(db_session)
    await _register(db_session)
    assert await _claim_as_is(db_session, tenant.id)
    if already == "handled":
        assert await _finish(db_session, tenant.id, ME) == {"1"}
    await _exits(db_session, ME)

    held = await finish_teams_messages(
        db_session,
        tenant_id=tenant.id,
        channel_id=CHANNEL,
        message_ids=["1"],
        owner_key=ME,
        answered=already == "answered",
        lost=lambda: True,
    )

    assert held == {"1"}
    assert await _owner(db_session) is None, "nothing is left to run"


@pytest.mark.parametrize("by", ["a-redelivery", "the-sweep"])
async def test_a_process_that_begins_to_stop_while_it_waits_takes_nothing_over(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine, by: str
) -> None:
    """It still counts as alive to the database, for minutes."""
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    assert await _claim(db_session, tenant.id, GONE)
    await _exits(db_session, GONE)
    await _register(db_session)
    await db_session.commit()
    stopping = asyncio.Event()

    async def begin(_holder: AsyncSession) -> None:
        stopping.set()

    async def take(session: AsyncSession) -> object:
        if by == "the-sweep":
            now = datetime.now(UTC)
            return await reclaim_teams_messages(
                session,
                tenant_id=tenant.id,
                owner_key=ME,
                replay_after=now - timedelta(minutes=10),
                horizon=now - timedelta(days=1),
                stopping=stopping.is_set,
            )
        return await claim_teams_message(
            session,
            tenant_id=tenant.id,
            channel_id=CHANNEL,
            message_id="1",
            conversation_id=CHANNEL,
            owner_key=ME,
            sent_at=NOW,
            message=MESSAGE,
            stopping=stopping.is_set,
        )

    taken = await run_behind(
        sessions,
        hold=lambda s: s.execute(
            text("SELECT 1 FROM message_workers WHERE owner_key = :key FOR UPDATE"), {"key": ME}
        ),
        run=take,
        meanwhile=begin,
    )

    assert taken == (ReclaimedRows() if by == "the-sweep" else False)
    assert await _owner(db_session) == (GONE, False)


async def test_a_stopping_process_still_stores_a_new_message(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    await _register(db_session)
    assert await claim_teams_message(
        db_session,
        tenant_id=tenant.id,
        channel_id=CHANNEL,
        message_id="1",
        conversation_id=CHANNEL,
        owner_key=ME,
        sent_at=NOW,
        message=MESSAGE,
        stopping=lambda: True,
    )
    assert await _owner(db_session) == (ME, False)


@pytest.mark.parametrize("taken", [False, True], ids=["behind-an-insert", "behind-the-row"])
async def test_a_process_stopped_while_its_claim_waits_claims_nothing(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine, taken: bool
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    if taken:
        assert await _claim(db_session, tenant.id, GONE)
        await _exits(db_session, GONE)
    await _register(db_session)
    await db_session.commit()

    async def hold(session: AsyncSession) -> object:
        if not taken:
            return await _claim(session, tenant.id, GONE)
        return await session.execute(text("SELECT 1 FROM teams_message_admissions FOR UPDATE"))

    async def stop_me(holder: AsyncSession) -> None:
        async with sessions.begin() as session:
            await stop_worker(session, owner_key=ME)
        await holder.rollback()  # the other insert never happened

    claimed = await run_behind(
        sessions, hold=hold, run=lambda s: _claim_as_is(s, tenant.id), meanwhile=stop_me
    )

    assert not claimed
    # Its own insert stays, for a live process to reclaim.
    assert await _owner(db_session) == ((GONE, False) if taken else (ME, False))


async def test_a_prune_waits_for_an_open_claim_and_keeps_its_process(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    await _register(db_session)
    await db_session.commit()
    rows = MessageRows(
        table=cast(Table, TeamsMessageAdmission.__table__),
        key=("tenant_id", "channel_id", "message_id"),
    )

    async def claim_and_die(session: AsyncSession) -> None:
        assert await _claim_as_is(session, tenant.id)
        async with sessions.begin() as other:
            await stop_worker(other, owner_key=ME)

    pruned = await run_behind(
        sessions, hold=claim_and_die, run=lambda s: prune_workers(s, platform="teams", rows=rows)
    )

    assert pruned == 0, "the claim it waited for names the process"


async def test_a_claim_that_loses_the_race_to_register_still_keeps_the_registration(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine
) -> None:
    """Two messages reach a dead process after a prune took its registration. Both rows stay,
    so the second claim holds on to what the first one registered, until its own commit."""
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    rows = MessageRows(
        table=cast(Table, TeamsMessageAdmission.__table__),
        key=("tenant_id", "channel_id", "message_id"),
    )
    tenant = await make_tenant(db_session)
    await db_session.commit()

    async def prune() -> int:
        async with sessions.begin() as session:
            return await prune_workers(session, platform="teams", rows=rows)

    async def claim_second(session: AsyncSession) -> asyncio.Task[int]:
        assert not await _claim_as_is(session, tenant.id, message_id="2")
        async with sessions.begin() as other:  # the first row is gone before the second commits
            await other.execute(text("DELETE FROM teams_message_admissions"))
        pruning = asyncio.create_task(prune())
        await wait_for_pg_blocker(
            sessions, blocker=await backend(session), work=pruning, boundary="the prune's wait"
        )
        return pruning

    pruning = await run_behind(
        sessions, hold=lambda s: _claim_as_is(s, tenant.id, message_id="1"), run=claim_second
    )
    async with hang_limit("the prune"):
        assert await pruning == 0, "the second row names the process"
    registered = await db_session.execute(text("SELECT owner_key FROM message_workers"))
    assert registered.scalars().all() == [ME]


async def test_a_process_whose_registration_is_pruned_during_its_claim_is_registered_again(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    rows = MessageRows(
        table=cast(Table, TeamsMessageAdmission.__table__),
        key=("tenant_id", "channel_id", "message_id"),
    )
    tenant = await make_tenant(db_session)
    await _register(db_session, silent_for=181)
    await db_session.commit()

    claimed = await run_behind(
        sessions,
        hold=lambda s: prune_workers(s, platform="teams", rows=rows),
        run=lambda s: _claim_as_is(s, tenant.id),
    )

    assert not claimed
    registered = await db_session.execute(
        text("SELECT owner_key, last_seen_at IS NULL FROM message_workers")
    )
    assert [tuple(row) for row in registered] == [(ME, True)]
    assert await _owner(db_session) == (ME, False)


async def test_a_process_from_before_registration_is_judged_by_its_lock_alone(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine
) -> None:
    """Mixed versions during a deploy: the old release holds its lock and writes no heartbeat."""
    tenant = await make_tenant(db_session)
    await _register(db_session)
    async with _alive(db_nullpool_engine, GONE):
        assert await owner_is_alive(db_session, GONE)
        assert await _claim_as_is(db_session, tenant.id, GONE), "its lock lets it claim"
        assert not await _claim_as_is(db_session, tenant.id), "and keeps its message"
    assert not await owner_is_alive(db_session, GONE), "without the lock there is no grace"
    assert await _claim_as_is(db_session, tenant.id)
    assert await _owner(db_session) == (ME, False)
