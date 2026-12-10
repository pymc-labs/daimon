"""Held deletion and the credential stop (`daimon.data.copy.review`, `daimon.data.copy.stop`),
through the real store and either runner.

A test with an unsafe variant runs it too: the variant is a test-only `Store` subclass (or the
rule it breaks, patched), and the test shows that it fails the property the safe store keeps,
as `formal/data_copy/DeleteReview.tla`'s unsafe config of the same name does. The schedule's
clock is injected and no test waits out a back-off. Below 400 days the delete limit is half
the baseline, so a small world shows it.
"""

from __future__ import annotations

import ast
import asyncio
import hashlib
import math
import re
import uuid
from collections.abc import AsyncIterator, Collection, Sequence
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Literal

import daimon.data
import pytest
import pytest_asyncio
from daimon.core.audience import room_holder, scope
from daimon.core.config import DiscordSettings, Settings
from daimon.core.directory import NO_DAY
from daimon.core.ids import RoomKey, SourceId, TenantId
from daimon.data.connectors.discord import planning_client
from daimon.data.copy import (
    NEW_EVERY,
    REVIEW_MIN,
    ContinueAt,
    CredentialStopped,
    Fingerprint,
    Lease,
    ReviewDay,
    ReviewSet,
    Store,
    approve_delete,
    day_id,
    fingerprint,
    forget_room,
    remove_days,
    review_limit,
    review_set,
)
from daimon.data.copy import review as review_rule
from daimon.data.copy.review import REVIEW_FRACTION, restore, stage
from daimon.data.sources import commands, lifecycle, words
from daimon.data.sources.commands import Place
from daimon.data.sources.review import clear, retry, review
from daimon.data.sources.status import source_reports
from daimon.data.status import StatusReport
from daimon.data.status_parts import PARTS
from daimon.data.store import RECORDS_VIEW, current_epochs, visible_to
from daimon.testing.copy_env import SETTINGS, Clock, CopyEnv, make_copy_env
from daimon.testing.copy_world import GUILD, Msg, Room
from daimon.testing.data_world import DataDb, open_bound
from daimon.testing.discord_copy import DiscordEnv, discord_env
from daimon.testing.discord_standin import GUILD as SERVER
from daimon.testing.discord_standin import Answer
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

TODAY = Clock().now().date()
#: Ten days of a room, weeks before the schedule's clock: no daily re-check reads them.
DAYS = tuple(TODAY - timedelta(days=n) for n in range(30, 20, -1))
_RECORDS = "SELECT count(*) FROM data.records WHERE source_id = :s"
_APPROVED = "SELECT record_id, stage FROM data.review_approvals WHERE source_id = :s"
#: The rule without its half: "200 or a tenth" alone.
_NO_HALF = lambda baseline: max(REVIEW_MIN, math.ceil(baseline * REVIEW_FRACTION))  # noqa: E731


@pytest_asyncio.fixture
async def env(app: AsyncEngine, owner: AsyncEngine) -> CopyEnv:
    return await make_copy_env(app, owner)


def room_of(env: CopyEnv, name: str = "general", days: Sequence[date] = DAYS) -> Room:
    room = env.world.channel(name)
    room.created = DAYS[0]
    for day in days:
        env.world.post(room, day, f"{name} on {day}")
    return room


def title(room: Room, day: date) -> str:
    return f"{room.key} {day.isoformat()}"


async def records(env: CopyEnv) -> int:
    got = await env.value(_RECORDS)
    assert isinstance(got, int)
    return got


async def shown(env: CopyEnv, rooms: Collection[Room]) -> list[str]:
    """The day titles a reader of `rooms` sees of the source."""
    held = {room_holder(r.holder) for r in rooms}
    named = sorted(str(r.holder) for r in rooms)
    async with env.app.begin() as conn:
        epochs = await current_epochs(conn, env.tenant)
        visible = await visible_to(conn, env.tenant, held)
        await open_bound(conn, env.tenant, visible, epochs, rooms=named)
        found = await conn.execute(text(f"SELECT title FROM {RECORDS_VIEW}"))
        return sorted(str(t) for t in found.scalars())


async def held_set(env: CopyEnv) -> ReviewSet:
    async with env.app.begin() as conn:
        await scope(conn, env.tenant)
        return await review_set(conn, env.source)


async def approved(env: CopyEnv) -> set[tuple[str, int]]:
    async with env.app.begin() as conn:
        await scope(conn, env.tenant)
        got = await conn.execute(text(_APPROVED), {"s": env.source})
        return {(str(r), int(s)) for r, s in got.tuples()}


async def report(env: CopyEnv) -> StatusReport:
    found = await source_reports(env.app, SETTINGS, env.tenant, PARTS, now=env.clock.now())
    return next(r for r in found if r.source == env.source)


async def gone(env: CopyEnv, room: Room) -> None:
    """Discord says the room is gone, to its whole-room mark's walk."""
    room.gone = True
    await env.mark("room_delete", room.channel_id)
    await env.settle()


async def emptied(env: CopyEnv, room: Room, days: Sequence[date]) -> None:
    """Discord no longer shows `days` of the room, and a mark of each says so."""
    for day in days:
        env.world.delete_day(room, day)
        await env.mark("delete", room.channel_id, day)
    await env.settle()


async def new_pass(env: CopyEnv) -> None:
    """The pass for new messages comes round: every room is listed and read again."""
    env.clock.advance(NEW_EVERY + timedelta(minutes=1))
    await env.settle()


class DeletesAtOnce(Store):
    """Unsafe (`DeleteReviewDirect`): a room Discord says is gone loses its days at once."""

    async def delete_room(
        self, lease: Lease, channel_id: str, room: RoomKey, *, before: int, seq: int | None = None
    ) -> int:
        del before
        async with self._fenced(lease) as tx:
            days = await forget_room(tx.conn, lease.tenant, lease.source, channel_id, room, seq=seq)
            await remove_days(tx.conn, lease.tenant, lease.source, days)
            await self._stamp(tx, lease)
        return len(days)


class _AfterTake(Store):
    """A store that runs `_after` in the source's workspace once it took the lease."""

    _after: str = ""

    async def take(self, tenant: TenantId, source: SourceId, holder: str) -> Lease | None:
        lease = await super().take(tenant, source, holder)
        if lease is not None:
            async with self.engine.begin() as conn:
                await scope(conn, tenant)
                await conn.execute(text(self._after), {"s": source})
        return lease


class BaselinePerRun(_AfterTake):
    """Unsafe (`DeleteReviewPerRun`): each run takes the baseline again from what is stored."""

    _after = (
        "UPDATE data.source_work SET high_water = (SELECT count(*) FROM data.records "
        "WHERE source_id = :s) WHERE source_id = :s"
    )


class ConsumesTheHold(_AfterTake):
    """Unsafe (`DeleteReviewOrdinaryMark`): a run's start takes the holds away, as a read of
    the day takes an edit mark."""

    _after = "DELETE FROM data.day_marks WHERE source_id = :s AND kind = 'review'"


class ConfirmationOutlivesItsLease(_AfterTake):
    """Unsafe (`DeleteReviewStaleConfirm`): a run takes every earlier run's confirmation as its
    own."""

    _after = (
        "UPDATE data.review_approvals SET confirmed_in = (SELECT lease_epoch FROM "
        "data.source_work WHERE source_id = :s) WHERE source_id = :s AND confirmed_in IS NOT NULL"
    )


class NoReread(Store):
    """Unsafe (`DeleteReviewNoReconfirm`): an approved day is removed without a fresh read."""

    async def next_review(
        self, lease: Lease, now: datetime, skip: Collection[str]
    ) -> ReviewDay | Literal["settle"] | None:
        found = await super().next_review(lease, now, skip)
        return "settle" if isinstance(found, ReviewDay) else found

    async def review_settle(self, lease: Lease) -> int:
        async with self._fenced(lease) as tx:
            await tx.conn.execute(
                text("UPDATE data.review_approvals SET confirmed_in = :e WHERE source_id = :s"),
                {"s": lease.source, "e": lease.epoch},
            )
            removed = await review_rule.settle(tx.conn, lease.tenant, lease.source, lease.epoch)
            await self._stamp(tx, lease)
        return removed


@pytest.mark.parametrize(
    ("limit", "expected"),
    [(0, 0), (1, 0), (150, 75), (200, 100), (1_999, 200), (2_000, 200), (3_200, 320)]
    + [(100_000, 10_000)],
)
def test_the_limit_is_the_smaller_of_half_and_the_larger_of_200_or_a_tenth(
    limit: int, expected: int
) -> None:
    assert review_limit(limit) == expected


@pytest.mark.parametrize("variant", ["held", "deletes-at-once", "no-half-limit"])
async def test_a_room_discord_no_longer_shows_is_hidden_and_kept_beyond_the_limit(
    env: CopyEnv, variant: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`DeleteReview`, `DeleteReviewDirect`, `DeleteReviewBigCap`: a room gone takes the whole
    source, past half of it, so its days are hidden at once and kept through the next pass;
    the status says how many and what to approve. Deleting at once, or a limit of 200 with no
    half, loses every day."""
    if variant == "deletes-at-once":
        env.store_type = DeletesAtOnce
    if variant == "no-half-limit":
        monkeypatch.setattr(review_rule, "review_limit", _NO_HALF)
    room = room_of(env)
    await env.settle()
    await gone(env, room)
    assert await env.stored() == {}
    if variant != "held":
        assert await records(env) == 0, "the unsafe variant keeps nothing"
        return
    kept = {(room.key, day) for day in DAYS}
    assert await env.held() == kept and await records(env) == len(DAYS)
    await new_pass(env)
    assert await env.held() == kept and await records(env) == len(DAYS)
    got, held = await report(env), await held_set(env)
    assert got.state == "waiting"
    assert [(i.key, i.severity, i.text) for i in got.lines if i.key.startswith("review.")] == [
        ("review.days", "problem", words.review_line(GUILD, len(DAYS), 5, held.digest))
    ]


@pytest.mark.parametrize("variant", ["held", "baseline-per-run"])
async def test_the_limit_survives_continuation_and_a_second_wave(
    env: CopyEnv, variant: str
) -> None:
    """`DeleteReviewPerRun`: four of ten days go within the limit of five, and the copy removes
    them by itself; three more in a later run would take the source below the baseline less
    its limit, so they are held. A baseline taken again at each run lets them go too."""
    if variant == "baseline-per-run":
        env.store_type = BaselinePerRun
    room = room_of(env)
    await env.settle()
    await emptied(env, room, DAYS[1:5])
    assert await env.held() == set() and await records(env) == 6
    await emptied(env, room, DAYS[5:8])
    third = {(room.key, day) for day in DAYS[5:8]}
    assert await env.held() == (third if variant == "held" else set())
    assert await env.stored() == env.world.expected()


@pytest.mark.parametrize("variant", ["held", "consumes-the-hold"])
async def test_a_held_day_stays_hidden_after_publish_until_a_read_finds_it(
    env: CopyEnv, variant: str
) -> None:
    """`DeleteReviewOrdinaryMark`: six of eleven days read empty, past the limit, so they are
    held; the source is published and a new pass runs, and they stay hidden. Only a read that
    finds them shows them again, and ends their hold. A run that takes the holds away shows
    them again with nothing read."""
    if variant == "consumes-the-hold":
        env.store_type = ConsumesTheHold
    side = room_of(env, "side", DAYS[:1])
    room = room_of(env)
    await env.settle()
    await emptied(env, room, DAYS[:6])
    assert await env.store().publish(env.tenant, env.source, complete=True) is None
    left = sorted([title(side, DAYS[0]), *(title(room, d) for d in DAYS[6:])])
    assert await shown(env, [side, room]) == left
    await new_pass(env)
    if variant != "held":
        assert await shown(env, [side, room]) != left, "the hold went with no read"
        return
    assert await shown(env, [side, room]) == left
    for day in DAYS[:6]:
        env.world.post(room, day, f"general on {day}")
        await env.mark("edit", room.channel_id, day)
    await env.settle()
    assert await shown(env, [side, room]) == sorted(
        [title(side, DAYS[0]), *(title(room, d) for d in DAYS)]
    )
    assert await env.held() == set()


async def approve_by_count(env: CopyEnv, n: int) -> None:
    """Unsafe (`DeleteReviewByCount`): approve any `n` held days, the newest first."""
    await env.sql(
        "INSERT INTO data.review_approvals (source_id, tenant_id, record_id, stage, approved_by) "
        "SELECT source_id, tenant_id, record_id, stage, 'by count' FROM data.review_candidates "
        "WHERE source_id = :s ORDER BY stage DESC LIMIT :n",
        n=n,
    )


@pytest.mark.parametrize("variant", ["digest", "by-count"])
async def test_an_approval_applies_only_to_what_was_shown(env: CopyEnv, variant: str) -> None:
    """`DeleteReviewByCount`: the operator saw ten held days; one more is held before the
    approval, so it names a set that changed and approves nothing. Shown again, it approves
    exactly the eleven pairs shown. An approval by count takes the day nobody saw."""
    a, b = room_of(env, "a"), room_of(env, "b", DAYS[:2])
    await env.settle()
    await gone(env, a)
    seen = await held_set(env)
    await emptied(env, b, DAYS[1:2])
    if variant == "by-count":
        await approve_by_count(env, len(seen.days))
        assert not await approved(env) <= {(str(d.record), d.stage) for d in seen.days}
        return
    assert await approve_delete(env.app, env.tenant, env.source, seen.digest, "t") == "changed"
    assert await approved(env) == set()
    seen = await held_set(env)
    assert await approve_delete(env.app, env.tenant, env.source, seen.digest, "t") == "approved"
    assert await approved(env) == {(str(d.record), d.stage) for d in seen.days}


@pytest.mark.parametrize("variant", ["reread", "no-reread"])
async def test_an_approved_day_is_read_again_before_it_is_deleted(
    env: CopyEnv, variant: str
) -> None:
    """`DeleteReviewNoReconfirm`: Discord answered a room empty that it still holds, and a day
    of another room is really gone. An approval wakes the source; each approved day is read
    again: the room's are found and written back, the gone day goes, and the baseline falls by
    one. Removed with no fresh read, the room's days go too."""
    if variant == "no-reread":
        env.store_type = NoReread
    a, b = room_of(env, "a"), room_of(env, "b", DAYS[:2])
    await env.settle()
    kept = a.messages
    a.messages = []
    await env.mark("room_edit", a.channel_id)
    await env.settle()
    env.world.delete_day(b, DAYS[1])
    await env.mark("delete", b.channel_id, DAYS[1])
    await env.settle()
    assert len((await held_set(env)).days) == len(DAYS) + 1
    a.messages = kept
    held = await held_set(env)
    assert await approve_delete(env.app, env.tenant, env.source, held.digest, "t") == "approved"
    assert (env.tenant, env.source) in await env.store().due()
    await env.settle()
    if variant == "no-reread":
        assert await records(env) == 1, "the room Discord still holds went without a read"
        return
    assert await env.stored() == env.world.expected() and await env.held() == set()
    baseline = await env.value("SELECT high_water FROM data.source_work WHERE source_id = :s")
    assert baseline == len(DAYS) + 2 - 1


async def empty_then_approve(env: CopyEnv, room: Room) -> list[Msg]:
    """Discord answers the room empty, so its days are held; the operator approves them.
    Returns the room's messages, which Discord still holds."""
    kept, room.messages = room.messages, []
    await env.mark("room_edit", room.channel_id)
    await env.settle()
    held = await held_set(env)
    assert await approve_delete(env.app, env.tenant, env.source, held.digest, "t") == "approved"
    return kept


async def read_again(env: CopyEnv, store: Store) -> Lease:
    """A run's reads of the approved days: each found gone and confirmed. Its lease."""
    lease = await store.take(env.tenant, env.source, "w0")
    assert lease is not None
    while isinstance(day := await store.next_review(lease, env.clock.now(), ()), ReviewDay):
        await store.review_gone(lease, day)
    return lease


@pytest.mark.parametrize("variant", ["fresh-read", "stale-confirmation"])
async def test_a_confirmation_counts_only_in_the_run_that_read_the_day(
    env: CopyEnv, variant: str
) -> None:
    """`DeleteReviewStaleConfirm`: a run reads the approved days again while Discord answers
    the room empty, and its worker stops before it removes them; then Discord shows the room
    again. The next run reads each day again and keeps it. Taking an earlier run's
    confirmation as its own deletes the room."""
    if variant == "stale-confirmation":
        env.store_type = ConfirmationOutlivesItsLease
    room = room_of(env)
    await env.settle()
    kept = await empty_then_approve(env, room)
    await read_again(env, env.store())
    await env.expire()
    room.messages = kept
    await env.settle()
    if variant != "fresh-read":
        assert await records(env) == 0, "an earlier run's confirmation deleted the room"
        return
    assert await env.stored() == env.world.expected() and await env.held() == set()


async def test_a_mark_after_the_confirmation_keeps_its_day(env: CopyEnv) -> None:
    """A run confirms the approved days as gone; before it removes them, the chat process
    marks one of them. The removal passes that day over, and the mark's read keeps it."""
    room = room_of(env)
    await env.settle()
    kept = await empty_then_approve(env, room)
    store = env.store()
    lease = await read_again(env, store)
    room.messages = kept
    await env.mark("edit", room.channel_id, DAYS[0])
    assert await store.review_settle(lease) == len(DAYS) - 1
    await store.release(lease)
    await env.settle()
    assert (room.key, DAYS[0]) in await env.stored() and await env.held() == set()


async def test_the_limit_never_takes_an_approved_day_whose_read_was_refused(
    env: CopyEnv,
) -> None:
    """Ten days stored, six held and approved. Three are gone and go on the approval, the
    baseline falling to seven; Discord refuses the read of the other three. Three held of
    seven are within the limit then, but approved, so they wait for a read that succeeds."""
    a, b = room_of(env, "a", DAYS[:3]), room_of(env, "b", DAYS[3:6])
    room_of(env, "c", DAYS[6:])
    await env.settle()
    a.messages = []
    await env.mark("room_edit", a.channel_id)
    kept = await empty_then_approve(env, b)
    assert len((await held_set(env)).days) == 6
    b.messages = kept
    for day in DAYS[3:6]:
        env.world.refused_days[(b.channel_id, day)] = None
    await env.settle()
    assert await records(env) == 7
    assert await env.held() == {(b.key, day) for day in DAYS[3:6]}
    assert await env.value("SELECT high_water FROM data.source_work WHERE source_id = :s") == 7


async def test_a_refused_read_of_an_approved_day_waits_and_pauses_its_room(
    env: CopyEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Discord refuses the read of an approved held day: the run ends `held` and the source is
    not due again at once; the day's hold counts the refusal. Twelve in a row pause it: status
    names it with `retry`, and the room is asked nothing, its new messages included, until
    `retry`, after which the read finds the days and keeps them."""
    room = room_of(env)
    await env.settle()
    room.messages = await empty_then_approve(env, room)
    for day in DAYS:
        env.world.refused_days[(room.channel_id, day)] = None
    assert await env.once() == "held"
    assert not await due(env)
    await env.sql(
        "UPDATE data.day_marks SET refusals = 11, refused_at = :a WHERE source_id = :s",
        a=env.clock.now() - timedelta(hours=1),
    )
    await env.settle()
    got = await report(env)
    paused = [(i.severity, i.text) for i in got.lines if i.key.startswith("place.paused.")]
    day = await env.value("SELECT day FROM data.day_marks WHERE source_id = :s AND refusals >= 12")
    assert isinstance(day, date)
    line = words.paused_line(GUILD, f"#{room.channel_id}", "review", day, room.channel_id)
    assert paused == [("problem", line)]
    asked: list[str] = []
    page = env.world.page

    def logged(r: Room, after: int) -> list[Msg]:
        asked.append(r.channel_id)
        return page(r, after)

    monkeypatch.setattr(env.world, "page", logged)
    env.world.post(room, TODAY - timedelta(days=1), "new")
    await new_pass(env)
    assert room.channel_id not in asked
    env.world.refused_days.clear()
    assert await retry(env.app, env.tenant, GUILD, room.channel_id) == words.retried(GUILD, 1)
    await new_pass(env)
    assert await env.held() == set() and await env.stored() == env.world.expected()


async def test_a_first_copy_with_held_days_shows_what_to_approve(env: CopyEnv) -> None:
    """While the first copy runs, the state stays the first copy's, and the held days' line,
    with what to approve and the command, shows under it."""
    room, side = room_of(env), room_of(env, "side", DAYS[:1])
    await env.settle()
    await gone(env, room)
    await env.sql(
        "UPDATE data.copy_positions SET state = 'scanning' WHERE source_id = :s "
        "AND channel_id = :c",
        c=side.channel_id,
    )
    got, held = await report(env), await held_set(env)
    assert got.state == "first_copy"
    review_lines = [(i.key, i.text) for i in got.lines if i.key.startswith("review.")]
    assert review_lines == [("review.days", words.review_line(GUILD, len(DAYS), 5, held.digest))]


async def test_a_paused_room_or_thread_says_what_discord_refused(env: CopyEnv) -> None:
    """A whole-room mark paused names what was asked of the room, not a day; a paused
    whole-room delete of a parent that owes a listing says its threads are not listed; each
    gives `retry --room`."""
    general = room_of(env)
    forum = env.world.channel("forum", holds_threads=True)
    room_of_thread = env.world.thread(forum, "a post")
    env.world.post(room_of_thread, DAYS[0], "post")
    await env.settle()
    await env.mark("room_delete", forum.channel_id)
    await env.mark("room_edit", general.channel_id)
    await env.sql("UPDATE data.day_marks SET refusals = 12 WHERE source_id = :s")
    await env.sql("UPDATE data.parent_listings SET due = true WHERE source_id = :s")
    got = await report(env)
    assert [i.text for i in got.lines if i.key.startswith("place.paused.")] == [
        words.paused_line(GUILD, "#forum", "room_delete", NO_DAY, forum.channel_id, lists=True),
        words.paused_line(GUILD, f"#{general.channel_id}", "room_edit", NO_DAY, general.channel_id),
    ]
    assert all("1970" not in i.text for i in got.lines)


async def test_a_day_staged_again_needs_its_own_approval(env: CopyEnv) -> None:
    """`DeleteReviewRestage`, `DeleteReviewByDay`: an approval names each day with the number
    it was held at. A day found again and held again has a new number, its old approval went
    with its old hold, and the set the operator saw no longer matches."""
    room = room_of(env)
    await env.settle()
    rid = day_id(env.source, room.key, DAYS[0])
    async with env.app.begin() as conn:
        await scope(conn, env.tenant)
        await stage(conn, env.tenant, env.source, [(rid, "empty_day")])
    first = await held_set(env)
    assert await approve_delete(env.app, env.tenant, env.source, first.digest, "t") == "approved"
    async with env.app.begin() as conn:
        await scope(conn, env.tenant)
        await restore(conn, env.source, rid)
        await stage(conn, env.tenant, env.source, [(rid, "empty_day")])
    again = await held_set(env)
    assert [d.stage for d in again.days] != [d.stage for d in first.days]
    assert again.digest != first.digest and await approved(env) == set()


async def test_review_lists_by_room_and_the_digest_covers_every_day(env: CopyEnv) -> None:
    """`review` names each held day under its room, with why it is held, and the command with
    the digest of every (record, staging number) pair; any pair changed changes it."""
    a, b = room_of(env, "a", DAYS[:2]), room_of(env, "b", DAYS[:1])
    await env.settle()
    await gone(env, a)
    await gone(env, b)
    held = await held_set(env)
    pairs = "|".join(f"{d.record}:{d.stage}" for d in sorted(held.days, key=lambda d: d.record))
    assert held.digest == hashlib.sha256(pairs.encode()).hexdigest()[:16]
    lines = await review(env.app, env.tenant, GUILD)
    assert lines[0] == f"Server {GUILD}: 3 days Discord no longer shows are hidden and kept."
    assert lines[1:3] == [
        f"  #{a.channel_id}: {DAYS[0]:%d %b %Y} (the room is gone), "
        f"{DAYS[1]:%d %b %Y} (the room is gone)",
        f"  #{b.channel_id}: {DAYS[0]:%d %b %Y} (the room is gone)",
    ]
    assert lines[3] == (
        f"Remove them: daimon sources approve-delete --guild {GUILD} --set {held.digest}"
    )


async def test_an_approval_while_a_source_purges_writes_nothing(env: CopyEnv) -> None:
    """An approval that starts once a purge began reads the source's state after the work
    row's lock and writes nothing; the purge leaves no hold behind."""
    room = room_of(env, "general", DAYS[:2])
    await env.settle()
    await gone(env, room)
    digest = (await held_set(env)).digest
    await lifecycle.retire(env.app, env.tenant, GUILD)
    answers: list[str] = []

    async def approve_now(point: str) -> None:
        if point == "purge:begun":
            answers.append(await approve_delete(env.app, env.tenant, env.source, digest, "t"))

    number = await env.value("SELECT lifecycle_gen FROM data.sources WHERE id = :s")
    assert isinstance(number, int)
    say: list[str] = []
    await lifecycle.purge(
        env.app, env.tenant, GUILD, say=say.append, confirm=number, hook=approve_now
    )
    assert answers == ["closed"]
    assert await approved(env) == set() and await env.held() == set()


async def test_a_day_discord_refuses_too_often_waits_for_an_operator(env: CopyEnv) -> None:
    """A day Discord refused twelve times in a row is no longer asked for, nor makes the source
    due; the status names it with the command that lets the copy ask again, which it does."""
    room = room_of(env)
    await env.settle()
    env.world.refused_days[(room.channel_id, DAYS[3])] = None
    await env.mark("edit", room.channel_id, DAYS[3])
    await env.settle()
    await env.sql(
        "UPDATE data.day_marks SET refusals = 11, refused_at = :a WHERE source_id = :s",
        a=env.clock.now() - timedelta(hours=1),
    )
    await env.settle()
    assert (env.tenant, env.source) not in await env.store().due()
    got = await report(env)
    paused = [line for line in got.lines if line.key.startswith("place.paused.")]
    assert [p.severity for p in paused] == ["problem"]
    assert paused[0].text.endswith(f"daimon sources retry --guild {GUILD} --room {room.channel_id}")
    del env.world.refused_days[(room.channel_id, DAYS[3])]
    assert await retry(env.app, env.tenant, GUILD, room.channel_id) == words.retried(GUILD, 1)
    await env.settle()
    assert (await env.debts()).marks == () and await env.stored() == env.world.expected()


async def due(env: CopyEnv) -> bool:
    return (env.tenant, env.source) in await env.store().due()


async def test_only_an_approved_day_that_may_be_read_wakes_the_source(env: CopyEnv) -> None:
    """A held day alone wakes nothing; its approval does, until Discord refused its read: then
    its hold waits as a refused mark does, and paused, only `retry` wakes it again. A new
    mark of a paused room wakes nothing either."""
    room = room_of(env)
    await env.settle()
    await gone(env, room)
    assert not await due(env)
    held = await held_set(env)
    assert await approve_delete(env.app, env.tenant, env.source, held.digest, "t") == "approved"
    assert await due(env)
    await env.sql(
        "UPDATE data.day_marks SET refusals = 3, refused_at = :a WHERE source_id = :s",
        a=env.clock.now(),
    )
    assert not await due(env)
    env.clock.advance(timedelta(minutes=5))
    assert await due(env)
    await env.sql("UPDATE data.day_marks SET refusals = 12 WHERE source_id = :s")
    assert not await due(env)
    await env.mark("edit", room.channel_id, DAYS[0])
    assert not await due(env)
    await retry(env.app, env.tenant, GUILD, room.channel_id)
    assert await due(env)


_DATA = Path(daimon.data.__file__).parent


def _sql_constants() -> dict[tuple[str, str], str]:
    found: dict[tuple[str, str], str] = {}
    for path in _DATA.rglob("*.py"):
        for node in ast.parse(path.read_text()).body:
            if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
                try:
                    value = ast.literal_eval(node.value)
                except ValueError:
                    continue
                if isinstance(value, str):
                    found[(str(path.relative_to(_DATA)), node.targets[0].id)] = value
    return found


def test_every_delete_of_marks_keeps_a_held_day_but_the_holds_own() -> None:
    """A `review` mark is taken only by the hold's own module (a read that finds the day, its
    removal) and a purge's last step, which names each table by a variable: every other delete
    of marks says which kinds it takes, and never `review`."""
    deletes = {k: v for k, v in _sql_constants().items() if "DELETE FROM data.day_marks" in v}
    held = {k for k in deletes if k[0] == "copy/review.py"}
    assert held and len(deletes) > len(held)
    for where, sql in deletes.items():
        if where in held:
            continue
        kinds = re.search(r"kind IN \(([^)]*)\)", sql)
        assert "kind <> 'review'" in sql or (kinds and "review" not in kinds[1]), where


#: The functions that may delete a stored record, and why.
_DELETES_RECORDS = {
    "delete_records": "the store's one statement",
    "remove_days": "the copy's one physical delete of a day: the limit's, an approval's, an "
    "operator's exclusion and a purge's",
    "flush_gone": "the generic connector run's, of a record its connector says is gone; the "
    "Discord copy never runs it",
}


def test_every_physical_delete_goes_through_one_place() -> None:
    """Only the functions listed call `delete_records` or delete a record themselves."""
    found: set[str] = set()
    for path in _DATA.rglob("*.py"):
        for fn in ast.walk(ast.parse(path.read_text())):
            if not isinstance(fn, ast.FunctionDef | ast.AsyncFunctionDef):
                continue
            for node in ast.walk(fn):
                called = isinstance(node, ast.Call) and "delete_records" in (
                    getattr(node.func, "id", None),
                    getattr(node.func, "attr", None),
                )
                if called or "DELETE FROM data.records" in str(getattr(node, "value", "")):
                    found.add(fn.name)
    assert found == set(_DELETES_RECORDS)


#: A made-up bot token per test: a stop is the token's, and the tests of a module share a
#: database.
def _token() -> SecretStr:
    return SecretStr(f"not-a-real-token-{uuid.uuid4().hex}")


@pytest_asyncio.fixture
async def discord(data_db: DataDb) -> AsyncIterator[DiscordEnv]:
    async with discord_env(data_db, rooms=("201",)) as env:
        yield env


def _on(token: SecretStr) -> Settings:
    return SETTINGS.model_copy(update={"discord": DiscordSettings(bot_token=token)})


class NoStop(Store):
    """Unsafe: a 401 stops nothing, so every restart asks Discord again."""

    async def stop(self, credential: Fingerprint, status: int) -> None:
        del credential, status


@pytest.mark.parametrize("variant", ["stop", "no-stop"])
async def test_a_401_stops_every_source_and_the_planning_call_and_survives_restart(
    discord: DiscordEnv, variant: str
) -> None:
    """Discord refuses the bot's token: the run stops, and so does every later pass before any
    request, a new worker's too, and `start`'s planning call. The status prints the token's
    fingerprint in the command that clears the stop. That command refuses while the token is
    still the deployment's, and clears it once a new one is in place; a worker or `start`
    still using the refused token stays stopped, and one with the new token copies. With no
    stop every restart asks Discord again."""
    env, token = discord, _token()
    store = NoStop(env.app, SETTINGS, now=env.clock.now) if variant == "no-stop" else env.store()
    env.server.refused_tokens.add(token.get_secret_value())
    assert await env.once(env.worker(token=token, store=store)) == "stopped"
    asked = len(env.server.log)
    assert await env.once(env.worker(token=token, store=store)) in ("stopped", "idle")
    if variant == "no-stop":
        assert len(env.server.log) > asked, "a restart asks again"
        return
    assert len(env.server.log) == asked
    assert await env.worker(token=token).once() == "stopped"
    on = _on(token)
    place = Place(env.tenant, SERVER, env.clock.now())
    started = await commands.start(on, place, env.app, [], transport=env.transport)
    assert started == [words.credential_refused(fingerprint(token), None)]
    assert len(env.server.log) == asked
    status = commands.status_text(place, await commands.status(on, place, env.app))
    printed = re.findall(r"clear-stop --credential (\S+)", "\n".join(status))
    assert printed == [fingerprint(token)] and len(printed[0]) == 16
    assert await clear(env.app, printed[0], token) == words.cleared_lines(printed[0], "in_use")
    new = _token()
    assert await clear(env.app, printed[0], new) == words.cleared_lines(printed[0], "cleared")
    assert await env.worker(token=token).once() == "stopped"
    assert await commands.start(on, place, env.app, [], transport=env.transport) == started
    assert len(env.server.log) == asked
    assert await env.once(env.worker(token=new)) in ("done", "continue")
    assert len(env.server.log) > asked


class NoBound(Store):
    """Unsafe: the bot's own-id request keeps no back-off of its own."""

    async def bot_id_wait(self, credential: Fingerprint) -> None:
        del credential


@pytest.mark.parametrize("variant", ["bound", "no-bound"])
async def test_the_bot_id_request_has_its_own_bound(discord: DiscordEnv, variant: str) -> None:
    """The bot's own id is asked outside the budget, so a failure stores its next try, which
    a new client keeps to until it passes; with no bound every new client asks again."""
    env, token = discord, _token()
    store = NoBound(env.app, SETTINGS) if variant == "no-bound" else Store(env.app, SETTINGS)
    env.server.answers["users/@me"] = Answer(500, b'{"message": "500: Internal Server Error"}')
    asks = lambda: sum(1 for _, route, _ in env.server.log if route == "users/@me")  # noqa: E731
    for _ in range(2):
        client = planning_client(store, env.tenant, token, transport=env.transport)
        with pytest.raises(ContinueAt):
            await client.bot_user_id()
    assert asks() == (2 if variant == "no-bound" else 1)
    if variant == "no-bound":
        return
    del env.server.answers["users/@me"]
    async with env.app.begin() as conn:
        await conn.execute(
            text("UPDATE data.credential_state SET next_try = now() WHERE fingerprint = :f"),
            {"f": fingerprint(token)},
        )
    client = planning_client(store, env.tenant, token, transport=env.transport)
    assert await client.bot_user_id()
    assert asks() == 2


async def test_a_stopped_credential_makes_the_loop_nap(discord: DiscordEnv) -> None:
    """A worker whose token is stopped takes no source and asks nothing: its loop naps."""
    env, token = discord, _token()
    await env.store().stop(fingerprint(token), 401)
    worker = env.worker(token=token)
    naps: list[float] = []
    stop = asyncio.Event()

    async def nap(seconds: float) -> None:
        naps.append(seconds)
        stop.set()

    worker.nap = nap
    await worker.loop(stop)
    assert naps == [worker.idle] and env.server.log == []
    with pytest.raises(CredentialStopped):
        await planning_client(env.store(), env.tenant, token, transport=env.transport).bot_user_id()
