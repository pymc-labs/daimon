"""The status parts of a copied server: its head, how far a first copy got, what the marks owed
hide, the rooms Discord holds back or the bot cannot read, a bot token Discord refused, the days
held for review, the days Discord refused too often, and what the copy may read now or is late
with.

Each reads what the source owes (`Context.owed`) and, where it needs them, the source's work
row and its rooms' names; the words are `daimon.data.sources.words`'.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final

from daimon.data.copy import deletion_on, review_set
from daimon.data.sources import words
from daimon.data.sources.status import (
    cannot_read_lines,
    held_rooms,
    late,
    progress,
    room_names,
    work,
)
from daimon.data.status import HEAD, Context, Line, Slot

#: States with no schedule to be late on.
_NOT_COPYING: Final = ("off", "not_started")


@dataclass(frozen=True, slots=True)
class HeadPart:
    """Where the source stands (`head.state`, the report's first line), why the whole source
    waits (`head.stop`) and that the operator left out every channel (`head.all_excluded`)."""

    slot: Slot = "head"

    async def lines(self, at: Context) -> Sequence[Line]:
        found = await work(at.conn, at.source)
        head = words.head(
            at.guild,
            at.state(),
            at.publication == "published",
            held=bool(held_rooms(at.owed, {})),
            continue_at=None if found is None else found.continue_at,
        )
        out = [Line(HEAD, "note", head)]
        if (stop := at.owed.stop_line()) is not None:
            out.append(Line("head.stop", "problem", stop))
        if found is not None and found.all_excluded:
            out.append(Line("head.all_excluded", "note", words.ALL_EXCLUDED))
        return out


@dataclass(frozen=True, slots=True)
class ProgressPart:
    """How far a first copy got, once it has recorded a room (`progress.first_copy`): its own
    part, so a count that fails costs this line and never the head."""

    slot: Slot = "progress"

    async def lines(self, at: Context) -> Sequence[Line]:
        if at.state() != "first_copy":
            return ()
        got = await progress(at.conn, at.source)
        if not got.rooms:
            return ()
        text = words.progress(got.rooms_read, got.rooms, got.days)
        return (Line("progress.first_copy", "note", text),)


@dataclass(frozen=True, slots=True)
class HiddenPart:
    """The days and whole rooms the marks owed hide until they are read again
    (`hidden.marks`)."""

    slot: Slot = "hidden"

    async def lines(self, at: Context) -> Sequence[Line]:
        marks = at.owed.marks
        days = sum(1 for m in marks if m.kind == "delete")
        rooms = sum(1 for m in marks if m.kind in ("room_delete", "thread_gone"))
        text = words.hidden(days, rooms)
        return () if text is None else (Line("hidden.marks", "waiting", text),)


@dataclass(frozen=True, slots=True)
class RefusedPart:
    """Each room Discord holds back (`refused.held.<n>`, waiting on Discord), and each the bot
    cannot read (`refused.cannot_read.<n>`, a problem: someone must give the bot access)."""

    slot: Slot = "refused"

    async def lines(self, at: Context) -> Sequence[Line]:
        names = await room_names(at.conn, at.source)
        held = [
            Line(f"refused.held.{n}", "waiting", words.held_line(h))
            for n, h in enumerate(held_rooms(at.owed, names))
        ]
        cannot = [
            Line(f"refused.cannot_read.{n}", "problem", text)
            for n, text in enumerate(cannot_read_lines(at.owed, names))
        ]
        return [*held, *cannot]


@dataclass(frozen=True, slots=True)
class CredentialPart:
    """Discord refused the bot's token (`credential.refused`, a problem): put a new one in
    place and clear the stop. The token is never named."""

    slot: Slot = "credential"

    async def lines(self, at: Context) -> Sequence[Line]:
        stop = at.credential
        if stop is None:
            return ()
        text = words.credential_refused(stop.stopped_at)
        return (Line("credential.refused", "problem", text),)


@dataclass(frozen=True, slots=True)
class ReviewPart:
    """The days held for review: while none is removed, how many are kept, in which rooms and
    the command to see them (`review.days`, a note under the state); else, beyond the delete
    limit, what to approve and the command (`review.days`, a problem), and within it, that the
    copy removes them (`review.removing`)."""

    slot: Slot = "review"

    async def lines(self, at: Context) -> Sequence[Line]:
        if not at.owed.in_review:
            return ()
        held = await review_set(at.conn, at.source)
        n = len(held.days)
        if not deletion_on():
            names = await room_names(at.conn, at.source)
            rooms = sorted({names.get(d.channel_id, f"#{d.channel_id}") for d in held.days})
            return (Line("review.days", "note", words.review_kept(at.guild, n, rooms)),)
        if held.within:
            return (Line("review.removing", "waiting", words.review_removing(n)),)
        text = words.review_line(at.guild, n, held.limit, held.digest)
        return (Line("review.days", "problem", text),)


@dataclass(frozen=True, slots=True)
class PlacePart:
    """Each thing Discord refused too many times in a row, which waits for an operator
    (`place.paused.<n>`, a problem): a day, a whole room or thread, saying when that also
    keeps the room's threads from being listed, or a held day; each with the command that lets
    the copy ask again. A room the bot cannot read is named too: its mark waits for both."""

    slot: Slot = "place"

    async def lines(self, at: Context) -> Sequence[Line]:
        paused = at.owed.paused
        if not paused:
            return ()
        names = await room_names(at.conn, at.source)
        listing = {p.parent_id for p in at.owed.parents}
        return [
            Line(
                f"place.paused.{n}",
                "problem",
                words.paused_line(
                    at.guild,
                    names.get(m.channel_id, f"#{m.channel_id}"),
                    m.kind,
                    m.day,
                    m.channel_id,
                    lists=m.kind == "room_delete" and m.channel_id in listing,
                ),
            )
            for n, m in enumerate(paused)
        ]


@dataclass(frozen=True, slots=True)
class LatePart:
    """What the copy worker owes this source: changes to read now (`worker.changes_now`), those
    waiting after Discord refused them (`worker.changes_waiting`), and the pass for new
    messages or the daily re-check overdue (`worker.new_overdue`, `worker.recheck_unfinished`,
    `worker.recheck_overdue`)."""

    slot: Slot = "worker"

    async def lines(self, at: Context) -> Sequence[Line]:
        found = await work(at.conn, at.source)
        if found is None or at.state() in _NOT_COPYING:
            return ()
        due = late(at.owed, found, at.now)
        out: list[Line] = []
        if due.marks_now:
            out.append(Line("worker.changes_now", "note", words.changes_now(due.marks_now)))
        if due.marks_waiting:
            text = words.changes_waiting(due.marks_waiting)
            out.append(Line("worker.changes_waiting", "waiting", text))
        if due.new_due_at is not None:
            text = words.new_overdue(due.new_due_at)
            out.append(Line("worker.new_overdue", "waiting", text))
        if due.recheck_began is not None:
            text = words.recheck_unfinished(due.recheck_began)
            out.append(Line("worker.recheck_unfinished", "waiting", text))
        if due.recheck_due_at is not None:
            text = words.recheck_overdue(due.recheck_due_at)
            out.append(Line("worker.recheck_overdue", "waiting", text))
        return out
