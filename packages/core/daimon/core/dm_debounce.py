"""Hold a burst of direct messages, so one turn answers all of them.

The first message of a burst opens it; each later message from the same person in the
same conversation joins it, also while a turn runs. A turn starts once nothing new has
arrived for the configured wait, or ten seconds after the first waiting message; what
arrives during that turn is steered into it where it can be (`daimon.core.turn.steering`),
else answered by the next one. A held message is marked until its
turn ends. While the person picks an agent, the burst holds every message for the pick.
"""

from __future__ import annotations

import asyncio
import contextlib
import math
import uuid
from collections.abc import Awaitable, Callable, Hashable, Sequence
from time import monotonic

from daimon.core.config import Settings
from daimon.core.features.snapshot import FeaturePlace, Sessions, place_feature
from daimon.core.stores.pending_skill_adds import is_affirmative
from daimon.core.turn import steering

MAX_WAIT_S = 10.0
"""The longest a message waits for the rest of its burst."""

PICK_SECONDS = 300.0
"""How long an agent pick stays open, holding the messages sent before it is made."""

PICK_EXPIRED = "This choice expired.\n\nSend a new message to choose again."

RECHECK_S = 2.0
"""How often a held burst looks for a pick made in another process."""

type React[T] = Callable[[T, bool], Awaitable[None]]
"""Add (True) or remove (False) the mark that says a message is held."""


async def debounce_seconds(
    sessions: Sessions, settings: Settings | None, tenant_id: uuid.UUID, platform: str
) -> float:
    """The wait before a direct message starts a turn; 0 answers each message at once."""
    found = await place_feature(
        sessions, settings, FeaturePlace.of(tenant_id, platform, None), "dm_debounce_seconds"
    )
    return float(found.value)


def split_approvals[T](items: Sequence[T], text_of: Callable[[T], str]) -> list[list[T]]:
    """One turn per run of ordinary messages; an approval reply ("yes") stands alone."""
    groups: list[list[T]] = []
    run: list[T] = []
    for item in items:
        if is_affirmative(text_of(item)):
            if run:
                groups.append(run)
                run = []
            groups.append([item])
        else:
            run.append(item)
    if run:
        groups.append(run)
    return groups


class DmBurst[T]:
    """The unanswered messages of one conversation, in the order they arrived."""

    def __init__(
        self, first: T, text_of: Callable[[T], str], key_of: Callable[[T], str] | None = None
    ) -> None:
        self.unanswered: list[T] = [first]
        self.closed = False
        self.reply: steering.Reply | None = None
        self._text_of = text_of
        self._key_of = key_of
        self._marks: list[tuple[T, React[T]]] = []
        self._first = self._last = monotonic()
        self._wake = asyncio.Event()
        self._flush = is_affirmative(text_of(first))
        self._stopped = False
        self._refused = False
        self._picked = False
        self.seconds: float | None = None
        """The wait, once known; 0 means every message gets its own turn, as with no hold."""

    def add(self, item: T) -> None:
        """Join the burst. Never awaits, so a message cannot slip between a close and a join.

        An approval reply ends the wait at once: it answers a question already asked.
        """
        if self.closed or self.refused:
            return
        self._last = monotonic()
        self._first = min(self._first, self._last)
        self.unanswered.append(item)
        self._flush = self._flush or is_affirmative(self._text_of(item))
        self._wake.set()

    def stop(self) -> None:
        """Skip every wait from now on: the process is stopping."""
        self._stopped = True
        self._wake.set()

    @property
    def stopped(self) -> bool:
        return self._stopped

    def wake(self) -> None:
        """Look again now: a pick was made."""
        self._wake.set()

    def refuse(self) -> None:
        """End the hold now: the pick was refused, and its refusal speaks for the burst."""
        self._refused = True
        self._wake.set()

    @property
    def refused(self) -> bool:
        return self._refused

    async def hold[R](
        self,
        picked: Callable[[], Awaitable[R | None]],
        react: React[T],
        seconds: float,
    ) -> R | None:
        """Hold every message, marked, until `picked` finds the pick; None once `seconds`
        (`PICK_SECONDS`) pass, the pick is refused (`refuse`) or the process stops.

        The pick is durable, so a click any process handled is found: at once after
        `wake` or a message joining, else within `RECHECK_S`. What was held is then
        answered in one turn without a further wait, even when the wait is 0.
        """
        await self.mark(self.unanswered[0], react)
        deadline = monotonic() + seconds
        while not self._stopped:
            if self._refused:
                break
            self._wake.clear()
            found = await picked()
            if self._refused:
                break
            if found is not None:
                self._flush = self._picked = True
                return found
            remaining = deadline - monotonic()
            if self._refused or remaining <= 0:
                break
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._wake.wait(), min(RECHECK_S, remaining))
        return None

    async def mark(self, item: T, react: React[T]) -> None:
        """Mark a held message, and unmark it at once if its turn already ended."""
        await react(item, True)
        if any(held is item for held in self.unanswered):
            self._marks.append((item, react))
        else:
            await react(item, False)

    async def answer(
        self,
        seconds: float,
        react: React[T],
        answer_group: Callable[[list[T]], Awaitable[None]],
        finish: Callable[[list[T]], Awaitable[None]] | None = None,
    ) -> None:
        """Answer every message, one turn per group, until nothing is left waiting.

        The first message is marked only when it waits. A group's own failures are its
        handler's to report; anything it raises ends the burst with the rest unanswered.
        `finish` is given the messages a running reply took (`offer`).
        """
        if self.closed or self.refused:
            return
        self.seconds = seconds
        if seconds > 0 and not (self._flush or self._stopped):
            await self.mark(self.unanswered[0], react)
        while not (self.closed or self.refused):
            if not (batch := await self._take(seconds)):
                return
            for group in split_approvals(batch, self._text_of):
                if self.closed or self.refused:
                    return
                self.reply = steering.begin() if self._key_of is not None else None
                await answer_group(group)
                if self.closed or self.refused:
                    return
                del self.unanswered[: len(group)]
                if (key_of := self._key_of) is not None:
                    # What the reply took is answered; the rest waits for the next.
                    taken = {id(i) for i in self.unanswered if await steering.took(key_of(i))}
                    if taken and finish is not None:
                        await finish([i for i in self.unanswered if id(i) in taken])
                    self.unanswered = [i for i in self.unanswered if id(i) not in taken]
                await self._unmark()

    async def ask_again(self, group: list[T]) -> None:
        """The reply to `group` was stopped, so the same messages get another one.

        What the stopped reply took while it ran (`offer`) was not answered either: it joins
        `group`. Call from `answer_group`, between the two replies.
        """
        assert self._key_of is not None, "only a burst that can steer has a reply to replace"
        waiting = self.unanswered[len(group) :]
        taken = {id(item) for item in waiting if await steering.took(self._key_of(item))}
        rest = self.unanswered[len(group) :]  # one may have joined meanwhile
        group += [item for item in rest if id(item) in taken]
        self.unanswered = [*group, *(item for item in rest if id(item) not in taken)]
        self.reply = steering.begin()

    async def offer(self, person: str, item: T, load: steering.Load | None = None) -> bool:
        """Steer a joined message, and the files `load` reads, into the running reply; call
        right after `join`, with no await between. True shows it was taken."""
        if self._key_of is None:
            return False
        return await steering.offer(
            self.reply, person, self._text_of(item), self._key_of(item), load
        )

    def discard_started(self, group: list[T]) -> None:
        """A shutdown interrupted this group. Keep only the messages still waiting."""
        del self.unanswered[: len(group)]
        if (key_of := self._key_of) is not None:
            self.unanswered = [
                item for item in self.unanswered if not steering.take_processed(key_of(item))
            ]

    async def close(self) -> list[T]:
        """Close the burst and unmark it; the messages it never answered."""
        self.closed = True
        left, self.unanswered = self.unanswered, []
        await self._unmark()
        return left

    async def _take(self, seconds: float) -> list[T]:
        """Wait out the burst; the messages waiting, or none, which closes it.

        The cap counts from the first waiting message, so the lookups and the turn before
        count towards it. Nothing awaits between the last check and the close.
        """
        while self.unanswered and seconds > 0 and not (self._flush or self._stopped):
            remaining = min(self._last + seconds, self._first + MAX_WAIT_S) - monotonic()
            if remaining <= 0:
                break
            self._wake.clear()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._wake.wait(), remaining)
        batch = list(self.unanswered if seconds > 0 or self._picked else self.unanswered[:1])
        self.closed = not batch
        self._first, self._flush, self._picked = math.inf, False, False
        return batch

    async def _unmark(self) -> None:
        waiting = {id(item) for item in self.unanswered}
        done = [mark for mark in self._marks if id(mark[0]) not in waiting]
        self._marks = [mark for mark in self._marks if id(mark[0]) in waiting]
        for item, react in done:
            await react(item, False)


class DmBursts[K: Hashable, T]:
    """The open burst of each conversation."""

    def __init__(
        self, text_of: Callable[[T], str], key_of: Callable[[T], str] | None = None
    ) -> None:
        self._open: dict[K, DmBurst[T]] = {}
        self._cards: dict[Hashable, DmBurst[T]] = {}
        self._text_of = text_of
        self._key_of = key_of
        self._stopping = False

    def join(self, key: K, item: T) -> DmBurst[T] | None:
        """Add `item` to the conversation's open burst; None when it has none or holds none."""
        burst = self._open.get(key)
        if burst is None or burst.closed or burst.refused or burst.seconds == 0:
            return None
        burst.add(item)
        return burst

    def open(self, key: K, first: T) -> DmBurst[T]:
        burst = DmBurst(first, self._text_of, self._key_of)
        if self._stopping:
            burst.stop()
        self._open[key] = burst
        return burst

    def rekey(self, old: K, new: K, burst: DmBurst[T], *, replace_existing: bool = True) -> bool:
        """Move an open burst to a different key, leaving it in place if the move is refused."""
        if not replace_existing and new in self._open:
            return False
        if self._open.get(old) is not burst or burst.closed or burst.refused:
            return False
        del self._open[old]
        self._open[new] = burst
        return True

    def _remove(self, burst: DmBurst[T]) -> bool:
        for key, current in self._open.items():
            if current is burst:
                del self._open[key]
                self._cards = {
                    card: held for card, held in self._cards.items() if held is not burst
                }
                return True
        return False

    def remember_card(self, card: Hashable, burst: DmBurst[T]) -> None:
        """Associate a posted pick card with only the burst that opened it."""
        if any(current is burst for current in self._open.values()) and not (
            burst.closed or burst.refused
        ):
            self._cards[card] = burst

    def card_burst(self, card: Hashable) -> DmBurst[T] | None:
        """A late card cannot claim a different burst opened for the same person."""
        burst = self._cards.get(card)
        if (
            burst is not None
            and not (burst.closed or burst.refused)
            and any(current is burst for current in self._open.values())
        ):
            return burst
        return None

    def forget_card(self, card: Hashable, burst: DmBurst[T]) -> None:
        if self._cards.get(card) is burst:
            del self._cards[card]

    async def end(self, burst: DmBurst[T]) -> list[T]:
        """Close `burst`, so later messages open a new one; the messages it never answered."""
        self._remove(burst)
        return await burst.close()

    def wake(self, key: K) -> None:
        """A pick was made for `key`: its held burst looks again now."""
        if (burst := self._open.get(key)) is not None:
            burst.wake()

    def refuse(self, burst: DmBurst[T]) -> None:
        """Refuse a pick's own burst only while that same burst is still open."""
        if any(current is burst for current in self._open.values()) and not burst.closed:
            burst.refuse()

    def detach(self, burst: DmBurst[T]) -> DmBurst[T] | None:
        """Remove and refuse a burst without awaiting its reaction cleanup.

        A caller may then tell the person while a fresh message opens a new burst.
        An already settled burst cannot remove or refuse a newer one.
        """
        if burst.closed or not self._remove(burst):
            return None
        burst.refuse()
        return burst

    def stop(self) -> None:
        """Skip every wait, now and in bursts opened later: the process is stopping."""
        self._stopping = True
        for burst in self._open.values():
            burst.stop()
