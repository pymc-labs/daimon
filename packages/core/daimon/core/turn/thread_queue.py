"""In-process thread ownership and per-author drain, with adapter policies supplied as callbacks.

These views use the adapters' existing collections. Admission fences, tenant and
process slots, durable dedupe and turn execution remain with their callers.
"""

from collections.abc import Awaitable, Callable, Hashable
from time import monotonic
from typing import cast

from daimon.core.turn import steering

QUEUE_NOTICE_AFTER_S = 3.0 * 60.0
QUEUE_NOTICE = "Still working on the previous message — yours runs next."


class HeldThreads[Key: Hashable](set[Key]):
    """Thread ownership plus one queue notice per active turn.

    Reserve the notice synchronously before platform I/O so simultaneous
    mentions cannot post duplicates. Releasing ownership forgets all state.
    """

    def __init__(self, *, clock: Callable[[], float] = monotonic) -> None:
        super().__init__()
        self._clock = clock
        self._started: dict[Key, float] = {}
        self._notified: set[Key] = set()
        self._generations: dict[Key, object] = {}
        self._replies: dict[Key, steering.Reply] = {}

    def start_turn(self, key: Key) -> None:
        self._started[key] = self._clock()
        self._generations[key] = object()
        self._notified.discard(key)
        self._replies[key] = steering.begin()

    def add(self, element: Key) -> None:
        if element not in self:
            self.start_turn(element)
        super().add(element)

    def discard(self, element: Key) -> None:
        super().discard(element)
        self._started.pop(element, None)
        self._generations.pop(element, None)
        self._notified.discard(element)
        self._replies.pop(element, None)

    async def offer(
        self,
        key: Key,
        person: str,
        text: str,
        message_key: str,
        load: steering.Load | None = None,
    ) -> bool:
        """Steer a queued message, and the files `load` reads, into the thread's running
        reply (`steering`).

        Call it right after queueing, with no await between; True shows it was taken.
        """
        return await steering.offer(self._replies.get(key), person, text, message_key, load)

    def generation(self, key: Key) -> object | None:
        return self._generations.get(key)

    def is_current(self, key: Key, generation: object | None) -> bool:
        """Fence a notice delayed by platform I/O against release or a new turn."""
        return generation is not None and key in self and self.generation(key) is generation

    def should_notify(self, key: Key) -> bool:
        started = self._started.get(key)
        if (
            key not in self
            or started is None
            or key in self._notified
            or self._clock() - started < QUEUE_NOTICE_AFTER_S
        ):
            return False
        self._notified.add(key)
        return True


def group_by_author[Message, Author: Hashable](
    queued: list[Message],
    author: Callable[[Message], Author | None],
    *,
    separate: Callable[[Message], bool],
) -> list[list[Message]]:
    """Keep first-seen author order and arrival order within each author.

    A port can return None after reporting an authorless message to skip it.
    `separate` keeps a button request as its own turn, flushing ordinary groups
    on either side so a later mention cannot be folded ahead of that request.
    """
    result: list[list[Message]] = []
    groups: dict[Author, list[Message]] = {}
    for message in queued:
        if separate(message):
            # Button input is a distinct request, even when the same person
            # sends ordinary mentions on either side of it.
            result.extend(groups.values())
            groups.clear()
            result.append([message])
        elif (key := author(message)) is not None:
            groups.setdefault(key, []).append(message)
    result.extend(groups.values())
    return result


class ThreadQueue[Key: Hashable, Message]:
    def __init__(
        self,
        processing: set[Key],
        pending: dict[Key, list[Message]],
        *,
        start_turn: Callable[[Key], None],
    ) -> None:
        self.processing = processing
        self.pending = pending
        self._start_turn = start_turn
        # A turn can open a nested drain while handing off one author group.
        # Keep each drain's batch separately so the inner one cannot replace it.
        self._owned: dict[Key, list[list[Message]]] = {}
        # A started turn may already have answered through its own recovery
        # path. Only groups that never started can move to a later owner.
        self._restored: dict[Key, dict[int, bool]] = {}

    def enqueue(self, key: Key, message: Message) -> None:
        """Append synchronously, before a port awaits its wait response."""
        self.pending.setdefault(key, []).append(message)

    def claim(self, key: Key) -> None:
        self.processing.add(key)

    def release_pending(
        self,
        key: Key,
        release: Callable[[], None],
        *,
        retain_restored: bool = False,
        retain_fresh: bool = False,
    ) -> list[Message]:
        """Transfer leftovers to adapter cleanup and release without an await.

        A drain has restored its unresolved batch before this point. When
        `retain_restored` is set, never-started groups wait for the next owner;
        groups that started keep the adapter's existing outcome. No
        arrival can interleave the empty check, transfer and release.
        """
        if self._owned.get(key):
            raise RuntimeError("cannot release a thread with an owned batch")
        unstarted = self.pending.pop(key, [])
        restored = self._restored.pop(key, {})
        retained = [
            item
            for item in unstarted
            if (retain_restored and restored.get(id(item)))
            or (retain_fresh and id(item) not in restored)
        ]
        retained_ids = {id(item) for item in retained}
        transferred = [
            item
            for item in unstarted
            if id(item) not in retained_ids and (not retain_restored or id(item) not in restored)
        ]
        if retained:
            self.pending[key] = retained
            kept_restored = {id(item): True for item in retained if id(item) in restored}
            if kept_restored:
                self._restored[key] = kept_restored
        try:
            release()
        except BaseException:
            if unstarted:
                retained_ids = {id(item) for item in retained}
                later = [item for item in self.pending.get(key, []) if id(item) not in retained_ids]
                self.pending[key] = unstarted + later
                self._restored[key] = restored
            raise
        return transferred

    async def drain(
        self,
        key: Key,
        *,
        compose: Callable[[list[Message]], list[list[Message]]],
        run: Callable[[list[Message]], Awaitable[None]],
        initial: list[Message] | list[list[Message]] | None = None,
        steered: tuple[Callable[[Message], str], Callable[[list[Message]], Awaitable[None]]]
        | None = None,
        omit: Callable[[list[Message]], Awaitable[None]] | None = None,
        before_run: Callable[[list[Message]], Awaitable[bool]] | None = None,
    ) -> None:
        """Keep each taken batch owned through reconciliation and turn handoff.

        On an escaping error or cancellation, unresolved items return to the
        front of pending for the adapter's existing cleanup. `before_run`
        checks each group after steering. A false result hands the group to
        that callback's cleanup without starting a turn.
        """
        if initial is not None and (not initial or isinstance(initial[0], list)):
            # Teams still supplies pre-grouped turns. Preserve its existing
            # admission and shutdown boundaries until that adapter owns ends.
            turns = cast("list[list[Message]]", initial)
            while turns:
                for turn in turns:
                    self._start_turn(key)
                    await run(turn)
                queued = self.pending.pop(key, [])
                if steered is not None:
                    key_of, finish = steered
                    taken = {id(item) for item in queued if await steering.took(key_of(item))}
                    if taken:
                        await finish([item for item in queued if id(item) in taken])
                    queued = [item for item in queued if id(item) not in taken]
                turns = compose(queued)
            return

        owned: list[Message] = []
        self._owned.setdefault(key, []).append(owned)
        confirmed: set[int] = set()
        started: dict[int, Message] = {}
        turns: list[list[Message]] | None = None
        try:
            while True:
                if turns is None:
                    if initial is None:
                        queued = self.pending.pop(key, [])
                        self._restored.pop(key, None)
                    else:
                        queued = cast("list[Message]", initial)
                        initial = None
                    if not queued:
                        # No await separates this check from the caller's release.
                        return
                    owned.extend(queued)
                    if steered is not None:
                        key_of, finish = steered
                        for message in queued:
                            if await steering.took(key_of(message)):
                                confirmed.add(id(message))
                        taken = [message for message in queued if id(message) in confirmed]
                        if taken:
                            await finish(taken)
                            self._drop_owned(owned, taken)
                            confirmed.difference_update(id(message) for message in taken)
                    active_ids = {id(message) for message in owned}
                    active = [message for message in queued if id(message) in active_ids]
                    turns = compose(active)
                    # Author grouping affects execution, never the owner's order.
                    included = {id(message) for turn in turns for message in turn}
                    owned_ids = {id(message) for message in owned}
                    omitted = [
                        message
                        for message in queued
                        if id(message) in owned_ids and id(message) not in included
                    ]
                    if omitted and omit is None:
                        raise RuntimeError("composed messages need an explicit handoff")
                    if omitted and omit is not None:
                        await omit(omitted)
                        owned_ids = {id(message) for message in owned}
                        if any(id(message) in owned_ids for message in omitted):
                            raise RuntimeError("omitted messages were not handed off")
                    if not turns:
                        turns = None
                        continue
                for turn in turns:
                    if before_run is not None and not await before_run(turn):
                        self._drop_owned(owned, turn)
                        continue
                    self._start_turn(key)
                    started.update((id(message), message) for message in turn)
                    await run(turn)
                    # Adapters explicitly hand off terminal messages. A return
                    # without handoff leaves them for the adapter's recovery.
                turns = None
                started = {id(message): message for message in owned if id(message) in started}
        finally:
            stack = self._owned[key]
            stack[:] = [batch for batch in stack if batch is not owned]
            if not stack:
                self._owned.pop(key)
            unresolved = [message for message in owned if id(message) not in confirmed]
            if unresolved:
                self.pending[key] = unresolved + self.pending.get(key, [])
                self._restored.setdefault(key, {}).update(
                    {id(message): id(message) not in started for message in unresolved}
                )

    def _drop_owned(self, owned: list[Message], items: list[Message]) -> None:
        ids = {id(item) for item in items}
        owned[:] = [item for item in owned if id(item) not in ids]

    def handed_off(self, key: Key, items: list[Message]) -> None:
        """Record items an adapter has answered before its later cleanup awaits."""
        stack = self._owned.get(key)
        if stack is None:
            raise RuntimeError("no owned thread batch to hand off")
        self._drop_owned(stack[-1], items)


def claim_dispatch[Key: Hashable, DispatchKey: Hashable, Request](
    processing: set[Key],
    key: Key,
    deferred: dict[DispatchKey, Request],
    dispatch_key: DispatchKey,
    request: Request,
    *,
    merge: Callable[[Request | None, Request], Request] | None = None,
    admit: Callable[[], bool] = lambda: True,
    claim_slot: bool = True,
) -> bool:
    """Remember a busy dispatch, otherwise check its port's cap and claim.

    No await may separate the busy/cap decisions from the claim. Teams merges
    regional URLs and wake caps, then claims both slots in its holding context;
    the other ports keep the last request and claim here.
    """
    if key in processing:
        deferred[dispatch_key] = (
            request if merge is None else merge(deferred.get(dispatch_key), request)
        )
        return False
    if not admit():
        return False
    if claim_slot:
        processing.add(key)
    return True


async def dispatch_and_drain(
    dispatch: Callable[[], Awaitable[None]],
    drain: Callable[[], Awaitable[None]],
    *,
    drain_on_error: bool = False,
) -> None:
    """Drain after success, or also after Exception for Discord.

    Cancellation bypasses the error drain, as in the original callers.
    """
    try:
        await dispatch()
    except Exception:
        if drain_on_error:
            await drain()
        raise
    await drain()


def release_thread[Key: Hashable, DispatchKey: Hashable, Request](
    processing: set[Key],
    key: Key,
    deferred: dict[DispatchKey, Request],
    *,
    dispatch_keys: Callable[[], list[DispatchKey]],
    draining: bool,
    resume: Callable[[DispatchKey, Request], object],
    on_release: Callable[[], object] = lambda: None,
) -> None:
    """Free ownership, then consume deferred requests and spawn their resumes.

    Even during shutdown requests are removed, with durable rows left for a
    later turn. Spawning stays synchronous so the owner's cleanup cannot wait.
    """
    processing.discard(key)
    on_release()
    for dispatch_key in dispatch_keys():
        request = deferred.pop(dispatch_key, None)
        if request is not None and not draining:
            resume(dispatch_key, request)
