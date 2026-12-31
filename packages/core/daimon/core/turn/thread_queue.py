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

    def enqueue(self, key: Key, message: Message) -> None:
        """Append synchronously, before a port awaits its wait response."""
        self.pending.setdefault(key, []).append(message)

    def claim(self, key: Key) -> None:
        self.processing.add(key)

    def release_pending(self, key: Key, release: Callable[[], None]) -> list[Message]:
        """Transfer leftovers to adapter cleanup and release without an await.

        A drain has restored its unresolved batch before this point. No other
        arrival can interleave the empty check, transfer and release.
        """
        if self._owned.get(key):
            raise RuntimeError("cannot release a thread with an owned batch")
        unstarted = self.pending.pop(key, [])
        try:
            release()
        except BaseException:
            if unstarted:
                self.pending[key] = unstarted + self.pending.get(key, [])
            raise
        return unstarted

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
        defer: Callable[[], bool] = lambda: False,
    ) -> None:
        """Keep each taken batch owned through reconciliation and turn handoff.

        On an escaping error or cancellation, unresolved items return to the
        front of pending for the adapter's existing cleanup. `defer` lets a
        shutting-down adapter transfer them to its durable hold instead.
        """
        owned: list[Message] = []
        self._owned.setdefault(key, []).append(owned)
        confirmed: set[int] = set()
        turns: list[list[Message]] | None = None
        # A caller that supplies pre-grouped initial turns owns them at the
        # old turn boundary. Other callers supply arrival-ordered messages.
        pregrouped = initial is not None and bool(initial) and isinstance(initial[0], list)
        legacy_handoff = pregrouped
        if pregrouped:
            turns = cast("list[list[Message]]", initial)
            owned.extend(message for turn in turns for message in turn)
            initial = None
        elif initial is not None:
            owned.extend(cast("list[Message]", initial))
        try:
            while True:
                if defer():
                    return
                if turns is None:
                    queued = (
                        cast("list[Message]", initial)
                        if initial is not None
                        else self.pending.pop(key, [])
                    )
                    initial = None
                    if not queued:
                        # No await separates this check from the caller's release.
                        return
                    if not owned:
                        owned.extend(queued)
                    if steered is not None:
                        key_of, finish = steered
                        for message in queued:
                            if await steering.took(key_of(message)):
                                confirmed.add(id(message))
                                await finish([message])
                                self._drop_owned(owned, [message])
                                confirmed.discard(id(message))
                    turns = compose(owned)
                    # Author grouping affects execution, never the owner's order.
                    included = {id(message) for turn in turns for message in turn}
                    omitted = [message for message in owned if id(message) not in included]
                    if omitted and omit is None:
                        if legacy_handoff:
                            # The pre-grouped caller may move work back to its
                            # existing shutdown hold during composition.
                            self._drop_owned(owned, omitted)
                        else:
                            raise RuntimeError("composed messages need an explicit handoff")
                    if omitted and omit is not None:
                        await omit(omitted)
                        owned_ids = {id(message) for message in owned}
                        if any(id(message) in owned_ids for message in omitted):
                            raise RuntimeError("omitted messages were not handed off")
                    if not turns:
                        turns = None
                        if legacy_handoff:
                            return
                        continue
                for turn in turns:
                    if defer():
                        return
                    self._start_turn(key)
                    if pregrouped:
                        self._drop_owned(owned, turn)
                    await run(turn)
                    if legacy_handoff:
                        self._drop_owned(owned, turn)
                    # Adapters explicitly hand off terminal messages. A return
                    # without handoff leaves them for the adapter's recovery.
                if owned:
                    return
                turns = None
                pregrouped = False
        finally:
            stack = self._owned[key]
            stack[:] = [batch for batch in stack if batch is not owned]
            if not stack:
                self._owned.pop(key)
            unresolved = [message for message in owned if id(message) not in confirmed]
            if unresolved:
                self.pending[key] = unresolved + self.pending.get(key, [])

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
