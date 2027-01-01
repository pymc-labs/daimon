"""Revocable output authorization shared by lifecycle and platform write boundaries."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Final, Literal

from daimon.core.access_policy import place_thread_id
from daimon.core.audience_gate import (
    AUDIENCE_CONTAINED,
    GATED_PLATFORMS,
    log_shadow_refusal,
    read_audience_mode,
)
from daimon.core.audience_refusal import AUDIENCE_UNCONFIRMED, ROOM_ACCESS_CHANGED, audience_refusal
from daimon.core.channel_audience import AudienceMode, settled_audience
from daimon.core.turn.errors import (
    AdmissionDenied,
    AudienceUnconfirmed,
    is_decided,
)
from daimon.core.turn_hold import TurnHold
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: The pauses before a last access check that could not tell is asked again.
FINAL_CHECK_RETRY_S = (1.0, 2.0)


async def ask_until_decided[T](
    check: Callable[[], Awaitable[T]], *, final: tuple[type[Exception], ...] = ()
) -> T:
    """`check`'s answer, asked again after each of `FINAL_CHECK_RETRY_S` while it only could not
    tell (`is_decided`). What it raised last is raised, and one of `final` at once."""
    for pause in (*FINAL_CHECK_RETRY_S, None):
        try:
            return await check()
        except Exception as error:
            if pause is None or isinstance(error, final) or is_decided(error):
                raise
            await asyncio.sleep(pause)
    raise AssertionError("unreachable")


type Question = Literal["turn", "access", "session", "money"]

#: The questions of a watch's last check, and whether what one raises, a refusal or a fault,
#: withholds a finished answer.
WITHHOLDS_ANSWER: Final[Mapping[Question, bool]] = {
    # Whether this is still that report's own turn.
    "turn": True,
    # Who may have the answer (`decide_who_may`).
    "access": True,
    # What the session's next input runs under (`decide_next_input`), and whether the session is
    # still mounted for it. The next input asks again.
    "session": False,
    # Asked last: the answer is already paid for.
    "money": False,
}


@dataclass
class LastCheck:
    """What a watch's last check was asking when it raised."""

    asking: Question = "turn"


def withholds_answer(*, asking: Question, failed: bool) -> bool:
    """Whether what a turn's last check raised, while `asking`, keeps its answer from a caller
    that takes it from the turn's state. Among watches only a report in direct messages does; the
    others deliver through the lifecycle, which nothing raised here passes
    (`test_watch_reports_out_of_money`).

    A turn that `failed` has no answer to withhold and ends as its failure; the next one asks
    who may have it at its start.
    """
    return not failed and WITHHOLDS_ANSWER[asking]


@dataclass
class OutputAuthorization:
    authorize: Callable[[], Awaitable[None]]
    failed: bool = False
    #: The refusal that set `failed`. Every later output is refused with its reason and
    #: detail, so the turn's end says why (`close` leaves none: a plain refusal).
    refusal: AdmissionDenied | None = None
    #: Whether a refusal that only could not tell is asked again at the next output. Set for a
    #: watch, whose last check is retried; the room gate keeps every refusal (see `check`).
    asks_again_when_undecided: bool = False
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def check(self) -> None:
        async with self._lock:
            if self.failed:
                raise _refuse_repeated_output(self.refusal)
            try:
                await self.authorize()
            except asyncio.CancelledError:
                # Cancelling a progress render is not evidence of revoked access.
                # This output stays cancelled; the next output must check again.
                raise
            except AdmissionDenied as refusal:
                # A refusal persists: a proved denial, and an answer whose room could not be
                # confirmed in time (so nothing after it is half-delivered or reordered).
                # Transport errors, and a skipped progress update (`AudienceUnconfirmed`),
                # refuse this output and leave later delivery free to check again.
                if is_decided(refusal) or not self.asks_again_when_undecided:
                    self.failed = True
                    self.refusal = refusal
                raise

    def close(self) -> None:
        self.failed = True


def _refuse_repeated_output(refusal: AdmissionDenied | None) -> AdmissionDenied:
    """A fresh copy of the kept refusal, with its reason and detail."""
    if refusal is None:
        return AdmissionDenied(reason="invoker_not_allowed")
    again = AdmissionDenied(
        reason=refusal.reason,
        detail=refusal.detail,
        cause=refusal.cause,
        provider=refusal.provider,
    )
    again.site = refusal.site
    return again


#: How long the room gate waits for a republish of the server's facts before a write the
#: next one replaces (a progress update). Every other write waits the full `FACTS_WAIT_S`.
REPLACEABLE_WAIT_S = 3.0
_REPLACEABLE: ContextVar[bool] = ContextVar("output_replaceable", default=False)


@contextmanager
def replaceable_output() -> Iterator[None]:
    """Mark the writes in this block as ones the next write replaces, such as a progress
    update: the room gate waits at most `REPLACEABLE_WAIT_S` for the room's facts, then
    refuses the write without keeping the refusal (`AudienceUnconfirmed`), and the caller
    skips it. Any other write carries the answer: it waits the full budget, and a refusal
    ends the turn's output."""
    token = _REPLACEABLE.set(True)
    try:
        yield
    finally:
        _REPLACEABLE.reset(token)


_CURRENT: ContextVar[OutputAuthorization | None] = ContextVar("output_authorization", default=None)


@contextmanager
def output_authorization(authorization: OutputAuthorization | None) -> Iterator[None]:
    token = _CURRENT.set(authorization)
    try:
        yield
    finally:
        _CURRENT.reset(token)


def output_is_guarded() -> bool:
    return _CURRENT.get() is not None


async def authorize_output() -> None:
    authorization = _CURRENT.get()
    if authorization is not None:
        await authorization.check()


class OutputGate:
    """Keep the same latch on late cleanup and inherited background write tasks."""

    output_authorization: OutputAuthorization | None = None
    #: The room-audience latch (`audience_hold`), kept apart from `output_authorization`: that
    #: one restricts a watch's or direct message's output, and detached file sweeps read it as
    #: such. This one never does.
    audience_latch: OutputAuthorization | None = None

    def set_output_authorization(self, authorization: OutputAuthorization) -> None:
        self.output_authorization = authorization

    def set_audience_latch(self, latch: OutputAuthorization) -> None:
        self.audience_latch = latch

    def _combined(self) -> OutputAuthorization | None:
        first, second = self.output_authorization, self.audience_latch
        if second is None:
            return first
        if first is None:
            return second

        async def both() -> None:
            await first.check()
            await second.check()

        return OutputAuthorization(both)

    async def check_output(self) -> None:
        if self.output_authorization is not None:
            await self.output_authorization.check()
        if self.audience_latch is not None:
            await self.audience_latch.check()

    def guarded_output[**P, R](self, call: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R]]:
        async def guarded(*args: P.args, **kwargs: P.kwargs) -> R:
            with output_authorization(self._combined()):
                await authorize_output()
                return await call(*args, **kwargs)

        return guarded


def audience_output_check(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str | None,
    thread_id: str | None,
    hold: TurnHold | None,
    agent: str | None,
    mode: AudienceMode | None = None,
    space_binding: str | None = None,
    space_check: Callable[[], Awaitable[str | None]] | None = None,
) -> Callable[[], Awaitable[None]] | None:
    """Gate A: the check a turn's output latch runs before each post and edit in its room.

    None when there is nothing to check: a platform with no `audience_hold`, or a turn
    with no room (a direct message, the web app). `mode` is the one the turn was admitted
    under (`Admission.audience_mode`); with None it is read once, at the first output, and a
    failed read raises and that output is refused. In `shadow` a fact that cannot be read is
    logged and the output goes ahead; in `on` it refuses.

    The fact is read with `settled_audience`, so a write in the seconds while the server's
    facts are republished waits for them (`REPLACEABLE_WAIT_S` for a progress update, else
    the full budget) instead of reading the gap as contained. A known contained room
    refuses with `AdmissionDenied` (`AUDIENCE_CONTAINED`), which the latch keeps for the
    rest of the turn. Facts still unknown after the wait refuse a progress update alone
    (`AudienceUnconfirmed`, not kept: it is skipped); any other write carries the answer, so
    its refusal (`AUDIENCE_UNCONFIRMED`) is kept and ends the turn's output.
    """
    if platform not in GATED_PLATFORMS or channel_id is None:
        return None
    thread = place_thread_id(thread_id)
    thread = None if thread == channel_id else thread
    destination = thread or channel_id
    parent = channel_id if thread else None
    state: dict[str, AudienceMode | bool] = {} if mode is None else {"mode": mode}

    async def check() -> None:
        async def check_space() -> None:
            if space_binding is not None and space_check is not None:
                current_space = await space_check()
                if current_space is not None and current_space != space_binding:
                    raise AdmissionDenied(reason="invoker_not_allowed", detail=ROOM_ACCESS_CHANGED)

        mode = state.get("mode")
        if mode is None:
            mode = state["mode"] = await read_audience_mode(
                sessionmaker,
                tenant_id=tenant_id,
                platform=platform,
                channel_id=destination,
                parent_id=parent,
            )
        if mode == "off":
            await check_space()
            return
        # A held answer in its own room passes whatever the fact says: it reads the fact
        # (an unreadable one still refuses) but never waits for it.
        held_here = hold is not None and hold.contains(destination, parent)
        replaceable = _REPLACEABLE.get()
        try:
            # Its own session, with reads only: the wait may commit it.
            async with sessionmaker() as session:
                fact = await settled_audience(
                    session,
                    tenant_id=tenant_id,
                    platform=platform,
                    channel_id=channel_id,
                    wait=not held_here,
                    budget_s=REPLACEABLE_WAIT_S if replaceable else None,
                )
        except Exception as exc:
            if mode != "shadow":
                raise
            log_shadow_refusal(
                tenant_id=tenant_id,
                channel_id=destination,
                agent=agent,
                reason=type(exc).__name__,
                kind="fact_unreadable",
            )
            await check_space()
            return
        if audience_refusal(fact, hold, destination, parent) is None:
            await check_space()
            return
        if mode == "shadow":
            if not state.get("logged"):
                state["logged"] = True
                log_shadow_refusal(tenant_id=tenant_id, channel_id=destination, agent=agent)
            await check_space()
            return
        if fact.known:
            raise AdmissionDenied(reason="invoker_not_allowed", detail=AUDIENCE_CONTAINED)
        if replaceable:
            raise AudienceUnconfirmed()
        raise AdmissionDenied(reason="invoker_not_allowed", detail=AUDIENCE_UNCONFIRMED)

    return check
