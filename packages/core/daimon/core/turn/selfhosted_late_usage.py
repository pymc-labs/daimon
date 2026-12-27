"""Re-read a self-hosted session whose requests still wait on their usage, outside a turn.

The harness can report a request after Daimon stopped reading its turn: a reply stopped
mid-stream is reported some seconds after its turn ended, a reader cut off by its
deadline misses the end, and a stopped long job reads no more. The next turn in that
conversation reads it (`replay_usage`); when none comes, the scheduler does. It takes a
binding once the newest request still waiting there (its usage row, or the mark of one no
person pays for) was seen `TAKE_AFTER` ago, or once a
reply whose last read or cancel failed marked its session's tail unread, reads the
session's events past the binding's replay cursor (from the start for a long job, which
keeps none) and records them as a turn does, billed to whom each turn's admission names.
A read that succeeds once the reply could have ended (the longest time limit plus
`TAKE_AFTER`) is the binding's last: a failed request is never reported, and an unread
tail is then read to its end; a request the harness closed with an estimate is read on for
`CLOSED_WAIT` more, as the harness reports it within seconds or when its container next
starts. Each read runs in the background, and only in a slot no reply could
need until the last hour. A failed read backs off and
retries; it gives up a day after the request was seen. Both log once, and a request still
unknown then bills its estimate (`bill_estimate`): the harness's, else the one it shows. A
request billed by an estimate that names its generation is read on a little past that day
(`SETTLE_GRACE`), but only a few times (`ESTIMATE_DELAYS_S`): the harness reports the
gateway's record when it appears, which replaces it.
A turn reading the same session meanwhile records each revision once, and the replay
cursor only moves forward.
"""

from __future__ import annotations

import asyncio
import contextvars
import os
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING

import httpx
import structlog
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.stores import selfhosted_usage as contexts
from daimon.core.turn.ceiling import LONGEST_TURN_CEILING_S

if TYPE_CHECKING:
    from daimon.core.stores.selfhosted_usage import AwaitedUsage
    from mux.contracts.usage import UsageObservation
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

#: How long after the newest waiting request was seen the scheduler reads its session:
#: by then the reply's own reads, and the harness's late report, are over.
TAKE_AFTER = timedelta(minutes=1)

#: How long past a reply's end a request the harness closed with an estimate is read on, for
#: the report it makes within seconds, or at its container's next start: a few reads.
CLOSED_WAIT = timedelta(minutes=10)

#: The waits between re-reads of one binding, the last repeating.
DELAYS_S = (60.0, 120.0, 240.0, 480.0, 960.0, 1920.0)

#: The waits between re-reads of a request billed by its estimate, then no more: about half
#: an hour, seven hours and 23 hours after it. Each read starts a container that is gone, which
#: then asks the gateway at once, so another two minutes later reads what it was told.
ESTIMATE_DELAYS_S = (120.0, 1800.0, 120.0, 21_600.0, 120.0, 57_600.0, 120.0)

#: The wait after a harness with no free slot refused a read, which counts as no read.
FULL_DELAY_S = 600.0

#: A request seen this long ago is given up on: logged once, left pending.
GIVE_UP_AFTER = timedelta(days=1)

#: How long before that a read of an unmeasured request starts its container in any slot.
LAST_READS = timedelta(hours=1)

#: An estimate awaiting its record is read this long past `GIVE_UP_AFTER`: the harness asks
#: for the record last a day after the estimate, and a read must follow (`DELAYS_S`).
SETTLE_GRACE = timedelta(hours=1)

#: The revision of a harness's estimate (`mux.drivers.selfhosted.normalize.usage`).
ESTIMATE_REVISION = 2

#: Most sessions read at once, and bindings one pass looks at.
PASS_READS, PASS_ROWS = 4, 200

#: How long one read of a session's events may take.
READ_TIMEOUT_S = 20.0


class SelfhostedRereads:
    """The scheduler's re-reads of self-hosted sessions, one binding at a time, each in the
    background so a slow harness never holds the scheduler's pass."""

    def __init__(
        self,
        *,
        delays_s: Sequence[float] = DELAYS_S,
        take_after: timedelta = TAKE_AFTER,
        give_up_after: timedelta = GIVE_UP_AFTER,
        reads: int = PASS_READS,
    ) -> None:
        self._delays, self._take_after = tuple(delays_s), take_after
        self._give_up_after, self._reads = give_up_after, reads
        #: Keyed by binding, waiting request (None: its unread tail) and whether an estimate
        #: billed it: a newer request on a binding starts fresh, and so does one now billed.
        self._due: dict[tuple[str, str | None, bool], tuple[int, datetime]] = {}
        #: Requests given up on, or that no reply reads: listed still, never read again.
        self._ended: set[tuple[str, str | None, bool]] = set()
        self._tasks: dict[tuple[str, str | None, bool], asyncio.Task[None]] = {}

    async def run(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        *,
        markup: Decimal,
        now: datetime,
        environ: Mapping[str, str] = os.environ,
    ) -> int:
        """One pass: the reads started, at most `reads` running at once; never waits on one."""
        async with sessionmaker() as db:
            waiting = await contexts.awaited_usage(
                db,
                seen_since=now - 2 * self._give_up_after,
                estimated_since=now - self._give_up_after - SETTLE_GRACE,
                limit=PASS_ROWS,
            )
        listed = {(each.binding_id, each.request_id, each.estimated) for each in waiting}
        self._due = {key: due for key, due in self._due.items() if key in listed}
        self._ended &= listed
        started = 0
        for each in waiting:
            key, seen = (each.binding_id, each.request_id, each.estimated), each.seen_at
            if key in self._tasks or key in self._ended or now - seen < self._take_after:
                continue
            if now - seen > self._give_up_after + (SETTLE_GRACE if each.estimated else timedelta()):
                self._ended.add(key)
                if not each.estimated:  # an estimate whose record never appeared stands
                    log.warning(
                        "selfhosted_late_usage.gave_up", binding_id=key[0], seen_at=str(seen)
                    )
                    await bill_estimate(sessionmaker, each, markup=markup)
                continue
            attempt, at = self._due.get(key, (0, now))
            if at <= now and len(self._tasks) < self._reads:
                started += 1
                # A fresh context: nothing of the scheduler's pass carries over.
                task = asyncio.create_task(
                    self._read(
                        sessionmaker, each, attempt, markup=markup, now=now, environ=environ
                    ),
                    context=contextvars.Context(),
                )
                self._tasks[key] = task
                task.add_done_callback(lambda _, key=key: self._tasks.pop(key, None))
        return started

    async def wait(self) -> None:
        """Until every started read has finished."""
        while self._tasks:
            # Not gather: on finished tasks it never yields, so their removal never runs.
            await asyncio.wait(self._tasks.values())

    async def _read(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        each: AwaitedUsage,
        attempt: int,
        *,
        markup: Decimal,
        now: datetime,
        environ: Mapping[str, str],
    ) -> None:
        from mux.drivers.selfhosted.wire import POOL_FULL
        from mux.errors import ProviderError

        key = (each.binding_id, each.request_id, each.estimated)
        full = False
        try:
            async with (
                httpx.AsyncClient(timeout=READ_TIMEOUT_S) as client,
                asyncio.timeout(READ_TIMEOUT_S),
            ):
                if not await reread(
                    sessionmaker, each, http=client, environ=environ, markup=markup, now=now
                ):
                    self._ended.add(key)
        except Exception as error:
            full = isinstance(error, ProviderError) and error.native_error_code == POOL_FULL
            log.info(
                "selfhosted_late_usage.retry",
                causes=backend_refusal_causes(error),
                binding_id=key[0],
                attempt=attempt + 1,
                error_class=type(error).__name__,
            )
        if full:
            self._due[key] = (attempt, now + timedelta(seconds=FULL_DELAY_S))
        elif each.estimated and attempt >= len(ESTIMATE_DELAYS_S):
            self._ended.add(key)
        else:
            delays = ESTIMATE_DELAYS_S if each.estimated else self._delays
            delay = delays[min(attempt, len(delays) - 1)]
            self._due[key] = (attempt + 1, now + timedelta(seconds=delay))


async def bill_estimate(
    sessionmaker: async_sessionmaker[AsyncSession], waiting: AwaitedUsage, *, markup: Decimal
) -> None:
    """Bill a paid request the scheduler stops waiting on, still unknown, at the estimate the
    harness closed it with (`contexts.CLOSED`), else the one its cost shows
    (`unmeasured_estimate`), marked: as the harness's own estimate revision, so it is billed
    once and a later report still replaces it."""
    from daimon.core.selfhosted_usage import (
        record_selfhosted_usage,
        turn_admission_key,
        unmeasured_estimate,
    )
    from daimon.core.stores import selfhosted_catalog

    if (
        waiting.observation is None
        or (estimate := unmeasured_estimate(waiting.observation)) is None
    ):
        return
    try:
        async with sessionmaker() as db:
            setup = await selfhosted_catalog.get_setup(db, tenant_id=waiting.tenant_id)
            closed = await contexts.closed(
                db,
                tenant_id=waiting.tenant_id,
                binding_id=waiting.binding_id,
                request_id=estimate.id,
            )
        if setup is None:
            return
        await record_selfhosted_usage(
            sessionmaker=sessionmaker,
            binding_id=waiting.binding_id,
            observation=estimate.model_copy(
                update={
                    "revision": ESTIMATE_REVISION,
                    # The harness reported nothing, so it looks for no record: none is awaited.
                    "native_meter": {
                        name: value
                        for name, value in estimate.native_meter.items()
                        if name != "generation_id"
                    },
                    **(closed or {}),
                }
            ),
            tenant_id=waiting.tenant_id,
            platform_user_id=waiting.platform_user_id,
            infrastructure_usd=setup.infrastructure_usd,
            admission_key=None
            if estimate.turn_id is None
            else turn_admission_key(estimate.turn_id),
            markup=markup,
            channel_id=waiting.channel_id,
            agent_id=setup.agent_id,
        )
    except Exception as error:  # the next scheduler process tries again
        log.warning(
            "selfhosted_late_usage.estimate_failed",
            binding_id=waiting.binding_id,
            error_class=type(error).__name__,
        )


async def reread(
    sessionmaker: async_sessionmaker[AsyncSession],
    waiting: AwaitedUsage,
    *,
    http: httpx.AsyncClient,
    environ: Mapping[str, str],
    markup: Decimal,
    now: datetime,
) -> bool:
    """Read the session's events past the binding's replay cursor and record their usage;
    False when its thread moved to another session, or once its reply could have ended:
    the waiting request still unmeasured (billed its estimate), or the unread tail read to its
    end (unmarked); either way a waiting request is billed its estimate. A request billed by
    an estimate awaiting its record is read on, and one the harness closed with an estimate
    for `CLOSED_WAIT` more: the harness reports it later."""
    from daimon.core.selfhosted_models import harness_transport
    from daimon.core.selfhosted_usage import (
        record_selfhosted_usage,
        replay_usage,
        turn_admission_key,
    )
    from daimon.core.stores import selfhosted_catalog
    from mux.drivers.selfhosted import wire
    from mux.drivers.selfhosted.events import segment
    from mux.errors import ScopeViolation

    tenant_id, binding_id, native = waiting.tenant_id, waiting.binding_id, waiting.session

    async def done() -> bool:
        await bill_estimate(sessionmaker, waiting, markup=markup)
        async with sessionmaker() as db, db.begin():
            if waiting.request_id is None:
                await contexts.clear_unread_tail(
                    db, tenant_id=tenant_id, binding_id=binding_id, at=waiting.seen_at
                )
            else:  # an exempt request's mark; a paid request has none
                await contexts.clear_unmeasured_exempt(
                    db, tenant_id=tenant_id, request_id=waiting.request_id
                )
        return False

    async with sessionmaker() as db:
        try:
            await contexts.check_session(
                db, tenant_id=tenant_id, binding_id=binding_id, native=native
            )
        except ScopeViolation:
            return await done()
        after = await contexts.replay_cursor(db, tenant_id=tenant_id, binding_id=binding_id)
        setup = await selfhosted_catalog.get_setup(db, tenant_id=tenant_id)
    if setup is None:
        raise LookupError("the tenant has no self-hosted setup")
    transport = await harness_transport(sessionmaker, setup, http, environ)
    # Only a last read may take a slot from a reply: what it misses is billed by estimate.
    last = not waiting.estimated and now - waiting.seen_at > GIVE_UP_AFTER - LAST_READS
    room = "" if last else f"&{wire.IF_ROOM}=true"
    raw = await transport.request(
        "GET",
        f"/v0/sessions/{segment(native.id)}/events?after_seq={after}{room}",
        session_id=native.id,
        after_seq=after,
    )

    measured: set[str] = set()

    async def record(value: UsageObservation) -> bool:
        if value.completeness != "unknown" and not (waiting.estimated and value.estimated):
            measured.add(value.id)
        # The person and channel of the waiting request, and the setup's agent (the one a
        # channel's turn runs), stand in for an admission saved before it named whom it bills.
        return await record_selfhosted_usage(
            sessionmaker=sessionmaker,
            binding_id=binding_id,
            observation=value,
            tenant_id=tenant_id,
            platform_user_id=waiting.platform_user_id,
            infrastructure_usd=setup.infrastructure_usd,
            admission_key=None if value.turn_id is None else turn_admission_key(value.turn_id),
            markup=markup,
            channel_id=waiting.channel_id,
            agent_id=setup.agent_id,
        )

    await replay_usage(
        sessionmaker,
        tenant_id=tenant_id,
        binding_id=binding_id,
        native=native,
        events=wire.EventsResponse.model_validate(raw).events,
        after=after,
        record=record,
    )
    seen = waiting.seen_at
    over_by = seen + timedelta(seconds=LONGEST_TURN_CEILING_S) + TAKE_AFTER
    if waiting.request_id in measured or waiting.estimated or now <= over_by:
        return True
    if waiting.request_id is not None:
        async with sessionmaker() as db:
            if now <= over_by + CLOSED_WAIT and (
                await contexts.closed(
                    db, tenant_id=tenant_id, binding_id=binding_id, request_id=waiting.request_id
                )
            ):
                return True
        log.warning("selfhosted_late_usage.last_read", binding_id=binding_id, seen_at=str(seen))
    return await done()


#: The scheduler's re-reads (one scheduler process drains).
SELFHOSTED_REREADS = SelfhostedRereads()
