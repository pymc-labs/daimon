"""The copy worker: take a source with work due and a free lease, run it until its deadline,
give it back.

`once` lists the due sources (`Store.due`, ids across workspaces, the one whose last run ended
longest ago first) and runs the first one it can lease. `loop` repeats it and sleeps `idle`
seconds when nothing is due, or when a run committed no unit's outcome (`Store.progress`), so
a source a fresh mark keeps due is not retried as fast as it answers; it counts the steps that
raise in a row (`failed_steps`), until a step runs a source. `stop_now` ends the run in flight
at its next boundary, and any later one at its first, so a stopping worker gives its lease
back. The process around the loop is `daimon.data.service`'s. One run at a time per
worker; any number of workers, each with its own name. A source's provider (`kind`) picks
its runner from `RUNNERS`; the runner does the work in the order of work every runner keeps
and writes only through the `Store`, each write fenced.

A run logs `data.copy.took` once it has its source, with the server and whether its first copy
runs. It ends in one of `RunEnd`, logged as `data.copy.run` and never stored: what a source owes
is worked out from its rows (`debts`). `held` (something refused in this run is still owed)
and a page that does not advance continue `NEW_EVERY` later; a deadline or a wait continues at
its time, and a wait of Discord's or the budget's is not cut short by a fresh mark
(`continue_wait`); a lost lease writes nothing more and leaves the lease to its owner; Demo
chat off gives the lease back, and so does a credential Discord refused (`stopped`), which
also stops every later pass, before any request, until an operator clears it
(`daimon.data.copy.stop`).
"""

from __future__ import annotations

import asyncio
import contextlib
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import date, timedelta
from types import MappingProxyType
from typing import Final, Literal, Protocol

import httpx
import structlog
from daimon.core.config import Settings
from daimon.core.data_store.failures import log_failure
from daimon.core.errors import DaimonError
from daimon.data.copy.deadline import (
    MAX_WAITS_IN_FIRST_UNIT,
    RUN_BUDGET,
    STATEMENT_FLOOR,
    ContinueAt,
    Deadline,
)
from daimon.data.copy.schema import SchemaHeads, built_head, schema_heads
from daimon.data.copy.state import (
    NEW_EVERY,
    FeatureOff,
    Lease,
    LeaseLost,
    ProviderKind,
    RefusedPage,
    RunEnd,
    Work,
)
from daimon.data.copy.stop import CredentialStopped, fingerprint
from daimon.data.copy.store import Store
from pydantic import SecretStr
from sqlalchemy.exc import DBAPIError

log: structlog.stdlib.BoundLogger = structlog.stdlib.get_logger(__name__)

type PausePoint = Literal["inventory", "request", "response", "commit", "committed", "listing_done"]
"""A boundary the models name, where a test may hold a run or kill it."""
type Pause = Callable[[PausePoint, Mapping[str, object]], Awaitable[None]]
"""Called at each `PausePoint`; tests hold or kill a run here."""
type TakenState = Literal["first_copy", "after_first_copy"]
"""Where a source stood when a run took it: its first copy running, or ended."""

#: Postgres's code for a statement cancelled by its timeout.
_STATEMENT_TIMEOUT: Final = "57014"
#: Continuations that are Discord's or the budget's waits: a fresh mark does not end them.
_PROVIDER_WAITS: Final = frozenset({"429", "budget", "unavailable"})


async def no_pause(point: PausePoint, info: Mapping[str, object]) -> None:
    """A run in production: no boundary pauses."""
    del point, info


class SourceRun(Protocol):
    """One run of one source by its provider's runner."""

    async def run(self) -> Literal["done", "held"]:
        """Work in the order of work until nothing is due or the deadline; `held` when
        something refused in this run is still owed."""
        ...


@dataclass(frozen=True, slots=True)
class RunDeps:
    """What a runner is given for one run."""

    store: Store
    lease: Lease
    work: Work
    deadline: Deadline
    token: SecretStr
    transport: httpx.AsyncBaseTransport | None
    """Tests and the stand-in's launcher only; the provider's own address otherwise."""
    pause: Pause
    run_day: date


type Runner = Callable[[RunDeps], SourceRun]

#: No runner: a worker given none holds every source it takes.
NO_RUNNERS: Final[Mapping[ProviderKind, Runner]] = MappingProxyType({})


class NoToken(DaimonError, RuntimeError):
    """The deployment has no Discord bot token for the copy to use."""

    code: Literal["no_bot_token"] = "no_bot_token"


class NoStore(DaimonError, RuntimeError):
    """The deployment names no data store."""

    code: Literal["no_data_store"] = "no_data_store"


def _statement_timeout(err: DBAPIError) -> bool:
    state: object = vars(err.orig).get("sqlstate") if err.orig is not None else None
    return state == _STATEMENT_TIMEOUT


@dataclass
class Worker:
    """Runs sources one at a time with the deployment's bot token, sent only to the
    provider's own address, each by its provider's runner (`daimon.data.runners.RUNNERS` in
    a deployment). `transport` is for tests and the stand-in's launcher."""

    store: Store
    token: SecretStr
    name: str = field(default_factory=lambda: f"worker-{uuid.uuid4().hex[:8]}")
    budget_seconds: float = RUN_BUDGET
    idle: float = 5.0
    transport: httpx.AsyncBaseTransport | None = None
    pause: Pause = no_pause
    runners: Mapping[ProviderKind, Runner] = NO_RUNNERS
    statement_floor: float = STATEMENT_FLOOR
    max_waits: float = MAX_WAITS_IN_FIRST_UNIT
    nap: Callable[[float], Awaitable[None]] | None = None
    """Waits `idle` seconds in `loop` (tests inject one); else the loop waits on its stop."""
    failed_steps: int = field(default=0, init=False)
    """The loop's steps that raised in a row. A step that ran a source sets it back to 0; one
    that ran none (`idle`) leaves it, as the source a failed run leased stays held until its
    lease lapses, so an idle step says nothing of whether the failure has passed."""
    stopping: bool = field(default=False, init=False)
    """Set by `stop_now`: no run goes past its first boundary."""
    built_for: str = field(default_factory=built_head)
    """The database version this worker's code was built for (`daimon.data.copy.schema`)."""
    _said: SchemaHeads | None = field(default=None, init=False, repr=False)

    @classmethod
    def for_deployment(
        cls, store: Store, settings: Settings, runners: Mapping[ProviderKind, Runner]
    ) -> Worker:
        """The deployment's worker: the Discord bot's own token, by its setting."""
        if settings.discord is None:
            raise NoToken("the data copy needs DAIMON_DISCORD__BOT_TOKEN")
        return cls(store, settings.discord.bot_token, runners=runners)

    def stop_now(self) -> None:
        """End the run in flight at its next boundary, which gives its lease back as any
        run's end does, and take no source after it."""
        self.stopping = True
        if self.store.deadline is not None:
            self.store.deadline.end_now()

    async def once(self) -> RunEnd | Literal["idle"]:
        """One pass: the first due source this worker can lease, run; `idle` when none, when
        it is stopping, or when the database is not at the version this worker was built
        for. That is said once, by both versions, and the worker goes on waiting for a deploy
        to match them. `stopped`, before any request, while its credential is stopped."""
        heads = await schema_heads(self.store.engine, self.built_for)
        if not heads.match:
            if heads != self._said:
                log.warning(
                    "data.copy.wrong_database_version",
                    worker=self.name,
                    built_for=heads.built_for,
                    database=heads.database,
                )
            self._said = heads
            return "idle"
        self._said = None
        if await self.store.stopped(fingerprint(self.token)):
            return "stopped"
        for tenant, source in await self.store.due():
            if self.stopping:
                break
            lease = await self.store.take(tenant, source, self.name)
            if lease is not None:
                return await self.run(lease)
        return "idle"

    async def run(self, lease: Lease) -> RunEnd:
        """One run of a leased source, to its end, the lease given back as the end says."""
        started = await self.store.clock()
        mono = time.monotonic()
        deadline = Deadline(
            self.budget_seconds,
            wall=lambda: started + timedelta(seconds=time.monotonic() - mono),
            statement_floor=self.statement_floor,
            max_waits=self.max_waits,
        )
        self.store.deadline = deadline
        if self.stopping:
            deadline.end_now()
        self.store.held_this_run.clear()
        self.store.held_this_run.update(await self.store.paused_rooms(lease))
        try:
            end, why = await self._run(lease, deadline, started.date())
        finally:
            self.store.deadline = None
        log.info("data.copy.run", source=str(lease.source), worker=self.name, end=end, why=why)
        return end

    async def _run(
        self, lease: Lease, deadline: Deadline, today: date
    ) -> tuple[RunEnd, str | None]:
        later = deadline.wall() + NEW_EVERY
        try:
            work = await self.store.work(lease)
            state: TakenState = "first_copy" if work.first_copy else "after_first_copy"
            log.info(
                "data.copy.took",
                source=str(lease.source),
                guild=work.connection,
                state=state,
                worker=self.name,
            )
            runner = self.runners.get(work.kind)
            if runner is None:
                await self.store.release(lease, continue_at=later)
                return "held", f"no runner for {work.kind}"
            deps = RunDeps(
                self.store, lease, work, deadline, self.token, self.transport, self.pause, today
            )
            outcome = await runner(deps).run()
        except ContinueAt as stop:
            wait = stop.why in _PROVIDER_WAITS
            await self.store.release(lease, continue_at=stop.at, wait=wait)
            return "continue", stop.why
        except LeaseLost:
            self.store.holding.pop(lease.source, None)
            return "lost", None
        except RefusedPage:
            await self.store.release(lease, continue_at=deadline.wall() + NEW_EVERY)
            return "refused_page", None
        except FeatureOff:
            await self.store.release(lease)
            return "off", None
        except CredentialStopped:
            await self.store.release(lease)
            return "stopped", None
        except DBAPIError as err:
            if not _statement_timeout(err):
                raise
            await self.store.release(lease, continue_at=deadline.wall())
            return "continue", "statement"
        held = outcome == "held"
        await self.store.release(lease, continue_at=deadline.wall() + NEW_EVERY if held else None)
        return outcome, None

    async def loop(self, stop: asyncio.Event) -> None:
        """Run until `stop` is set, sleeping `idle` seconds when nothing is due or a run
        committed no unit's outcome. A step that fails is logged and counted until a step runs
        a source (`failed_steps`), and the loop goes on."""
        while not stop.is_set():
            before = self.store.progress
            try:
                end = await self.once()
            except Exception as err:
                self.failed_steps += 1
                log_failure(log, "data.copy.step_failed", err, worker=self.name)
            else:
                if end != "idle":
                    self.failed_steps = 0
            if self.store.progress == before:
                await self._nap(stop)

    async def _nap(self, stop: asyncio.Event) -> None:
        if self.nap is not None:
            await self.nap(self.idle)
            return
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=self.idle)
