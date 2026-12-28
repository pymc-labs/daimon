"""Self-hosted implementation of the isolated long-job worker port.

A job is one turn on the tenant's harness, as a reply is, with the job's own session:
one foreground command (a process cannot outlive its call there), no MCP servers,
skills, keys file or repository, under the harness's cost limit and the job's deadline.
"""

from __future__ import annotations

import asyncio
import json
import os
import shlex
import uuid
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractAsyncContextManager, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx
from daimon.core.config import Settings
from daimon.core.long_job_models import LongJob, LongJobManifest, LongJobState
from daimon.core.long_jobs import (
    WorkerBudgetReached,
    WorkerEnded,
    WorkerPort,
    WorkerVanished,
    job_deadline,
)
from daimon.core.long_jobs_ma import WORKER_SYSTEM
from daimon.core.mux_backend import resource_scope
from daimon.core.selfhosted_models import CatalogRefreshFailed, harness_transport, load_turn_setup
from daimon.core.selfhosted_usage import (
    ChargedTo,
    SelfhostedTariff,
    admit_selfhosted_usage,
    record_selfhosted_usage,
    turn_admission_key,
)
from daimon.core.session_ports_compat import session_scope
from daimon.core.stores import long_jobs as jobs_store
from daimon.core.stores import mux_state, selfhosted_catalog
from daimon.core.stores.selfhosted_resources import SelfHostedAgents, SelfHostedEnvironments
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.unattended_capabilities import capability_policy
from mux.contracts.actions import UserMessage
from mux.contracts.events import Event, TextPart, TurnEndedPayload
from mux.contracts.ids import PageRequest, ResourceRef, Revision, Scope
from mux.contracts.resources import Agent, ProviderBinding, SessionSpec, ToolSpec
from mux.drivers.selfhosted import SelfHostedDriver, TurnOptions, harness_turn_id
from mux.drivers.selfhosted.wire import HostRule
from mux.errors import ContinuityLost, ProviderError, ScopeViolation, UnsupportedCapability
from mux.state.store import binding_slot
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: `source_metadata` keys holding the model and the harness record the approving
#: conversation ran on; the job's agent is the one that answered there.
MODEL_KEY = "daimon_selfhosted_model"
AGENT_KEY = "daimon_selfhosted_agent"
#: Why a harness without the command limit (`command_limit`) runs no job.
NO_COMMAND_LIMIT = (
    "This agent's harness cannot keep a command running for more than five minutes, "
    "so it cannot run long jobs."
)
#: How a turn's end reason becomes the job's outcome; any other interruption loses it.
_INTERRUPTED: Mapping[str, LongJobState] = {
    "deadline": "timed_out",
    "cancelled": "cancelled",
    "restart": "lost",
}


def harness_agent(job: LongJob) -> str | None:
    """The harness record a job approved in a self-hosted conversation runs on, else None."""
    return job.source_metadata.get(AGENT_KEY) if MODEL_KEY in job.source_metadata else None


def worker_prompt(job: LongJob) -> str:
    """One foreground command that runs the job and leaves its log and manifest in
    `~/outputs`; shell input is quoted data. The manifest is the Managed Agents one."""
    log, manifest = f"long-job-{job.id}.log", f"long-job-{job.id}.json"
    program = f"""import json, pathlib, subprocess
out = pathlib.Path.home() / "outputs"
out.mkdir(parents=True, exist_ok=True)
with (out / {log!r}).open("wb") as f:
    result = subprocess.run({job.command!r}, shell=True, stdin=subprocess.DEVNULL,
                            stdout=f, stderr=subprocess.STDOUT)
with (out / {log!r}).open("rb") as tail:
    tail.seek(0, 2)
    tail.seek(max(0, tail.tell() - 16000))
    summary = tail.read(16000).decode("utf-8", errors="replace")[-4000:]
files = sorted(p.name for p in out.iterdir() if p.is_file() and p.name != {manifest!r})
files = [name for name in files if len(name) <= 256][:100]
text = json.dumps(dict(exit_code=result.returncode, summary=summary, output_files=files))
(out / {manifest!r}).write_text(text)
print(text)
"""
    return (
        "This is an authorized fixed shell job. Use only Bash.\n"
        "In ONE Bash call execute exactly:\n"
        f"python3 -c {shlex.quote(program)}\n"
        "It may run for a long time: wait for it in that call. Never run it again, change it "
        "or start anything else. When it returns, end with one line."
    )


async def approved_environment(
    sm: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    *,
    agent_id: str,
    environment_id: str,
) -> datetime | None:
    """When the tenant's harness still runs `agent_id` in `environment_id`, when that
    environment last changed; else None."""
    async with sm() as db:
        setup = await selfhosted_catalog.get_setup(db, tenant_id=tenant_id)
    if setup is None or (setup.agent_id, setup.environment_id) != (agent_id, environment_id):
        return None
    environments = SelfHostedEnvironments(sm)
    scope = resource_scope(tenant_id=str(tenant_id))
    try:
        environment = await environments.retrieve(
            scope, environments.record_ref(scope, environment_id)
        )
    except ProviderError:
        return None
    if environment.lifecycle != "active":
        return None
    return environment.updated_at or environment.created_at


class _WorkerAgents(SelfHostedAgents):
    """Serves the harness record as a shell worker: the worker's instructions, no MCP
    servers or skills, and Bash when the `long_job` entry point allows built-ins."""

    async def retrieve(self, scope: Scope, ref: ResourceRef) -> Agent:
        agent = await super().retrieve(scope, ref)
        policy = capability_policy("long_job")
        spec = agent.spec.model_copy(
            update={
                "system": WORKER_SYSTEM,
                # Bash alone, run unasked: nobody is there to answer.
                "tools": (ToolSpec(name="bash", kind="builtin"),) if policy.allow_builtins else (),
                "mcp_servers": None,
                "skills": None,
                "extensions": None,
            }
        )
        return agent.model_copy(update={"spec": spec})


@dataclass(frozen=True)
class _Worker:
    driver: SelfHostedDriver
    scope: Scope
    session: ResourceRef
    binding: ProviderBinding
    tariff: SelfhostedTariff | None
    """The launch's price; None past it, when the job's admission prices each request."""
    infrastructure_usd: Decimal


@contextmanager
def _vanished() -> Iterator[None]:
    """A worker whose session or records no longer match its approval is gone."""
    try:
        yield
    except (ContinuityLost, ScopeViolation) as exc:
        raise WorkerVanished("Approved agent or environment changed; the worker stopped") from exc


def _ended(payload: TurnEndedPayload) -> None:
    """Return when the turn completed; else raise the job's outcome."""
    if payload.outcome == "completed":
        return
    if payload.outcome == "interrupted" and payload.native_reason == "budget":
        raise WorkerBudgetReached()
    if payload.outcome == "errored":
        raise WorkerEnded("failed", f"The worker's turn failed ({payload.native_reason}).")
    state = _INTERRUPTED.get(payload.native_reason or "", "lost")
    raise WorkerEnded(state, f"The worker's turn stopped ({payload.native_reason}).")


def _admission_key(job: LongJob, session: ResourceRef) -> str:
    """The job's turn's admission, the one a late read of its requests finds."""
    return turn_admission_key(harness_turn_id(session, _key(job)))


def _key(job: LongJob) -> str:
    return f"long_job:{job.id}"


class SelfHostedLongJobPort:
    def __init__(
        self,
        sm: async_sessionmaker[AsyncSession],
        settings: Settings,
        *,
        http: httpx.AsyncClient | None = None,
        environ: Mapping[str, str] = os.environ,
        poll_s: float = 5,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.sm, self.settings, self.environ = sm, settings, environ
        self.http = http or httpx.AsyncClient(timeout=httpx.Timeout(30, read=300))
        self.poll_s, self.clock = poll_s, clock

    def limit_usd(self, job: LongJob) -> Decimal:
        """The job's limit in provider cost before markup, as every provider's long job has."""
        return min(job.max_usd, self.settings.long_jobs.max_usd)

    async def over_limit(self, job: LongJob) -> bool:
        """Whether the job's cost before markup, infrastructure included, passed its limit."""
        async with self.sm() as db:
            cost = await jobs_store.session_cost(db, job)
        return cost > self.limit_usd(job)

    def scope(self, job: LongJob) -> Scope:
        return session_scope(
            tenant_id=job.tenant_id,
            account_id=job.owner_account_id,
            call_site="long_job:selfhosted_worker",
        )

    async def _worker(self, job: LongJob, *, pinned: bool = False) -> _Worker:
        """The job's driver and session, built afresh. `pinned`, as a launch must, also
        proves the model is still offered and the approved agent version and environment
        still hold, and prices the turn; later calls bill on the job's admission."""
        model, agent_id = job.source_metadata.get(MODEL_KEY), harness_agent(job)
        if model is None or agent_id is None:
            raise WorkerVanished("Long jobs are not available for this agent")
        tariff: SelfhostedTariff | None = None
        hosts: HostRule | None = None
        async with self.sm() as db:
            if not pinned:
                setup = await selfhosted_catalog.get_setup(db, tenant_id=job.tenant_id)
            else:
                try:
                    turn = await load_turn_setup(
                        db,
                        job.tenant_id,
                        model,
                        agent_id=job.agent_id,
                        settings=self.settings,
                        now=self.clock(),
                    )
                except AdmissionDenied as exc:
                    raise WorkerVanished("The job's model is no longer offered here") from exc
                setup, tariff = turn.setup, SelfhostedTariff.offered(turn.model, turn.setup)
                hosts = turn.hosts
        if setup is None or (setup.agent_id, setup.environment_id) != (
            agent_id,
            job.environment_id,
        ):
            raise WorkerVanished("Approved agent or environment is no longer this harness's")
        if pinned and job.environment_updated_at != await approved_environment(
            self.sm, job.tenant_id, agent_id=agent_id, environment_id=job.environment_id
        ):
            raise WorkerVanished("Approved agent version or environment changed; launch refused")
        try:
            transport = await harness_transport(self.sm, setup, self.http, self.environ)
        except CatalogRefreshFailed as exc:
            raise WorkerVanished(f"The harness cannot be reached ({exc.reason})") from exc
        scope = self.scope(job)
        allowed = {("agent", setup.agent_id), ("environment", setup.environment_id)}

        def authorize(given: Scope, kind: str, id_: str | None) -> bool:
            return given == scope and (kind == "session" or (kind, id_) in allowed)

        deadline = job_deadline(job, self.settings.long_jobs)
        left = max((deadline - self.clock()).total_seconds() if deadline else 0, 1)
        agents, environments = _WorkerAgents(self.sm), SelfHostedEnvironments(self.sm)
        driver = SelfHostedDriver(
            transport,
            account_scope_id=str(job.tenant_id),
            agents=agents,
            environments=environments,
            authorization=authorize,
            model=model,
            max_tool_calls=5,
            deadline_s=left,
            # The harness counts model cost alone: `over_limit` adds infrastructure.
            turn=TurnOptions(max_cost_usd=self.limit_usd(job), command_s=left, hosts=hosts),
        )
        records = resource_scope(tenant_id=str(job.tenant_id))
        spec = SessionSpec(
            agent=agents.record_ref(records, agent_id),
            agent_revision=Revision(local=job.agent_version if pinned else 0),
            environment=environments.record_ref(records, job.environment_id),
            config_revision=0,
        )
        with _vanished():
            session = await driver.sessions.create(scope, spec, key=_key(job))
        return _Worker(
            driver=driver,
            scope=scope,
            session=session.ref,
            binding=session.binding,
            tariff=tariff,
            infrastructure_usd=setup.infrastructure_usd,
        )

    async def _replay(self, worker: _Worker) -> tuple[Event, ...]:
        with _vanished():
            events, _ = await worker.driver.events.replay(worker.scope, worker.session)
        return events

    async def _record(self, job: LongJob, worker: _Worker, seen: dict[str, int]) -> None:
        """Bill each model request once, to the job's owner, as a reply's is."""
        for observation in worker.driver.events.observations(worker.session):
            if seen.get(observation.id) == observation.revision:
                continue
            await record_selfhosted_usage(
                sessionmaker=self.sm,
                binding_id=worker.binding.id,
                observation=observation,
                tenant_id=job.tenant_id,
                platform_user_id=job.owner_external_user_id,
                infrastructure_usd=worker.infrastructure_usd,
                admission_key=_admission_key(job, worker.session),
                markup=self.settings.billing.markup,
                channel_id=job.parent_channel_id,
                agent_id=job.agent_id,
            )
            seen[observation.id] = observation.revision

    async def create_or_find(self, job: LongJob) -> str:
        """The job's session, derived from the job: a retry finds the same one."""
        worker = await self._worker(job, pinned=True)
        # Billing reads the session's binding (`check_session`), as a reply's.
        async with self.sm.begin() as db:
            if await mux_state.get_binding(db, binding_slot(worker.binding)) is None:
                await mux_state.put_binding(
                    db, worker.binding.model_copy(update={"generation": 1}), expected_generation=0
                )
        return worker.session.id

    async def has_started(self, job: LongJob) -> bool:
        return bool(await self._replay(await self._worker(job)))

    async def drive(
        self,
        job: LongJob,
        *,
        resume: bool,
        send_guard: Callable[[], AbstractAsyncContextManager[None]],
    ) -> None:
        worker = await self._worker(job, pinned=not resume)
        if worker.tariff is not None:  # a launch: price the turn, then send it
            await admit_selfhosted_usage(
                sessionmaker=self.sm,
                tenant_id=job.tenant_id,
                binding_id=worker.binding.id,
                session_ref=worker.session,
                admission_key=_admission_key(job, worker.session),
                tariff=worker.tariff,
                charged_to=ChargedTo(
                    platform_user_id=job.owner_external_user_id,
                    channel_id=job.parent_channel_id,
                    agent_id=job.agent_id,
                    long_job_id=job.id,
                ),
            )
            message = UserMessage(content=(TextPart(text=worker_prompt(job)),))
            async with send_guard():
                try:
                    with _vanished():
                        await worker.driver.events.send(
                            worker.scope, worker.session, (message,), key=_key(job)
                        )
                except UnsupportedCapability as exc:
                    # Refused before sending: nothing ran and nothing was spent.
                    missing = ", ".join(exc.missing)
                    reason = (
                        NO_COMMAND_LIMIT
                        if "command_limit" in exc.missing
                        else f"This agent's harness cannot run long jobs (it lacks {missing})."
                    )
                    raise WorkerEnded("failed", reason) from exc
        seen: dict[str, int] = {}
        while True:
            events = await self._replay(worker)
            await self._record(job, worker, seen)
            # A reconciled end supersedes an earlier one: the latest wins.
            ended = [e for e in events if e.type == "session.turn_ended"]
            if ended:
                return _ended(TurnEndedPayload.model_validate(ended[-1].payload))
            if await self.over_limit(job):  # each poll, as a reply's spend guard does
                await self.interrupt(job)
                raise WorkerBudgetReached()
            await asyncio.sleep(self.poll_s)

    async def manifest(self, job: LongJob) -> LongJobManifest | None:
        worker = await self._worker(job)
        artifacts = worker.driver.artifacts
        for file in (await artifacts.list(worker.scope, worker.session, page=PageRequest())).data:
            if file.filename == f"long-job-{job.id}.json" and (file.size_bytes or 0) <= 64 * 1024:
                raw = b"".join(
                    [chunk async for chunk in artifacts.download(worker.scope, file.ref)]
                )
                try:
                    return LongJobManifest.model_validate(json.loads(raw))
                except ValueError:
                    return None
        return None

    async def interrupt(self, job: LongJob) -> None:
        worker = await self._worker(job)
        for turn in _running(await self._replay(worker)):
            receipt = await worker.driver.events.cancel(
                worker.scope, worker.session, turn_id=turn, key=_key(job) + ":cancel"
            )
            stopped = await worker.driver.events.wait_stopped(
                worker.scope, receipt, deadline=self.clock() + timedelta(seconds=30)
            )
            if not stopped.stopped:
                raise RuntimeError("The worker's turn did not stop")

    async def archive(self, job: LongJob) -> None:
        """Every process of a self-hosted turn ends with it: the stop holds once it ended."""
        if _running(await self._replay(await self._worker(job))):
            raise RuntimeError("The worker's turn is still running")

    async def settle(self, job: LongJob) -> None:
        worker = await self._worker(job)
        await self._replay(worker)
        await self._record(job, worker, {})


def _running(events: tuple[Event, ...]) -> set[str]:
    """The turns in `events` that have not ended."""
    started = {e.turn_id for e in events if e.turn_id is not None}
    return started - {e.turn_id for e in events if e.type == "session.turn_ended"}


class RoutedLongJobPort:
    """Each job on its conversation's worker: one approved in a self-hosted conversation
    on the harness, whichever agent answered there."""

    def __init__(self, managed: WorkerPort, selfhosted: WorkerPort) -> None:
        self.managed, self.selfhosted = managed, selfhosted

    def _for(self, job: LongJob) -> WorkerPort:
        return self.selfhosted if harness_agent(job) is not None else self.managed

    async def create_or_find(self, job: LongJob) -> str:
        return await self._for(job).create_or_find(job)

    async def has_started(self, job: LongJob) -> bool:
        return await self._for(job).has_started(job)

    async def drive(
        self,
        job: LongJob,
        *,
        resume: bool,
        send_guard: Callable[[], AbstractAsyncContextManager[None]],
    ) -> None:
        await self._for(job).drive(job, resume=resume, send_guard=send_guard)

    async def manifest(self, job: LongJob) -> LongJobManifest | None:
        return await self._for(job).manifest(job)

    async def interrupt(self, job: LongJob) -> None:
        await self._for(job).interrupt(job)

    async def archive(self, job: LongJob) -> None:
        await self._for(job).archive(job)

    async def settle(self, job: LongJob) -> None:
        await self._for(job).settle(job)
