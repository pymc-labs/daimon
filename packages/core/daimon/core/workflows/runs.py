"""Runs: the one way a run starts, and every way it moves on afterwards.

Each function is one transaction: it locks the run row (the ledger's seq lock), loads the
steps, asks `engine` for a transition and writes it back with its ledger events, then
NOTIFYs the loops and the run page. `start_run` is the only creator of runs (a contract
test holds that); it and `execute` run `preflight.check` before anything spends.
Executors (agent steps, actions, code; M2 onwards) plug in through `StepExecutor`.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Final, Literal, Protocol

import structlog
from daimon.core import delivery as delivery_loop
from daimon.core.billing_panel import fmt_usd
from daimon.core.config import DirectMessagePolicy, Settings
from daimon.core.connections.declared import declared_policy
from daimon.core.content_free_logs import marked
from daimon.core.lead_intake_execution import is_decide_step, lane_grant
from daimon.core.observability import capture_exception_with_scope
from daimon.core.routine_files import files_cut_note
from daimon.core.stores import (
    workflow_deliveries,
    workflow_runs,
    workflow_triggers,
    workflow_waits,
    workflows,
)
from daimon.core.stores.workflow_run_events import (
    NewEvent,
    append_events,
    posted_links,
    step_events,
)
from daimon.core.stores.workflow_runs import AttemptRow, RunRow, StepRow, StepWrite
from daimon.core.workflows import (
    asks,
    board,
    callbacks,
    delivery,
    engine,
    mail_step_storage,
    run_views,
    step_record,
)
from daimon.core.workflows.asks import Ask
from daimon.core.workflows.clock import add_duration, run_times
from daimon.core.workflows.endings import (
    ASK_CLOSED,
    ASK_ENDED,
    audit_end,
    contained,
    log_after_commit,
    report_after_commit,
)
from daimon.core.workflows.endings import ENGINE as ENGINE
from daimon.core.workflows.endings import run_channel as run_channel
from daimon.core.workflows.engine import Event, Outcome, RunEnd, RunFacts, StepView, Transition
from daimon.core.workflows.expressions import ExpressionError, evaluate, render
from daimon.core.workflows.graph import ancestors
from daimon.core.workflows.items import (
    ItemState,
    item_label,
    items_next,
    items_problem,
    items_waiting,
)
from daimon.core.workflows.lanes import agent_of, lane_key
from daimon.core.workflows.preflight import GATE_REASONS, Cleared, Place, Refusal, check
from daimon.core.workflows.run_views import hides_output, secret_steps
from daimon.core.workflows.spec import (
    ActionNode,
    AgentNode,
    AnyNode,
    CodeNode,
    FinishNode,
    ForEachNode,
    Spec,
    parse_spec,
    private_steps,
)
from daimon.core.workflows.state import STATE_LIMIT, merged, reads_of
from daimon.core.workflows.step_errors import Restart, classify_step_error
from daimon.core.workflows.taint import Catalog, SkillPin, action_policy, catalog_of
from daimon.core.workflows.unattended import CHANGE_FAILED, CHANGE_SENT, may_run_again
from pydantic import JsonValue
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Sessions = async_sessionmaker[AsyncSession]
READY_CHANNEL: Final = "workflow_ready"
START_CHANNEL: Final = "workflow_start"
WAITS_CHANNEL: Final = "workflow_waits"
#: How long an event that no wait took yet is held for one that opens later.
EVENT_BUFFER: Final = timedelta(hours=1)
DEFAULT_DEADLINE: Final = timedelta(days=7)
BLOCKED_RECHECK: Final = timedelta(minutes=15)
BLOCKED_FOR: Final = timedelta(days=1)
_TERMINAL: Final = frozenset({"succeeded", "failed", "skipped", "cancelled"})
_MESSAGE_LIMIT: Final = 500
#: How long a webhook's dedupe stub outlives its payload: senders redeliver within days.
REPLAY_WINDOW: Final = timedelta(days=30)
_SWEEP_BATCH: Final = 500
log = structlog.get_logger(__name__)
_ASK_STEP_CANCELLED: Final = "Closed: this step was cancelled."
#: Runs a key may queue behind its active ones.
QUEUE_LIMIT: Final = 100
#: How many runs deep a chain of event or call starts may go.
MAX_CHAIN_DEPTH: Final = workflow_runs.MAX_CHAIN_DEPTH
WORKER_STOPPED: Final = "The worker stopped"
MAY_HAVE_CHANGED: Final = (
    "This step sent a change to company data and then stopped. Check what changed before you "
    "run it again."
)


def account_actor(account_id: uuid.UUID) -> str:
    return f"account:{account_id}"


@dataclass(frozen=True)
class Start:
    """What starts a run. A fork names the run and node to start from; a rerun the run whose
    inputs it reuses. Test runs use the draft, with `pinned` outputs reused for nodes."""

    workflow_id: uuid.UUID
    #: Whom a test run acts as. A live one acts as its version's maker.
    run_as_account_id: uuid.UUID | None
    triggered_by: dict[str, Any]
    trigger_kind: str = "manual"
    trigger_key: str = "manual"
    inputs: dict[str, Any] | None = None
    mode: Literal["live", "test"] = "live"
    untrusted_inputs: bool = False
    label: str | None = None
    budget_usd: Decimal | None = None
    #: A ceiling on the run's budget: what a calling run and its step have left.
    budget_cap: Decimal | None = None
    pinned: dict[str, dict[str, Any]] = field(default_factory=dict[str, dict[str, Any]])
    #: The run the pinned outputs came from, for the run page.
    pinned_from: uuid.UUID | None = None
    fork_of: tuple[uuid.UUID, str] | None = None
    rerun_of: uuid.UUID | None = None
    parent_run_id: uuid.UUID | None = None
    #: The Workflow step that waits on this run, which settles from its result.
    parent_step_id: uuid.UUID | None = None
    #: A published version to run instead of the live one.
    version: int | None = None
    #: The chat message the run started from (`deliver.to: origin`).
    origin: dict[str, Any] | None = None
    #: A test run's library skills, pinned as a publish would (`catalog.spec_skills`).
    skills: dict[str, dict[str, str]] | None = None
    #: The starter can resume the workflow (its owner or an admin), so a pause says to do that.
    may_resume: bool = False


@dataclass(frozen=True)
class StepWork:
    """One claimed attempt, as an executor gets it."""

    run: RunRow
    step: StepRow
    node: AnyNode
    spec: Spec
    attempt: int
    context: dict[str, JsonValue]
    #: Where the run spends, for an executor that checks preflight again before a nudge.
    place: Place | None = None
    #: The version's agents' tools as published, for the exposure check.
    catalog: Catalog | None = None
    #: Its maker approved untrusted data reaching what it writes.
    outside_approved: bool = False


#: The ids of a step's agent and environment.
Targets = Callable[[StepWork], Awaitable[tuple[str, str]]]


@dataclass(frozen=True)
class Park:
    """The step waits instead of settling: on the open wait `wait` (a question its tool
    opened), or on a new wait of `kind` that `execute` opens with the step."""

    kind: Literal["approval", "question", "timer", "event", "blocked", "poll"]
    wait: uuid.UUID | None = None
    addressees: tuple[str, ...] = ()
    deliver: str | None = None
    min_approvals: int = 1
    shown: dict[str, Any] | None = None
    event_source: str | None = None
    event_key: str | None = None
    expires_at: datetime | None = None
    remind_at: datetime | None = None
    #: A poll wait's next check.
    next_check_at: datetime | None = None
    #: What the wait posts on chat (an approval's DMs or thread).
    ask: Ask | None = None
    #: `step.warning`s to log once the wait opens (files or people an approval left out).
    warnings: tuple[dict[str, JsonValue], ...] = ()


@dataclass(frozen=True)
class Parked:
    """An executor's answer for a step that waits on a child run it started."""

    child_run_id: uuid.UUID
    number: int


@dataclass(frozen=True)
class Posted:
    """A post step's answer: it waits until the delivery loop settles its post."""

    delivery_id: uuid.UUID


class StepExecutor(Protocol):
    async def __call__(self, work: StepWork, /) -> Outcome | Park | Parked | Posted: ...


def node_of(spec: Spec, step: StepRow) -> AnyNode:
    """What a step runs: its node, or a For each item's inline node."""
    node = spec.nodes[step.node_id]
    return node.do if isinstance(node, ForEachNode) and step.item_index is not None else node


def _log_refused(event: str, run: RunRow, reason: str | None, *, step: StepRow) -> None:
    """A preflight or budget rule stopped a step: the rule, never the message text."""
    log.warning(
        event,
        run_id=str(run.id),
        workflow_id=str(run.workflow_id),
        step=key_of(step),
        reason=reason,
    )


def step_budget(spec: Spec, node: AnyNode) -> Decimal | None:
    """The step's `budget_usd`, else the workflow's `defaults.budget_usd`."""
    own = None if isinstance(node, FinishNode) else node.budget_usd
    budget = own or (spec.defaults.budget_usd if spec.defaults else None)
    return Decimal(str(budget)) if budget else None


def over_step_budget(spec: Spec, step: StepRow) -> engine.Failed | None:
    """The step's failure once it spent its own budget; the run's budget is checked apart."""
    budget = step_budget(spec, node_of(spec, step))
    if budget is None or step.cost_usd < budget:
        return None
    return engine.Failed(
        "gate", f"The step spent its {fmt_usd(budget)} budget.", reason="step_over_budget"
    )


def _kind_of(spec: Spec, key: str) -> str:
    """The kind of the step a ledger key names (a For each item's, its inline node's)."""
    node = spec.nodes.get(key.split("#")[0].split("[")[0])
    if isinstance(node, ForEachNode) and "[" in key:
        return node.do.kind
    return node.kind if node else "unknown"


def key_of(step: StepRow) -> str:
    """The step's ledger key: `node`, `node#2`, or `node[3]` for an item."""
    if step.item_index is None:
        return engine.step_key(step.node_id, step.visit)
    return engine.item_key(step.node_id, step.visit, step.item_index)


def _item_of(step: StepRow) -> JsonValue:
    inputs: dict[str, JsonValue] = step.inputs or {}
    return inputs.get("item")


def item_context(spec: Spec, step: StepRow) -> dict[str, JsonValue]:
    """An item's own names: `item`, `index`, and the For each's `as` name for the item."""
    node = spec.nodes[step.node_id]
    if step.item_index is None or not isinstance(node, ForEachNode):
        return {}
    item = _item_of(step)
    names: dict[str, JsonValue] = {"item": item, "index": step.item_index}
    return names | ({node.as_: item} if node.as_ else {})


@dataclass(frozen=True)
class Loaded:
    run: RunRow
    workflow: workflows.WorkflowRow
    spec: Spec
    steps: list[StepRow]
    facts: RunFacts
    catalog: Catalog | None = None
    # The deprecated env DM policy, for the failure notice's choice of DMs.
    dm_policies: Mapping[uuid.UUID, DirectMessagePolicy] = field(
        default_factory=dict[uuid.UUID, DirectMessagePolicy]
    )
    #: The steps whose writes untrusted data may reach (`untrusted_waiver` grants).
    outside: frozenset[str] = frozenset()

    def views(self) -> list[StepView]:
        return [_view(s) for s in self.steps]

    def place(self) -> Place:
        return Place(
            self.run.tenant_id,
            self.workflow,
            self.spec,
            self.run.version,
            self.run.mode,
            self.run.run_as_account_id,
        )


def _view(s: StepRow) -> StepView:
    return StepView(
        s.node_id,
        s.visit,
        s.status,
        route=s.route,
        output=s.output,
        summary=s.summary,
        via=tuple(s.via),
        files=tuple(s.files),
        posted=tuple(s.posted),
        error_class=s.error_class,
        error_message=s.error_message,
        reused=s.reused,
    )


def _cut(text: str | None) -> str | None:
    return None if text is None else text[:_MESSAGE_LIMIT]


async def spec_of(session: AsyncSession, run: RunRow) -> Spec:
    return (await _version_of(session, run))[0]


async def _version_of(
    session: AsyncSession, run: RunRow
) -> tuple[Spec, Mapping[str, Sequence[str]], Mapping[str, Any]]:
    """The run's spec, its agents' tools (none for a test run) and skills as published."""
    if run.mode == "test" and run.test_options is not None:
        options = run.test_options
        return parse_spec(options["spec"]), {}, options.get("skills") or {}
    version = await workflows.get_version(
        session, tenant_id=run.tenant_id, workflow_id=run.workflow_id, number=run.version
    )
    if version is None:
        raise LookupError(f"Run {run.id} has no version {run.version}")
    return parse_spec(version.spec), version.agent_tools or {}, version.skills or {}


async def run_spec(session: AsyncSession, run: RunRow) -> Spec:
    """The spec a run runs: its test spec, else its version's."""
    return (await _version_of(session, run))[0]


def _max_steps(spec: Spec, settings: Settings) -> int:
    asked = spec.limits.max_steps if spec.limits and spec.limits.max_steps else None
    return min(asked or engine.DEFAULT_MAX_STEPS, settings.workflows.max_steps)


async def _load(session: AsyncSession, settings: Settings, run: RunRow, now: datetime) -> Loaded:
    workflow = await workflows.get_workflow(
        session, tenant_id=run.tenant_id, workflow_id=run.workflow_id
    )
    assert workflow is not None, "a run's workflow outlives it"
    spec, agent_tools, skills = await _version_of(session, run)
    pinned = (run.test_options or {}).get("pinned", {})
    facts = RunFacts(
        inputs=run.inputs,
        run={
            "id": str(run.id),
            "number": run.number,
            "mode": run.mode,
            "label": run.label,
            "callbacks": dict(callbacks.urls(settings, spec, run.id)),
            **run_times(run.started_at or now, spec.timezone),
        },
        workflow=await _workflow_facts(session, workflow, spec),
        trigger={"kind": run.trigger_kind, "key": run.trigger_key},
        now=now,
        max_steps=_max_steps(spec, settings),
        max_items=settings.workflows.max_items,
        private_steps=private_steps(spec),
        pinned={
            n: StepView(n, 1, "succeeded", route=p.get("route"), output=p.get("output"))
            for n, p in pinned.items()
        },
    )
    steps = await workflow_runs.list_steps(session, run.id)
    pins = {k: SkillPin.model_validate(v) for k, v in skills.items()}
    policy = await declared_policy(session, settings, run.tenant_id)
    catalog = catalog_of(policy, agent_tools, pins or None)
    held = (
        await workflow_runs.live_grants(session, workflow_id=run.workflow_id, version=run.version)
        if run.mode == "live"
        else []
    )
    outside = frozenset(g.node_id for g in held if g.kind == "untrusted_waiver" and g.node_id)
    dms = settings.direct_message_policies
    return Loaded(run, workflow, spec, steps, facts, catalog, dms, outside)


def lane_of(work: StepWork) -> str:
    """The lane a claimed agent step runs in (`claim` gave a busy lane's step its own)."""
    node = work.node
    assert isinstance(node, AgentNode), "only agent steps run in lanes"
    return work.step.lane or lane_key(work.spec, work.step.node_id, node, work.step.visit)


async def lane_step(
    session: AsyncSession, run: RunRow, spec: Spec, execution_id: uuid.UUID | None
) -> StepRow | None:
    """The agent step or For each item running in the lane whose grant (`lane_grant`) a
    credential carries; a lane runs one at a time. None for no grant or none running."""
    if execution_id is None:
        return None
    rows = [*await workflow_runs.list_steps(session, run.id)]
    rows += await workflow_runs.list_items(session, run_id=run.id)
    return next(
        (
            s
            for s in rows
            if s.status == "running"
            and s.lane is not None
            and lane_grant(run.id, s.lane) == execution_id
            and isinstance(node_of(spec, s), AgentNode)
        ),
        None,
    )


async def _running_run(
    session: AsyncSession, *, tenant_id: uuid.UUID, run_id: uuid.UUID
) -> RunRow | None:
    """The tenant's run while it runs: the first half of the lane rule (`lane_attempt`)."""
    run = await workflow_runs.get_run(session, run_id, tenant_id=tenant_id)
    return run if run is not None and run.status == "running" else None


async def lane_attempt(
    session: AsyncSession, run: RunRow, spec: Spec, execution_id: uuid.UUID | None
) -> tuple[StepRow, AttemptRow] | None:
    """The agent step running in the lane of `execution_id` (`lane_step`) with its running
    attempt; None when either is missing. A running run (`_running_run`) and this are the one
    rule both `running_agent_work` and `running_agent_node` find a credential's step by."""
    step = await lane_step(session, run, spec, execution_id)
    attempt = await workflow_runs.running_attempt(session, step.id) if step else None
    return None if step is None or attempt is None else (step, attempt)


async def running_agent_node(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    execution_id: uuid.UUID | None,
) -> tuple[Spec, AgentNode] | None:
    """The spec and node of the agent step `running_agent_work` finds, read from the run, its
    steps and items and the attempt only, without the workflow, facts, places and catalogue a
    step's decider needs. Daimon's server lists a step's tools by it on each `tools/list`."""
    run = await _running_run(session, tenant_id=tenant_id, run_id=run_id)
    if run is None:
        return None
    spec = await spec_of(session, run)
    found = await lane_attempt(session, run, spec, execution_id)
    if found is None:
        return None
    node = node_of(spec, found[0])
    assert isinstance(node, AgentNode), "`lane_step` finds only agent steps"
    return spec, node


async def maker_of(session: AsyncSession, run: RunRow) -> uuid.UUID | None:
    """Who published the version the run runs, whose access its steps use; a test run's tester.
    None when they left."""
    if run.mode != "live":
        return run.run_as_account_id
    version = await workflows.get_version(
        session, tenant_id=run.tenant_id, workflow_id=run.workflow_id, number=run.version
    )
    return None if version is None else version.maker_account_id


async def running_action_tool(
    session: AsyncSession, *, tenant_id: uuid.UUID, run_id: uuid.UUID, step_id: uuid.UUID
) -> str | None:
    """The tool of Action step `step_id` while it runs in run `run_id`: an own-tool call
    signed for that step (`mcp_auth.ACTION_STEP_CLAIM`) may call it and nothing else."""
    run = await _running_run(session, tenant_id=tenant_id, run_id=run_id)
    if run is None:
        return None
    spec = await spec_of(session, run)
    step = await action_step(session, run, spec, step_id)
    node = None if step is None else node_of(spec, step)
    return node.tool if isinstance(node, ActionNode) else None


async def action_step(
    session: AsyncSession, run: RunRow, spec: Spec, step_id: uuid.UUID | None
) -> StepRow | None:
    """Action step (or For each item) `step_id` of `run` while it runs, else None."""
    step = None if step_id is None else await workflow_runs.get_step(session, step_id)
    if step is None or step.run_id != run.id or step.status != "running":
        return None
    return step if isinstance(node_of(spec, step), ActionNode) else None


async def running_action_work(
    session: AsyncSession,
    settings: Settings,
    *,
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    step_id: uuid.UUID | None,
) -> tuple[StepWork, uuid.UUID] | None:
    """`running_agent_work` for Action step `step_id` (`action_step`)."""
    run = await _running_run(session, tenant_id=tenant_id, run_id=run_id)
    if run is None:
        return None
    loaded = await _load(session, settings, run, datetime.now(UTC))
    step = await action_step(session, run, loaded.spec, step_id)
    attempt = None if step is None else await workflow_runs.running_attempt(session, step.id)
    return None if step is None or attempt is None else _work_of(loaded, step, attempt)


async def running_agent_work(
    session: AsyncSession,
    settings: Settings,
    *,
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    execution_id: uuid.UUID | None,
) -> tuple[StepWork, uuid.UUID] | None:
    """The agent step attempt running in the lane of `execution_id` (`lane_attempt`), as its
    executor got it but with no expression context, and the attempt's id."""
    run = await _running_run(session, tenant_id=tenant_id, run_id=run_id)
    if run is None:
        return None
    loaded = await _load(session, settings, run, datetime.now(UTC))
    found = await lane_attempt(session, run, loaded.spec, execution_id)
    if found is None:
        return None
    return _work_of(loaded, *found)


def _work_of(loaded: Loaded, step: StepRow, attempt: AttemptRow) -> tuple[StepWork, uuid.UUID]:
    work = StepWork(
        loaded.run,
        step,
        node_of(loaded.spec, step),
        loaded.spec,
        attempt.number,
        {},
        loaded.place(),
        loaded.catalog,
        step.node_id in loaded.outside,
    )
    return work, attempt.id


def _state_too_large(state: Mapping[str, JsonValue]) -> str:
    """The saved state's size and its largest keys, so the author knows what to trim."""

    def kb(value: object) -> int:
        return -(-len(json.dumps(value, ensure_ascii=False).encode()) // 1024)

    largest = sorted(state, key=lambda k: kb(state[k]), reverse=True)[:3]
    keys = ", ".join(f"{k} ({kb(state[k])} KB)" for k in largest)
    return (
        f"The saved state would be {kb(state)} KB, over its {STATE_LIMIT // 1024} KB. "
        f"Largest keys: {keys}."
    )


async def _workflow_facts(
    session: AsyncSession, workflow: workflows.WorkflowRow, spec: Spec
) -> dict[str, JsonValue]:
    """`workflow`: its id and name, plus the saved state and the last run when a template
    reads them (the state is copied into every expression's context, so it stays out when
    unused)."""
    facts: dict[str, JsonValue] = {"id": str(workflow.id), "name": workflow.name}
    reads = reads_of(spec.model_dump_json())
    if "state" in reads:
        facts["state"] = workflow.state
    if "last_run" in reads:
        facts["last_run"] = await _last_run(session, workflow.id)
    return facts


async def _last_run(session: AsyncSession, workflow_id: uuid.UUID) -> JsonValue:
    """The latest succeeded live run: number, times, what its Finish returned, its post links."""
    run = await workflow_runs.last_succeeded(session, workflow_id=workflow_id)
    if run is None:
        return None
    spec = await spec_of(session, run)
    steps = await workflow_runs.list_steps(session, run.id)
    return {
        "number": run.number,
        "started_at": run.started_at and run.started_at.astimezone(UTC).isoformat(),
        "ended_at": run.ended_at and run.ended_at.astimezone(UTC).isoformat(),
        "output": _finish_output(spec, steps),
        "posted": [{"link": link} for link in await posted_links(session, run.id)],
    }


async def _lock(session: AsyncSession, run_id: uuid.UUID) -> RunRow | None:
    return await workflow_runs.get_run(session, run_id, lock=True)


def _write(view: StepView, now: datetime) -> StepWrite:
    write: StepWrite = {
        "status": view.status,
        "output": view.output,
        "files": list(view.files),
        "posted": list(view.posted),
        "summary": view.summary,
        "route": view.route,
        "via": list(view.via),
        "error_class": view.error_class,
        "error_message": _cut(view.error_message),
        "reused": view.reused,
        "waiting_reason": "unknown" if view.status == "unknown" else None,
    }
    if view.status == "ready":
        write["ready_at"] = now
    if view.status in _TERMINAL or view.status == "unknown":
        write |= {"lease_owner": None, "lease_expires_at": None}
    if view.status in _TERMINAL:
        write["ended_at"] = now
    return write


async def _apply(
    session: AsyncSession,
    loaded: Loaded,
    transition: Transition,
    *,
    now: datetime,
    actor: str = ENGINE,
    before: Sequence[Event] = (),
    writes: Mapping[tuple[str, int], StepWrite] | None = None,
) -> None:
    """Write a transition: steps, the run's projected status, ledger events, audit, NOTIFY."""
    run = loaded.run
    changed = {(v.node_id, v.visit): _write(v, now) for v in transition.steps}
    for (node_id, visit), write in changed.items():
        if isinstance(node := loaded.spec.nodes.get(node_id), AgentNode):
            write["lane"] = lane_key(loaded.spec, node_id, node, visit)
    changed |= writes or {}
    stale = {k: w for k, w in changed.items() if w.get("status") == "cancelled"}
    for batch, bump in (
        (stale, True),
        ({k: w for k, w in changed.items() if k not in stale}, False),
    ):
        await workflow_runs.save_steps(
            session, tenant_id=run.tenant_id, run_id=run.id, steps=batch, bump_generation=bump
        )
    rows = await workflow_runs.list_steps(session, run.id)
    events = list(before) + list(transition.events)
    if loaded.spec.card is not None:
        card, broken = board.render_card(
            loaded.spec, [_view(r) for r in rows], loaded.facts, now=now
        )
        await workflow_runs.update_run(session, run.id, card=card)
        # Said once: a field that was already blank on the last card is not said again.
        events += [
            Event(
                engine.STEP_WARNING,
                None,
                engine.card_warning(name, why),
            )
            for name, why in broken.items()
            if (run.card or {}).get(name, "") is not None
        ]
    end = transition.end
    for e in events:
        if e.type == engine.STEP_WARNING:
            log_after_commit(session, "workflow.step.warning", run, warning=e.data.get("warning"))
        if e.type == "step.failed" and e.step:
            log_after_commit(
                session,
                "workflow.step.failed",
                run,
                step=e.step,
                kind=_kind_of(loaded.spec, e.step),
                error_class=e.data.get("error_class"),
                reason=e.data.get("reason"),
                mode=run.mode,
            )
    for r in rows:
        if (r.node_id, r.visit) in stale:
            # A cancelled attempt is over: a later claim never reattaches to it.
            await workflow_runs.finish_attempt(session, step_id=r.id, status="abandoned", now=now)
            if end is None:  # a run's end closes its asks itself, saying how it ended
                await _close_asks(session, [r.id], now=now)
            if isinstance(loaded.spec.nodes.get(r.node_id), ForEachNode):
                events += await _cancel_items(
                    session, r, now=now, reason="parent_cancelled", close_asks=end is None
                )
    if end is not None and end.state and run.mode == "live" and end.status == "succeeded":
        saved = await workflows.merge_state(
            session, tenant_id=run.tenant_id, workflow_id=run.workflow_id, patch=end.state, now=now
        )
        if saved is None:
            # The run's own `run.succeeded` is replaced, so the ledger shows one ending.
            message = _state_too_large(merged(loaded.workflow.state, end.state))
            end = RunEnd("failed", reason="state_too_large", message=message, step=end.step)
            events = [e for e in events if e.type != "run.succeeded"]
            events.append(Event("run.failed", end.step, {"reason": end.reason, "message": message}))
        else:
            events.append(Event("state.saved", None, {"keys": list(saved)}))
    if end is not None:
        await workflow_runs.update_run(
            session,
            run.id,
            status=end.status,
            waiting_reason=None,
            outcome=end.outcome,
            failure_reason=end.reason if end.status != "succeeded" else None,
            failure_message=_cut(end.message) if end.status != "succeeded" else None,
            failure_step=end.step if end.status != "succeeded" else None,
            ended_at=now,
        )
        closed = await workflow_runs.close_waits(
            session, status="cancelled", now=now, run_id=run.id
        )
        over = ASK_CLOSED.get(end.reason or "") or ASK_CLOSED.get(end.status, ASK_ENDED)
        for wait in (await workflow_waits.waits_by_id(session, closed)).values():
            # Each open ask's posts say it is over, so no one answers a closed question.
            await asks.queue_updates(session, wait, over)
        events += await _queue_posts(session, loaded, end, [_view(r) for r in rows])
        if run.mode == "live":
            await _offer_finished(session, loaded, rows, end, now)
            if end.status in ("failed", "timed_out"):
                report_after_commit(session, run, end.reason or end.status)
    else:
        rows_now = await _with_waiting_items(session, loaded.spec, rows)
        projected = engine.project_status([_view(r) for r in rows_now])
        status, reason = projected or ("running", None)
        if status == "waiting" and reason is None:
            reason = next((r.waiting_reason for r in rows_now if r.status == "waiting"), "unknown")
        if (status, reason) != (run.status, run.waiting_reason):
            if status == "waiting":
                events.append(Event("run.waiting", None, {"reason": reason}))
            elif run.status == "waiting":
                events.append(Event("run.resumed", None, {}))
            await workflow_runs.update_run(session, run.id, status=status, waiting_reason=reason)
    head = await append_events(
        session,
        run_id=run.id,
        events=[NewEvent(e.type, e.step, dict(e.data)) for e in events],
        actor=actor,
        at=now,
    )
    if end is not None:
        await audit_end(session, run, end.status, head, now)
    if any(r.status == "ready" for r in rows):
        await _notify(session, READY_CHANNEL, str(run.id))
    await _notify(session, run_channel(run.tenant_id), str(run.id))
    for r in rows:
        if r.status == "ready" and isinstance(loaded.spec.nodes.get(r.node_id), ForEachNode):
            await _fan_out(session, loaded, r.id, now=now)


# --- For each items ---


async def _reload(session: AsyncSession, loaded: Loaded) -> Loaded:
    run = await workflow_runs.get_run(session, loaded.run.id)
    assert run is not None, "a locked run stays"
    steps = await workflow_runs.list_steps(session, run.id)
    return replace(loaded, run=run, steps=steps)


def _ended(status: str, now: datetime) -> StepWrite:
    return {"status": status, "lease_owner": None, "lease_expires_at": None, "ended_at": now}


async def _close_asks(
    session: AsyncSession, step_ids: Sequence[uuid.UUID], *, now: datetime
) -> None:
    """A cancelled step's open waits close, and its asks' posts say so: an answer to one
    would be refused, and an open wait would come due on every tick."""
    for step_id in step_ids:
        closed = await workflow_runs.close_waits(
            session, status="cancelled", now=now, step_id=step_id
        )
        for wait in (await workflow_waits.waits_by_id(session, closed)).values():
            await asks.queue_updates(session, wait, _ASK_STEP_CANCELLED)


async def _with_waiting_items(
    session: AsyncSession, spec: Spec, rows: Sequence[StepRow]
) -> Sequence[StepRow]:
    """The steps as the run's status reads them: a running For each whose items all wait
    on people or events waits too, with its items' reason, so the run reads waiting."""
    fan = [
        r
        for r in rows
        if r.status == "running" and isinstance(spec.nodes.get(r.node_id), ForEachNode)
    ]
    if not fan:
        return rows
    items = await workflow_runs.list_items(session, run_id=fan[0].run_id)
    out: list[StepRow] = []
    for r in rows:
        mine = [i for i in items if i.parent_step_id == r.id]
        if r in fan and (reason := items_waiting([(i.status, i.waiting_reason) for i in mine])):
            r = r.model_copy(update={"status": "waiting", "waiting_reason": reason})
        out.append(r)
    return out


async def _cancel_items(
    session: AsyncSession,
    parent: StepRow,
    *,
    now: datetime,
    reason: str,
    close_asks: bool = True,
) -> list[Event]:
    items = await workflow_runs.list_items(session, run_id=parent.run_id, parent_step_id=parent.id)
    going = [i for i in items if i.status in engine.ACTIVE]
    if not going:
        return []
    if close_asks:
        await _close_asks(session, [i.id for i in going], now=now)
    await workflow_runs.save_items(
        session,
        parent=parent,
        items={i.item_index or 0: _ended("cancelled", now) for i in going},
        bump_generation=True,
    )
    for i in going:
        await workflow_runs.finish_attempt(session, step_id=i.id, status="abandoned", now=now)
    return [Event("step.cancelled", key_of(i), {"reason": reason}) for i in going]


async def _fan_out(
    session: AsyncSession, loaded: Loaded, step_id: uuid.UUID, *, now: datetime
) -> None:
    """A ready For each step starts: its items become rows, the first `concurrency` ready.

    Run again (redrive), items that succeeded keep their outputs and only the rest re-run.
    """
    parent = await workflow_runs.get_step(session, step_id)
    if parent is None or parent.status != "ready":
        return  # an earlier fan-out in this transaction already settled it
    loaded = await _reload(session, loaded)
    node = loaded.spec.nodes[parent.node_id]
    assert isinstance(node, ForEachNode)
    key = key_of(parent)
    context = engine.expression_context(loaded.spec, loaded.views(), parent.node_id, loaded.facts)
    try:
        value: JsonValue = render(node.items, context, now=now)
        problem = items_problem(value, loaded.facts.max_items)
    except ExpressionError as err:
        value, problem = None, str(err)
    await workflow_runs.save_steps(
        session,
        tenant_id=parent.tenant_id,
        run_id=parent.run_id,
        steps={(parent.node_id, parent.visit): {"status": "running", "started_at": now}},
    )
    total = len(value) if isinstance(value, list) else 0
    attempt = loaded.run.redrive_count + 1
    started = Event("step.started", key, {"attempt": attempt, "total": total})
    if problem is not None or not isinstance(value, list):
        transition = engine.resolve(
            loaded.spec,
            loaded.views(),
            parent.node_id,
            parent.visit,
            engine.Failed("fatal", problem or "The items are not a list"),
            loaded.facts,
        )
        await _apply(session, loaded, transition, now=now, before=[started])
        return
    kept = {
        i.item_index
        for i in await workflow_runs.list_items(
            session, run_id=parent.run_id, parent_step_id=parent.id
        )
        if i.status == "succeeded"
    }
    again: dict[int, StepWrite] = {
        i: {
            "status": "pending",
            "output": None,
            "error_class": None,
            "error_message": None,
            "ended_at": None,
            "lane": _item_lane(loaded.spec, node, parent, i),
        }
        for i in range(total)
        if i not in kept
    }
    await workflow_runs.save_items(
        session,
        parent=parent,
        items=again,
        inputs={i: {"item": value[i], "index": i} for i in again},
        bump_generation=True,
    )
    await _advance_items(session, await _reload(session, loaded), parent, now=now, before=[started])


def _item_lane(spec: Spec, node: ForEachNode, parent: StepRow, index: int) -> str | None:
    """Each agent item is a lane of its own (the `@` form a busy lane takes)."""
    if not isinstance(node.do, AgentNode):
        return None
    lane = lane_key(spec, parent.node_id, node.do, parent.visit)
    return f"{lane}@{engine.item_key(parent.node_id, parent.visit, index)}"


async def _advance_items(
    session: AsyncSession,
    loaded: Loaded,
    parent: StepRow,
    *,
    now: datetime,
    before: Sequence[Event] = (),
    actor: str = ENGINE,
) -> None:
    """Start the items there is room for, or settle the For each once its items are done;
    `actor` is who settled the item that moved it (an answer's person)."""
    node = loaded.spec.nodes[parent.node_id]
    assert isinstance(node, ForEachNode)
    items = await workflow_runs.list_items(session, run_id=parent.run_id, parent_step_id=parent.id)
    states = [
        ItemState(i.item_index or 0, i.status, i.output, i.error_class, i.error_message, i.files)
        for i in items
    ]
    nxt = items_next(node, states)
    events = list(before)
    by_index = {i.item_index: i for i in items}
    if nxt.start:
        ready: StepWrite = {"status": "ready", "ready_at": now}
        await workflow_runs.save_items(
            session, parent=parent, items=dict.fromkeys(nxt.start, ready)
        )
        for index in nxt.start:
            item = _item_of(by_index[index])
            events.append(
                Event(
                    "step.ready",
                    engine.item_key(parent.node_id, parent.visit, index),
                    {
                        "node": parent.node_id,
                        "visit": parent.visit,
                        "item": {"index": index, "label": item_label(item)},
                    },
                )
            )
        await _notify(session, READY_CHANNEL, str(parent.run_id))
    if nxt.cancel:
        events += await _cancel_items(session, parent, now=now, reason="too_many_failures")
    if nxt.outcome is None:
        await _apply(session, loaded, Transition((), tuple(events), None), now=now, actor=actor)
        return
    if isinstance(nxt.outcome, engine.Succeeded):
        made = sum(len(i.files) for i in states if i.status == "succeeded")
        if made > len(nxt.outcome.files):
            kept = len(nxt.outcome.files)
            note = engine.files_warning(files_cut_note(made, kept))
            events.append(Event(engine.STEP_WARNING, key_of(parent), note))
    transition = engine.resolve(
        loaded.spec, loaded.views(), parent.node_id, parent.visit, nxt.outcome, loaded.facts
    )
    await _apply(session, loaded, transition, now=now, actor=actor, before=events)


async def _settle_item(
    session: AsyncSession,
    loaded: Loaded,
    item: StepRow,
    outcome: Outcome,
    *,
    now: datetime,
    before: Sequence[Event] = (),
    actor: str = ENGINE,
) -> None:
    """An item's final outcome; an unknown outcome counts as a failed item."""
    assert item.parent_step_id is not None and item.item_index is not None
    key = key_of(item)
    events: list[Event]
    if isinstance(outcome, engine.Succeeded):
        write = _ended("succeeded", now) | {
            "output": outcome.output,
            "summary": outcome.summary,
            "files": list(outcome.files),
            "posted": list(outcome.posted),
        }
        warned = [engine.files_warning(n) for n in outcome.dropped]
        events = [Event("step.succeeded", key, {})]
        events += [Event(engine.STEP_WARNING, key, w) for w in warned]
    else:
        error_class = outcome.error_class if isinstance(outcome, engine.Failed) else "unknown"
        message = _cut(outcome.message)
        write = _ended("failed", now) | {"error_class": error_class, "error_message": message}
        data: dict[str, JsonValue] = {"error_class": error_class, "message": message}
        if isinstance(outcome, engine.Failed) and outcome.reason:
            data["reason"] = outcome.reason
        events = [Event("step.failed", key, data)]
    parent = await workflow_runs.get_step(session, item.parent_step_id)
    assert parent is not None, "an item's For each outlives it"
    await workflow_runs.save_items(session, parent=parent, items={item.item_index: write})
    await _advance_items(session, loaded, parent, now=now, before=[*before, *events], actor=actor)


async def _resolve(
    session: AsyncSession,
    loaded: Loaded,
    step: StepRow,
    outcome: Outcome,
    *,
    now: datetime,
    before: Sequence[Event] = (),
) -> None:
    """An executed step's final outcome: a node visit follows its edges, an item its For each."""
    outcome = mail_step_storage.outcome(node_of(loaded.spec, step), outcome)
    if step.item_index is not None:
        await _settle_item(session, loaded, step, outcome, now=now, before=before)
        return
    transition = engine.resolve(
        loaded.spec, loaded.views(), step.node_id, step.visit, outcome, loaded.facts
    )
    await _apply(session, loaded, transition, now=now, before=before)


async def _write_step(
    session: AsyncSession,
    loaded: Loaded,
    step: StepRow,
    write: StepWrite,
    events: Sequence[Event],
    *,
    now: datetime,
) -> None:
    """One step's new state outside the engine (retry, block, park), with its events."""
    if step.item_index is None:
        await _apply(
            session,
            loaded,
            Transition((), tuple(events), None),
            now=now,
            writes={(step.node_id, step.visit): write},
        )
        return
    assert step.parent_step_id is not None
    parent = await workflow_runs.get_step(session, step.parent_step_id)
    assert parent is not None, "an item's For each outlives it"
    await workflow_runs.save_items(session, parent=parent, items={step.item_index: write})
    if write.get("status") == "ready":
        await _notify(session, READY_CHANNEL, str(step.run_id))
    await _apply(session, loaded, Transition((), tuple(events), None), now=now)


async def _queue_posts(
    session: AsyncSession, loaded: Loaded, end: RunEnd, views: list[StepView]
) -> list[Event]:
    """The Finish's post on success, the owner's notice on a failure."""
    run, wf, spec = loaded.run, loaded.workflow, loaded.spec
    if end.status == "succeeded":
        node_id = next((v.node_id for v in views if v.key == end.step), None)
        if node_id is None:
            return []
        return await delivery.queue_finish(
            session,
            run=run,
            workflow=wf,
            spec=spec,
            steps=views,
            facts=loaded.facts,
            node_id=node_id,
        )
    queued = await delivery.queue_failure_notice(
        session, run=run, workflow=wf, spec=spec, end=end, dm_policies=loaded.dm_policies
    )
    return [] if queued is None else [queued]


def chain_depth(run: RunRow) -> int:
    """How many event or call starts led to this run."""
    depth = run.triggered_by.get("depth") if run.trigger_kind in ("event", "call") else 0
    return depth if isinstance(depth, int) else 0


async def _offer_finished(
    session: AsyncSession, loaded: Loaded, rows: Sequence[StepRow], end: RunEnd, now: datetime
) -> None:
    """Event triggers listening to this workflow get the finished run as an event; the
    starts loop filters and maps it. A chain stops at `MAX_CHAIN_DEPTH`."""
    run = loaded.run
    depth = chain_depth(run) + 1
    source = f"workflow:{run.workflow_id}"
    listeners = await workflow_triggers.event_triggers_for(
        session, tenant_id=run.tenant_id, source=source
    )
    output = None if loaded.spec.sealed else _finish_output(loaded.spec, rows)
    event: dict[str, Any] = {
        "workflow": {"id": str(run.workflow_id), "name": loaded.workflow.name},
        "run": {
            "id": str(run.id),
            "number": run.number,
            "status": end.status,
            "outcome": end.outcome,
            "output": output,
        },
        "depth": depth,
    }
    await offer_event(session, run.tenant_id, source, run.concurrency_key, event, now)
    if not listeners or depth > MAX_CHAIN_DEPTH:
        return
    for trigger in listeners:
        await workflow_triggers.record_event(
            session,
            trigger=trigger,
            status="accepted",
            received_at=now,
            delivery_id=f"run:{run.id}",
            verified=True,
            payload=event,
        )
    await _notify(session, START_CHANNEL, str(run.id))


async def offer_event(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    source: str,
    key: str | None,
    payload: dict[str, Any],
    now: datetime,
) -> None:
    """Hold an event for the event waits on `source` (and `key`); the waits loop matches it."""
    await workflow_waits.buffer_event(
        session,
        tenant_id=tenant_id,
        source=source,
        event_key=key,
        payload=payload,
        now=now,
        expires_at=now + EVENT_BUFFER,
    )
    await _notify(session, WAITS_CHANNEL, source)


def _last_finish(spec: Spec, rows: Sequence[StepRow]) -> StepRow | None:
    """A run's last Finish visit, whose output and files are the run's (a skipped Finish made
    none)."""
    finish = [
        r
        for r in rows
        if r.status == "succeeded" and isinstance(spec.nodes.get(r.node_id), FinishNode)
    ]
    return max(finish, key=lambda r: r.visit) if finish else None


def _finish_output(spec: Spec, rows: Sequence[StepRow]) -> JsonValue:
    last = _last_finish(spec, rows)
    return last.output if last else None


async def _notify(session: AsyncSession, channel: str, payload: str) -> None:
    await session.execute(select(func.pg_notify(channel, payload)))


async def notify_run(session: AsyncSession, run: RunRow) -> None:
    """Wake the run's page and card after a ledger row written outside `_apply`."""
    await _notify(session, run_channel(run.tenant_id), str(run.id))


# --- starting ---


def _deadline(spec: Spec, settings: Settings, now: datetime) -> datetime:
    deadline = spec.limits.deadline if spec.limits else None
    asked = add_duration(now, deadline, spec.timezone) if deadline else now + DEFAULT_DEADLINE
    return min(asked, now + timedelta(days=settings.workflows.max_deadline_days))


def _budget(spec: Spec, settings: Settings, start: Start, cleared: Cleared) -> Decimal:
    limits = spec.limits.budget_usd if spec.limits and spec.limits.budget_usd else None
    asked = start.budget_usd or (Decimal(str(limits)) if limits else cleared.run_budget_usd)
    return min(asked, settings.workflows.max_run_budget_usd, start.budget_cap or asked)


Conflict = Literal["queue", "skip", "replace", "debounce"]


def _active_limit(spec: Spec, settings: Settings, trigger_kind: str = "manual") -> int:
    """Active runs a key may hold: the spec's limit, else 1 when the spec sets concurrency
    or for schedules (a slot never overlaps the last), else the deployment's ceiling."""
    asked = spec.concurrency.limit if spec.concurrency and spec.concurrency.limit else None
    one = spec.concurrency is not None or trigger_kind == "schedule"
    default = 1 if one else settings.workflows.max_active_runs
    return min(asked or default, settings.workflows.max_active_runs)


def on_conflict(spec: Spec, trigger_kind: str) -> Conflict:
    """What a start does over the limit; a schedule slot skips unless the spec says."""
    asked = spec.concurrency.on_conflict if spec.concurrency else None
    return asked or ("skip" if trigger_kind == "schedule" else "queue")


def start_context(
    spec: Spec, inputs: dict[str, Any], start: Start, workflow: JsonValue, now: datetime
) -> dict[str, JsonValue]:
    """What `label` and `concurrency.key` read: the run's facts known before it exists."""
    return {
        "inputs": inputs,
        "trigger": {"kind": start.trigger_kind, "key": start.trigger_key},
        "workflow": workflow,
        "run": {"mode": start.mode, **run_times(now, spec.timezone)},
    }


async def keyer(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    workflow_id: uuid.UUID,
    spec: Spec,
    trigger_kind: str,
    trigger_key: str,
    now: datetime,
) -> Callable[[dict[str, Any]], str | None]:
    """The concurrency key a trigger's start gets from its inputs, for the paths that need
    it before the run exists (a held event, an offered one): one rule with `start_run`."""
    workflow = await workflows.get_workflow(session, tenant_id=tenant_id, workflow_id=workflow_id)
    assert workflow is not None, "a trigger's workflow outlives it"
    facts = await _workflow_facts(session, workflow, spec)
    start = Start(workflow_id, None, {}, trigger_kind=trigger_kind, trigger_key=trigger_key)

    def key_of_inputs(inputs: dict[str, Any]) -> str | None:
        return concurrency_key(spec, start_context(spec, inputs, start, facts, now), now)

    return key_of_inputs


def concurrency_key(spec: Spec, context: dict[str, JsonValue], now: datetime) -> str | None:
    """The spec's key on a start's `context` (`start_context`); None holds the whole
    workflow as one key."""
    source = spec.concurrency.key if spec.concurrency else None
    if not source:
        return None
    value = (
        render(source, context, now=now) if "${{" in source else evaluate(source, context, now=now)
    )
    return (value if isinstance(value, str) else str(value))[:200]


async def start_run(
    sm: Sessions,
    settings: Settings,
    *,
    tenant_id: uuid.UUID,
    start: Start,
    now: datetime | None = None,
) -> RunRow | Refusal:
    """The single entry for every run: manual, trigger, test, fork, rerun, child.

    Preflight runs first and a refusal creates nothing. The run begins at once unless the
    workflow already has its limit of active runs; the starts loop promotes it later.
    """
    now = now or datetime.now(UTC)
    async with sm() as session:
        workflow = await workflows.get_workflow(
            session, tenant_id=tenant_id, workflow_id=start.workflow_id
        )
        if workflow is None:
            return Refusal("not_found", "This workflow is gone.")
        source = None
        if start.fork_of or start.rerun_of:
            source_id = start.fork_of[0] if start.fork_of else start.rerun_of
            assert source_id is not None
            source = await workflow_runs.get_run(session, source_id, tenant_id=tenant_id)
            if source is None or source.workflow_id != workflow.id:
                return Refusal("not_found", "That run is gone.")
        if start.mode == "test" and start.version is None:
            spec_document: dict[str, Any] = workflow.draft_spec
            skills = start.skills or {}
            version = workflow.live_version or 0
        elif workflow.status == "needs_owner":
            return Refusal("paused", "Its owner left. Ask an admin to take it over.")
        elif workflow.status != "active":
            words = "Resume it to run it." if start.may_resume else "Ask its owner."
            return Refusal("paused", f"This workflow is paused. {words}")
        elif workflow.live_version is None:
            return Refusal("not_published", "Publish this workflow before running it.")
        else:
            version = start.version or (
                source.version if source and start.fork_of else workflow.live_version
            )
            row = await workflows.get_version(
                session, tenant_id=tenant_id, workflow_id=workflow.id, number=version
            )
            if row is None:
                return Refusal("not_found", f"Version {version} of this workflow is gone.")
            spec_document, skills = row.spec, row.skills or {}
            if start.mode == "live":
                start = replace(start, run_as_account_id=row.maker_account_id)
        starter = start.triggered_by.get("account_id")
        presser = uuid.UUID(starter) if isinstance(starter, str) else None
        source_steps = await workflow_runs.list_steps(session, source.id) if source else []
        if (
            source is not None
            and source.run_as_account_id != presser
            and (await run_spec(session, source)).sealed
        ):
            return Refusal("sealed", "Only the person a sealed run ran as can rerun it.")
        if source is not None and await hides_output(session, source, presser):
            # Another person's fork reuses none of the run-as person's private results.
            hidden = secret_steps(await run_spec(session, source))
            source_steps = [s for s in source_steps if s.node_id not in hidden]
        spec = parse_spec(spec_document)
        by_hand = start.trigger_kind in ("manual", "mention")
        if spec.sealed and (
            start.run_as_account_id is None
            or start.run_as_account_id != workflow.owner_account_id
            or (by_hand and presser != workflow.owner_account_id)
        ):
            # Its runs show only to the person they run as: never another's access.
            return Refusal("sealed", "A sealed workflow runs only as its owner.")
        workflow_facts = await _workflow_facts(session, workflow, spec)
    given = start.inputs if start.inputs is not None else (source.inputs if source else {})
    inputs, problems = engine.resolve_inputs(spec, given)
    if problems:
        return Refusal("invalid_inputs", problems[0])
    if start.fork_of and start.fork_of[1] not in spec.nodes:
        return Refusal("not_found", "That step is not in this version.")
    context = start_context(spec, inputs, start, workflow_facts, now)
    try:
        key = concurrency_key(spec, context, now)
    except ExpressionError as err:
        source_key = spec.concurrency.key if spec.concurrency else ""
        return Refusal("invalid_inputs", f"The concurrency key {source_key} failed: {err}")
    limit = _active_limit(spec, settings, start.trigger_kind)
    conflict = on_conflict(spec, start.trigger_kind)
    place = Place(tenant_id, workflow, spec, version, start.mode, start.run_as_account_id)
    cleared = await check(sm, settings, place, now=now)
    if isinstance(cleared, Refusal):
        log.info(
            "workflow.run.refused",
            tenant_id=str(tenant_id),
            workflow_id=str(workflow.id),
            reason=cleared.reason,
            trigger=start.trigger_kind,
        )
        return cleared
    if conflict == "replace":
        await _replace(sm, settings, workflow.id, key, start.mode, limit, now)
    async with sm.begin() as session:
        await workflows.get_workflow(
            session, tenant_id=tenant_id, workflow_id=workflow.id, lock=True
        )
        active = await workflow_runs.count_active_runs(
            session, workflow_id=workflow.id, concurrency_key=key, mode=start.mode
        )
        if active >= limit and conflict == "skip":
            return Refusal("skipped", "A run is already going. This one was skipped.")
        queued_count = await workflow_runs.count_active_runs(
            session,
            workflow_id=workflow.id,
            concurrency_key=key,
            statuses=("queued",),
            mode=start.mode,
        )
        if active >= limit and queued_count >= QUEUE_LIMIT:
            return Refusal("queue_full", f"{QUEUE_LIMIT} runs are already waiting. Try later.")
        label, unlabeled = (
            (start.label, None) if start.label is not None else _label(spec_document, context, now)
        )
        run = await workflow_runs.create_run(
            session,
            tenant_id=tenant_id,
            workflow_id=workflow.id,
            version=version,
            mode=start.mode,
            run_as_account_id=start.run_as_account_id,
            triggered_by=start.triggered_by,
            trigger_kind=start.trigger_kind,
            trigger_key=start.trigger_key,
            inputs=inputs,
            untrusted_inputs=start.untrusted_inputs or bool(source and source.untrusted_inputs),
            label=label,
            concurrency_key=key,
            budget_usd=_budget(spec, settings, start, cleared),
            deadline_at=_deadline(spec, settings, now),
            parent_run_id=start.parent_run_id,
            parent_step_id=start.parent_step_id,
            forked_from_run_id=start.fork_of[0] if start.fork_of else None,
            forked_from_step=start.fork_of[1] if start.fork_of else None,
            test_options=(
                {
                    "spec": spec_document,
                    "pinned": start.pinned,
                    "pinned_from": str(start.pinned_from) if start.pinned_from else None,
                    "skills": skills,
                }
                if start.mode == "test"
                else None
            ),
            origin=start.origin,
        )
        queued = [Event("run.queued", None, {"trigger": start.trigger_kind})]
        if unlabeled:
            warned: dict[str, JsonValue] = {
                "warning": "label_failed",
                "message": f"The run's label failed: {unlabeled}",
            }
            queued.append(Event(engine.STEP_WARNING, None, warned))
        if start.fork_of:
            copied = _fork_copies(spec, source_steps, start.fork_of[1])
            await workflow_runs.save_steps(
                session, tenant_id=tenant_id, run_id=run.id, steps=copied
            )
            queued.append(
                Event(
                    "run.forked_from",
                    None,
                    {"run": str(start.fork_of[0]), "node": start.fork_of[1]},
                )
            )
        who = start.triggered_by.get("account_id") if start.trigger_kind == "manual" else None
        await append_events(
            session,
            run_id=run.id,
            events=[NewEvent(e.type, e.step, dict(e.data)) for e in queued],
            actor=account_actor(uuid.UUID(who)) if isinstance(who, str) else ENGINE,
            at=now,
        )
        if active < limit:
            await _begin(session, settings, run, now)
        else:
            await _notify(session, START_CHANNEL, str(run.id))
        result = await workflow_runs.get_run(session, run.id)
    assert result is not None
    return result


def _label(
    spec: dict[str, Any], context: dict[str, JsonValue], now: datetime
) -> tuple[str | None, str | None]:
    """The run's name in lists from the spec's `label` template on the start `context`,
    and why it failed to render, if it did."""
    template = spec.get("label")
    if not isinstance(template, str):
        return None, None
    try:
        text = render(template, context, now=now)
    except ExpressionError as err:
        return None, str(err)
    return (str(text)[:120] if text not in (None, "") else None), None


async def _replace(
    sm: Sessions,
    settings: Settings,
    workflow_id: uuid.UUID,
    key: str | None,
    mode: Literal["live", "test"],
    limit: int,
    now: datetime,
) -> None:
    """`replace`: cancel the oldest active runs of the key and mode until a new one fits.
    A test run never cancels a live run."""
    async with sm() as session:
        active = await workflow_runs.active_run_ids(
            session, workflow_id=workflow_id, concurrency_key=key, mode=mode
        )
    end = RunEnd("cancelled", reason="replaced", message="A newer run replaced this one")
    for run_id in active[: max(len(active) - limit + 1, 0)]:
        await stop_run(sm, settings, run_id=run_id, end=end, now=now)


def _fork_copies(
    spec: Spec, steps: Sequence[StepRow], node_id: str
) -> dict[tuple[str, int], StepWrite]:
    """The latest succeeded visit of every node before `node_id`, marked reused."""
    before = ancestors(spec, node_id) - {node_id}
    latest: dict[str, StepRow] = {}
    for s in steps:
        newer = s.node_id not in latest or s.visit > latest[s.node_id].visit
        if s.node_id in before and s.status == "succeeded" and newer:
            latest[s.node_id] = s
    return {
        (s.node_id, s.visit): {
            "status": "succeeded",
            "output": s.output,
            "files": s.files,
            "posted": s.posted,
            "summary": s.summary,
            "route": s.route,
            "via": s.via,
            "reused": "fork",
        }
        for s in latest.values()
    }


async def _begin(session: AsyncSession, settings: Settings, run: RunRow, now: datetime) -> None:
    await workflow_runs.update_run(session, run.id, status="running", started_at=now)
    run = run.model_copy(update={"status": "running"})
    log_after_commit(session, "workflow.run.started", run, trigger=run.trigger_kind, mode=run.mode)
    loaded = await _load(session, settings, run, now)
    if run.forked_from_step:
        transition = engine.enter_at(
            loaded.spec, loaded.views(), run.forked_from_step, (), loaded.facts
        )
    else:
        transition = engine.begin(loaded.spec, loaded.facts)
    await _apply(session, loaded, transition, now=now, before=[Event("run.started", None, {})])


async def promote_queued(
    sm: Sessions, settings: Settings, run_id: uuid.UUID, *, now: datetime
) -> bool:
    """Begin a queued run if its workflow has room now."""
    async with sm.begin() as session:
        run = await workflow_runs.get_run(session, run_id, lock=True, skip_locked=True)
        if run is None or run.status != "queued":
            return False
        await workflows.get_workflow(
            session, tenant_id=run.tenant_id, workflow_id=run.workflow_id, lock=True
        )
        spec = await spec_of(session, run)
        active = await workflow_runs.count_active_runs(
            session,
            workflow_id=run.workflow_id,
            concurrency_key=run.concurrency_key,
            mode=run.mode,
        )
        if active >= _active_limit(spec, settings, run.trigger_kind):
            return False
        await _begin(session, settings, run, now)
        return True


# --- executing steps ---


@dataclass(frozen=True)
class Claimed:
    run: RunRow
    step: StepRow
    attempt: int
    content_free: bool


async def claim(
    sm: Sessions, *, step_id: uuid.UUID, owner: str, lease: timedelta, now: datetime
) -> Claimed | None:
    async with sm.begin() as session:
        got = await workflow_runs.claim_step(
            session, step_id=step_id, owner=owner, lease_until=now + lease, now=now
        )
        if got is None:
            return None
        run, step, attempt = got
        started: dict[str, JsonValue] = {"attempt": attempt}
        spec = await spec_of(session, run)
        node = node_of(spec, step)
        content_free = is_decide_step(node)
        if step.lane is not None:
            lane = await _take_lane(session, run, step, step.lane)
            step = step.model_copy(update={"lane": lane})
            assert isinstance(node, AgentNode), "only agent steps run in lanes"
            started |= {
                "lane": lane,
                "agent": agent_of(spec, node) or "",
                "session": await workflow_runs.get_lane(session, run_id=run.id, lane=lane),
            }
        await append_events(
            session,
            run_id=run.id,
            events=[NewEvent("step.started", key_of(step), started)],
            actor=ENGINE,
            at=now,
        )
        await _notify(session, run_channel(run.tenant_id), str(run.id))
    return Claimed(run, step, attempt, content_free)


async def _take_lane(session: AsyncSession, run: RunRow, step: StepRow, lane: str) -> str:
    """A step whose lane is busy gets one of its own: a session runs one turn at a time."""
    if "@" in lane or not await workflow_runs.lane_busy(
        session, run_id=run.id, lane=lane, step_id=step.id
    ):
        return lane
    lane = f"{lane}@{key_of(step)}"
    await workflow_runs.set_lane(session, step_id=step.id, lane=lane)
    return lane


async def _decided(
    session: AsyncSession, run: RunRow, step: StepRow, node: AnyNode
) -> Outcome | None:
    """The result a deciding step's running attempt already recorded, as its outcome."""
    if not is_decide_step(node):
        return None
    attempt = await workflow_runs.running_attempt(session, step.id)
    if attempt is None:
        return None
    left = await step_record.recorded(
        session, run_id=run.id, key=key_of(step), attempt_id=attempt.id
    )
    return None if left is None else step_record.outcome(left)


async def execute(
    sm: Sessions,
    settings: Settings,
    executors: Mapping[str, StepExecutor],
    claimed: Claimed,
    *,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> None:
    """Run one claimed attempt: preflight, then the node kind's executor, then settle."""
    with marked() if claimed.content_free else nullcontext():
        await _execute(sm, settings, executors, claimed, clock=clock)


async def _execute(
    sm: Sessions,
    settings: Settings,
    executors: Mapping[str, StepExecutor],
    claimed: Claimed,
    *,
    clock: Callable[[], datetime],
) -> None:
    async with sm() as session:
        loaded = await _load(session, settings, claimed.run, clock())
        budget, spent = await workflow_runs.chain_budget(session, loaded.run)
        node = node_of(loaded.spec, claimed.step)
        left = await _decided(session, loaded.run, claimed.step, node)
    # A decided step starts nothing more, so nothing may refuse it.
    refusal = (
        await check(
            sm,
            settings,
            loaded.place(),
            now=clock(),
            budget_usd=budget,
            cost_usd=spent,
            node_id=claimed.step.node_id,
        )
        if left is None
        else None
    )
    outcome: Outcome | Park | Parked | Posted
    if left is not None:
        outcome = left
    elif isinstance(refusal, Refusal):
        _log_refused("workflow.step.refused", claimed.run, refusal.reason, step=claimed.step)
        if refusal.gate:
            await _block(
                sm,
                settings,
                claimed,
                replace(
                    refusal,
                    message=mail_step_storage.stored(
                        node, refusal.message, mail_step_storage.FIXED_FAILURE
                    ),
                ),
                now=clock(),
            )
            return
        outcome = engine.Failed(
            "fatal" if refusal.reason != "over_budget" else "gate",
            refusal.message,
            reason=refusal.reason,
        )
    elif over := over_step_budget(loaded.spec, claimed.step):
        _log_refused("workflow.step.refused", claimed.run, over.reason, step=claimed.step)
        outcome = over
    elif (executor := executors.get(node.kind)) is None:
        outcome = engine.Failed("fatal", f"{node.kind.capitalize()} steps are not available yet")
    else:
        work = StepWork(
            loaded.run,
            claimed.step,
            node,
            loaded.spec,
            claimed.attempt,
            engine.expression_context(
                loaded.spec, loaded.views(), node_id=claimed.step.node_id, facts=loaded.facts
            )
            | item_context(loaded.spec, claimed.step),
            loaded.place(),
            loaded.catalog,
            claimed.step.node_id in loaded.outside,
        )
        try:
            outcome = await executor(work)
        except Exception as err:  # an executor bug fails its step, never the loop
            outcome = classify_step_error(
                err,
                site=f"workflow.runs.execute.{node.kind}",
                include_traceback=not is_decide_step(node),
            )
            if claimed.content_free:
                capture_exception_with_scope(err)
    if isinstance(outcome, engine.Succeeded | engine.Failed | engine.Unknown):
        outcome = mail_step_storage.outcome(node, outcome)
    if isinstance(outcome, engine.Failed) and outcome.reason in GATE_REASONS:
        # A spend gate or provider cap the step met mid-way: it waits, as at preflight.
        await _block(sm, settings, claimed, Refusal(outcome.reason, outcome.message), now=clock())
        return
    if isinstance(outcome, Park):
        await _park(sm, settings, claimed, outcome, now=clock())
        return
    if isinstance(outcome, Parked):
        await park(sm, settings, claimed, outcome, now=clock())
        return
    if isinstance(outcome, Posted):
        await park_post(sm, settings, claimed, outcome, now=clock())
        return
    await settle(
        sm,
        settings,
        step_id=claimed.step.id,
        generation=claimed.step.generation,
        outcome=outcome,
        now=clock(),
    )


async def _locked_step(
    session: AsyncSession, step_id: uuid.UUID, generation: int | None, status: str
) -> tuple[RunRow, StepRow] | None:
    """Run then step, locked; None when the step moved on from `status` or `generation`."""
    run_id = await workflow_runs.run_of_step(session, step_id)
    run = None if run_id is None else await _lock(session, run_id)
    step = None if run is None else await workflow_runs.lock_step(session, step_id)
    if run is None or step is None or step.status != status:
        return None
    if generation is not None and step.generation != generation:
        return None
    return run, step


async def still_held(session: AsyncSession, step: StepRow) -> bool:
    """Whether the claim that returned `step` still runs it. A step can be claimed again, on
    the same attempt too, and only its latest claim may write what other workers read: a
    worker asks this first, in the transaction of the write, which then holds the run and
    the step locked."""
    return await _locked_step(session, step.id, step.generation, "running") is not None


async def must_hold(session: AsyncSession, step: StepRow, left: str = WORKER_STOPPED) -> None:
    """`still_held`, or `Restart` saying `left`."""
    if not await still_held(session, step):
        raise Restart(left)


@dataclass(frozen=True)
class StepChange:
    """One change an agent step's attempt sends to a company data server."""

    run_id: uuid.UUID
    step_id: uuid.UUID
    step_key: str
    attempt_id: uuid.UUID
    tool: str
    #: The digest of its server, tool and arguments, whatever order those came in.
    change: str

    def event(self, kind: str) -> NewEvent:
        data = {"tool": self.tool, "change": self.change, "attempt": str(self.attempt_id)}
        return NewEvent(kind, self.step_key, data)


async def maybe_changed(session: AsyncSession, step: StepRow, attempt_id: uuid.UUID) -> set[str]:
    """The changes this attempt sent that may have been made: all but those known to have
    changed nothing. Daimon never sends one of them again by itself."""
    made: set[str] = set()
    for e in await step_events(
        session, step.run_id, step_key=key_of(step), types=[CHANGE_SENT, CHANGE_FAILED]
    ):
        if e.data["attempt"] == str(attempt_id):
            (made.add if e.type == CHANGE_SENT else made.discard)(e.data["change"])
    return made


async def send_change(
    sm: Sessions, change: StepChange, *, now: datetime
) -> Literal["ended", "repeat"] | None:
    """Save that `change` is about to leave, or say why it may not: its attempt ended, or sent
    it before and it may have been made. Nothing leaves before this commits."""
    async with sm.begin() as session:
        held = await _locked_step(session, change.step_id, None, "running")
        attempt = await workflow_runs.running_attempt(session, change.step_id)
        if held is None or attempt is None or attempt.id != change.attempt_id:
            return "ended"
        if change.change in await maybe_changed(session, held[1], attempt.id):
            return "repeat"
        await append_events(
            session, run_id=change.run_id, events=[change.event(CHANGE_SENT)], actor=ENGINE, at=now
        )
    return None


async def fail_change(sm: Sessions, change: StepChange, *, now: datetime) -> None:
    """`change` was saved as sent, and certainly changed nothing."""
    async with sm.begin() as session:
        events = [change.event(CHANGE_FAILED)]
        await append_events(session, run_id=change.run_id, events=events, actor=ENGINE, at=now)


async def settle(
    sm: Sessions,
    settings: Settings,
    *,
    step_id: uuid.UUID,
    generation: int,
    outcome: Outcome,
    now: datetime,
) -> bool:
    """Record an attempt's outcome; False when the step was cancelled or reclaimed meanwhile."""
    async with sm.begin() as session:
        held = await _locked_step(session, step_id, generation, "running")
        if held is None:
            return False
        run, step = held
        node = node_of(await spec_of(session, run), step)
        return await _settle_locked(session, settings, run, step, node, outcome, now=now)


async def _settle_locked(
    session: AsyncSession,
    settings: Settings,
    run: RunRow,
    step: StepRow,
    node: AnyNode,
    outcome: Outcome,
    *,
    now: datetime,
) -> bool:
    """`settle` for a caller that holds the lock of the running step."""
    if isinstance(outcome, engine.Failed | engine.Unknown):
        # Under the lock a decision is recorded under: one made just before this wins.
        outcome = await _decided(session, run, step, node) or outcome
    outcome = mail_step_storage.outcome(node, outcome)
    cap = settings.workflows.run_output_max_bytes
    if isinstance(outcome, engine.Succeeded) and outcome.output is not None:
        size = len(json.dumps(outcome.output, default=str).encode())
        if await workflow_runs.output_bytes(session, run.id) + size > cap:
            # A result past the run's cap fails the step rather than fill the database.
            outcome = engine.Failed("fatal", f"The run's step results passed {cap} bytes.")
    attempts = await workflow_runs.list_attempts(session, step.id)
    number = attempts[-1].number if attempts else 1
    loaded = await _load(session, settings, run, now)
    node = node_of(loaded.spec, step)
    delay = _retry_delay_s(settings, node, number, outcome, loaded.catalog)
    if delay is not None and attempts and await maybe_changed(session, step, attempts[-1].id):
        # A new attempt knows nothing of the change, so a person decides.
        outcome, delay = engine.Unknown(MAY_HAVE_CHANGED), None
    failed = isinstance(outcome, engine.Failed)
    await workflow_runs.finish_attempt(
        session,
        step_id=step.id,
        status="abandoned"
        if isinstance(outcome, engine.Unknown)
        else "failed"
        if failed
        else "succeeded",
        now=now,
        error_class=outcome.error_class if isinstance(outcome, engine.Failed) else None,
        error_message=_cut(outcome.message) if isinstance(outcome, engine.Failed) else None,
    )
    if delay is not None and isinstance(outcome, engine.Failed):
        await _retry_later(
            session,
            loaded,
            step,
            now=now,
            delay=timedelta(seconds=delay),
            message=outcome.message,
            error_class=outcome.error_class,
        )
        return True
    await _resolve(session, loaded, step, outcome, now=now)
    return True


async def _retry_later(
    session: AsyncSession,
    loaded: Loaded,
    step: StepRow,
    *,
    now: datetime,
    delay: timedelta,
    message: str,
    error_class: str | None = None,
    before: Sequence[Event] = (),
) -> None:
    write: StepWrite = {
        "status": "ready",
        "ready_at": now + delay,
        "lease_owner": None,
        "lease_expires_at": None,
        "waiting_reason": None,
        "error_message": _cut(message),
    }
    data: dict[str, JsonValue] = {"after_s": int(delay.total_seconds()), "message": _cut(message)}
    if error_class:
        data["error_class"] = error_class
    event = Event("step.retry_scheduled", key_of(step), data)
    await _write_step(session, loaded, step, write, [*before, event], now=now)


async def _block(
    sm: Sessions, settings: Settings, claimed: Claimed, refusal: Refusal, *, now: datetime
) -> None:
    """A spend gate refused the step: it waits `blocked` and the waits loop rechecks it."""
    park = Park(
        "blocked",
        expires_at=now + BLOCKED_FOR,
        remind_at=now + BLOCKED_RECHECK,
        shown={"reason": refusal.reason, "message": refusal.message},
    )
    await _park(sm, settings, claimed, park, now=now, blocked=refusal)


async def _park(
    sm: Sessions,
    settings: Settings,
    claimed: Claimed,
    park: Park,
    *,
    now: datetime,
    blocked: Refusal | None = None,
) -> None:
    """The step waits on `park`'s wait. Its attempt runs on (a question resumes it), except
    a blocked step's, which a recheck runs again unless it may have changed company data."""
    async with sm.begin() as session:
        held = await _locked_step(session, claimed.step.id, claimed.step.generation, "running")
        if held is None:
            return
        run, step = held
        kind = park.kind
        if blocked:
            node = node_of(await spec_of(session, run), step)
            left = await _decided(session, run, step, node)
            if left is not None:
                # Decided before this lock was taken: the decision stands, nothing waits.
                await _settle_locked(session, settings, run, step, node, left, now=now)
                return
            attempt = await workflow_runs.running_attempt(session, step.id)
            changed = attempt is not None and await maybe_changed(session, step, attempt.id)
            await workflow_runs.finish_attempt(
                session,
                step_id=step.id,
                status="abandoned",
                now=now,
                error_class="gate",
                error_message=blocked.message,
            )
            if changed:
                loaded = await _load(session, settings, run, now)
                await _resolve(session, loaded, step, engine.Unknown(MAY_HAVE_CHANGED), now=now)
                return
        events: list[Event] = []
        if park.wait is None:
            wait = await workflow_runs.open_wait(
                session,
                tenant_id=run.tenant_id,
                run_id=run.id,
                step_id=step.id,
                kind=kind,
                expires_at=park.expires_at,
                remind_at=park.remind_at,
                next_check_at=park.next_check_at,
                shown=park.shown,
                addressees=park.addressees,
                deliver=park.deliver,
                min_approvals=park.min_approvals,
                event_source=park.event_source,
                event_key=park.event_key,
                now=now,
            )
            data: dict[str, JsonValue] = {
                "id": str(wait.id),
                "kind": kind,
                "addressees": list(park.addressees),
                "expires_at": park.expires_at.isoformat() if park.expires_at else None,
            }
            if attached := (park.shown or {}).get("attachments"):
                data["attachments"] = attached
            if blocked:
                data["reason"] = blocked.reason
            events.append(Event("wait.opened", key_of(step), data))
            events += [Event(engine.STEP_WARNING, key_of(step), w) for w in park.warnings]
            if park.ask is not None:
                events += await asks.queue(
                    session,
                    run=run,
                    wait_id=wait.id,
                    addressees=park.addressees,
                    ask=park.ask,
                )
            if kind == "event":
                await _notify(session, WAITS_CHANNEL, str(wait.id))  # a held event may match
        write: StepWrite = {
            "status": "waiting",
            "waiting_reason": kind,
            "lease_owner": None,
            "lease_expires_at": None,
        }
        await _write_step(
            session, await _load(session, settings, run, now), step, write, events, now=now
        )


async def resume(
    session: AsyncSession,
    settings: Settings,
    *,
    run: RunRow,
    step: StepRow,
    outcome: Outcome | None,
    before: Sequence[Event],
    now: datetime,
    actor: str = ENGINE,
) -> None:
    """A waiting step moves on, run and step locked by the caller: settled by `outcome`,
    or ready again for its attempt to continue (an answered question) when it is None."""
    loaded = await _load(session, settings, run, now)
    if outcome is None:
        write: StepWrite = {"status": "ready", "ready_at": now, "waiting_reason": None}
        if step.item_index is not None:  # a For each item's answered question
            await _write_step(session, loaded, step, write, before, now=now)
            return
        await _apply(
            session,
            loaded,
            Transition((), (), None),
            now=now,
            actor=actor,
            before=before,
            writes={(step.node_id, step.visit): write},
        )
        return
    failed = isinstance(outcome, engine.Failed)
    await workflow_runs.finish_attempt(
        session,
        step_id=step.id,
        status="failed" if failed else "succeeded",
        now=now,
        error_class=outcome.error_class if isinstance(outcome, engine.Failed) else None,
        error_message=_cut(outcome.message) if isinstance(outcome, engine.Failed) else None,
    )
    if step.item_index is not None:
        await _settle_item(session, loaded, step, outcome, now=now, before=before, actor=actor)
        return
    transition = engine.resolve(
        loaded.spec, loaded.views(), step.node_id, step.visit, outcome, loaded.facts
    )
    await _apply(session, loaded, transition, now=now, actor=actor, before=before)


async def context_of(
    session: AsyncSession, settings: Settings, run: RunRow, node_id: str, now: datetime
) -> dict[str, JsonValue]:
    """What a node's expressions see in this run now."""
    loaded = await _load(session, settings, run, now)
    return engine.expression_context(
        loaded.spec, loaded.views(), node_id=node_id, facts=loaded.facts
    )


async def recheck_blocked(
    sm: Sessions, settings: Settings, wait: workflow_runs.WaitRow, *, now: datetime
) -> None:
    """A blocked step's recheck: ready again once the gate clears, failed when the day is up."""
    async with sm() as session:
        run = await workflow_runs.get_run(session, wait.run_id)
        blocked = await workflow_runs.get_step(session, wait.step_id)
        loaded = None if run is None else await _load(session, settings, run, now)
        chain = None if loaded is None else await workflow_runs.chain_budget(session, loaded.run)
    if loaded is None or blocked is None or chain is None:
        return
    expired = wait.expires_at is not None and wait.expires_at <= now
    refusal = (
        None
        if expired
        else await check(
            sm,
            settings,
            loaded.place(),
            now=now,
            budget_usd=chain[0],
            cost_usd=chain[1],
            node_id=blocked.node_id,
        )
    )
    async with sm.begin() as session:
        held = await _locked_step(session, wait.step_id, None, "waiting")
        if held is None:
            return
        run, step = held
        if isinstance(refusal, Refusal) and refusal.gate:
            await workflow_runs.set_remind_at(session, wait.id, now + BLOCKED_RECHECK)
            return
        loaded = await _load(session, settings, run, now)
        if expired or isinstance(refusal, Refusal):
            await workflow_runs.close_waits(session, status="timed_out", now=now, step_id=step.id)
            shown = wait.shown or {}
            reason = (
                refusal.reason
                if isinstance(refusal, Refusal)
                else str(shown.get("reason", "step_failed"))
            )
            message = (
                refusal.message if isinstance(refusal, Refusal) else str(shown.get("message", ""))
            )
            event = Event("wait.timed_out", key_of(step), {"wait": str(wait.id)})
            failed = engine.Failed("gate", message, reason=reason)
            await _resolve(session, loaded, step, failed, now=now, before=[event])
            return
        await workflow_runs.close_waits(session, status="completed", now=now, step_id=step.id)
        event = Event("wait.decided", key_of(step), {"wait": str(wait.id), "decision": "cleared"})
        write: StepWrite = {"status": "ready", "ready_at": now, "waiting_reason": None}
        await _write_step(session, loaded, step, write, [event], now=now)


def _runs_again(settings: Settings, node: AnyNode, catalog: Catalog | None) -> bool:
    if not isinstance(node, ActionNode):
        return False
    return may_run_again(action_policy(node, catalog, settings.tool_safety), node)


def _retry_delay_s(
    settings: Settings,
    node: AnyNode,
    number: int,
    outcome: engine.Outcome,
    catalog: Catalog | None,
) -> int | None:
    """`engine.retry_delay_s`, knowing an Action that reads or is idempotent may run again."""
    rerun = _runs_again(settings, node, catalog)
    return engine.retry_delay_s(node, number, outcome, safe_to_rerun=rerun)


async def reclaim(sm: Sessions, settings: Settings, *, step_id: uuid.UUID, now: datetime) -> None:
    """A lease ran out with its worker gone. An agent step whose session was saved keeps its
    attempt and is reattached to that session; a code step always does, as its worker is found
    by attempt and runs nothing before the session is saved. Nothing sent yet, or an
    idempotent node or a read: run it again. Otherwise a write may have happened, and the step is
    `unknown` for its owner."""
    async with sm.begin() as session:
        held = await _locked_step(session, step_id, None, "running")
        if held is None or (held[1].lease_expires_at and held[1].lease_expires_at > now):
            return
        run, step = held
        attempts = await workflow_runs.list_attempts(session, step_id)
        loaded = await _load(session, settings, run, now)
        node = node_of(loaded.spec, step)
        saved = bool(attempts) and attempts[-1].session_id is not None
        if isinstance(node, CodeNode) or (isinstance(node, AgentNode) and saved):
            await _retry_later(
                session, loaded, step, now=now, delay=timedelta(0), message="Reattaching"
            )
            return
        await workflow_runs.finish_attempt(
            session, step_id=step_id, status="abandoned", now=now, error_class="unknown"
        )
        sent = bool(attempts) and attempts[-1].send_intent_at is not None
        again = _runs_again(settings, node, loaded.catalog)
        if not sent or again:
            await _retry_later(
                session, loaded, step, now=now, delay=timedelta(0), message=WORKER_STOPPED
            )
            return
        tool = node.tool if isinstance(node, ActionNode) else "the step"
        outcome = engine.Unknown(f"The worker stopped during {tool}. It may have finished.")
        await _resolve(session, loaded, step, outcome, now=now)


async def park(
    sm: Sessions, settings: Settings, claimed: Claimed, parked: Parked, *, now: datetime
) -> None:
    """A Workflow step waits as `event` on the child run it started; its attempt stays open."""
    async with sm.begin() as session:
        held = await _locked_step(session, claimed.step.id, claimed.step.generation, "running")
        if held is None:
            return
        run, step = held
        write: StepWrite = {
            "status": "waiting",
            "waiting_reason": "event",
            "lease_owner": None,
            "lease_expires_at": None,
        }
        child: dict[str, JsonValue] = {"id": str(parked.child_run_id), "number": parked.number}
        data: dict[str, JsonValue] = {
            "id": str(parked.child_run_id),
            "kind": "event",
            "addressees": [],
            "run": child,
        }
        event = Event("wait.opened", key_of(step), data)
        await _write_step(
            session, await _load(session, settings, run, now), step, write, [event], now=now
        )
    await settle_from_child(sm, settings, step_id=claimed.step.id, now=now)


async def settle_from_child(
    sm: Sessions, settings: Settings, *, step_id: uuid.UUID, now: datetime
) -> bool:
    """A waiting Workflow step settles once its child run ended: the child's output, or its
    failure. False while the child is still going."""
    async with sm.begin() as session:
        held = await _locked_step(session, step_id, None, "waiting")
        child = None if held is None else await workflow_runs.latest_child(session, step_id)
        if held is None or child is None or child.status in workflow_runs.ACTIVE_RUN_STATES:
            return False
        run, step = held
        ran = f"Run {child.number} {child.status.replace('_', ' ')}"
        outcome: Outcome
        if child.status == "succeeded":
            rows = await workflow_runs.list_steps(session, child.id)
            last = _last_finish(await spec_of(session, child), rows)
            # The Finish kept only held files, at most ten, and warned in the child's run.
            held = {i for r in rows if r is not last for i in engine.file_ids(r.files)}
            files = engine.file_refs(last.files, held) if last else ()
            outcome = engine.Succeeded(last.output if last else None, summary=ran, files=files)
        else:
            # A called workflow's private step failure stays private to the parent's readers.
            private = child.failure_step is not None and run_views.node_of(
                child.failure_step
            ) in secret_steps(await spec_of(session, child))
            node = run_views.node_of(child.failure_step) if child.failure_step else None
            said = f"{ran} at step {node}" if node else ran
            said += f": {child.failure_message}" if child.failure_message else "."
            outcome = engine.Failed("agent", run_views.PRIVATE_FAILED if private else said)
        await workflow_runs.finish_attempt(
            session,
            step_id=step_id,
            status="succeeded" if child.status == "succeeded" else "failed",
            now=now,
            error_class=None if child.status == "succeeded" else "agent",
            error_message=None if child.status == "succeeded" else _cut(ran),
        )
        data: dict[str, JsonValue] = {
            "decision": child.status,
            "run": {"id": str(child.id), "number": child.number},
            "step": child.failure_step,
            "reason": child.failure_reason,
        }
        event = Event("wait.decided", key_of(step), data)
        loaded = await _load(session, settings, run, now)
        await _resolve(session, loaded, step, outcome, now=now, before=[event])
        return True


async def park_post(
    sm: Sessions, settings: Settings, claimed: Claimed, posted: Posted, *, now: datetime
) -> None:
    """A post step waits as `event` on its post; its attempt stays open until the post settles."""
    async with sm.begin() as session:
        held = await _locked_step(session, claimed.step.id, claimed.step.generation, "running")
        if held is None:
            return
        run, step = held
        write: StepWrite = {
            "status": "waiting",
            "waiting_reason": "event",
            "lease_owner": None,
            "lease_expires_at": None,
        }
        data: dict[str, JsonValue] = {
            "id": str(posted.delivery_id),
            "kind": "event",
            "addressees": [],
            "post": str(posted.delivery_id),
        }
        event = Event("wait.opened", key_of(step), data)
        await _write_step(
            session, await _load(session, settings, run, now), step, write, [event], now=now
        )
    await settle_from_post(sm, settings, step_id=claimed.step.id, now=now)


async def settle_from_post(
    sm: Sessions, settings: Settings, *, step_id: uuid.UUID, now: datetime
) -> bool:
    """A waiting post step settles once its post did: where it landed, or why it did not go
    (the step fails, so `on_error` applies). False while the post is still due."""
    async with sm.begin() as session:
        held = await _locked_step(session, step_id, None, "waiting")
        post = None if held is None else await workflow_deliveries.post_of_step(session, step_id)
        if held is None or post is None or post.status in ("pending", "claimed"):
            return False
        run, step = held
        outcome: Outcome
        if post.status == "sent":
            placed = post.placed or {}
            output: dict[str, JsonValue] = {"status": "sent"} | {
                k: placed.get(k) for k in ("channel", "thread", "message", "link")
            }
            outcome = engine.Succeeded(output, summary="Posted")
        elif post.note == delivery.NOTHING_TO_POST:
            outcome = engine.Succeeded({"status": "skipped"}, summary="Nothing to post")
        elif post.target.get("kind") == "react":
            # A reaction that did not go fails no run; the delivery's own event says why.
            why = delivery_loop.not_posted(post.note)
            outcome = engine.Succeeded({"status": "skipped"}, summary=why)
        else:
            why = delivery_loop.not_posted(post.note)
            # Nothing of it landed: the step's retry may send it again.
            kind = "retryable" if post.note == delivery_loop.NOT_SENT else "fatal"
            outcome = engine.Failed(kind, why, reason=post.note or post.status)
        failed = outcome if isinstance(outcome, engine.Failed) else None
        await workflow_runs.finish_attempt(
            session,
            step_id=step_id,
            status="failed" if failed else "succeeded",
            now=now,
            error_class=failed and failed.error_class,
            error_message=failed and failed.message,
        )
        data: dict[str, JsonValue] = {"decision": post.status, "post": str(post.id)}
        event = Event("wait.decided", key_of(step), data)
        loaded = await _load(session, settings, run, now)
        attempts = await workflow_runs.list_attempts(session, step_id)
        number = attempts[-1].number if attempts else 1
        node = node_of(loaded.spec, step)
        delay = _retry_delay_s(settings, node, number, outcome, loaded.catalog)
        if failed and delay is not None:
            await _retry_later(
                session,
                loaded,
                step,
                now=now,
                delay=timedelta(seconds=delay),
                message=failed.message,
                error_class=failed.error_class,
                before=[event],
            )
            return True
        await _resolve(session, loaded, step, outcome, now=now, before=[event])
        return True


async def sync_children(sm: Sessions, settings: Settings, *, now: datetime, limit: int = 50) -> int:
    """Workflow steps settle from child runs that ended, post steps from posts that settled;
    children of a step that ended (its run was cancelled or stopped) are cancelled. Returns
    how many it handled."""
    async with sm() as session:
        parents = await workflow_runs.parents_of_ended_children(session, limit=limit)
        orphans = await workflow_runs.orphaned_children(session, limit=limit)
    for step_id in parents:
        async with contained(sm, step_id=step_id, now=now):
            await settle_from_child(sm, settings, step_id=step_id, now=now)
    async with sm() as session:
        posted = await workflow_deliveries.settled_post_steps(session, limit=limit)
    for step_id in posted:
        async with contained(sm, step_id=step_id, now=now):
            await settle_from_post(sm, settings, step_id=step_id, now=now)
    end = RunEnd("cancelled", reason="parent_stopped", message="The calling run stopped")
    for run_id in orphans:
        async with contained(sm, run_id=run_id, now=now):
            await stop_run(sm, settings, run_id=run_id, end=end, now=now)
    return len(parents) + len(orphans) + len(posted)


async def stop_run(
    sm: Sessions,
    settings: Settings,
    *,
    run_id: uuid.UUID,
    end: RunEnd,
    now: datetime,
    actor: str = ENGINE,
) -> bool:
    """End an active run from outside (cancel, deadline, budget); running settles go stale."""
    async with sm.begin() as session:
        run = await _lock(session, run_id)
        if run is None or run.status not in workflow_runs.ACTIVE_RUN_STATES:
            return False
        loaded = await _load(session, settings, run, now)
        await _apply(
            session,
            loaded,
            engine.stop(loaded.views(), loaded.spec, loaded.facts, end),
            now=now,
            actor=actor,
        )
        return True


async def stop_over_budget(
    sm: Sessions, settings: Settings, step: StepRow, *, now: datetime
) -> bool:
    """Fail a running step that spent its own budget; its worker's settle goes stale."""
    async with sm() as session:
        run = await workflow_runs.get_run(session, step.run_id)
        failed = None if run is None else over_step_budget(await spec_of(session, run), step)
    if failed is None:
        return False
    generation = step.generation
    return await settle(
        sm, settings, step_id=step.id, generation=generation, outcome=failed, now=now
    )


async def cancel_run(
    sm: Sessions, settings: Settings, *, run_id: uuid.UUID, account_id: uuid.UUID, now: datetime
) -> bool:
    end = RunEnd("cancelled", reason="cancelled_by", message=f"Cancelled by {account_id}")
    return await stop_run(
        sm, settings, run_id=run_id, end=end, now=now, actor=account_actor(account_id)
    )


async def redrive(
    sm: Sessions,
    settings: Settings,
    *,
    run_id: uuid.UUID,
    account_id: uuid.UUID,
    now: datetime,
    budget_usd: Decimal | None = None,
    deadline_at: datetime | None = None,
) -> RunRow | Refusal:
    """Retry from failure: the same run and version re-runs its failed and cancelled steps."""
    async with sm() as session:
        run = await workflow_runs.get_run(session, run_id)
        loaded = None if run is None else await _load(session, settings, run, now)
    if loaded is None or loaded.run.status not in ("failed", "timed_out"):
        return Refusal("not_redrivable", "Only a failed or timed out run can be retried.")
    budget = min(budget_usd or loaded.run.budget_usd, settings.workflows.max_run_budget_usd)
    deadline = deadline_at or loaded.run.deadline_at
    if deadline is not None and deadline <= now:
        return Refusal("deadline", "The run's deadline has passed. Give it a later one.")
    async with sm() as session:  # as `execute` gates: the least left in the calling chain
        limit, spent = await workflow_runs.chain_budget(
            session, loaded.run.model_copy(update={"budget_usd": budget})
        )
    cleared = await check(sm, settings, loaded.place(), now=now, budget_usd=limit, cost_usd=spent)
    if isinstance(cleared, Refusal):
        return cleared
    async with sm.begin() as session:
        run = await _lock(session, run_id)
        if run is None or run.status not in ("failed", "timed_out"):
            return Refusal("not_redrivable", "Only a failed or timed out run can be retried.")
        loaded = await _load(session, settings, run, now)
        transition = engine.redrive(loaded.spec, loaded.views(), loaded.facts)
        if transition is None:
            failure = run.failure_message or "The run itself failed, not one of its steps"
            return Refusal(
                "not_redrivable", f"{failure.rstrip('.')}. No step to retry: start a new run."
            )
        count = run.redrive_count + 1
        await workflow_runs.update_run(
            session,
            run.id,
            status="running",
            outcome=None,
            failure_reason=None,
            failure_message=None,
            failure_step=None,
            ended_at=None,
            redrive_count=count,
            budget_usd=budget,
            deadline_at=deadline,
        )
        loaded = _running(loaded)
        event = Event("run.redriven", None, {"count": count})
        await _apply(
            session, loaded, transition, now=now, actor=account_actor(account_id), before=[event]
        )
        result = await workflow_runs.get_run(session, run.id)
    assert result is not None
    return result


def _running(loaded: Loaded) -> Loaded:
    run = loaded.run.model_copy(update={"status": "running", "waiting_reason": None})
    return replace(loaded, run=run)


async def decide_unknown(
    sm: Sessions,
    settings: Settings,
    *,
    step_id: uuid.UUID,
    decision: Literal["retry", "skip", "fail"],
    account_id: uuid.UUID,
    now: datetime,
    output: JsonValue = None,
) -> bool:
    """The owner's choice for an `unknown` step: run it again, skip it with an output, or fail."""
    async with sm.begin() as session:
        held = await _locked_step(session, step_id, None, "unknown")
        if held is None:
            return False
        run, step = held
        loaded = await _load(session, settings, run, now)
        args = (loaded.spec, loaded.views(), step.node_id, step.visit)
        match decision:
            case "retry":
                transition = engine.retry_step(*args, loaded.facts)
            case "skip":
                transition = engine.resolve(*args, engine.Succeeded(output), loaded.facts)
            case "fail":
                failed = engine.Failed("unknown", "Marked failed by its owner")
                transition = engine.resolve(*args, failed, loaded.facts)
        event = Event(
            "step.resolved_by", key_of(step), {"decision": decision, "account": str(account_id)}
        )
        await _apply(
            session, loaded, transition, now=now, actor=account_actor(account_id), before=[event]
        )
        return True


# --- the sweep loop ---


async def sweep(
    sm: Sessions,
    settings: Settings,
    *,
    now: datetime,
    retention_days: Callable[[uuid.UUID], Awaitable[int]],
) -> None:
    """Delete trigger events past the payload retention (dedupe stubs `REPLAY_WINDOW`
    later) and finished runs past their workspace's retention, or a sealed version's own
    shorter one, in batches until none are left.

    `retention_days(tenant_id)` awaits to the workspace's retention in days.
    """
    async with sm.begin() as session:
        before = now - timedelta(days=settings.workflows.payload_retention_days)
        await workflow_triggers.delete_events_before(
            session, before=before, stubs_before=before - REPLAY_WINDOW
        )
        tenant_ids = await workflow_runs.tenants_with_finished_runs(session)
    for tenant_id in tenant_ids:
        days = await retention_days(tenant_id)
        while True:
            async with sm.begin() as session:
                old = await workflow_runs.finished_runs_before(
                    session,
                    tenant_id=tenant_id,
                    now=now,
                    days=days,
                    limit=_SWEEP_BATCH,
                )
                await workflow_runs.delete_runs(session, old)
            if len(old) < _SWEEP_BATCH:
                break
