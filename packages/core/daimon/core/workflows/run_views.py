"""What the workflows API returns for runs: summaries, the run page, ledger rows, steps.

The run page's state is the projection of the ledger, folded the way the web client folds
it (`runs.ts`), so a page loaded from here and then fed the live stream agrees with itself.
The ledger holds account ids, not names; names and display sentences are added at read time.
"""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Collection, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any, Final, Literal, cast

from daimon.core.delivery import not_posted, note_words
from daimon.core.stores import workflow_proposals
from daimon.core.stores import workflow_reads as reads
from daimon.core.stores import workflow_runs as runs_store
from daimon.core.stores import workflow_waits as waits_store
from daimon.core.stores import workflows as workflows_store
from daimon.core.stores.workflow_run_events import EventRow, list_events
from daimon.core.stores.workflow_runs import (
    ActivityRow,
    ApprovedHow,
    CallOutcome,
    RunRow,
    StepRow,
)
from daimon.core.stores.workflow_waits import Wait
from daimon.core.workflows import board, ledger
from daimon.core.workflows.asks import route_label
from daimon.core.workflows.engine import (
    RunFacts,
    StepView,
    expression_context,
    item_key,
    step_key,
)
from daimon.core.workflows.expressions import ExpressionError, Ref, render, template_refs
from daimon.core.workflows.spec import ForEachNode, Spec, parse_spec, private_steps, reads_private
from daimon.core.workflows.step_calls import call_text
from daimon.core.workflows.views import Person, iso, obj, people_of, person, seq
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

ACTIVE = ("queued", "running", "waiting")
#: A workflow run's failure, where its output is private to someone else.
PRIVATE_FAILED: Final = "Private workflow run failed."
_KEY = re.compile(r"^([^#\[]+)")
ENDED_STEP = ("succeeded", "failed", "skipped", "cancelled")


# ---------- shapes ----------


class TriggerRef(BaseModel):
    kind: str
    id: str


class RunSummary(BaseModel):
    id: str
    number: int
    status: str
    label: str | None
    trigger: TriggerRef
    started_at: str
    duration_ms: int | None
    current_step: str | None
    cost_usd: float
    #: Whether `cost_usd` holds a request billed at an estimate.
    cost_estimated: bool = False
    version: int
    test: bool
    step_title: str | None
    workflow: dict[str, str]
    waiting_reason: str | None
    triggered_by: Person | None
    redriven: bool
    #: People asked by an open approval or question who have not answered; None unless waiting.
    waiting_on: int | None = None


class RunCard(BaseModel):
    """A run on the board or the calendar: its stage, its card fields, and its calendar day."""

    run: RunSummary
    stage: str
    card: dict[str, Any]
    attention: bool
    date: str | None = None


class Column(BaseModel):
    stage: str
    cards: list[RunCard]


class Board(BaseModel):
    view: Literal["board"] = "board"
    columns: list[Column]


class Calendar(BaseModel):
    view: Literal["calendar"] = "calendar"
    month: str
    cards: list[RunCard]


class Attempt(BaseModel):
    n: int
    status: str
    started_at: str
    duration_ms: int | None = None
    cost_usd: float = 0
    cost_estimated: bool = False
    session: str | None = None
    error: dict[str, str] | None = None


class WaitAnswer(BaseModel):
    by: Person | None
    decision: str | None
    at: str


class RunWait(BaseModel):
    id: str
    kind: str
    status: str
    addressees: list[Person]
    opened_at: str
    expires_at: str | None
    closed_at: str | None = None
    decision: str | None = None
    decider: Person | None = None
    sent: list[dict[str, Any]] = []
    attachments: list[dict[str, Any]] = []
    answer: dict[str, Any] | None = None
    #: Each person's answer so far: an approval that needs several waits on the rest.
    answers: list[WaitAnswer] = []


class StepAnswer(BaseModel):
    """What a For each item's ask came to; `label` is how every path words it."""

    kind: Literal["approved", "declined", "timed_out", "chose", "answered"]
    label: str


class StepRun(BaseModel):
    key: str
    node: str
    visit: int
    item: dict[str, Any] | None
    status: str
    started_at: str | None = None
    ended_at: str | None = None
    cost_usd: float = 0
    cost_estimated: bool = False
    route: str | None = None
    attempts: list[Attempt] = []
    wait: RunWait | None = None
    lane: str | None = None
    #: For each: `done` of `total` items; asking items add `answered`, `waiting`,
    #: `timed_out`, and `people` still to answer (`ask_progress`).
    progress: dict[str, int] | None = None
    reason: str | None = None
    via: list[str] = []
    reused: Literal["fork", "pinned"] | None = None
    #: A For each item's ask settled: its answer is the item's output (`item_answer`).
    answer: StepAnswer | None = None


class Lane(BaseModel):
    id: str
    agent: str
    session: str


class RunFailure(BaseModel):
    reason: str
    message: str
    step: str | None


class RunState(BaseModel):
    status: str = "queued"
    waiting_reason: str | None = None
    failure: RunFailure | None = None
    outcome: str | None = None
    ended_at: str | None = None
    cost_usd: float = 0
    cost_estimated: bool = False
    steps: list[StepRun] = []
    lanes: list[Lane] = []
    current_step: str | None = None


class RunTest(BaseModel):
    live_writes: bool
    pinned: list[str]
    pinned_from: str | None


class RunDetail(RunSummary):
    failure: RunFailure | None
    outcome: str | None
    ended_at: str | None
    steps: list[StepRun]
    lanes: list[Lane]
    spec: dict[str, Any]
    inputs: dict[str, Any]
    untrusted_inputs: bool
    parent: dict[str, Any] | None
    delivery: str | None
    test_options: RunTest | None
    budget_usd: float
    deadline_at: str | None
    events: int
    head_hash: str


class RunEvent(BaseModel):
    seq: int
    at: str
    type: str
    step: str | None
    actor: str
    detail: str
    data: dict[str, Any]
    hash: str


class Verify(BaseModel):
    ok: bool
    events: int


# ---------- ledger rows ----------

_DETAIL: dict[str, str] = {
    "run.waiting": "Waiting",
    "run.resumed": "Resumed",
    "run.succeeded": "Succeeded",
    "run.failed": "Run failed",
    "run.cancelled": "Cancelled",
    "run.timed_out": "Deadline reached",
    "step.ready": "Ready",
    "step.skipped": "Skipped",
    "step.started": "Started",
    "step.succeeded": "Succeeded",
    "step.failed": "Failed",
    "step.cancelled": "Cancelled",
    "write.created": "Made",
    "write.waived": "Sent without review: outside input was approved for this step",
    "write.sent": "Sent a change to company data",
    "write.failed": "The change was not made",
    "step.unknown": "Outcome unknown",
    "step.resolved_by": "Settled by its owner",
    "step.retry_scheduled": "Will retry",
    "step.brief_sent": "Brief sent",
    "step.output_recorded": "Output recorded",
    "step.contract_rejected": "Output rejected",
    "step.question_asked": "Asked a question",
    "step.nudged": "Nudged to finish",
    "step.warning": "Warning",
    "wait.opened": "Waiting",
    "wait.posted": "Posted",
    "wait.reminded": "Reminder sent",
    "wait.answer_refused": "Answer refused",
    "wait.decided": "Decided",
    "wait.timed_out": "Timed out",
    "delivery.queued": "Delivery queued",
    "delivery.sent": "Posted",
    "delivery.refused": "Not posted: not allowed there",
    "delivery.skipped": "Not posted",
    "delivery.finish_not_posted": "Result not posted: its message could not be written",
}
_TRIGGER = {
    "schedule": "Schedule",
    "webhook": "Webhook delivery",
    "event": "Event",
    "call": "Called by a workflow",
}
_WAITING = {
    "approval": "Waiting for approval",
    "question": "Waiting for an answer",
    "unknown": "Needs a decision",
    "event": "Waiting for an event",
}
_DECIDED = {"approve": "Approved", "reject": "Rejected", "cleared": "Cleared", "arrived": "Arrived"}
_DELIVERY = {
    "ask": "Ask queued",
    "finish": "Result queued",
    "post": "Post queued",
    "notice": "Notice queued",
}


def _name(value: object) -> str | None:
    """A hydrated person's name (`_hydrate`)."""
    return _str(value.get("name")) if isinstance(value, dict) else None  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]


def _detail(e: EventRow, data: Mapping[str, Any], actor: str, run: RunRow | None) -> str:
    """The ledger row in words, as the run page shows it."""
    text = data.get("message") or data.get("reason")
    by = _name(data.get("by")) or (actor if _account_of(e.actor) else None)
    match e.type:
        case "run.failed" | "step.failed" | "step.warning" if isinstance(text, str):
            return text
        case "run.queued":
            trigger = obj(data.get("trigger")).get("kind") or data.get("trigger") or "manual"
            words = _TRIGGER.get(str(trigger), "Queued")
            if trigger == "manual":
                return f"Run by {by}" if by else "Started by hand"
            return words
        case "run.started" if run is not None:
            return "Test run on the draft" if run.mode == "test" else f"Version {run.version}"
        case "run.waiting":
            return _WAITING.get(str(data.get("reason")), "Waiting")
        case "run.cancelled" | "step.cancelled" if by:
            return f"Cancelled by {by}"
        case "run.redriven":
            return f"Retried from failure by {by}" if by else "Retried from failure"
        case "run.forked_from":
            return "Started from an earlier run"
        case "step.ready" if (visit := data.get("visit")) and isinstance(visit, int) and visit > 1:
            return f"Visit {visit}"
        case "step.started" if (n := data.get("attempt")) and isinstance(n, int):
            return f"Attempt {n}"
        case "step.skipped" if data.get("reason") == "max_visits":
            return "Visited too many times"
        case "step.route_chosen":
            return f"Chose {data.get('route')}"
        case "step.succeeded" if data.get("reused"):
            return "Reused pinned output" if data["reused"] == "pinned" else "Reused from a run"
        case "step.retry_scheduled" if isinstance(text, str):
            return f"{text.rstrip('.')}, retrying in {data.get('after_s', 0)}s"
        case "step.resolved_by":
            return f"Settled by {by or 'its owner'}: {data.get('decision', '')}".strip(": ")
        case "wait.decided" | "wait.answered":
            if data.get("answer"):
                return f"Answered by {by}" if by else "Answered"
            words = _DECIDED.get(str(data.get("decision")), str(data.get("decision") or "Decided"))
            return f"{words.capitalize()} by {by}" if by else words.capitalize()
        case "wait.opened":
            names = ", ".join(n for a in seq(data.get("addressees")) if (n := _name(a)))
            kind = data.get("kind")
            if names and kind in ("approval", "question"):
                return f"{'Approval from' if kind == 'approval' else 'Question for'} {names}"
            return _WAITING.get(str(kind), "Waiting")
        case "wait.posted":
            return f"Posted: {obj(data.get('sent')).get('where') or 'in chat'}"
        case "write.waived" if data.get("maybe_sent"):
            return "May have been sent without review: outside input was approved for this step"
        case "delivery.queued":
            return _DELIVERY.get(str(data.get("kind")), "Delivery queued")
        case "delivery.refused" | "delivery.skipped" if words := note_words(data.get("note")):
            return f"Not posted: {words}"
        case _:
            pass
    return _DETAIL.get(e.type, e.type)


def _hydrate(value: object, names: Mapping[uuid.UUID, Person]) -> object:
    """An account id in `by` or `addressees` becomes the person; anything else is kept."""
    if isinstance(value, str):
        try:
            return person(names, uuid.UUID(value)).model_dump()
        except ValueError:
            return value
    return value


def _account_of(actor: str) -> uuid.UUID | None:
    kind, _, rest = actor.partition(":")
    try:
        return uuid.UUID(rest) if kind == "account" else None
    except ValueError:
        return None


def _wanted_accounts(events: Sequence[EventRow]) -> set[uuid.UUID]:
    found: set[uuid.UUID] = set()
    for e in events:
        if (a := _account_of(e.actor)) is not None:
            found.add(a)
        sent = obj(e.data.get("sent"))
        posted = sent.get("addressee") if sent else None
        raw = [e.data.get("by"), posted, *seq(e.data.get("addressees"))]
        for item in raw:
            if isinstance(item, str):
                try:
                    found.add(uuid.UUID(item))
                except ValueError:
                    continue
    return found


async def event_views(
    session: AsyncSession, run: RunRow, *, after_seq: int = 0, private: bool = False
) -> list[RunEvent]:
    """Ledger rows for the page, with names, and answers read from their waits (the ledger
    holds only the answer's hash); `private` hides a secret step's failures (`hides_output`)."""
    events = await list_events(session, run.id, after_seq=after_seq)
    secret = await _secrets(session, run) if private else frozenset[str]()
    if private and await _sealed(session, run):
        events = [sealed_event(e) for e in events]
    names = await people_of(session, run.tenant_id, _wanted_accounts(events))
    answered = [
        uuid.UUID(str(e.data["id"]))
        for e in events
        if e.type == "wait.decided" and isinstance(e.data.get("answer"), dict)
    ]
    found = await waits_store.waits_by_id(session, answered)
    views = [event_view(e, names, found, run, secret=secret) for e in events]
    await _add_costs(session, run, views)
    return views


#: Rows whose `message` is a step's error.
_FAILURES: Final = {
    "run.failed",
    "run.timed_out",
    "step.failed",
    "step.retry_scheduled",
    "step.unknown",
}


#: Warnings that name a step's files, hidden as the step view hides the files themselves.
_FILE_WARNINGS: Final = {"files_dropped", "post_cut"}
PRIVATE_FILE_CUT: Final = "A private file was left out."


def _names_files(e: EventRow) -> bool:
    return e.type == "step.warning" and e.data.get("warning") in _FILE_WARNINGS


def secret_steps(spec: Spec) -> frozenset[str]:
    """The steps whose result, input and files `hides_output` hides: every step of a sealed
    workflow, else the private steps and the posts to the run-as person that read them
    (`reads_private`)."""
    if spec.sealed:
        return frozenset(spec.nodes)
    readers = {
        n
        for n, node in spec.nodes.items()
        if reads_private(node.do if isinstance(node, ForEachNode) else node)
    }
    return private_steps(spec) | readers


async def _secrets(session: AsyncSession, run: RunRow) -> frozenset[str]:
    return secret_steps(parse_spec(await _spec_of(session, run, {})))


async def _sealed(session: AsyncSession, run: RunRow) -> bool:
    return bool((await _spec_of(session, run, {})).get("sealed"))


#: What a sealed run's ledger row keeps for a reader who is not its owner: how the run went,
#: never what it read, sent or made.
SEALED_KEYS: Final = frozenset(
    {"attempt", "visit", "reason", "error_class", "cost", "reused", "after_s", "kind", "trigger"}
)


def sealed_event(e: EventRow) -> EventRow:
    """`e` with only `SEALED_KEYS` of its data; its hash still names the full row."""
    return e.model_copy(update={"data": {k: v for k, v in e.data.items() if k in SEALED_KEYS}})


async def failure_hidden(session: AsyncSession, run: RunRow, reader: uuid.UUID | None) -> bool:
    """Whether `reader` misses why the run failed: a secret step's failure, to anyone but the
    person it runs as. Any other failure is Daimon's or a shared step's, so it shows."""
    step = run.failure_step
    if step is None or not await hides_output(session, run, reader):
        return False
    return node_of(step) in await _secrets(session, run)


async def hides_output(session: AsyncSession, run: RunRow, reader: uuid.UUID | None) -> bool:
    """Whether `reader` misses the run's private output: a sealed workflow's or a
    `memory: personal` step's, anyone but the person it runs as. A sealed run runs only as
    the owner it had then, so a later owner sees none of it."""
    if reader is not None and reader == run.run_as_account_id:
        return False
    spec = parse_spec(await _spec_of(session, run, {}))
    return bool(spec.sealed or private_steps(spec))


#: Rows that end an attempt carry its cost, as `runs.ts` `project` reads it.
_ENDS_ATTEMPT = {"step.succeeded", "step.failed", "step.retry_scheduled", "step.cancelled"}


async def _add_costs(session: AsyncSession, run: RunRow, views: Sequence[RunEvent]) -> None:
    """Each row that ends an attempt gets its cost, and a success its time taken."""
    ends = [v for v in views if v.type in _ENDS_ATTEMPT and v.step]
    if not ends:
        return
    by_key: dict[str, list[tuple[datetime, float, bool]]] = {}
    for node, visit, index, started, cost, estimated in await runs_store.list_attempt_costs(
        session, run.id
    ):
        key = step_key(node, visit) if index is None else item_key(node, visit, index)
        by_key.setdefault(key, []).append((started, float(cost), estimated))
    for v in ends:
        at = datetime.fromisoformat(v.at)
        started, cost, estimated = next(
            (a for a in reversed(by_key.get(v.step or "", [])) if a[0] <= at), (None, 0.0, False)
        )
        if cost:
            v.data["cost"] = cost
        if estimated:
            v.data["cost_estimated"] = True
        if v.type == "step.succeeded" and started and not v.data.get("reused"):
            v.detail = f"Succeeded in {max(1, round((at - started).total_seconds()))}s"


def answer_view(wait: Wait, at: str, names: Mapping[uuid.UUID, Person]) -> dict[str, Any]:
    values = wait.answer_values or {}
    # Stored JSON sorts keys; a question's fields show in the order they were asked.
    asked = {
        str(obj(f).get("name")): str(obj(f).get("title"))
        for f in seq((wait.shown or {}).get("fields"))
    }
    return {
        "by": person(names, wait.decided_by_account_id).model_dump(),
        "via": wait.decided_via or "web",
        "text": wait.answer_text,
        "values": {k: values[k] for k in asked if k in values} | values,
        "files": [file_view(wait.run_id, f) for f in wait.answer_files or []],
        "at": at,
    } | ({"labels": asked} if asked else {})


def sent_view(sent: Mapping[str, Any], names: Mapping[uuid.UUID, Person]) -> dict[str, Any]:
    """Where an ask was posted (`wait.posted`), in words."""
    who = sent.get("addressee")
    where = "In a thread"
    if sent.get("kind") == "dm" and isinstance(who, str):
        where = f"Direct message to {person(names, uuid.UUID(who)).name}"
    return {
        "platform": sent.get("platform"),
        "where": where,
        "link": sent.get("link"),
        "at": sent.get("at"),
    }


def event_view(
    e: EventRow,
    names: Mapping[uuid.UUID, Person],
    waits: Mapping[uuid.UUID, Wait] | None = None,
    run: RunRow | None = None,
    *,
    secret: Collection[str] = (),
) -> RunEvent:
    data = dict(e.data)
    if e.type in _FAILURES and "message" in data and node_of(e.step_key or "") in secret:
        data["message"] = PRIVATE_FAILED
    if _names_files(e) and node_of(e.step_key or "") in secret:
        data["message"] = PRIVATE_FILE_CUT
    answer = data.get("answer")
    if e.type == "wait.decided" and isinstance(answer, dict):
        wait = (waits or {}).get(uuid.UUID(str(data["id"])))
        data["answer"] = answer_view(wait, str(answer.get("at", "")), names) if wait else None  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]
    if e.type == "wait.posted" and isinstance(sent := data.get("sent"), dict):
        data["sent"] = sent_view(cast("dict[str, Any]", sent), names)
    if e.type == "wait.opened" and isinstance(attached := data.get("attachments"), list):
        data["attachments"] = [file_view(e.run_id, f) for f in cast("list[object]", attached)]
    if "by" in data:
        data["by"] = _hydrate(data["by"], names)
    if isinstance(data.get("addressees"), list):
        data["addressees"] = [_hydrate(a, names) for a in data["addressees"]]
    account = _account_of(e.actor)
    actor = person(names, account).name if account is not None else e.actor.capitalize()
    return RunEvent(
        seq=e.seq,
        at=iso(e.at) or "",
        type=e.type,
        step=e.step_key,
        actor=actor,
        detail=_detail(e, data, actor, run),
        data=data,
        hash=e.hash,
    )


def verify(run: RunRow, events: Sequence[EventRow]) -> Verify:
    return Verify(ok=ledger.verify(run.id, events).ok, events=len(events))


# ---------- projection ----------


def _ms(a: str, b: str) -> int:
    return round((datetime.fromisoformat(b) - datetime.fromisoformat(a)).total_seconds() * 1000)


def _str(value: object) -> str | None:
    return value if isinstance(value, str) else None


def _close(
    last: Attempt | None, e: RunEvent, status: str, error: dict[str, str] | None = None
) -> None:
    if last is not None and last.status == "running":
        last.status = status
        last.duration_ms = _ms(last.started_at, e.at)
        last.error = error


def _settle(st: StepRun | None, e: RunEvent, status: str) -> None:
    if st:
        st.status, st.ended_at = status, e.at


def _answer_of(e: RunEvent) -> WaitAnswer:
    by_ = e.data.get("by")
    return WaitAnswer(
        by=Person.model_validate(by_) if isinstance(by_, dict) else None,
        decision=_str(e.data.get("decision")),
        at=e.at,
    )


def ask_progress(waits: Sequence[RunWait]) -> dict[str, int]:
    """For each items' asks: answered, waiting and timed out, and the people still to
    answer one (`runs.ts` `askProgress`). Empty when no item asks anyone."""
    asks = [w for w in waits if w.kind in ("approval", "question")]
    if not asks:
        return {}
    pending = {
        a.id
        for w in asks
        if w.status == "waiting"
        for a in w.addressees
        if a.id not in {x.by.id for x in w.answers if x.by}
    }
    return {
        "answered": sum(1 for w in asks if w.status == "completed"),
        "waiting": sum(1 for w in asks if w.status == "waiting"),
        "timed_out": sum(1 for w in asks if w.status == "timed_out"),
        "people": len(pending),
    }


def progress_words(progress: Mapping[str, int]) -> str:
    """A For each's count: "8 of 12 done" where items ask people, else "5 of 12"
    (`runs.ts` `progressWords`)."""
    return f"{progress['done']} of {progress['total']}" + (
        " done" if "answered" in progress else ""
    )


def item_answer(step: StepRun, spec: Mapping[str, Any]) -> StepAnswer | None:
    """What a For each item's ask came to, once the item succeeded (`runs.ts` `itemAnswer`).

    An answer, a decline or a timeout is the item's output, so the item reads as that and
    not as a plain success. Only an item that is an approval has one: an agent's question
    or review is part of its work. None for any other step."""
    wait = step.wait
    if step.item is None or step.status != "succeeded" or wait is None:
        return None
    each = obj(obj(spec.get("nodes")).get(step.node))
    if obj(each.get("do")).get("kind") != "approval":
        return None
    if wait.kind not in ("approval", "question") or wait.status not in ("completed", "timed_out"):
        return None
    if wait.status == "timed_out":
        return StepAnswer(kind="timed_out", label="Timed out")
    match wait.decision:
        case "approve":
            return StepAnswer(kind="approved", label="Approved")
        case "reject":
            return StepAnswer(kind="declined", label="Declined")
        case None | "answer":
            return StepAnswer(kind="answered", label="Answered")
        case "otherwise":
            return StepAnswer(kind="answered", label="Replied")
        case choice:
            return StepAnswer(kind="chose", label=route_label(choice))


def answer_tally(steps: Sequence[StepRun], key: str) -> list[str]:
    """How a For each's items answered: "2 approved", "1 timed out", "3 chose Friday"."""
    counts: dict[tuple[str, str], int] = {}
    for x in steps:
        if x.item and x.key.startswith(f"{key}[") and x.answer:
            at = (x.answer.kind, x.answer.label)
            counts[at] = counts.get(at, 0) + 1
    return [
        f"{n} chose {label}" if kind == "chose" else f"{n} {label.lower()}"
        for (kind, label), n in counts.items()
    ]


def project(events: Sequence[RunEvent], spec: Mapping[str, Any] | None = None) -> RunState:
    """Fold ledger rows, oldest first, into the run's state (`runs.ts` `project`). The
    run's `spec` says which items are approvals, whose answers read as their output."""
    s = RunState()
    by: dict[str, StepRun] = {}

    def end(status: str, at: str) -> None:
        s.status, s.waiting_reason, s.ended_at = status, None, at

    for e in events:
        d = e.data
        st = by.get(e.step) if e.step else None
        last = st.attempts[-1] if st and st.attempts else None
        cost = d.get("cost")
        if isinstance(cost, int | float) and cost:
            s.cost_usd += cost
            if st:
                st.cost_usd += cost
            if last:
                last.cost_usd += cost
        if d.get("cost_estimated") is True:
            s.cost_estimated = True
            if st:
                st.cost_estimated = True
            if last:
                last.cost_estimated = True
        err = {
            "class": _str(d.get("error_class")) or "agent",
            "message": _str(d.get("message")) or e.detail,
        }

        match e.type:
            case "run.started" | "run.resumed" | "run.redriven":
                s.status, s.waiting_reason, s.failure, s.ended_at = "running", None, None, None
            case "run.waiting":
                s.status, s.waiting_reason = "waiting", _str(d.get("reason"))
            case "run.succeeded":
                end("succeeded", e.at)
                s.outcome = "nothing_to_do" if d.get("outcome") == "nothing_to_do" else "completed"
            case "run.failed":
                end("failed", e.at)
                s.failure = RunFailure(
                    reason=_str(d.get("reason")) or "step_failed",
                    message=_str(d.get("message")) or e.detail,
                    step=e.step or _str(d.get("step")),
                )
            case "run.cancelled":
                end("cancelled", e.at)
            case "run.timed_out":
                end("timed_out", e.at)
            case "step.ready":
                if st:
                    st.status, st.ended_at, st.reason = "ready", None, None
                elif e.step:
                    visit = d.get("visit")
                    via = d.get("via")
                    item = d.get("item")
                    node = StepRun(
                        key=e.step,
                        node=_str(d.get("node")) or e.step,
                        visit=visit if isinstance(visit, int) else 1,
                        item=obj(item) or None,
                        status="ready",
                        via=[v for v in seq(via) if isinstance(v, str)],
                    )
                    by[e.step] = node
                    s.steps.append(node)
            case "step.started" if st:
                st.status, st.reason = "running", None
                st.started_at = st.started_at or e.at
                st.attempts.append(
                    Attempt(
                        n=len(st.attempts) + 1,
                        status="running",
                        started_at=e.at,
                        session=_str(d.get("session")),
                    )
                )
                if isinstance(d.get("total"), int):
                    st.progress = {"done": 0, "total": d["total"]}
                if lane := _str(d.get("lane")):
                    st.lane = lane
                    if not any(x.id == lane for x in s.lanes):
                        s.lanes.append(
                            Lane(
                                id=lane,
                                agent=_str(d.get("agent")) or "",
                                session=_str(d.get("session")) or "",
                            )
                        )
            case "step.brief_sent" if last:
                last.session = _str(d.get("session"))
                for x in s.lanes:  # a new lane's session starts with its first brief
                    if st and x.id == st.lane and not x.session:
                        x.session = last.session or ""
            case "step.route_chosen" if st:
                st.route = _str(d.get("route"))
            case "step.retry_scheduled":
                _close(last, e, "failed", err)
            case "step.succeeded":
                _close(last, e, "succeeded")
                _settle(st, e, "succeeded")
                if st and d.get("reused"):
                    st.reused = "pinned" if d["reused"] == "pinned" else "fork"
            case "step.failed":
                _close(last, e, "failed", err)
                _settle(st, e, "failed")
                if st:
                    st.reason = err["message"]
            case "step.unknown":
                _close(last, e, "abandoned", {"class": "unknown", "message": err["message"]})
                if st:
                    st.status, st.reason = "unknown", err["message"]
            case "step.skipped":
                _settle(st, e, "skipped")
                if st:
                    st.reason = _str(d.get("reason"))
            case "step.cancelled":
                _close(last, e, "abandoned")
                _settle(st, e, "cancelled")
                if st and st.wait and st.wait.status == "waiting":
                    st.wait.status, st.wait.closed_at = "cancelled", e.at
            case "step.resolved_by" if st:
                st.reason = None
            case "wait.opened" if st:
                st.status = "waiting"
                addressees = d.get("addressees")
                st.wait = RunWait(
                    id=_str(d.get("id")) or "",
                    kind=_str(d.get("kind")) or "approval",
                    status="waiting",
                    addressees=[
                        Person.model_validate(a) for a in seq(addressees) if isinstance(a, dict)
                    ],
                    opened_at=e.at,
                    expires_at=_str(d.get("expires_at")),
                    attachments=d.get("attachments") or [],
                )
            case "wait.posted" if st and st.wait and isinstance(d.get("sent"), dict):
                st.wait.sent = [*st.wait.sent, d["sent"]]
            case "wait.answered" if st and st.wait:
                st.wait.answers = [*st.wait.answers, _answer_of(e)]
            case "wait.decided" if st and st.wait:
                by_ = d.get("by")
                st.wait.status, st.wait.closed_at = "completed", e.at
                st.wait.decision = _str(d.get("decision"))
                st.wait.decider = Person.model_validate(by_) if isinstance(by_, dict) else None
                st.wait.answer = d.get("answer") if isinstance(d.get("answer"), dict) else None
                if st.wait.decider is not None:
                    st.wait.answers = [*st.wait.answers, _answer_of(e)]
            case "wait.timed_out" if st and st.wait:
                st.wait.status, st.wait.closed_at = "timed_out", e.at
                st.wait.decision = _str(d.get("route"))
            case _:
                pass
    for p in s.steps:
        p.answer = item_answer(p, spec or {})
    for p in s.steps:
        if p.progress is None:
            continue
        items = [x for x in s.steps if x.item and x.key.startswith(f"{p.key}[")]
        p.progress = {
            "total": p.progress["total"],
            "done": sum(1 for x in items if x.status in ENDED_STEP),
        } | ask_progress([x.wait for x in items if x.wait])
        statuses = {x.status for x in items}
        if p.status == "running" and "waiting" in statuses and not statuses & {"ready", "running"}:
            p.status = "waiting"  # as `items.items_waiting` reads the run
    live = [x for x in s.steps if not x.item and x.status in ("running", "waiting", "unknown")]
    current = next((x for x in live if x.status == "unknown"), live[-1] if live else None)
    s.current_step = current.key if current else None
    s.cost_usd = round(s.cost_usd, 2)
    return s


# ---------- summaries and the run page ----------


def title_of(node_id: str, spec: Mapping[str, Any]) -> str:
    node = obj(obj(spec.get("nodes")).get(node_id))
    return node.get("title") or node_id[:1].upper() + node_id[1:].replace("_", " ")


def node_of(key: str) -> str:
    match = _KEY.match(key)
    return match.group(1) if match else key


async def _spec_of(
    session: AsyncSession, run: RunRow, cache: dict[tuple[uuid.UUID, int], dict[str, Any]]
) -> dict[str, Any]:
    if run.mode == "test" and run.test_options is not None:
        return run.test_options["spec"]
    key = (run.workflow_id, run.version)
    if key not in cache:
        version = await workflows_store.get_version(
            session, tenant_id=run.tenant_id, workflow_id=run.workflow_id, number=run.version
        )
        cache[key] = version.spec if version else {}
    return cache[key]


def started_by_me(run: RunRow, account_id: uuid.UUID) -> bool:
    return run.started_by == account_id or run.run_as_account_id == account_id


async def summaries(
    session: AsyncSession, runs: Sequence[RunRow], names_of: Mapping[uuid.UUID, str]
) -> list[RunSummary]:
    """Summaries of runs of any workflows; `names_of` maps workflow ids to names."""
    if not runs:
        return []
    current = await reads.current_steps(session, [r.id for r in runs])
    cache: dict[tuple[uuid.UUID, int], dict[str, Any]] = {}
    people = await people_of(session, runs[0].tenant_id, [r.started_by for r in runs])
    pending = await waits_store.pending_people(
        session, [r.id for r in runs if r.status == "waiting"]
    )
    out: list[RunSummary] = []
    for run in runs:
        steps = current.get(run.id, [])
        unknown = next((s for s in steps if s.status == "unknown"), None)
        picked = unknown or (steps[-1] if steps else None)
        at = step_key(picked.node_id, picked.visit) if picked else run.failure_step
        spec = await _spec_of(session, run, cache)
        started = run.started_at or run.created_at
        out.append(
            RunSummary(
                id=str(run.id),
                number=run.number,
                status=run.status,
                label=run.label,
                trigger=TriggerRef(kind=run.trigger_kind, id=run.trigger_key),
                started_at=iso(started) or "",
                duration_ms=round((run.ended_at - started).total_seconds() * 1000)
                if run.ended_at
                else None,
                current_step=at,
                cost_usd=round(float(run.cost_usd), 2),
                cost_estimated=run.estimates > 0,
                version=run.version,
                test=run.mode == "test",
                step_title=title_of(node_of(at), spec) if at else None,
                workflow={"id": str(run.workflow_id), "name": names_of.get(run.workflow_id, "")},
                waiting_reason=run.waiting_reason,
                triggered_by=person(people, run.started_by)
                if run.trigger_kind in ("manual", "mention") and run.started_by
                else None,
                redriven=run.redrive_count > 0,
                waiting_on=len(pending[run.id]) if pending.get(run.id) else None,
            )
        )
    return out


_DAY = re.compile(r"^\d{4}-\d{2}-\d{2}")


async def run_cards(
    session: AsyncSession,
    runs: Sequence[RunRow],
    names_of: Mapping[uuid.UUID, str],
    date_field: str | None,
) -> list[RunCard]:
    """Each run with the stage it is in now, read from its current step."""
    steps = await reads.stage_steps(session, [r.id for r in runs])
    specs: dict[tuple[uuid.UUID, int], dict[str, Any]] = {}
    parsed: dict[tuple[uuid.UUID, int], Spec] = {}
    out: list[RunCard] = []
    for run, summary in zip(runs, await summaries(session, runs, names_of), strict=True):
        key = (run.workflow_id, run.version)
        if key not in parsed:
            parsed[key] = parse_spec(await _spec_of(session, run, specs))
        card = run.card or {}
        day = card.get(date_field) if date_field else None
        match = _DAY.match(day) if isinstance(day, str) else None
        out.append(
            RunCard(
                run=summary,
                stage=board.stage_of(parsed[key], steps.get(run.id, []), run.status),
                card=card,
                attention=board.needs_attention(run.status, run.waiting_reason),
                date=match.group(0) if match else None,
            )
        )
    return out


def board_of(cards: Sequence[RunCard], stages: Sequence[str]) -> Board:
    """Columns: the spec's stages (or one for running runs), then Done and Failed."""
    names = list(stages) or [board.ACTIVE]
    names += [c.stage for c in cards if c.stage not in (*names, board.DONE, board.FAILED)]
    names = [*dict.fromkeys(names), board.DONE, board.FAILED]
    return Board(columns=[Column(stage=n, cards=[c for c in cards if c.stage == n]) for n in names])


def _overlay(state: RunState, run: RunRow, *, secret: Collection[str]) -> RunState:
    """The run row is the truth for status and cost; the ledger fills in the steps."""
    state.status = run.status
    state.waiting_reason = run.waiting_reason
    state.ended_at = iso(run.ended_at)
    state.cost_usd = round(float(run.cost_usd), 2)
    state.cost_estimated = run.estimates > 0
    state.outcome = run.outcome
    state.failure = (
        RunFailure(
            reason=run.failure_reason or "step_failed",
            message=PRIVATE_FAILED
            if node_of(run.failure_step or "") in secret
            else run.failure_message or "",
            step=run.failure_step,
        )
        if run.status in ("failed", "timed_out") and run.failure_reason
        else None
    )
    return state


def _delivery_line(events: Sequence[RunEvent]) -> str | None:
    """How the run's result post ended, in words: where the Finish's post went or why not."""
    ended = [
        e for e in events if e.type in ("delivery.sent", "delivery.refused", "delivery.skipped")
    ]
    last = next((e for e in reversed(ended) if e.data.get("kind") == "finish"), None)
    if last is None:
        return None
    return "Posted" if last.type == "delivery.sent" else not_posted(last.data.get("note"))


async def detail(
    session: AsyncSession, run: RunRow, workflow_name: str, *, private: bool = False
) -> RunDetail:
    events = await event_views(session, run, private=private)
    secret = await _secrets(session, run) if private else frozenset[str]()
    spec = await _spec_of(session, run, {})
    state = _overlay(project(events, spec), run, secret=secret)
    sealed = private and bool(spec.get("sealed"))
    (summary,) = await summaries(session, [run], {run.workflow_id: workflow_name})
    parent_id = run.forked_from_run_id or run.parent_run_id
    parent = (
        await runs_store.get_run(session, parent_id, tenant_id=run.tenant_id) if parent_id else None
    )
    options = run.test_options
    return RunDetail(
        **summary.model_dump(),
        failure=state.failure,
        outcome=state.outcome,
        ended_at=state.ended_at,
        steps=state.steps,
        lanes=state.lanes,
        spec=spec,
        inputs={} if sealed else run.inputs,
        untrusted_inputs=run.untrusted_inputs,
        parent={"id": str(parent.id), "number": parent.number} if parent else None,
        delivery=_delivery_line(events),
        test_options=RunTest(
            live_writes=bool(options.get("live_writes")),
            pinned=list(options.get("pinned") or {}),
            pinned_from=options.get("pinned_from"),
        )
        if options is not None
        else None,
        budget_usd=float(run.budget_usd),
        deadline_at=iso(run.deadline_at),
        events=len(events),
        head_hash=events[-1].hash if events else ledger.GENESIS,
    )


# ---------- one step ----------


class Proposal(BaseModel):
    id: str
    tool: str
    summary: str
    status: str


class ActivityLine(BaseModel):
    at: str
    kind: str
    text: str
    tool: str | None = None
    #: A tool call: what it sent, how it went (None while it runs; `not_sent` when the step
    #: ended first), and who approved it, how.
    arguments: str | None = None
    outcome: CallOutcome | Literal["not_sent"] | None = None
    approved_by: Person | None = None
    approved_how: ApprovedHow | None = None


class StepDetail(BaseModel):
    key: str
    attempt: int
    agent: str | None
    model: str | None
    summary: str | None
    route: dict[str, str] | None
    files: list[dict[str, Any]]
    input: Any
    output: Any
    untrusted: list[str]
    rejections: list[dict[str, Any]]
    proposals: list[Proposal]
    activity: list[ActivityLine]
    plan: list[dict[str, str]]


def _view(s: StepRow) -> StepView:
    return StepView(
        s.node_id, s.visit, s.status, route=s.route, output=s.output, summary=s.summary,
        via=tuple(s.via), files=tuple(s.files), posted=tuple(s.posted),
    )  # fmt: skip


def _inputs_of(node: Mapping[str, Any]) -> dict[str, Any]:
    body = node.get("do") or node
    if body.get("kind") == "approval":  # what an ask said is its input
        return {"show": body["show"]} if body.get("show") else {}
    return dict(body.get("inputs") or body.get("args") or {})


async def step_detail(
    session: AsyncSession,
    run: RunRow,
    key: str,
    attempt: int | None,
    *,
    now: datetime,
    private: bool = False,
) -> StepDetail | None:
    steps = await runs_store.list_steps(session, run.id)
    node_id = node_of(key)
    match = re.search(r"#(\d+)", key)
    visit = int(match.group(1)) if match else 1
    item = re.search(r"\[(\d+)\]$", key)
    index = int(item.group(1)) if item else None
    rows = steps if index is None else await runs_store.list_items(session, run_id=run.id)
    step = next(
        (s for s in rows if (s.node_id, s.visit, s.item_index) == (node_id, visit, index)), None
    )
    if step is None:
        return None
    spec = await _spec_of(session, run, {})
    node = obj(obj(spec.get("nodes")).get(node_id))
    own: dict[str, Any] = {}
    if index is not None:
        own = {"item": obj(step.inputs).get("item"), "index": index}
        own |= {node["as"]: own["item"]} if isinstance(node.get("as"), str) else {}
        node = obj(node.get("do"))
    attempts = await runs_store.list_attempts(session, step.id)
    chosen = next((a for a in attempts if a.number == attempt), attempts[-1] if attempts else None)
    exprs = _inputs_of(node)
    facts = RunFacts(
        inputs=run.inputs,
        run={"id": str(run.id), "number": run.number, "mode": run.mode, "label": run.label},
        workflow={"id": str(run.workflow_id)},
        trigger={"kind": run.trigger_kind, "key": run.trigger_key},
        now=now,
    )
    context: Any = None
    # A private step's result, and the input of the post to the run-as person that reads it,
    # are theirs alone (`hides_output`); unparsable, nothing of the step shows.
    secret = private
    try:
        parsed = parse_spec(spec)
        facts = replace(facts, private_steps=private_steps(parsed))
        context = expression_context(parsed, [_view(s) for s in steps], node_id, facts)
        context |= own
        secret = private and node_id in secret_steps(parsed)
    except ValueError:
        context = None
    shown: Any = {}
    for name, text in exprs.items():
        try:
            shown[name] = render(text, context, now=now) if context is not None else text
        except ExpressionError:
            shown[name] = None
    asked = obj(node.get("do") or node).get("kind") == "approval" and "show" in exprs
    if asked and (sent := await waits_store.waits_of_step(session, step.id)):
        # What the ask said when it was sent, not the template rendered again now.
        shown["show"] = (sent[-1].shown or {}).get("show", shown["show"])
    untrusted: list[str] = []
    for name, text in exprs.items():
        paths = [r.path for r in _refs(text)] if isinstance(text, str) else []
        if not run.untrusted_inputs or not any(p[:1] == ("inputs",) for p in paths):
            continue
        value = shown.get(name)
        # The whole inputs object marks each field, as a single value marks itself.
        if paths == [("inputs",)] and isinstance(value, dict):
            untrusted += [f"input.{name}.{k}" for k in cast(dict[str, object], value)]
        else:
            untrusted.append(f"input.{name}")
    events = await list_events(session, run.id)
    done = step.status == "succeeded"
    agent = node.get("agent") or obj(spec.get("defaults")).get("agent")
    route = step.route
    way = obj(node.get("routes")).get(route) if route else None
    activity = await _answered(session, step, await runs_store.list_activity(session, step.id))
    if node.get("kind") == "action" and (kept := [a.arguments for a in activity if a.arguments]):
        shown = _sent_args(kept[-1], exprs)
    plans = [p for a in activity if a.kind == "note" and (p := _plan_of(a.text))]
    names = await people_of(session, run.tenant_id, [a.approved_by_account_id for a in activity])
    return StepDetail(
        key=key,
        attempt=chosen.number if chosen else 0,
        agent=agent if node.get("kind") == "agent" else None,
        model=node.get("model") if node.get("kind") == "agent" else None,
        summary=step.summary if done and not private else None,
        route={"name": route, "reason": str(obj(way).get("when") or "")} if route else None,
        files=[file_view(run.id, f) for f in step.files] if done and not secret else [],
        input={} if secret else shown,
        output=_in_order(step.output, obj(node.get("output"))) if done and not secret else None,
        untrusted=untrusted,
        rejections=[
            {"attempt": 1, "errors": list(e.data.get("errors") or [])}
            for e in events
            if e.type == "step.contract_rejected" and e.step_key == key and not secret
        ],
        proposals=[],
        activity=[
            ActivityLine(
                at=a.at.isoformat(),
                kind=a.kind,
                text=a.text,
                tool=a.tool,
                arguments=a.arguments,
                outcome=a.outcome,
                approved_by=person(names, a.approved_by_account_id) if a.approved_how else None,
                approved_how=a.approved_how,
            )
            for a in activity
            if not (a.kind == "note" and _plan_of(a.text)) and not secret
        ],
        plan=plans[-1] if plans and not secret else [],
    )


_SENT: Final[Mapping[str, CallOutcome]] = {
    "rejected": "refused",
    "sent": "done",
    "failed": "failed",
    # It may have gone out; the step says so.
    "unknown": "failed",
}


async def _answered(
    session: AsyncSession, step: StepRow, rows: Sequence[ActivityRow]
) -> list[ActivityRow]:
    """The step's activity, where a call that waited for a person says what became of it. One
    the agent made itself after a yes shows as that call alone."""
    asked = {
        (p.tool, call_text(p.arguments)): p
        for p in await workflow_proposals.proposals_of(session, step.id)
    }
    ended = step.status in ENDED_STEP
    out: list[ActivityRow] = []
    for n, row in enumerate(rows):
        call = row.tool or "", row.arguments or ""
        proposal = asked.get(call) if row.outcome == "waiting" else None
        if proposal is None:
            # A tool's error can hold the words Daimon asks with; nobody was asked about it.
            lost = ended and row.outcome == "waiting"
            out.append(row.model_copy(update={"outcome": "failed"}) if lost else row)
        elif proposal.status in _SENT:
            by = None if proposal.status == "rejected" else proposal.decided_by_account_id
            how = None if by is None else "once"
            settled = {"outcome": _SENT[proposal.status]}
            out.append(
                row.model_copy(update=settled | {"approved_by_account_id": by, "approved_how": how})
            )
        elif not any(
            (r.tool, r.arguments) == call and r.outcome != "waiting" for r in rows[n + 1 :]
        ):
            # Allowed or not, the agent never made it.
            out.append(row.model_copy(update={"outcome": "not_sent"}) if ended else row)
    return out


_PLAN_MARKS: Final = {"[x]": "done", "[>]": "active", "[ ]": "todo"}


def _plan_of(text: str) -> list[dict[str, str]]:
    """The checklist in an `update_plan` note (`[x] step` lines), or nothing for other notes."""
    rows = [(_PLAN_MARKS.get(line[:3]), line[4:]) for line in text.splitlines()]
    if not rows or any(status is None for status, _ in rows):
        return []
    return [{"text": text, "status": status or ""} for status, text in rows]


def file_view(run_id: uuid.UUID, ref: object) -> dict[str, Any]:
    """A step's file as the web shows it, downloaded through the run's files route."""
    file: dict[str, Any] = cast("dict[str, Any]", ref) if isinstance(ref, dict) else {}
    return {
        "id": file.get("file_id"),
        "name": file.get("filename"),
        "type": file.get("mime_type"),
        "size": file.get("size_bytes"),
        "url": f"/api/workflows/runs/{run_id}/files/{file.get('file_id')}",
    }


def _in_order(output: object, schema: dict[str, Any]) -> object:
    """An output in its schema's field order; stored JSON comes back with sorted keys."""
    if not isinstance(output, dict) or not schema:
        return cast(object, output)
    fields = cast(dict[str, object], output)
    return {k: fields[k] for k in schema if k in fields} | fields


def _sent_args(kept: str, order: dict[str, Any]) -> object:
    """What an Action sent, as the run kept it, not rendered again; its text when cut short."""
    try:
        return _in_order(cast(object, json.loads(kept)), order)
    except ValueError:
        return kept


def _refs(text: str) -> list[Ref]:
    try:
        return template_refs(text)
    except ExpressionError:
        return []


def utcnow() -> datetime:
    return datetime.now(UTC)
