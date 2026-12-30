"""Workflow cards in chat: the draft card, the run confirmation, the run card and the panel.

The words and the rules live here once. Each adapter draws a `PostedCard` with its own
renderer and hands every press back to `press`, which makes the same service call the web
app makes, as the person who pressed, so the web's rights and refusals apply unchanged. A
run started from chat names its card in `triggered_by["card"]`; `follow_cards` edits that
card as the run moves, at most once every `EDIT_EVERY`.
"""

from __future__ import annotations

import hashlib
import html
import json
import re
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Final, Literal
from zoneinfo import ZoneInfoNotFoundError

import structlog
from anthropic import AsyncAnthropic
from daimon.core.config import Settings
from daimon.core.connections import messages
from daimon.core.connections.chat_cards import stop_button
from daimon.core.cron_words import once_words, schedule_words
from daimon.core.posted_controls import CardButton, PostedCard
from daimon.core.posted_controls.cards import BOX_LIMIT
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.stores import workflow_runs as runs_store
from daimon.core.stores import workflows as workflows_store
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import Role
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.workflow_publish_requests import PublishRequestRow
from daimon.core.web_links import TenantLinks, WebAt
from daimon.core.workflows import convert, engine, publish_asks, run_views, service, views
from daimon.core.workflows.access import who_of
from daimon.core.workflows.catalog import tenant_agents, tenant_environments, tenant_skills
from daimon.core.workflows.clock import schedule_zone
from daimon.core.workflows.runs import Sessions
from daimon.core.workflows.service import Env, Patch, WorkflowError
from daimon.core.workflows.spec import parse_spec
from daimon.core.workflows.validate import OUTSIDE_GRANT
from daimon.core.workflows.views import obj, seq
from pydantic import ValidationError

log = structlog.get_logger(__name__)

#: A card button: `wfc:<workflow, run or publish request id>:<action>[:<revision or digest>]`.
CUSTOM_ID_PATTERN: Final[str] = (
    r"wfc:(?P<id>[0-9a-f-]{36}):(?P<action>test|publish|go|cancel|run|pause|resume|approve|decline)"
    r"(?::(?P<arg>[0-9a-f]{1,16}))?"
)
_CUSTOM_ID = re.compile(CUSTOM_ID_PATTERN)
#: The panel's workflow picker, and the run form's submit (`wff:<id>:<t|l>`).
PICK_ID: Final[str] = "wfl:pick"
FORM_PATTERN: Final[str] = r"wff:(?P<id>[0-9a-f-]{36}):(?P<mode>[tl])"
_FORM = re.compile(FORM_PATTERN)
CardAction = Literal[
    "test", "publish", "go", "cancel", "run", "pause", "resume", "approve", "decline"
]
#: The presses whose first answer may be a form, so they can't be deferred.
FORM_ACTIONS: Final = frozenset({"run", "test", "decline"})
#: Decline's optional comment: its field, label and length, on every platform and the web.
COMMENT_KEY: Final = "comment"
COMMENT_LABEL: Final = "What to change"
COMMENT_LIMIT: Final = BOX_LIMIT

EDIT_EVERY: Final[timedelta] = timedelta(seconds=3)
#: How long after a run ends its card is still brought up to date (a restarted adapter).
FOLLOW_FOR: Final[timedelta] = timedelta(minutes=10)
PANEL_LIMIT: Final[int] = 25
_STEP_LINES: Final[int] = 15

STALE: Final[str] = "This draft changed since the card. Ask for a new card."
CHANGED: Final[str] = "This workflow changed since the card. Ask again to run it."
UNAVAILABLE: Final[str] = "This card is unavailable. Ask again to redo it."
NO_WORKFLOWS: Final[str] = "No workflows yet. Describe one in chat or make one in the web app."

_STEP_ICON: Final[dict[str, str]] = {
    "succeeded": "✅",
    "running": "🔄",
    "waiting": "⏸️",
    "failed": "❌",
    "skipped": "⏭️",
    "cancelled": "⏹️",
    "unknown": "❓",
}
_RUN_WORDS: Final[dict[str, str]] = {
    "queued": "starting",
    "running": "running",
    "waiting": "waiting for someone",
    "succeeded": "done",
    "failed": "failed",
    "cancelled": "stopped",
    "timed_out": "ran out of time",
}
_STATUS_WORDS: Final[dict[str, str]] = {
    "live": "Live",
    "paused": "Paused",
    "draft": "Draft, not published yet",
    "needs_owner": "Needs a new owner",
    "needs_review": "Waiting for approval",
}
_TRIGGER_WORDS: Final[dict[str, str]] = {
    "manual": "by hand",
    "webhook": "from a webhook",
    "event": "when another workflow finishes",
    "call": "from another workflow",
    "mention": "when someone tags Daimon",
    "message": "when someone posts a message",
    "poll": "when something changes in a tool",
}
_GRANT_WORDS: Final[dict[str, str]] = {
    "unattended_write": "writes without asking",
    "builtins": "built-in tools",
    "code_network": "code with network access",
    "unverified_webhook": "an unsigned webhook",
    "budget_over_default": "a budget over the default",
    "untrusted_waiver": "a step that trusts outside input",
    "workflow_waiver": "every step trusting outside input",
    "scoped_write": "writes only to set places",
    "sealed": "runs only its owner can read",
}


def _grant_words(grant: views.Grant) -> str:
    """A grant in words; a waiver with no step is the workflow's own, over every step."""
    whole = grant.kind == "untrusted_waiver" and grant.node is None
    return _GRANT_WORDS.get("workflow_waiver" if whole else grant.kind, grant.kind)


#: A draft card shows this many limited writes, each cut at this many characters.
_LIMIT_LINES: Final = 3
_LIMIT_CHARS: Final = 300


def _clip(text: str, size: int) -> str:
    return text if len(text) <= size else text[: size - 1].rstrip() + "…"


@dataclass(frozen=True)
class ChatPlace:
    """One chat message: a card a run shows itself on. Teams' channel is its conversation."""

    platform: str
    channel_id: str
    message_id: str
    thread_id: str | None = None

    def ref(self) -> dict[str, str]:
        out = {"platform": self.platform, "channel": self.channel_id, "message": self.message_id}
        return out | ({"thread": self.thread_id} if self.thread_id else {})

    @classmethod
    def of(cls, ref: Mapping[str, Any]) -> ChatPlace:
        return cls(
            str(ref["platform"]), str(ref["channel"]), str(ref["message"]), ref.get("thread")
        )


@dataclass(frozen=True)
class Presser:
    """Who pressed and where: the channel and thread decide whether a card may link the web."""

    tenant_id: uuid.UUID
    platform: str
    user_id: str
    channel_id: str | None = None
    thread_id: str | None = None
    #: The chat platform's admin standing read live at the press, None when not read. A
    #: publish request's Approve or Decline stores it first, as a turn's admission does.
    admin: bool | None = None


@dataclass(frozen=True)
class FormField:
    key: str
    label: str
    required: bool
    kind: Literal["text", "number", "integer", "boolean"]
    choices: tuple[str, ...] = ()
    default: str = ""
    max_length: int | None = None


@dataclass(frozen=True)
class RunForm:
    """A form a press opens: a run's inputs, or Decline's comment (`submit`, the card press
    it sends again with what was typed)."""

    workflow_id: uuid.UUID
    title: str
    fields: tuple[FormField, ...]
    test: bool
    submit: str = ""
    action: str = "Run"

    @property
    def submit_id(self) -> str:
        return self.submit or f"wff:{self.workflow_id}:{'t' if self.test else 'l'}"


def decline_form(request_id: uuid.UUID) -> RunForm:
    """Decline's comment box; sent empty, it declines without one."""
    box = FormField(COMMENT_KEY, COMMENT_LABEL, False, "text", max_length=COMMENT_LIMIT)
    submit = _id(request_id, "decline")
    return RunForm(request_id, "Decline", (box,), False, submit=submit, action="Decline")


@dataclass(frozen=True)
class Pressed:
    """What the adapter does next: tell the presser, replace the card, open a form or post a
    run card (`start`, then `start_on_card`)."""

    say: str | None = None
    card: PostedCard | None = None
    form: RunForm | None = None
    start: tuple[uuid.UUID, bool] | None = None
    link: str | None = None


def parse_custom_id(custom_id: str) -> tuple[uuid.UUID, CardAction, str | None] | None:
    match = _CUSTOM_ID.fullmatch(custom_id)
    if match is None:
        return None
    action: CardAction = match["action"]  # pyright: ignore[reportAssignmentType]
    return uuid.UUID(match["id"]), action, match["arg"]


def decides(custom_id: str, *, comment: str | None = "") -> bool:
    """Whether the press approves or declines a publish request: its presser carries their
    admin standing read live (`Presser.admin`). Decline without a `comment` only opens its
    comment box, which decides nothing."""
    parsed = parse_custom_id(custom_id)
    if parsed is None:
        return False
    return parsed[1] == "approve" or (parsed[1] == "decline" and comment is not None)


def parse_form_id(custom_id: str) -> tuple[uuid.UUID, bool] | None:
    match = _FORM.fullmatch(custom_id)
    return None if match is None else (uuid.UUID(match["id"]), match["mode"] == "t")


async def tenant_of(sm: Sessions, custom_id: str) -> uuid.UUID | None:
    """The workspace of the card or run form pressed, for a press in a private message, which
    names none."""
    card, form = parse_custom_id(custom_id), parse_form_id(custom_id)
    async with sm() as session:
        if card is None:
            return None if form is None else await workflows_store.tenant_of(session, form[0])
        target, action, _ = card
        if action in ("approve", "decline"):
            return await publish_requests.tenant_of(session, target)
        if action == "cancel":
            return await runs_store.tenant_of(session, target)
        return await workflows_store.tenant_of(session, target)


def _id(target: uuid.UUID | str, action: CardAction, arg: str | None = None) -> str:
    return f"wfc:{target}:{action}" + (f":{arg}" if arg else "")


def _card(
    headline: str,
    facts: tuple[str, ...] = (),
    buttons: tuple[CardButton, ...] = (),
    *,
    bad: bool = False,
    box: str | None = None,
) -> PostedCard:
    state = "refused" if bad else "applied"
    return PostedCard(
        kind="workflow", state=state, headline=headline, facts=facts, buttons=buttons, box=box
    )


def notice(text: str) -> PostedCard:
    """A refusal shown in place of a card."""
    return _card(f"🛡️ {text}", bad=True)


def _page(web: TenantLinks | None, workflow_id: uuid.UUID | str, tail: str = "") -> str | None:
    """The workflow's web page (`tail` opens a run on it); None when the module is off."""
    url = None if web is None else web.workflow(workflow_id)
    return None if url is None else f"{url}{tail}"


def _open(label: str, url: str | None) -> tuple[CardButton, ...]:
    return () if url is None else (CardButton(label=label, style="link", url=url),)


def _press(label: str, custom_id: str, *, primary: bool = False) -> CardButton:
    return CardButton(label=label, style="primary" if primary else "secondary", custom_id=custom_id)


# ---------- what a card says ----------


def _once(at: str, zone: str) -> str:
    """A one-time schedule in words; a draft may hold a time or zone that does not parse, so
    those show as typed (the card's fix line names the problem)."""
    try:
        return once_words(datetime.fromisoformat(at), zone)
    except (ValueError, ZoneInfoNotFoundError, OverflowError):
        return f"once at {at} {zone}"


def _triggers(spec: Mapping[str, Any]) -> str:
    words: list[str] = []
    for trigger in spec.get("triggers") or [{"kind": "manual"}]:
        kind = str(trigger.get("kind"))
        if kind == "schedule":
            zone = schedule_zone(trigger, spec)
            if at := trigger.get("at"):
                words.append(_once(str(at), zone))
            else:
                words.append(schedule_words(str(trigger.get("cron")), zone))
        else:
            words.append(_TRIGGER_WORDS.get(kind, kind))
    return "Starts " + ", ".join(dict.fromkeys(words))


def _steps(spec: Mapping[str, Any]) -> tuple[str, ...]:
    """The nodes from `start`, in the order the flow first reaches them."""
    nodes: Mapping[str, Any] = spec.get("nodes") or {}
    order: list[str] = []
    queue = [str(spec.get("start") or next(iter(nodes), ""))]
    while queue:
        node_id = queue.pop(0)
        if node_id in order or node_id not in nodes:
            continue
        order.append(node_id)
        queue += _next(nodes[node_id])
    order += [n for n in nodes if n not in order]
    return tuple(f"{i}. {run_views.title_of(n, spec)}" for i, n in enumerate(order, 1))


def _next(node: Mapping[str, Any]) -> list[str]:
    nxt = node.get("next")
    out: list[object] = [nxt] if isinstance(nxt, str) else seq(nxt)
    out += [r if isinstance(r, str) else obj(r).get("to") for r in obj(node.get("routes")).values()]
    out += [obj(c).get("to") for c in seq(node.get("cases"))]
    out += [node.get(k) for k in ("else", "on_error", "body")]
    return [str(n) for n in out if n]


def _grant_lines(lead: str, grants: Sequence[views.Grant]) -> list[str]:
    """`lead` and the grants in words, then why steps may trust outside input and the
    places limited writes may go."""
    if not grants:
        return []
    words = ", ".join(dict.fromkeys(_grant_words(g) for g in grants))
    scoped = list(dict.fromkeys(g.detail for g in grants if g.kind == "scoped_write"))
    waivers = [g for g in grants if g.kind == "untrusted_waiver"]
    reasons = list(dict.fromkeys(g.detail for g in waivers if g.detail != OUTSIDE_GRANT))
    lines = [f"{lead}: {words}."]
    lines += [
        f"Trusts outside input because: {_clip(r, _LIMIT_CHARS)}" for r in reasons[:_LIMIT_LINES]
    ]
    lines += [f"Writes only within: {_clip(d, _LIMIT_CHARS)}" for d in scoped[:_LIMIT_LINES]]
    if len(scoped) > _LIMIT_LINES:
        lines.append(f"And {len(scoped) - _LIMIT_LINES} more with limits, on the web page.")
    return lines


def draft_card(workflow_id: uuid.UUID, draft: views.Draft, web: TenantLinks | None) -> PostedCard:
    """Name, how it starts, its steps one line each, what publishing approves, and the
    buttons."""
    spec = draft.spec
    facts = [
        _triggers(spec),
        *_steps(spec),
        *_grant_lines("Publishing approves", draft.new_grants),
    ]
    if errors := draft.validation.errors:
        more = f" And {len(errors) - 1} more." if len(errors) > 1 else ""
        facts.append(f"Fix before publishing: {errors[0].message.rstrip('.')}.{more}")
    rev = f"{draft.revision:x}"
    return _card(
        f"📝 {spec.get('name') or 'Workflow'}",
        tuple(facts),
        (
            *_open("Open in web", _page(web, workflow_id)),
            _press("Test run", _id(workflow_id, "test", rev)),
            _press("Publish", _id(workflow_id, "publish", rev), primary=True),
        ),
    )


#: Said on every request card: approving publishes as the approver (`service._maker`).
RUNS_AS_APPROVER = (
    "If you approve it, its runs act as you. When only its times or inputs changed, they "
    "still act as whoever published its steps."
)


def request_card(
    request: PublishRequestRow,
    requester: str,
    web: TenantLinks | None,
    *,
    stop: CardButton | None = None,
) -> PostedCard:
    """The card for a publish an agent of `requester` asked for: what it does, and what
    approving allows.
    `stop` is the last button of one sent by private message (`stop_button`)."""
    spec = request.spec
    grants = [views.Grant.model_validate(g) for g in request.grants]
    goal = (_clip(str(spec["goal"]), _LIMIT_CHARS),) if spec.get("goal") else ()
    return _card(
        f"🔐 {requester}'s agent asks to publish {spec.get('name') or 'a workflow'}",
        (
            *goal,
            _triggers(spec),
            *_steps(spec),
            *_grant_lines("Approving allows", grants),
            RUNS_AS_APPROVER,
        ),
        (
            *_open("Open in web", _page(web, request.workflow_id)),
            _press("Decline", _id(request.id, "decline")),
            _press("Approve", _id(request.id, "approve"), primary=True),
            *([stop] if stop else []),
        ),
        box=COMMENT_LABEL,
    )


def outcome_card(
    request: PublishRequestRow,
    decider: str,
    web: TenantLinks | None,
    *,
    requester: bool = False,
    own: bool = False,
    stop: CardButton | None = None,
) -> PostedCard:
    """A decided or replaced request, on each request card and in a private message to the
    `requester`, who alone reads what to do after a decline. The person who decided it reads
    their `own` card, which does not name them to themselves. `stop` ends that message."""
    by = "" if own else f" by {decider}"
    name = request.spec.get("name") or "Workflow"
    buttons = (*_open("Open in web", _page(web, request.workflow_id)), *([stop] if stop else []))
    if request.status == "replaced":
        return _card(f"🔁 {name}: a newer request replaced this one", (), buttons)
    if request.status == "approved":
        return _card(f"✅ {name}: version {request.version} is live", (f"Approved{by}.",), buttons)
    said = (f"“{request.comment}”",) if request.comment else ()
    ask = "an admin" if decider == views.CLI_OPERATOR else decider
    then = (f"Ask {ask} what to change, then publish again.",) if requester else ()
    return _card(f"🚫 {name}: not published", (f"Declined{by}.", *said, *then), buttons)


def _shown(value: object) -> str:
    """One input as a card line shows it: plain text, or JSON when plain would read back wrong."""
    if isinstance(value, str) and "\n" not in value:
        try:
            json.loads(value)
        except ValueError:
            return value
    return json.dumps(value, ensure_ascii=False)


def _read(shown: str) -> object:
    try:
        return json.loads(shown)
    except ValueError:
        return shown


def inputs_digest(workflow_id: uuid.UUID, version: int | None, inputs: Mapping[str, Any]) -> str:
    raw = json.dumps([str(workflow_id), version, inputs], sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


def confirm_card(
    workflow_id: uuid.UUID,
    name: str,
    version: int | None,
    inputs: Mapping[str, Any],
    web: TenantLinks | None,
) -> PostedCard:
    """The inputs the agent filled in, and Run for the person to start it with them."""
    return _card(
        f"▶️ Run {name}?",
        tuple(f"{key}: {_shown(value)}" for key, value in inputs.items()) or ("No inputs.",),
        (
            _press(
                "Run",
                _id(workflow_id, "go", inputs_digest(workflow_id, version, inputs)),
                primary=True,
            ),
            *_open("Open in web", _page(web, workflow_id)),
        ),
    )


def confirmed_inputs(card_text: str, keys: frozenset[str]) -> dict[str, Any]:
    """The inputs a confirmation card shows, read back from its text as the platform drew it."""
    out: dict[str, Any] = {}
    for line in html.unescape(card_text).splitlines():
        match = re.fullmatch(r"(?:-# )?([\w-]+): (.*)", line.strip())
        if match and match[1] in keys and match[1] not in out:
            out[match[1]] = _read(match[2])
    return out


def run_card(run: run_views.RunDetail, web: TenantLinks | None) -> PostedCard:
    """Each step with its status, the current step, the cost; the result or failure at the end.
    A For each that asks people counts its answers; For each items stay off the list."""
    top = [s for s in run.steps if s.item is None]
    steps = [
        f"{_STEP_ICON.get(s.status, '▫️')} {run_views.title_of(s.node, run.spec)}"
        + (f" ({run_views.progress_words(s.progress)})" if s.progress else "")
        + "".join(f", {t}" for t in run_views.answer_tally(run.steps, s.key))
        for s in top
    ]
    facts = steps[:_STEP_LINES] + (
        [f"and {len(steps) - _STEP_LINES} more"] if len(steps) > _STEP_LINES else []
    )
    active = run.status in run_views.ACTIVE
    if active and run.step_title:
        facts.append(f"Now: {run.step_title}")
    if run.status == "waiting":
        facts += _waiting_lines(run, next((s for s in top if s.key == run.current_step), None))
    cost = f"${run.cost_usd:.2f}" + (" (estimate)" if run.cost_estimated else "")
    facts.append(f"Cost so far: {cost}" if active else f"Cost: {cost}")
    if run.failure is not None:
        facts.append(run.failure.message)
    elif run.outcome:
        facts.append(f"Result: {run.outcome}")
    kind = "Test run" if run.test else "Run"
    name = run.workflow.get("name", "Workflow")
    words = _RUN_WORDS.get(run.status, run.status)
    icon = "🔄" if active else _STEP_ICON.get(run.status, "❌")
    return _card(
        f"{icon} {name}: {kind} {run.number} {words}",
        tuple(facts),
        (
            *_open("Open run", _page(web, run.workflow["id"], f"/runs/{run.number}")),
            *((_press("Cancel", _id(run.id, "cancel")),) if active else ()),
        ),
        bad=run.status in ("failed", "timed_out"),
    )


def _waiting_lines(run: run_views.RunDetail, step: run_views.StepRun | None) -> list[str]:
    """Who the waiting step waits on, how its asks stand, when they time out, what is next."""
    if step is None:
        return []
    out: list[str] = []
    progress = step.progress or {}
    if "answered" in progress:
        out.append(f"Answered: {progress['answered']} of {progress['total']}")
    if run.waiting_on:
        out.append(f"Waiting on: {run.waiting_on} {'person' if run.waiting_on == 1 else 'people'}")
    if progress.get("timed_out"):
        out.append(f"Timed out: {progress['timed_out']}")
    own = [step.wait] if step.wait else []
    items = [s.wait for s in run.steps if s.item and s.key.startswith(f"{step.key}[") and s.wait]
    ends = [w.expires_at for w in (own or items) if w.status == "waiting" and w.expires_at]
    if ends:
        out.append(f"Times out: {min(ends)[:16].replace('T', ' ')} UTC")
    then = obj(obj(run.spec.get("nodes")).get(step.node)).get("next")
    nexts = [then] if isinstance(then, str) else [n for n in seq(then) if isinstance(n, str)]
    if nexts:
        out.append(f"Then: {', '.join(run_views.title_of(n, run.spec) for n in nexts)}")
    return out


def starting_card(name: str) -> PostedCard:
    return _card(f"🔄 {name}: starting")


def workflow_card(workflow: views.WorkflowSummary, web: TenantLinks | None) -> PostedCard:
    """One workflow on the panel: its status and Run, Pause or Resume, Open in web."""
    facts = [_STATUS_WORDS.get(workflow.status, workflow.status)]
    if workflow.next_run:
        facts.append(f"Next run {workflow.next_run[:16].replace('T', ' ')} UTC")
    live = workflow.live_version is not None
    buttons: list[CardButton] = []
    if live and workflow.status == "live":
        buttons += [
            _press("Run", _id(workflow.id, "run"), primary=True),
            _press("Pause", _id(workflow.id, "pause")),
        ]
    elif live and workflow.status == "paused":
        buttons.append(_press("Resume", _id(workflow.id, "resume"), primary=True))
    return _card(
        workflow.name,
        tuple(facts),
        (*buttons, *_open("Open in web", _page(web, workflow.id))),
    )


def panel_rows(workflows: list[views.WorkflowSummary]) -> list[tuple[str, str, str]]:
    """The picker's options, at most `PANEL_LIMIT`: (id, name, status)."""
    return [
        (w.id, w.name[:100], _STATUS_WORDS.get(w.status, w.status)[:100])
        for w in workflows[:PANEL_LIMIT]
    ]


def panel_headline(workflows: list[views.WorkflowSummary]) -> str:
    if not workflows:
        return NO_WORKFLOWS
    more = f" Showing {PANEL_LIMIT}; the web app lists all." if len(workflows) > PANEL_LIMIT else ""
    return f"Pick a workflow to run, pause or open.{more}"


# ---------- the run form ----------


def run_form(
    workflow_id: uuid.UUID, spec: Mapping[str, Any], *, limit: int, test: bool = False
) -> RunForm | None:
    """The workflow's inputs as text fields, or None when they don't fit (the web runs it)."""
    schema: Mapping[str, Any] = spec.get("inputs") or {}
    properties: Mapping[str, Any] = schema.get("properties") or {}
    required = set(schema.get("required") or [])
    if len(properties) > limit:
        return None
    fields: list[FormField] = []
    for key, field in properties.items():
        kind = field.get("type") or "string"
        if kind not in ("string", "number", "integer", "boolean"):
            return None
        default = field.get("default")
        fields.append(
            FormField(
                key=key,
                label=str(field.get("title") or key)[:45],
                required=key in required,
                kind="text" if kind == "string" else kind,
                choices=tuple(field.get("enum") or ()),
                default="" if default is None else _shown(default),
                max_length=field.get("maxLength"),
            )
        )
    return RunForm(workflow_id, str(spec.get("name") or "Run")[:45], tuple(fields), test)


def form_inputs(form: RunForm, raw: Mapping[str, str]) -> dict[str, Any] | str:
    """Typed inputs from what the person typed, or what to fix."""
    out: dict[str, Any] = {}
    for field in form.fields:
        text = (raw.get(field.key) or "").strip()
        if not text:
            if field.required:
                return f"Fill in {field.label}."
            continue
        if field.choices and text not in field.choices:
            return f"{field.label} must be one of: {', '.join(field.choices)}."
        if field.kind == "boolean":
            if text.lower() not in ("yes", "no", "true", "false"):
                return f"Answer {field.label} with yes or no."
            out[field.key] = text.lower() in ("yes", "true")
        elif field.kind in ("number", "integer"):
            try:
                out[field.key] = int(text) if field.kind == "integer" else float(text)
            except ValueError:
                return f"{field.label} must be a number."
        else:
            out[field.key] = text
    return out


# ---------- presses ----------


async def env_of(
    sm: Sessions,
    settings: Settings,
    presser: Presser,
    now: datetime | None = None,
    *,
    client: AsyncAnthropic | None = None,
) -> Env | None:
    """The presser as the workflow rules see them, or None when suspended. `client` lists the
    workspace's agents and library skills, as every other publish and test run reads them."""
    async with sm.begin() as session:
        principal = await get_or_create_platform_principal(
            session,
            tenant_id=presser.tenant_id,
            platform=presser.platform,
            external_id=presser.user_id,
        )
        if presser.admin is not None:
            live = presser.admin and principal.foreign_home_id is None
            await set_role(session, principal.account_id, Role.ADMIN if live else Role.USER)
        who = await who_of(session, presser.tenant_id, principal.account_id)
    if who is None:
        return None
    return Env(
        sm=sm,
        settings=settings,
        who=who,
        now=now or datetime.now(UTC),
        agents=tenant_agents(client, presser.tenant_id, sm),
        skills=tenant_skills(client, presser.tenant_id),
        environments=tenant_environments(client, presser.tenant_id, sm),
    )


async def run_card_of(
    sm: Sessions, run_id: uuid.UUID, links: WebAt, channel_id: str | None, thread_id: str | None
) -> PostedCard | None:
    """The run's card as shown at that channel and thread."""
    async with sm() as session:
        run = await runs_store.get_run(session, run_id)
        if run is None:
            return None
        workflow = await workflows_store.get_workflow(
            session, tenant_id=run.tenant_id, workflow_id=run.workflow_id
        )
        # A card is for everyone where it is posted, so private output stays off it.
        private = await run_views.hides_output(session, run, None)
        detail = await run_views.detail(
            session, run, workflow.name if workflow else "", private=private
        )
    return run_card(detail, await links(run.tenant_id, channel_id, thread_id))


async def show_on_card(sm: Sessions, run_id: uuid.UUID, place: ChatPlace) -> None:
    """Record that the card at `place` shows the run, so the follower edits it."""
    async with sm.begin() as session:
        await runs_store.show_on_card(session, run_id, place.ref())


async def start_on_card(
    env: Env,
    workflow_id: uuid.UUID,
    inputs: Mapping[str, Any],
    *,
    test: bool,
    place: ChatPlace,
    links: WebAt,
) -> PostedCard:
    """Start a run that shows itself on the card at `place`; the card to show now."""
    try:
        run = await service.start(
            env, workflow_id, dict(inputs), test={} if test else None, origin=place.ref()
        )
    except WorkflowError as err:
        return notice(str(err))
    await show_on_card(env.sm, uuid.UUID(run.id), place)
    card = await run_card_of(env.sm, uuid.UUID(run.id), links, place.channel_id, place.thread_id)
    return card or notice(UNAVAILABLE)


async def press(
    sm: Sessions,
    settings: Settings,
    *,
    presser: Presser,
    custom_id: str,
    place: ChatPlace,
    links: WebAt,
    card_text: str = "",
    form_limit: int = 5,
    client: AsyncAnthropic | None = None,
    comment: str | None = None,
) -> Pressed:
    """One press on a workflow card, as the person who pressed. Decline opens its comment
    box (`decline_form`) unless the press carries what was typed in it (`comment`)."""
    parsed = parse_custom_id(custom_id)
    if parsed is not None and parsed[1] == "decline" and comment is None:
        return await _decline_box(sm, presser.tenant_id, parsed[0], links, place)
    env = await env_of(sm, settings, presser, client=client)
    if parsed is None or env is None:
        return Pressed(say=UNAVAILABLE)
    target, action, arg = parsed
    try:
        await service.ensure_on(env)
        if action == "cancel":
            await service.cancel(env, target)
            return Pressed(
                card=await run_card_of(sm, target, links, presser.channel_id, presser.thread_id)
            )
        if action in ("approve", "decline"):
            row = await service.decide_publish_request(
                env,
                target,
                approve=action == "approve",
                comment=comment if action == "decline" else None,
            )
            return Pressed(card=await _outcome(sm, row, links, own=_own_here(row, place)))
        workflow = await service.get(env, target)
        web = await links(presser.tenant_id, presser.channel_id, presser.thread_id)
        if action in ("pause", "resume"):
            changed = await service.patch(env, target, Patch(paused=action == "pause"))
            return Pressed(card=workflow_card(changed, web))
        if action == "run":
            return _form(workflow, web, form_limit, test=False)
        if action == "go":
            keys = frozenset(obj(obj(workflow.spec.get("inputs")).get("properties")))
            inputs = confirmed_inputs(card_text, keys)
            if arg != inputs_digest(target, workflow.live_version, inputs):
                return Pressed(say=CHANGED)
            return Pressed(
                card=await start_on_card(env, target, inputs, test=False, place=place, links=links)
            )
        draft = await service.get_draft(env, target)
        if arg != f"{draft.revision:x}":
            return Pressed(say=STALE)
        if action == "test":
            if obj(draft.spec.get("inputs")).get("required"):
                return _form(workflow, web, form_limit, test=True, spec=draft.spec)
            return Pressed(start=(target, True))
        return await _publish(env, workflow, web)
    except WorkflowError as err:
        return Pressed(say=str(err))


async def _decline_box(
    sm: Sessions, tenant_id: uuid.UUID, request_id: uuid.UUID, links: WebAt, place: ChatPlace
) -> Pressed:
    """Decline's comment box, opened first: it must show within the platform's few seconds,
    so it reads only that the request is still pending. Who may decide is read on submit."""
    async with sm() as session:
        request = await publish_requests.get_request(
            session, tenant_id=tenant_id, request_id=request_id
        )
    if request is None:
        return Pressed(say="This request is gone.")
    if request.status != "pending":
        own = _own_here(request, place)
        return Pressed(card=await _outcome(sm, request, links, own=own))
    return Pressed(form=decline_form(request_id))


def _form(
    workflow: views.Workflow,
    web: TenantLinks | None,
    limit: int,
    *,
    test: bool,
    spec: Mapping[str, Any] | None = None,
) -> Pressed:
    form = run_form(uuid.UUID(workflow.id), spec or workflow.spec, limit=limit, test=test)
    if form is None:
        link = _page(web, workflow.id)
        return Pressed(say="This form doesn't fit here. Run it from the web app.", link=link)
    if not form.fields:
        return Pressed(start=(uuid.UUID(workflow.id), test))
    return Pressed(form=form)


async def _publish(env: Env, workflow: views.Workflow, web: TenantLinks | None) -> Pressed:
    """Publish as the presser."""
    wid = uuid.UUID(workflow.id)
    published = await service.publish(env, wid, "", source="chat")
    return Pressed(
        card=_card(
            f"✅ {published.name}: version {published.live_version} is live", _open_web(web, wid)
        )
    )


def _open_web(web: TenantLinks | None, workflow_id: uuid.UUID) -> tuple[str, ...]:
    url = _page(web, workflow_id)
    return () if url is None else (f"Open it in the web app: {url}",)


async def submit_form(
    sm: Sessions,
    settings: Settings,
    *,
    presser: Presser,
    form_id: str,
    raw: Mapping[str, str],
    limit: int = 5,
    client: AsyncAnthropic | None = None,
) -> tuple[Env, RunForm, dict[str, Any]] | str:
    """A run form's submit: who, which form and the typed inputs, or what to tell the person."""
    parsed = parse_form_id(form_id)
    env = await env_of(sm, settings, presser, client=client)
    if parsed is None or env is None:
        return UNAVAILABLE
    workflow_id, test = parsed
    try:
        await service.ensure_on(env)
        spec = (
            (await service.get_draft(env, workflow_id)).spec
            if test
            else (await service.get(env, workflow_id)).spec
        )
    except WorkflowError as err:
        return str(err)
    form = run_form(workflow_id, spec, limit=limit, test=test)
    if form is None:
        return UNAVAILABLE
    inputs = form_inputs(form, raw)
    if isinstance(inputs, str):
        return inputs
    # A start's own checks (length, list items), said before a run card is posted. A draft
    # that doesn't parse is the start's to refuse.
    try:
        _, problems = engine.resolve_inputs(parse_spec(spec), inputs)
    except ValidationError:
        problems = []
    return problems[0] if problems else (env, form, inputs)


async def open_run(
    env: Env,
    workflow_id: uuid.UUID,
    inputs: Mapping[str, Any],
    *,
    test: bool,
    name: str,
    links: WebAt,
    post: Callable[[PostedCard], Awaitable[ChatPlace]],
    edit: Callable[[ChatPlace, PostedCard], Awaitable[None]],
) -> None:
    """Post a run card, start the run on it, and show what happened."""
    place = await post(starting_card(name))
    shown = await start_on_card(env, workflow_id, inputs, test=test, place=place, links=links)
    await edit(place, shown)


async def open_pressed(
    sm: Sessions,
    settings: Settings,
    presser: Presser,
    workflow_id: uuid.UUID,
    *,
    test: bool,
    links: WebAt,
    post: Callable[[PostedCard], Awaitable[ChatPlace]],
    edit: Callable[[ChatPlace, PostedCard], Awaitable[None]],
    client: AsyncAnthropic | None = None,
) -> str | None:
    """`Pressed.start`: open a run with no inputs as the presser; a refusal to tell them."""
    env = await env_of(sm, settings, presser, client=client)
    if env is None:
        return UNAVAILABLE
    try:
        await service.ensure_on(env)
        workflow = await service.get(env, workflow_id)
    except WorkflowError as err:
        return str(err)
    await open_run(
        env, workflow_id, {}, test=test, name=workflow.name, links=links, post=post, edit=edit
    )
    return None


async def list_for(
    sm: Sessions, settings: Settings, presser: Presser
) -> list[views.WorkflowSummary] | str:
    """The workflows the presser can see, or the refusal to show."""
    env = await env_of(sm, settings, presser)
    if env is None:
        return UNAVAILABLE
    try:
        await service.ensure_on(env)
        return await service.list_workflows(env)
    except WorkflowError as err:
        return str(err)


async def move_routine(
    sm: Sessions,
    settings: Settings,
    presser: Presser,
    routine_id: uuid.UUID,
    *,
    client: AsyncAnthropic | None = None,
) -> str | None:
    """Move a routine to a workflow as the presser; the converter's refusal, or None once moved."""
    env = await env_of(sm, settings, presser, client=client)
    if env is None:
        return UNAVAILABLE
    try:
        await convert.from_routine(env, routine_id)
    except WorkflowError as err:
        return str(err)
    return None


async def pick(
    sm: Sessions, settings: Settings, presser: Presser, workflow_id: str, links: WebAt
) -> PostedCard:
    env = await env_of(sm, settings, presser)
    if env is None:
        return notice(UNAVAILABLE)
    try:
        await service.ensure_on(env)
        workflow = await service.get(env, uuid.UUID(workflow_id))
    except (WorkflowError, ValueError) as err:
        return notice(str(err) if isinstance(err, WorkflowError) else UNAVAILABLE)
    web = await links(presser.tenant_id, presser.channel_id, presser.thread_id)
    return workflow_card(workflow, web)


# ---------- following run cards ----------


#: Edits a run card: the run's tenant, where the card is, and the card to show.
CardEditor = Callable[[uuid.UUID, ChatPlace, PostedCard], Awaitable[None]]
#: Send a card to one person privately: `(workspace, chat user id, card)`, where it went.
CardSender = Callable[[uuid.UUID, str, PostedCard], Awaitable[ChatPlace | None]]


async def post_request(
    env: Env,
    request_id: uuid.UUID,
    web: TenantLinks | None,
    post: Callable[[PostedCard], Awaitable[ChatPlace]],
    *,
    direct: bool,
) -> None:
    """Put a pending request's card where someone who may decide it asked for it in chat
    (`direct`: their DM), so their own press decides it, never text the agent read. The
    outcome follower edits it like the others."""
    async with env.sm() as session:
        request, _ = await service.request_of(session, env, request_id)
        (requester,) = await views.names_of(
            session, request.tenant_id, [request.requested_by_account_id]
        )
    place = await post(request_card(request, requester, web))
    async with env.sm.begin() as session:
        to = {"to": str(env.who.account_id)} if direct else {}
        await publish_requests.add_cards(session, request.id, [place.ref() | to])


async def _outcome(
    sm: Sessions,
    request: PublishRequestRow,
    links: WebAt,
    *,
    requester: bool = False,
    own: bool = False,
    stop: CardButton | None = None,
) -> PostedCard:
    async with sm() as session:
        (decider,) = await views.names_of(
            session, request.tenant_id, [request.decided_by_account_id]
        )
    web = await links(request.tenant_id, None, None)
    return outcome_card(request, decider, web, requester=requester, own=own, stop=stop)


async def follow_requests(
    sm: Sessions,
    settings: Settings,
    *,
    platform: str,
    send: CardSender,
    edit: CardEditor,
    links: WebAt,
    now: datetime,
) -> int:
    """Send each new publish request's card to those who may decide it (`publish_asks.recipients`);
    show each decision, or that a newer request replaced it, on every card, wherever it was
    decided. The person whose agent asked gets another's decision by private message
    (`views.requester_dm`) unless they turned answers off. Each private message ends with
    "Stop these". A request whose round fails is tried again next round, and
    the others go on."""
    async with sm.begin() as session:
        fresh = await publish_requests.claim_uncarded(session, platform=platform)
        decided = await publish_requests.claim_untold(session, platform=platform, now=now)
    moved = 0
    for request in fresh:
        work = _send_request(sm, settings, request, send, links)
        moved += await _isolated(sm, request, "cards", work)
    for request in decided:
        work = _tell_outcome(sm, settings, request, edit, send, links)
        moved += await _isolated(sm, request, "told_at", work)
    return moved


async def _isolated(
    sm: Sessions,
    request: PublishRequestRow,
    claim: Literal["cards", "told_at"],
    work: Awaitable[int],
) -> int:
    """One request's round; a failure gives its claim back and never stops the others."""
    try:
        return await work
    except Exception as err:
        # Boundary: chat APIs and reads; the next round tries this request again.
        log.warning(
            "workflow.request_round_failed", request_id=str(request.id), error=type(err).__name__
        )
        async with sm.begin() as session:
            await publish_requests.unclaim(session, request.id, claim)
        return 0


async def _send_request(
    sm: Sessions, settings: Settings, request: PublishRequestRow, send: CardSender, links: WebAt
) -> int:
    async with sm() as session:
        people = await publish_asks.recipients(session, settings, request)
        (requester,) = await views.names_of(
            session, request.tenant_id, [request.requested_by_account_id]
        )
    web = await links(request.tenant_id, None, None)
    places: list[dict[str, str]] = []
    for person, kind in people:
        card = request_card(request, requester, web, stop=stop_button(request.tenant_id, kind))
        try:
            place = await send(request.tenant_id, person.user, card)
        except Exception as err:
            # Boundary: a chat API call; the request still waits in the web inbox.
            log.warning("workflow.request_card_failed", error=type(err).__name__)
            continue
        places += [place.ref() | {"to": str(person.account_id)}] if place else []
    async with sm.begin() as session:
        await publish_requests.add_cards(session, request.id, places)
    return len(places)


def _own(request: PublishRequestRow, ref: Mapping[str, Any]) -> bool:
    """Whether the card at `ref` is in the DM of the person who decided the request."""
    decider = request.decided_by_account_id
    return decider is not None and ref.get("to") == str(decider)


def _own_here(request: PublishRequestRow, place: ChatPlace) -> bool:
    return any(_own(request, ref) and ChatPlace.of(ref) == place for ref in request.cards or [])


async def _tell_outcome(
    sm: Sessions,
    settings: Settings,
    request: PublishRequestRow,
    edit: CardEditor,
    send: CardSender,
    links: WebAt,
) -> int:
    card = await _outcome(sm, request, links)
    told = 0
    asker = request.requested_by_account_id
    if request.status != "replaced" and request.decided_by_account_id != asker:
        async with sm() as session:
            user = await views.requester_dm(
                session,
                settings.direct_message_policies,
                request.tenant_id,
                asker,
            )
            if not await messages.wants(session, asker, "routines"):
                user = None
        try:
            if user is not None:
                stop = stop_button(request.tenant_id, "routines")
                private = await _outcome(sm, request, links, requester=True, stop=stop)
                if await send(request.tenant_id, user, private) is not None:
                    told += 1
        except Exception as err:
            # Boundary: a chat API call; the workflow still shows the answer.
            log.warning("workflow.request_answer_failed", error=type(err).__name__)
    for ref in request.cards or []:
        try:
            shown = await _outcome(sm, request, links, own=True) if _own(request, ref) else card
            await edit(request.tenant_id, ChatPlace.of(ref), shown)
        except Exception as err:
            # Boundary: a chat API call; a card left behind still refuses a second press.
            log.warning("workflow.request_outcome_failed", error=type(err).__name__)
            continue
        told += 1
    return told


async def follow_cards(
    sm: Sessions,
    *,
    platform: str,
    edit: CardEditor,
    links: WebAt,
    seen: dict[uuid.UUID, tuple[str, datetime]],
    now: datetime,
) -> int:
    """Edit each chat-started run's card when it changed and was not edited in `EDIT_EVERY`.

    `seen` is the caller's memory between rounds; a fresh one edits every card once."""
    async with sm() as session:
        rows = await runs_store.carded_runs(
            session,
            platform=platform,
            ended_after=now - FOLLOW_FOR,
            started_after=now - timedelta(days=1),
        )
    edited = 0
    for row in rows:
        last = seen.get(row.id)
        if last is not None and now - last[1] < EDIT_EVERY:
            continue
        place = ChatPlace.of(row.triggered_by["card"])
        card = await run_card_of(sm, row.id, links, place.channel_id, place.thread_id)
        if card is None:
            continue
        key = hashlib.sha256(card.model_dump_json().encode()).hexdigest()
        if last is not None and last[0] == key:
            continue
        try:
            await edit(row.tenant_id, place, card)
        except Exception as err:
            # Boundary: a chat API call; the next round tries again.
            log.warning(
                "workflow.run_card_edit_failed", run_id=str(row.id), error=type(err).__name__
            )
            continue
        seen[row.id] = (key, now)
        edited += 1
    for gone in set(seen) - {row.id for row in rows}:
        del seen[gone]
    return edited


def follower(
    sm: Sessions,
    settings: Settings,
    *,
    platform: str,
    send: CardSender,
    edit: CardEditor,
    links: WebAt,
) -> Callable[[], Awaitable[int]]:
    """One round of `follow_cards`, with its own memory, and of `follow_requests`, for the
    delivery poller."""
    seen: dict[uuid.UUID, tuple[str, datetime]] = {}

    async def once() -> int:
        now = datetime.now(UTC)
        runs = await follow_cards(sm, platform=platform, edit=edit, links=links, seen=seen, now=now)
        return runs + await follow_requests(
            sm, settings, platform=platform, send=send, edit=edit, links=links, now=now
        )

    return once
