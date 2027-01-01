"""Validate a workflow spec: errors block publish, warnings show on review, plus the grants
the version needs and each step's Rule of Two classes.

Pure: the caller passes what the editor's agents can call (`Catalog`), or None to skip the
agent and tool checks. The canvas runs a subset of these rules (`spec.ts validate`); the
codes it shares are listed in the shared fixtures
(`web/src/modules/workflows/fixtures/validation.json`), which both test suites read.
"""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from collections.abc import Collection, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Final, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from daimon.core.billing_panel import fmt_usd
from daimon.core.constants import AGENT_SKILL_CAP
from daimon.core.continuity.watch_projection import projection_path
from daimon.core.cron import InvalidScheduleError
from daimon.core.daimon_actions import DAIMON_ACTIONS_SERVER, daimon_action
from daimon.core.delivery import PLATFORM_LIMITS, PlatformLimits
from daimon.core.own_tools import ACTION_STEP_TOOLS
from daimon.core.pricing import MODEL_PRICING
from daimon.core.tool_safety import DAIMON_SERVER_NAME, is_daimon_server
from daimon.core.workflows.clock import next_slot
from daimon.core.workflows.delivery import CHANNEL_ID, MAX_FILES
from daimon.core.workflows.engine import DEFAULT_MAX_STEPS, DEFAULT_MAX_VISITS, resolve_inputs
from daimon.core.workflows.expressions import (
    NAMESPACES,
    ExpressionError,
    Ref,
    call_problems,
    calls,
    check_template,
    expression_refs,
    expressions_in,
    identifiers,
    is_single_expression,
    template_refs,
)
from daimon.core.workflows.graph import (
    Template,
    ancestors,
    back_edges,
    edges_of,
    guaranteed,
    reachable,
    spec_templates,
    templates_of,
)
from daimon.core.workflows.lanes import FRESH, agent_of, lane_skills
from daimon.core.workflows.people import names_person
from daimon.core.workflows.signed_step import signed_tools, tools_problem
from daimon.core.workflows.spec import (
    MACHINE_TRIGGERS,
    MAX_AGENT_TIMEOUT,
    MAX_CODE_TIMEOUT,
    MAX_DEADLINE,
    ActionNode,
    AgentNode,
    AnyNode,
    ApprovalNode,
    ArgRule,
    BranchNode,
    CallTrigger,
    CodeNode,
    Deliver,
    EventTrigger,
    FinishNode,
    ForEachNode,
    MentionTrigger,
    MessageTrigger,
    PollTrigger,
    PostNode,
    ScheduleTrigger,
    SchemaField,
    Spec,
    TransformNode,
    WaitNode,
    WebhookTrigger,
    WorkflowNode,
    WriteScope,
    as_declared,
    business_days,
    can_spend,
    containment,
    node_hash,
    parse_duration,
    parse_spec,
    private_steps,
    reads_private,
)
from daimon.core.workflows.taint import (
    NOT_CONNECTED,
    Catalog,
    data_tools,
    named_tools,
    node_scopes,
    node_writes,
    offers,
    step_tools,
    tainted_steps,
    tool_label,
    tool_writes,
    waiver_of,
)
from daimon.core.workflows.tool_declarations import CONTAINED_TOOLS, own_tool, tools_fit
from daimon.core.workflows.unattended import (
    bound_by,
    company_tools,
    other_tools_of,
    preapproved,
    unset_rule,
)
from pydantic import BaseModel, JsonValue, ValidationError

DEFAULT_RUN_BUDGET_USD: Final = 5.0
#: A For each running agents this many at once earns a cost warning.
_COSTLY_CONCURRENCY: Final = 5
#: The only event source that fires: a finished run of that workflow.
_EVENT_SOURCE: Final = re.compile(r"workflow:[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")
_BAD_EVENT_SOURCE: Final = (
    "An event source is a workflow, as `workflow:<id>`; other events never arrive. "
    "Use a webhook trigger for outside events"
)
_BAD_WAIT_SOURCE: Final = (
    "A wait's event is another workflow's run (`workflow:<id>`), a delivery to one of this "
    "workflow's webhook triggers (`trigger:<id>`) or `callback`"
)
_STEP_PARTS: Final = frozenset(
    {"output", "summary", "route", "status", "files", "visits", "posted"}
)
#: What a private step still shows every expression (`engine.expression_context`).
_OPEN_PARTS: Final = frozenset({"route", "status", "visits", "posted"})
_PRIVATE_OUTPUT: Final = (
    "Step {step} uses personal memory, so only a post to the person it runs as can use its result"
)
#: Where an agent works: home, origin, or a channel or thread id; never a person or a template.
_NOT_A_PLACE: Final = re.compile(r"\s*|owner|run_as|person:.*|.*\$\{\{.*")
_ROOTS: Final[dict[str, frozenset[str]]] = {
    "node": frozenset({"inputs", "trigger", "steps", "run", "workflow"}),
    "item": frozenset({"inputs", "trigger", "steps", "run", "workflow", "item", "index"}),
    "event": frozenset({"inputs", "trigger", "steps", "run", "workflow", "event"}),
    "payload": frozenset({"payload", "trigger"}),
    "run": frozenset({"inputs", "trigger", "run", "workflow"}),
    "mention": frozenset({"message", "thread", "trigger"}),
    "poll": frozenset({"item", "trigger"}),
    "result": frozenset({"inputs", "trigger", "steps", "run", "workflow", "result"}),
    "card": frozenset({"inputs", "trigger", "steps", "run", "workflow"}),
}
#: Steps that make no files: a `steps.<id>.files` read from one is always empty.
_NO_FILES: Final = frozenset({"transform", "branch", "wait", "post", "finish"})
#: Step kinds a failure can retry; others never fail in a way that retries.
_RETRIED: Final = frozenset({"agent", "code", "action", "post"})
_OUTPUTS_PATH: Final = re.compile(r"(?<!/mnt/session/)(?<![\w-])outputs/")
_MOVING: Final = frozenset({("workflow", "state"), ("workflow", "last_run")})
#: The daily limit of a trigger that names none (`triggers.DEFAULT_SPEND_CAP_USD`).
_DEFAULT_SPEND_CAP_USD: Final = 20.0
#: A run's deadline when the spec names none (`runs.DEFAULT_DEADLINE`).
_DEFAULT_DEADLINE: Final = timedelta(days=7)
#: How many workflows deep a call chain may go (`runs.MAX_CHAIN_DEPTH`).
_MAX_CHAIN_DEPTH: Final = 3
#: The time to look for cron slots from, and to try samples at, when no `now` is given.
_SOME_DAY: Final = datetime(2026, 1, 1, tzinfo=UTC)
_POLL_EVERY: Final = (timedelta(minutes=1), timedelta(days=1))
#: Names a Post, Finish or agent place takes besides a channel or thread id.
_PLACE_WORDS: Final = frozenset({"home", "origin", "owner", "run_as"})
#: An extra direct message: owner, run_as, a person or a template.
_DM: Final = re.compile(r"owner|run_as|person:\S.*|\$\{\{.+\}\}")
_MENTION: Final = re.compile(r"(person|role):\S.*|\$\{\{.+\}\}")

#: Triggers whose `inputs` map what started the run.
_Mapped = WebhookTrigger | EventTrigger | MentionTrigger | MessageTrigger | PollTrigger
Severity = Literal["error", "warning"]
RuleClass = Literal["U", "S", "W"]
GrantKind = Literal[
    "unattended_write",
    "builtins",
    "code_network",
    "unverified_webhook",
    "budget_over_default",
    "untrusted_waiver",
    "scoped_write",
    "sealed",
]
#: What its maker approves when untrusted data reaches a step that writes, with no waiver.
OUTSIDE_GRANT: Final = "Outside input can steer what it writes"
#: What its maker approves when a workflow is sealed.
SEALED_GRANT: Final = "Only the owner sees what its runs read and made"


class Problem(BaseModel):
    severity: Severity
    code: str
    message: str
    node: str | None = None


class Grant(BaseModel):
    kind: GrantKind
    node: str | None = None
    detail: str
    #: A workflow-wide waiver's digest of its reason and the tainted writers it lets through.
    pin: str | None = None


class Validation(BaseModel):
    errors: list[Problem]
    warnings: list[Problem]
    grants: list[Grant]
    classes: dict[str, list[RuleClass]]


class Caps(BaseModel):
    """What a deployment holds a run's limits to; None for a cap that is not known."""

    max_steps: int | None = None
    max_run_budget_usd: float | None = None
    max_deadline_days: int | None = None
    max_active_runs: int | None = None
    #: How many days finished runs are kept.
    retention_days: int | None = None


class _Report:
    def __init__(self) -> None:
        self.errors: list[Problem] = []
        self.warnings: list[Problem] = []
        #: The called workflows' specs by id, for reads of their output.
        self.children: Mapping[str, Spec] = {}
        #: The steps, as (id, hash), that need no `contained` (`validate_spec`).
        self.published: Collection[tuple[str, str]] = ()

    def error(self, code: str, message: str, node: str | None = None) -> None:
        problem = Problem(severity="error", code=code, message=message, node=node)
        if problem not in self.errors:
            self.errors.append(problem)

    def warn(self, code: str, message: str, node: str | None = None) -> None:
        problem = Problem(severity="warning", code=code, message=message, node=node)
        if problem not in self.warnings:
            self.warnings.append(problem)


def validate_document(
    document: JsonValue,
    catalog: Catalog | None = None,
    *,
    run_budget_usd: float = DEFAULT_RUN_BUDGET_USD,
    now: datetime | None = None,
    platform: str | None = None,
    workflows: Collection[str] | None = None,
    caps: Caps | None = None,
    children: Mapping[str, Spec] | None = None,
    workflow_id: str | None = None,
    published: Collection[tuple[str, str]] = (),
) -> Validation:
    """Validate raw JSON: schema problems first, then `validate_spec`."""
    try:
        spec = parse_spec(document)
    except ValidationError as err:
        report = _Report()
        for e in err.errors():
            loc = [str(x) for x in e["loc"]]
            node = loc[1] if len(loc) > 1 and loc[0] == "nodes" else None
            report.error("schema", f"{'.'.join(loc)}: {e['msg']}", node)
        return Validation(errors=report.errors, warnings=[], grants=[], classes={})
    return validate_spec(
        spec,
        catalog,
        run_budget_usd=run_budget_usd,
        now=now,
        platform=platform,
        workflows=workflows,
        caps=caps,
        children=children,
        workflow_id=workflow_id,
        published=published,
    )


def validate_spec(
    spec: Spec,
    catalog: Catalog | None = None,
    *,
    run_budget_usd: float = DEFAULT_RUN_BUDGET_USD,
    now: datetime | None = None,
    platform: str | None = None,
    workflows: Collection[str] | None = None,
    caps: Caps | None = None,
    children: Mapping[str, Spec] | None = None,
    workflow_id: str | None = None,
    published: Collection[tuple[str, str]] = (),
) -> Validation:
    """`now`, when given, refuses one-time schedules already past; `platform`, channel ids it
    cannot have; `workflows` (this workspace's ids), a called workflow outside them; `caps`,
    the deployment's ceilings, which warn about limits above them; `children`, the specs of
    the workflows it calls (and theirs, down the chain) by id, which its calls are checked
    against, with `workflow_id` its own id for a call back to itself; `published`, the
    steps (id and `node_hash`) some published version held, which need no `contained`."""
    report = _Report()
    report.published = published
    report.children = children or {}
    nodes = spec.nodes
    if spec.start not in nodes:
        report.error("start", f"Start step missing: {spec.start}")
    if not any(isinstance(n, FinishNode) for n in nodes.values()):
        report.error("no_finish", "No Finish step")
    live = reachable(spec)
    sure = guaranteed(spec)
    for node_id, node in nodes.items():
        out = edges_of(node_id, node)
        for e in out:
            if e.target not in nodes:
                report.error("unknown_target", f"Unknown step: {e.target}", node_id)
        if not isinstance(node, FinishNode) and not out:
            report.error("dead_end", "No next step", node_id)
        if node_id not in live:
            report.error("unreachable", "Unreachable", node_id)
        _check_refs(spec, node_id, node, sure.get(node_id), report)
        _check_node(spec, node_id, node, catalog, report)
    for template in spec_templates(spec):
        _check_template(spec, template, None, None, report)
    _check_loops(spec, report)
    _check_paths(spec, report)
    _check_spec(spec, report)
    _check_durations(spec, report)
    _check_triggers(spec, catalog, now, run_budget_usd, report)
    _check_data_tools(spec, catalog, platform, report)
    _check_channels(spec, platform, report)
    _check_platform(spec, platform, report)
    _check_calls(spec, workflows, report)
    _check_children(spec, children or {}, workflow_id, report)
    _check_state(spec, report)
    _check_step_budgets(spec, catalog, report)
    _check_message_inputs(spec, report)
    _check_limits(spec, catalog, run_budget_usd, caps, report)
    _check_samples(spec, now, report)
    tainted = tainted_steps(spec, catalog)
    classes, grants = _classes_and_grants(spec, catalog, tainted, run_budget_usd)
    for node_id, node in nodes.items():
        waived = waiver_of(node) or spec.untrusted_waiver
        # Scoped writes pin their destination, so untrusted input may steer only `free` args.
        unscoped = node_writes(node, catalog)
        if node_id in tainted and unscoped and not bound_by(spec, node_id) and not waived:
            report.warn("rule_of_two", "Untrusted input reaches a write", node_id)
            grants.append(Grant(kind="untrusted_waiver", node=node_id, detail=OUTSIDE_GRANT))
    return Validation(
        errors=report.errors, warnings=report.warnings, grants=grants, classes=classes
    )


def _output_fields(
    node: AnyNode, children: Mapping[str, Spec] | None = None
) -> dict[str, SchemaField] | None:
    """Fields later steps may read from `output`; None when any field may be there."""
    open_ = SchemaField()
    match node:
        case AgentNode() | CodeNode():
            return node.output or {}
        case ActionNode():
            return {k: open_ for k in ("sent", "result", "would_send")}
        case ApprovalNode():
            fixed = ("route", "text", "values", "files", "by", "via")
            return {**{k: open_ for k in fixed}, **(node.form or {})}
        case TransformNode():
            return {k: open_ for k in node.set}
        case PostNode():
            return {k: open_ for k in ("status", "channel", "thread", "message", "link")}
        case WaitNode() if not (node.event or node.poll):
            return {}
        case BranchNode() | ForEachNode():
            return {}
        case WorkflowNode() if (child := (children or {}).get(_called(node) or "")) is not None:
            return _finish_fields(child)
        case _:
            return None


def _required_of(node: AnyNode) -> list[str] | None:
    """The output fields a step must give; None means every one."""
    return node.output_required if isinstance(node, AgentNode | CodeNode) else None


def _optional_part(
    fields: Mapping[str, SchemaField], required: list[str] | None, rest: Sequence[str]
) -> int | None:
    """Where in `rest` a name the schema leaves optional first appears (Q6)."""
    level, needed = fields, required
    for i, name in enumerate(rest):
        if name == "[]":
            continue
        if name not in level:
            return None
        if needed is not None and name not in needed:
            return i
        field = level[name]
        if tuple(rest[i + 1 : i + 2]) == ("[]",) and field.items is not None:
            field = field.items
        level, needed = field.properties or {}, field.required
    return None


def _reach(
    fields: Mapping[str, SchemaField], rest: Sequence[str]
) -> tuple[SchemaField | None, str | None]:
    """Follow `rest` down nested fields: the field reached (None where any value may be)
    and the first name that is not there."""
    if not rest or rest[0] == "[]":
        return None, None
    if rest[0] not in fields:
        return None, rest[0]
    field: SchemaField | None = fields[rest[0]]
    for name in rest[1:]:
        if field is None:
            break
        if name == "[]":
            field = field.items
        elif field.properties is None:
            return None, None
        elif name in field.properties:
            field = field.properties[name]
        else:
            return None, name
    return field, None


def _ref_field(spec: Spec, full: tuple[str, ...]) -> SchemaField | None:
    """The declared field a `inputs.` or `steps.<id>.output.` path ends at, if any."""
    if full[0] == "inputs" and spec.inputs:
        return _reach(spec.inputs.properties, full[1:])[0]
    if full[0] == "steps" and len(full) > 3 and full[2] == "output" and full[1] in spec.nodes:
        fields = _output_fields(spec.nodes[full[1]])
        return None if fields is None else _reach(fields, full[3:])[0]
    return None


def _text_of(full: tuple[str, ...]) -> str:
    return ".".join(full).replace(".[]", "[]")


def _check_template(
    spec: Spec, template: Template, node_id: str | None, sure: set[str] | None, report: _Report
) -> None:
    try:
        check_template(template.text)
        refs = template_refs(template.text)
    except ExpressionError as err:
        report.error("expression", f"{template.field}: {err}", node_id)
        return
    _check_names(spec, template, node_id, report)
    marks = _Guards(refs)
    up = ancestors(spec, node_id) if node_id else set[str]()
    private = private_steps(spec) - {node_id or ""}
    if node_id is not None and reads_private(spec.nodes[node_id]):
        private = frozenset[str]()
    for ref in refs:
        root, rest = ref.path[0], ref.path[1:]
        if root == "steps" and rest and rest[0] in private and not _open_part(rest):
            report.error("private_output", _PRIVATE_OUTPUT.format(step=rest[0]), node_id)
        elif root not in _ROOTS[template.scope]:
            report.error("unknown_ref", f"Not available here: {'.'.join(ref.path)}", node_id)
        elif (
            root == "inputs"
            and rest
            and rest[0] not in (spec.inputs.properties if spec.inputs else {})
        ):
            report.error("unknown_ref", f"Unknown input: {'.'.join(ref.path)}", node_id)
        elif root == "steps" and rest and template.scope == "card":
            if rest[0] not in spec.nodes:  # a card reads any step; one not yet run is null
                report.error("unknown_ref", f"Unknown step: {'.'.join(ref.path)}", node_id)
        elif root == "steps" and rest:
            _check_step_ref(
                spec, ref, node_id, up, sure, ref.guarded or rest[0] in marks.steps, marks, report
            )
        else:
            _check_read(spec, ref, marks, node_id, report)
    if sure is not None:
        for step in sorted(marks.weak):
            if step not in sure and any(
                not r.guarded
                and r.path[:2] == ("steps", step)
                and r.path[2:3] == ("output",)
                and len(r.path) > 3
                for r in refs
            ):
                report.warn(
                    "weak_guard",
                    f"has(steps.{step}) is true even when {step} was skipped or failed; "
                    f"guard a field, as has(steps.{step}.output.<field>), or check its status",
                    node_id,
                )


class _Guards:
    """What `has()` calls in one template cover."""

    def __init__(self, refs: list[Ref]) -> None:
        guards = [r.path for r in refs if r.guarded]
        self.paths = guards
        self.steps = {p[1] for p in guards if p[0] == "steps" and len(p) > 1}
        strong = {p[1] for p in guards if p[0] == "steps" and len(p) > 3 and p[2] == "output"}
        checked = {
            r.path[1]
            for r in refs
            if not r.guarded and r.path[0] == "steps" and r.path[2:3] in (("status",), ("route",))
        }
        self.weak = self.steps - strong - checked

    def covers(self, point: tuple[str, ...]) -> bool:
        return any(p[: len(point)] == point for p in self.paths)


def _check_read(spec: Spec, ref: Ref, marks: _Guards, node_id: str | None, report: _Report) -> None:
    """Reads that fail when nothing is there: an optional input, a state key, the last run."""
    if ref.guarded:
        return
    path = ref.path
    text = ".".join(path)
    if path[0] == "inputs" and len(path) > 1 and spec.inputs:
        schema = spec.inputs
        if _reach(schema.properties, ref.full[1:] or path[1:])[1]:
            report.error("unknown_ref", f"Unknown input: {_text_of(ref.full or path)}", node_id)
        optional = (
            path[1] not in (schema.required or []) and schema.properties[path[1]].default is None
        )
        if optional and not marks.covers(path[:2]):
            report.error(
                "optional_ref",
                f"{text} is optional and may be empty; guard it with has() or list it as required",
                node_id,
            )
    elif path[:2] in (("workflow", "state"), ("workflow", "last_run")) and len(path) > 2:
        if not marks.covers(path[:3]):
            what = "saved state" if path[1] == "state" else "the last run"
            report.error(
                "unguarded_state",
                f"{text} is empty until {what} has it; guard it with has()",
                node_id,
            )


def _check_names(spec: Spec, template: Template, node_id: str | None, report: _Report) -> None:
    """Names an expression starts from must exist where it runs: a namespace the scope
    offers, or the `as` name of the For each whose item it is. Calls must be known ones."""
    node = spec.nodes.get(node_id or "")
    own = node.as_ if isinstance(node, ForEachNode) and template.scope == "item" else None
    loops = {n.as_ for n in spec.nodes.values() if isinstance(n, ForEachNode) and n.as_}
    for source in expressions_in(template.text):
        for name in identifiers(source):
            if name in NAMESPACES or name == own:
                continue
            where = (
                "is only available inside the For each that names it"
                if name in loops
                else "is not something an expression can read"
            )
            report.error("unknown_name", f"{template.field}: {name} {where}", node_id)
        for problem in call_problems(source):
            report.error("unknown_function", f"{template.field}: {problem}", node_id)


def _open_part(rest: tuple[str, ...]) -> bool:
    return len(rest) > 1 and rest[1] in _OPEN_PARTS


def _check_step_ref(
    spec: Spec,
    ref: Ref,
    node_id: str | None,
    up: set[str],
    sure: set[str] | None,
    guarded: bool,
    marks: _Guards,
    report: _Report,
) -> None:
    path = ref.path
    text = _text_of(ref.full or path)
    step = path[1]
    if step not in spec.nodes:
        report.error("unknown_ref", f"Unknown step: {text}", node_id)
        return
    if step not in up:
        report.error("not_upstream", f"Not upstream: {text}", node_id)
        return
    if len(path) > 2 and path[2] not in _STEP_PARTS:
        report.error("unknown_ref", f"Unknown field: {text}", node_id)
    fields = _output_fields(spec.nodes[step], report.children)
    full = ref.full or path
    if len(full) > 3 and full[2] == "output" and fields is not None and _reach(fields, full[3:])[1]:
        report.error("unknown_ref", f"Unknown field: {text}", node_id)
    elif fields is not None and not ref.guarded and len(full) > 3 and full[2] == "output":
        at = _optional_part(fields, _required_of(spec.nodes[step]), full[3:])
        point = full[: 4 + at] if at is not None else ()
        if "[]" in point:
            point = point[: point.index("[]")]
        if at is not None and not marks.covers(point):
            report.error(
                "optional_ref",
                f"{_text_of(point)} is optional and may be left out; guard it with has() "
                "or list it as required",
                node_id,
            )
    in_loop = node_id is not None and node_id in ancestors(spec, step)
    if sure is not None and not guarded and step not in sure and not in_loop:
        report.error("unguarded_ref", f"{text} may not have run; guard it with has()", node_id)


def _check_refs(
    spec: Spec, node_id: str, node: AnyNode, sure: set[str] | None, report: _Report
) -> None:
    for template in templates_of(node):
        _check_template(spec, template, node_id, sure, report)
    if isinstance(node, BranchNode):
        for case in node.cases:
            if not is_single_expression(case.when):
                report.error("expression", "A condition is one ${{ }} expression", node_id)
            else:
                _check_when(spec, case.when, node_id, report)
        if node.else_ is None:
            report.warn(
                "no_else",
                "No else: a run where no case holds fails; add an else to take that way",
                node_id,
            )
    if isinstance(node, AgentNode | ForEachNode):
        agent = node.do if isinstance(node, ForEachNode) else node
        if isinstance(agent, AgentNode) and expressions_in(agent.instructions):
            report.warn(
                "instructions_expression",
                "Instructions are sent as written, so ${{ }} stays as text; use inputs",
                node_id,
            )


def _check_when(spec: Spec, when: str, node_id: str, report: _Report) -> None:
    """A condition that is just a value the spec types as something but true or false."""
    source = expressions_in(when)[0]
    try:
        refs = expression_refs(source)
    except ExpressionError:
        return
    if len(refs) != 1 or ".".join(refs[0].full or refs[0].path) != source:
        return
    field = _ref_field(spec, refs[0].full or refs[0].path)
    if field is not None and field.type not in (None, "boolean"):
        report.error(
            "when_not_boolean",
            f"{source} is a {field.type}, not true or false; compare it, as {source} == ...",
            node_id,
        )


def _check_node(
    spec: Spec, node_id: str, node: AnyNode, catalog: Catalog | None, report: _Report
) -> None:
    retry = getattr(node, "retry", None)
    if retry is not None and node.kind not in _RETRIED:
        report.warn(
            "retry_ignored",
            f"A {node.kind} step never retries, so its retry setting does nothing",
            node_id,
        )
    if isinstance(node, CodeNode) and _OUTPUTS_PATH.search(node.source):
        report.warn(
            "relative_outputs",
            "Files the code writes are kept only under /mnt/session/outputs",
            node_id,
        )
    own = node.do if isinstance(node, ForEachNode) else node
    if isinstance(own, AgentNode | CodeNode) and own.output_required is not None:
        absent = sorted(set(own.output_required) - set(own.output or {}))
        if absent:
            report.error(
                "output_required",
                f"Required output {'field' if len(absent) == 1 else 'fields'} not in the "
                f"output: {', '.join(absent)}",
                node_id,
            )
    match node:
        case AgentNode():
            _check_agent(spec, node_id, node, catalog, report)
            if _longer(node.timeout, MAX_AGENT_TIMEOUT):
                report.error("limit", "An agent step runs at most 45 minutes", node_id)
        case CodeNode() if _longer(node.timeout, MAX_CODE_TIMEOUT):
            report.error("limit", "A code step runs at most 60 minutes", node_id)
        case ActionNode():
            _check_action(spec, node_id, node, catalog, report)
        case ApprovalNode():
            _check_approval(spec, node_id, node, report)
        case ForEachNode():
            inner = node.do
            if node.budget_usd is not None:
                report.error(
                    "for_each_budget",
                    "A For each has no budget of its own; give the step it runs one",
                    node_id,
                )
            # A contained step's result is what its ending tool stores, never an output.
            contained = containment(inner) is not None
            if isinstance(inner, AgentNode) and not inner.output and not contained:
                report.error(
                    "for_each_output", "An agent run for each item needs an output", node_id
                )
            routed = not isinstance(inner, ApprovalNode) and getattr(inner, "routes", None)
            if inner.next or inner.on_error or inner.on_max_visits or routed:
                report.error("do_edges", "The step run for each item has no next steps", node_id)
            if isinstance(inner, ApprovalNode):
                _check_approval(spec, node_id, inner, report, item=True)
            if isinstance(inner, AgentNode):
                _check_agent(spec, node_id, inner, catalog, report)
            if isinstance(inner, ActionNode):
                if inner.tool.rpartition("/")[0] == DAIMON_ACTIONS_SERVER:
                    # It acts on the whole run, so once per item would repeat it.
                    message = f"{tool_label(inner.tool)} runs once per run, not per item"
                    report.error("action_per_item", message, node_id)
                _check_action(spec, node_id, inner, catalog, report)
            if isinstance(inner, PostNode):
                _check_post(spec, node_id, inner, catalog, report)
            if (node.concurrency or 1) > _COSTLY_CONCURRENCY and isinstance(inner, AgentNode):
                report.warn("cost", "Agent per item, high concurrency", node_id)
        case WaitNode():
            if node.until and not expressions_in(node.until) and not _is_time(node.until):
                report.error("bad_until", f"{node.until} is not a date and time", node_id)
            if node.event and not _wait_source(spec, node.event.source):
                report.error("bad_event_source", _BAD_WAIT_SOURCE, node_id)
            if node.poll:
                poll = node.poll
                _check_poll(node_id, poll.agent, poll.tool, poll.every, catalog, report)
        case FinishNode() if node.deliver:
            _check_deliver(spec, node_id, node.deliver, report)
        case PostNode():
            _check_post(spec, node_id, node, catalog, report)
        case _:
            pass


def _is_time(text: str) -> bool:
    try:
        datetime.fromisoformat(text)
    except ValueError:
        return False
    return True


def _floor(duration: str) -> timedelta:
    """The shortest a duration can last. Business days run from Monday as the weekend
    allows least: `Nbd` is N weekdays plus two weekend days for each full five."""
    days = business_days(duration)
    return parse_duration(duration) if days is None else timedelta(days=days + 2 * (days // 5))


def _longer(duration: str | None, limit: timedelta) -> bool:
    if not duration or business_days(duration) is not None:
        return False
    return parse_duration(duration) > limit


def _uncallable(
    catalog: Catalog, agent: str | None, tool: str, *, contained: bool = False
) -> str | None:
    """Why a step of `agent` can't call the tool, in words; None when it can. What the agent's
    company data server keeps for contained steps (`step_tools`) is theirs alone, whether or not
    anyone ever listed the server."""
    kept = tool in step_tools(catalog, agent)
    if kept and not contained:
        return f"Only a contained step can use {tool_label(tool)}"
    if kept or offers(catalog.tools if agent is None else catalog.agents[agent], tool):
        return None
    return f"{agent} cannot call {tool}" if agent else f"Unknown tool: {tool}"


def _check_action(
    spec: Spec, node_id: str, node: ActionNode, catalog: Catalog | None, report: _Report
) -> None:
    agent = agent_of(spec, node)
    server, _, name = node.tool.rpartition("/")
    if server == DAIMON_ACTIONS_SERVER:
        # Daimon runs it: no agent, server or catalog is involved, and it takes no arguments.
        if daimon_action(server, name) is None:
            report.error("unknown_tool", f"Unknown tool: {node.tool}", node_id)
        elif node.args:
            message = f"{tool_label(node.tool)} takes no arguments"
            report.error("action_args", message, node_id)
        elif node.idempotent is not None:
            # Whether it may run again is the action's own fact, not the author's.
            message = f"Daimon decides whether {tool_label(node.tool)} may run again"
            report.error("action_idempotent", message, node_id)
        elif node.writes_to:
            # A scope matches arguments; an action takes none, so no scope could allow it.
            message = f"{tool_label(node.tool)} takes no scoped writes"
            report.error("action_scope", message, node_id)
        elif catalog is not None and agent is not None and agent not in catalog.agents:
            report.error("unknown_agent", f"Unknown agent: {agent}", node_id)
    elif server == DAIMON_SERVER_NAME:
        if name not in ACTION_STEP_TOOLS:
            listed = ", ".join(sorted(ACTION_STEP_TOOLS))
            message = f"Unknown tool: {node.tool}. Of Daimon's own, an Action calls {listed}"
            report.error("unknown_tool", message, node_id)
        elif catalog is not None and agent is not None and agent not in catalog.agents:
            report.error("unknown_agent", f"Unknown agent: {agent}", node_id)
    elif agent is None and node.tool in data_tools(catalog):
        # The version keeps a named agent's tools, which each read is checked by.
        message = f"Set defaults.agent, the agent that {tool_label(node.tool)} is used with"
        report.error("no_agent", message, node_id)
    elif catalog is not None and agent is not None and agent not in catalog.agents:
        report.error("unknown_agent", f"Unknown agent: {agent}", node_id)
    elif catalog is not None and not _connects(catalog, agent, node.tool):
        report.error("not_connected", NOT_CONNECTED.format(server=server), node_id)
    elif catalog is not None and server in catalog.duplicate_servers.get(
        agent or catalog.default_agent or "", ()
    ):
        message = f"The agent has two servers named {server}, so no call can pick one"
        report.error("duplicate_server", message, node_id)
    elif catalog is not None and (message := _uncallable(catalog, agent, node.tool)):
        report.error("unknown_tool", message, node_id)
    elif catalog is not None:
        if agent is not None:
            bound = bool(bound_by(spec, node_id))
            _check_rules(node_id, agent, node, catalog, report, bound=bound)
        _check_live(node_id, node, catalog, report)
    if any(s.tool != node.tool for s in node.writes_to or []):
        report.error("scope_tool", "A scoped write names a tool this Action does not call", node_id)
    _check_scopes(node_id, node, catalog, report)


def _check_live(node_id: str, node: ActionNode, catalog: Catalog, report: _Report) -> None:
    """The tool as its server lists it now: still there, signed in, and literal arguments
    its input schema accepts (a templated value is checked only for being present)."""
    if catalog.live_tools is not None and node.tool not in catalog.live_tools:
        report.error("tool_not_live", f"{tool_label(node.tool)} is not offered now", node_id)
    if (server := node.tool.rpartition("/")[0]) in catalog.needs_sign_in:
        report.warn("no_sign_in", f"No sign-in for {server} to run as", node_id)
    schema = catalog.tool_inputs.get(node.tool)
    if schema is None:
        return
    args = node.args or {}
    props = schema.get("properties")
    props = props if isinstance(props, dict) else {}
    required = schema.get("required")
    for name in required if isinstance(required, list) else []:
        if isinstance(name, str) and name not in args:
            report.error("bad_args", f"{tool_label(node.tool)} needs {name}", node_id)
    for name, value in args.items():
        field = props.get(name)
        if field is None and props and schema.get("additionalProperties") is False:
            report.error("bad_args", f"{tool_label(node.tool)} has no {name}", node_id)
        elif isinstance(field, dict) and not _fits(value, field):
            report.error(
                "bad_args", f"{name} is not the type {tool_label(node.tool)} takes", node_id
            )


_JSON_TYPES: dict[str, tuple[type, ...]] = {
    "string": (str,),
    "integer": (int,),
    "number": (int, float),
    "boolean": (bool,),
    "array": (list,),
    "object": (dict,),
}


def _fits(value: JsonValue, field: dict[str, JsonValue]) -> bool:
    """A literal value fits a property's `type` and `enum`; a template always does."""
    if isinstance(value, str) and expressions_in(value):
        return True
    kind = field.get("type")
    wrong = isinstance(value, bool) != (kind == "boolean")
    if (
        isinstance(kind, str)
        and kind in _JSON_TYPES
        and (wrong or not isinstance(value, _JSON_TYPES[kind]))
    ):
        return False
    enum = field.get("enum")
    return not isinstance(enum, list) or value in enum


def _connects(catalog: Catalog, agent: str | None, tool: str) -> bool:
    """The agent an Action calls with (the default one when it names none) has the tool's
    server, as the run looks it up; true when the catalog cannot tell which agent that is."""
    agent = agent or catalog.default_agent
    if agent is None or agent not in catalog.agents:
        return True
    server = tool.rpartition("/")[0]
    return any(t.rpartition("/")[0] == server for t in catalog.agents[agent])


def _check_scopes(
    node_id: str, node: AgentNode | ActionNode, catalog: Catalog | None, report: _Report
) -> None:
    for scope in node.writes_to or []:
        if not scope.where:
            report.error("scope_unbounded", f"{scope.tool} needs at least one where rule", node_id)
        for free in scope.free or []:
            if any(p == free or p.startswith(f"{free}.") for p in scope.where):
                report.error("scope_free", f"{free} is free but holds a limited value", node_id)
        for rule in scope.where.values():
            # A template could carry untrusted text into the allowlist.
            fixed = [*(rule.in_ or []), *(rule.prefix or []), *(rule.domains or [])]
            if any(isinstance(x, str) and expressions_in(x) for x in fixed):
                report.error("scope_literal", "Allowed values are fixed text", node_id)
            # "" matches every string.
            if "" in fixed:
                report.error("scope_empty", "An allowed value cannot be empty", node_id)
            if rule.created_by and not _is_path(rule.created_by.id):
                report.error("scope_path", f"Not a path: {rule.created_by.id}", node_id)
            if rule.created_by and not tool_writes(rule.created_by.tool, catalog):
                report.error(
                    "scope_created_by",
                    f"{rule.created_by.tool} is not a write tool, so it makes nothing",
                    node_id,
                )


def _rule_text(rule: ArgRule) -> str:
    parts = [
        *(f"is {_plain(x)}" for x in rule.in_ or []),
        *(f"starts with {x}" for x in rule.prefix or []),
        *(f"is an address at {x}" for x in rule.domains or []),
        *([f"was made by this run with {rule.created_by.tool}"] if rule.created_by else []),
    ]
    return " or ".join(parts)


def _plain(value: str | int | float | bool) -> str:
    return value if isinstance(value, str) else json.dumps(value)


def scope_text(scope: WriteScope) -> str:
    """What a reviewer approves for a scoped write, in plain words: the tool, each limited
    argument, and the arguments left free to carry any text."""
    limits = "; ".join(f"{path} {_rule_text(rule)}" for path, rule in scope.where.items())
    free = f" Any text in {', '.join(scope.free)}." if scope.free else ""
    return f"{scope.tool}: {limits}.{free}"


def _is_path(text: str) -> bool:
    try:
        projection_path(text)
    except ValueError:
        return False
    return True


def _check_deliver(spec: Spec, node_id: str, deliver: Deliver, report: _Report) -> None:
    if deliver.to == "home" and spec.home is None:
        report.error("no_home", "Delivery to home needs a home channel", node_id)
    if deliver.react is not None:
        _check_react(spec, node_id, deliver, report)
    elif deliver.to == "origin" and spec.home is None:
        report.warn("no_home", "A run that no chat message started delivers home", node_id)
    for target in deliver.also or []:
        if not _DM.fullmatch(target):
            report.error("bad_target", f"Not a person: {target}", node_id)
    for target in deliver.mention or []:
        if not _MENTION.fullmatch(target):
            report.error("bad_target", f"Not a person or a role: {target}", node_id)
    for target in [*(deliver.also or []), *(deliver.mention or [])]:
        _check_person(target, node_id, report)
    _check_files(spec, node_id, deliver.files, report)
    _check_templated(spec, node_id, deliver, report)
    if isinstance(deliver.files, list) and len(deliver.files) > MAX_FILES:
        report.warn("too_many_files", f"A post carries at most {MAX_FILES} files", node_id)


def _check_react(spec: Spec, node_id: str, deliver: Deliver, report: _Report) -> None:
    """A reaction goes on the message that started the run, and is all the step does."""
    others = {"message", "files", "thread", "also", "mention", "as_agent"}
    if deliver.to != "origin" or deliver.model_dump(include=others, exclude_none=True):
        report.error("react_shape", "A reaction goes to origin and carries nothing else", node_id)
    if not any(isinstance(t, MentionTrigger | MessageTrigger) for t in spec.triggers or []):
        report.error(
            "react_no_message",
            "A reaction needs a mention or message trigger: it goes on that message",
            node_id,
        )


def _check_templated(spec: Spec, node_id: str, deliver: Deliver, report: _Report) -> None:
    """A templated address lands only where `delivery.address` lets it: a templated mention
    must be listed in destinations, or the post is refused (D4, D5). A templated person in
    `to` or `also` may also be one this run's asks DM."""
    listed = spec.destinations or []
    people = [d for d in listed if d.startswith(("person:", "role:"))]
    if any(expressions_in(m) for m in deliver.mention or []) and not people:
        report.error(
            "unlisted_target",
            "A templated mention needs the people or roles it may name in destinations",
            node_id,
        )
    person_to = deliver.to.startswith("person:")
    if expressions_in(deliver.to) and not person_to and len(people) == len(listed):
        report.warn(
            "unlisted_target",
            "A templated to reaches only home, origin, this run's threads or a channel in "
            "destinations, and destinations lists none",
            node_id,
        )
    named = [*(deliver.also or []), *([deliver.to] if person_to else [])]
    if any(expressions_in(a) for a in named) and not people and not _asks_by_dm(spec):
        report.warn(
            "unlisted_target",
            "A templated person in to or also reaches only owner, run_as, a person in "
            "destinations or a person an ask DMs, and this workflow has neither",
            node_id,
        )


def _asks_by_dm(spec: Spec) -> bool:
    """An approval or an agent's review DMs the people its approvers name, who then count as
    asked (`delivery.Reach.asked`). Admins, roles and the thread answer from the inbox or a
    thread (`asks._targets`, `waits.approvers_of`), so they are not asked."""
    for node in spec.nodes.values():
        inner = node.do if isinstance(node, ForEachNode) else node
        if isinstance(inner, ApprovalNode):
            who, asks_in = inner.approvers or ["owner"], inner.deliver
        elif isinstance(inner, AgentNode) and isinstance(inner.review, list):
            who, asks_in = inner.review, inner.ask_in
        else:
            continue
        named = [t for t in who if t not in ("admins", "thread") and not t.startswith("role:")]
        if named and asks_in in (None, "dm"):
            return True
    return False


def _check_person(token: str, node_id: str | None, report: _Report) -> None:
    """`person:<id>` names an account by its id or a chat user id: anything else reaches no one."""
    if token.startswith("person:") and not expressions_in(token) and not names_person(token):
        report.error("bad_person", f"{token} is not a person id", node_id)


def _check_files(spec: Spec, node_id: str, files: JsonValue, report: _Report) -> None:
    """Files to attach are one expression, or a list of them; each names a step that makes files."""
    if files is None:
        return
    items = files if isinstance(files, list) else [files]
    if not all(isinstance(i, str) and is_single_expression(i) for i in items):
        report.error("bad_files", "Files are one ${{ }} expression, or a list of them", node_id)
        return
    for item in items:
        _warn_no_files(spec, node_id, str(item), report)


def _warn_no_files(spec: Spec, node_id: str, text: str, report: _Report) -> None:
    try:
        refs = template_refs(text)
    except ExpressionError:
        return
    for ref in refs:
        if ref.path[0] != "steps" or ref.path[2:3] != ("files",):
            continue
        step = spec.nodes.get(ref.path[1])
        inner = step.do if isinstance(step, ForEachNode) else step
        if inner is not None and inner.kind in _NO_FILES:
            report.warn(
                "no_files", f"{ref.path[1]} is a {inner.kind} step and makes no files", node_id
            )
        # A called workflow's files are the ones its Finish posts (`settle_from_child`).
        child = report.children.get(inner.workflow) if isinstance(inner, WorkflowNode) else None
        if child is not None and not any(
            isinstance(n, FinishNode) and n.deliver is not None and n.deliver.files is not None
            for n in child.nodes.values()
        ):
            report.warn(
                "no_files",
                f"{ref.path[1]} calls a workflow whose Finish posts no files, so it has none",
                node_id,
            )


def _check_post(
    spec: Spec, node_id: str, node: PostNode, catalog: Catalog | None, report: _Report
) -> None:
    _check_deliver(spec, node_id, node, report)
    if catalog is not None and node.as_agent is not None and node.as_agent not in catalog.agents:
        report.error("unknown_agent", f"Unknown agent: {node.as_agent}", node_id)


def _check_place(spec: Spec, node_id: str, node: AgentNode, report: _Report) -> None:
    """`at` names a channel or thread; personal memory keeps a step private, so off one."""
    if node.at is None:
        return
    if _NOT_A_PLACE.fullmatch(node.at):
        report.error("bad_place", "Works in home, origin, or a channel or thread id", node_id)
    if node.at == "home" and spec.home is None:
        report.error("no_home", "Working in home needs a home channel", node_id)
    if node.at == "origin" and spec.home is None:
        report.warn("no_home", "A run that no chat message started works in home", node_id)
    if node.memory == "personal":
        report.error(
            "private_place", "A step with personal memory is private, so it works nowhere", node_id
        )


def _check_poll(
    where: str | None, agent: str, tool: str, every: str, catalog: Catalog | None, report: _Report
) -> None:
    low, high = _POLL_EVERY
    if business_days(every) is None and not low <= parse_duration(every) <= high:
        report.error("poll_interval", "A poll runs every 1 minute to 1 day", where)
    if tool in data_tools(catalog):
        message = f"A poll can't use {tool_label(tool)}, which works on company data"
        report.error("data_tool", message, where)
        return
    if is_daimon_server(tool.rpartition("/")[0]) or tool_writes(tool, catalog):
        report.error("poll_tool", "A poll calls another service's read tool", where)
    if catalog is None:
        return
    if agent not in catalog.agents:
        report.error("unknown_agent", f"Unknown agent: {agent}", where)
    elif message := _uncallable(catalog, agent, tool):
        report.error("unknown_tool", message, where)


def _check_agent(
    spec: Spec, node_id: str, node: AgentNode, catalog: Catalog | None, report: _Report
) -> None:
    agent = node.agent or (spec.defaults.agent if spec.defaults else None)
    if agent is None:
        report.error("no_agent", "Choose an agent", node_id)
    _check_scopes(node_id, node, catalog, report)
    _check_place(spec, node_id, node, report)
    _check_writes(spec, node_id, node, report)
    _check_contained(spec, node_id, node, catalog, report)
    if catalog is not None and catalog.skills is not None:
        for skill in node.skills or []:
            if skill not in catalog.skills:
                report.error("unknown_skill", f"Unknown skill: {skill}", node_id)
    if catalog is None or agent is None:
        return
    if node.skills and (held := catalog.agent_skills.get(agent)) is not None:
        pins = catalog.skill_pins
        new = {pins[n].id for n in lane_skills(spec, node_id, node) if n in pins} - held
        if len(new) > (room := max(0, AGENT_SKILL_CAP - len(held))):
            message = f"{agent} can load {room} more skills here, so some of these won't load"
            report.warn("skill_room", message, node_id)
    if agent not in catalog.agents:
        report.error("unknown_agent", f"Unknown agent: {agent}", node_id)
        return
    listed = node.tools if isinstance(node.tools, list) else []
    contained = node.contained is not None
    for tool in [*listed, *(s.tool for s in node.writes_to or []), *_ruled(node)]:
        if message := _uncallable(catalog, agent, tool, contained=contained):
            report.error("unknown_tool", message, node_id)
    _check_rules(node_id, agent, node, catalog, report)


def _check_data_tools(
    spec: Spec, catalog: Catalog | None, platform: str | None, report: _Report
) -> None:
    """A company data tool a step names, held to what its runs may do with it: read it on
    Discord, and in an agent step change data only as publishing approves (`writes: allow`, or
    `writes_to`). The step names it, so the publisher says yes to the connection."""
    for node_id, outer in spec.nodes.items():
        node = outer.do if isinstance(outer, ForEachNode) else outer
        if not isinstance(node, AgentNode | ActionNode):
            continue
        agent = agent_of(spec, node) or ""
        known = data_tools(catalog)
        held: Collection[str] = ()
        if isinstance(node, AgentNode) and node.contained is not None:
            known = {**known, **step_tools(catalog, agent)}
            held = company_tools(spec, node, catalog)
        scoped = {s.tool for s in node.writes_to or []}
        for tool in named_tools(node):
            if (use := known.get(tool)) is None:
                continue
            label = tool_label(tool)
            approved = asked = False
            if isinstance(node, AgentNode):
                approved = preapproved(node, tool)
                asked = other_tools_of(spec, node) != "refuse" and unset_rule(node.writes, tool)
            problem = None
            rule = (catalog.rules if catalog else {}).get(agent, {}).get(tool)
            if platform not in (None, "discord"):
                problem = f"{label} uses company data, which workflows can't use in this chat app"
            elif isinstance(node, AgentNode) and not isinstance(node.tools, list):
                problem = f"{label} uses company data, so list each tool this step may use"
            elif tool in held:
                continue
            elif use == "unusable":
                problem = f"A workflow can't use {label}: it needs a person or is turned off here"
            elif use == "write" and isinstance(node, ActionNode):
                problem = f"{label} changes company data, so only an agent step can use it"
            elif use == "write" and not (approved or tool in scoped or asked):
                problem = f"{label} changes company data, so allow it for this step"
            elif rule == "deny" or (rule == "ask" and not approved):
                verb = "is refused" if rule == "deny" else "asks a person first"
                problem = f"{label} {verb} here, so a workflow can't use it. Ask an admin"
            if problem is not None:
                report.error("data_tool", problem, node_id)


def contained_step_problems(spec: Spec, node_id: str, catalog: Catalog | None = None) -> list[str]:
    """Why the step at `node_id` may not run contained, by code; empty when it may.

    Publish reports these and a tool server's admission checks them again as the step runs
    (the engine itself checks the tools), so a step that holds more than its profile allows
    reaches nothing. Without `catalog`, as when a step starts, a company server's tools are held to
    the list's shape alone."""
    outer = spec.nodes.get(node_id)
    node = outer.do if isinstance(outer, ForEachNode) else outer
    if not isinstance(node, AgentNode) or (step := as_declared(node)).contained is None:
        return ["contained_missing"]
    profile = step.contained.profile
    problems: list[str] = []
    if not isinstance(outer, ForEachNode):
        problems.append("contained_item")
    tools = step.tools if isinstance(step.tools, list) else []
    signed = profile == "closed" and tools and not any(own_tool(tool) for tool in tools)
    if signed and catalog is not None:
        # What its server says of each.
        held = company_tools(spec, step, catalog)
        found = tools_problem(tools, step_tools(catalog, agent_of(spec, step)), held)
        problems += [found] if found else []
    elif not tools_fit(profile, tools):
        problems.append("contained_tool")
    extras = (
        step.builtins not in (None, "none")
        or (profile == "lookup" and bool(step.skills))
        # A closed step stored before `contained` could map its item into inputs.
        or (bool(step.inputs) and (profile == "lookup" or node.contained is not None))
        or step.memory is not None
        or bool(step.can_ask)
        or bool(step.can_finish_early)
        or bool(step.output)
        or bool(step.writes_to)
        or step.other_tools not in (None, "refuse")
        or step.session != FRESH
    )
    if extras:
        problems.append("contained_profile")
    if not step.untrusted_waiver:
        # Outside text reaches it by design; its maker approves that once, with a reason.
        problems.append("contained_waiver")
    return problems


_CONTAINED_MESSAGES: Final = {
    "contained_item": "Put a contained step inside a For each over its items",
    "contained_tool": (
        "A contained step lists only tools made for its profile: this one lists another, or none"
    ),
    "contained_unread": "The server of this step's tools can't be read now. Try again",
    "contained_server": "A contained step uses the tools of one server",
    "contained_end": (
        "A contained step needs a tool that can end it, by what its server says, with its writes"
        " allowed"
    ),
    "contained_profile": (
        "A contained step starts fresh for each item and holds only what its profile"
        " allows: choose Fresh, and give it no inputs, memory, questions, early finish,"
        " output, built-ins or other tools. `lookup` takes no skills"
    ),
    "contained_waiver": "A contained step reads outside content: say why it may",
}


def _check_contained(
    spec: Spec, node_id: str, node: AgentNode, catalog: Catalog | None, report: _Report
) -> None:
    if node.contained is None:
        if report.published and (node_id, node_hash(spec.nodes[node_id])) in report.published:
            return
        listed = node.tools if isinstance(node.tools, list) else []
        if only := sorted(tool for tool in listed if tool in CONTAINED_TOOLS):
            profile = " or ".join(sorted(CONTAINED_TOOLS[only[0]]))
            report.error(
                "needs_contained",
                f"Only a contained step may use {only[0]}: add `contained:` with"
                f" `profile: {profile}` to this step",
                node_id,
            )
        return
    codes = contained_step_problems(spec, node_id, catalog)
    if catalog is None and signed_tools(node):
        codes.append("contained_unread")
    for code in codes:
        report.error(code, _CONTAINED_MESSAGES[code], node_id)


def _check_rules(
    node_id: str,
    agent: str,
    node: AgentNode | ActionNode,
    catalog: Catalog,
    report: _Report,
    bound: bool | None = None,
) -> None:
    """A tool the step counts on that its agent's own tool rules refuse or ask about (a company
    data tool's is `_check_data_tools`'s; of one it cannot call, no word of a rule). An
    agent step may ask, and publishing answers for its approved tools, so it only warns. An
    Action cannot ask: a refused tool never runs (even after an approval that binds it), and
    an ask only an approval that binds it answers, so those are errors."""
    rules = catalog.rules.get(agent, {})
    for tool in named_tools(node):
        rule = rules.get(tool)
        company = tool in data_tools(catalog) or tool in step_tools(catalog, agent)
        if rule is None or company or not offers(catalog.agents[agent], tool):
            continue
        if rule == "ask" and isinstance(node, AgentNode) and preapproved(node, tool):
            continue
        verb = "refuse" if rule == "deny" else "ask before"
        message = f"The agent's tool rules {verb} {tool_label(tool)}"
        if bound is None:
            report.warn("agent_rule", f"{message} runs" if rule == "ask" else message, node_id)
        elif rule == "deny":
            report.error("agent_rule", message, node_id)
        elif not bound:
            report.error("agent_rule", f"{message} runs, so bind it to an approval", node_id)


def _ruled(node: AgentNode) -> list[str]:
    """The tools a step's writes name, `*` aside."""
    return [t for t in node.writes if t != "*"] if isinstance(node.writes, dict) else []


def _check_writes(spec: Spec, node_id: str, node: AgentNode, report: _Report) -> None:
    """Asks go to people the step names, where `ask_in` says; a step with personal memory
    asks only the person it runs as, by DM."""
    rules = node.writes if isinstance(node.writes, dict) else {}
    if rules and node.review == "auto":
        report.error("review_auto", "Set Allow on the tools that need no review", node_id)
    if any(r == "ask" and t.split("/")[0] == DAIMON_SERVER_NAME for t, r in rules.items()):
        report.error("own_ask", "Daimon's own writes cannot wait for an answer", node_id)
    if isinstance(node.tools, list) and (off := set(_ruled(node)) - set(node.tools)):
        report.error("unknown_tool", f"This step does not use {', '.join(sorted(off))}", node_id)
    kinds = [t.kind for t in spec.triggers or []]
    if (
        node.can_ask
        and node.ask_in in (None, "dm")
        and kinds
        and all(k in MACHINE_TRIGGERS for k in kinds)
    ):
        message = "Nobody starts these runs, so a question goes to the owner by DM"
        report.warn("ask_owner_only", message, node_id)
    review = node.review if isinstance(node.review, list) else []
    if "thread" in review:
        report.error("approver_thread", "Name the people who approve writes", node_id)
    if node.memory == "personal" and (review or node.ask_in in ("thread", "inbox")):
        message = "A step with personal memory asks only the person it runs as, by DM"
        report.error("private_ask", message, node_id)
    elif node.ask_in == "thread" and node.at is None and spec.home is None:
        report.error("no_home", "Asking in a thread needs a place or a home channel", node_id)


def _wait_source(spec: Spec, source: str) -> bool:
    webhooks = {t.id for t in spec.triggers or [] if isinstance(t, WebhookTrigger)}
    return (
        bool(_EVENT_SOURCE.fullmatch(source))
        or source == "callback"
        or source.removeprefix("trigger:") in webhooks
        and source.startswith("trigger:")
    )


def _check_approval(
    spec: Spec, node_id: str, node: ApprovalNode, report: _Report, *, item: bool = False
) -> None:
    approvers = node.approvers or ["owner"]
    routes = node.routes or {}
    _check_approvers(spec, node_id, node, approvers, report)
    _warn_no_files(spec, node_id, node.attach or "", report)
    if node.answer in (None, "approve") and "reject" not in routes and not item:
        report.warn("no_reject_route", "A rejection fails the run: add a reject route", node_id)
    if "triggered_by" in approvers and not node.allow_self_approval:
        report.error("self_approval", "Naming who started the run needs self-approval on", node_id)
    if "thread" in approvers and node.deliver != "thread":
        report.error("approver_thread", "Anyone in the thread needs delivery to a thread", node_id)
    if node.deliver == "thread" and not node.channel and spec.home is None:
        report.error("no_home", "A thread needs a channel or a home channel", node_id)
    if item:
        _check_item_approval(node_id, node, report)
        return
    if node.options is not None:
        message = (
            "Options are the answers of a choice run for each item; a step's choice has routes"
        )
        report.error("approval_options", message, node_id)
    if node.timeout and node.timeout.route != "fail" and node.timeout.route not in routes:
        report.error("unknown_route", f"Timeout route missing: {node.timeout.route}", node_id)
    if node.answer == "choice" and len(routes) < 2:
        report.error("approval_routes", "A choice needs two or more routes", node_id)
    if node.answer in (None, "approve") and routes and "approve" not in routes:
        report.error("approval_routes", "Approve or reject needs an approve route", node_id)
    if node.otherwise and node.answer in ("text", "form"):
        report.error("approval_routes", "Otherwise needs options to answer with", node_id)
    for bound in [node.binds] if isinstance(node.binds, str) else node.binds or []:
        if bound not in spec.nodes:
            report.error("unknown_bind", f"Binds unknown step: {bound}", node_id)
        elif not _directly_after(spec, routes.get("approve"), bound):
            report.error(
                "bind_not_direct", f"{bound} must be an Action right after approve", node_id
            )
        else:
            _check_bound_args(spec, node_id, bound, report)


#: The longest reason for a waiver, so the draft and request cards show all of it.
MAX_WAIVER: Final = 300
#: Answers and routes an ask already gives a meaning (`waits.APPROVE`, a timeout's `fail`, ...).
_RESERVED_ANSWERS: Final = frozenset(
    {"approve", "reject", "answer", "otherwise", "proposals", "fail", "timeout"}
)


def _check_item_approval(node_id: str, node: ApprovalNode, report: _Report) -> None:
    """An item has no steps to go to: its answer, a reject or a choice included, is its
    output, so routes, binds and otherwise cannot apply."""
    if node.routes or node.otherwise:
        message = "An approval run for each item has no steps to route to"
        hint = "; list a choice's answers in options" if node.answer == "choice" else ""
        report.error("item_routes", message + hint, node_id)
    if node.binds:
        report.error("item_binds", "An approval run for each item cannot bind Actions", node_id)
    if node.options is not None and node.answer != "choice":
        report.error("approval_options", "Options are the answers of a choice", node_id)
    options = node.options or []
    if reserved := sorted(set(options) & _RESERVED_ANSWERS):
        message = f"Options cannot be named {', '.join(reserved)}: the engine answers with those"
        report.error("approval_options", message, node_id)
    if node.answer == "choice" and len(set(options)) < 2:
        report.error("approval_routes", "A choice needs two or more options", node_id)
    answers = {"choice": options, "text": ["answer"], "form": ["answer"]}.get(
        node.answer or "approve", ["approve", "reject"]
    )
    if node.timeout and node.timeout.route not in ("fail", *answers):
        message = f"Timeout route must be fail or {' or '.join(answers)}"
        report.error("unknown_route", message, node_id)


def _check_approvers(
    spec: Spec, node_id: str, node: ApprovalNode, approvers: list[str], report: _Report
) -> None:
    kinds = [t.kind for t in spec.triggers] if spec.triggers else ["manual"]
    for token in approvers:
        _check_person(token, node_id, report)
    if "triggered_by" in approvers and kinds and all(k in MACHINE_TRIGGERS for k in kinds):
        report.error(
            "approver_triggered_by",
            "No person starts this workflow's runs, so no one is the one who started it",
            node_id,
        )
    if (
        approvers == ["owner"]
        and not node.allow_self_approval
        and any(k in ("manual", "mention") for k in kinds)
    ):
        report.warn(
            "owner_only_approval",
            "The owner starts manual and chat runs and cannot approve their own; "
            "add an approver or allow self-approval",
            node_id,
        )
    if node.deliver in (None, "dm") and any(
        a == "admins" or a.startswith("role:") for a in approvers
    ):
        report.warn(
            "approver_inbox_only",
            "Admins and roles are not messaged directly; they answer from the inbox",
            node_id,
        )
    literal = all(a == "owner" or a.startswith("person:") for a in approvers)
    if node.min_approvals and literal and node.min_approvals > len(set(approvers)):
        report.error(
            "min_approvals",
            f"{node.min_approvals} approvals are needed but only {len(set(approvers))} can answer",
            node_id,
        )


def _directly_after(spec: Spec, start: str | None, bound: str) -> bool:
    """`bound` is an Action reached from `start` through Transforms and Branches only."""
    if not isinstance(spec.nodes.get(bound), ActionNode) or start is None:
        return False
    seen: set[str] = set()
    stack = [start]
    while stack:
        node_id = stack.pop()
        if node_id == bound:
            return True
        node = spec.nodes.get(node_id)
        if node_id in seen or not isinstance(node, TransformNode | BranchNode):
            continue
        seen.add(node_id)
        stack += [e.target for e in edges_of(node_id, node)]
    return False


def _check_bound_args(spec: Spec, approval: str, bound: str, report: _Report) -> None:
    """A bound Action's arguments resolve when the approver sees them: only from steps
    before the approval, or the approval's own answers."""
    allowed = ancestors(spec, approval) | {approval}
    for template in templates_of(spec.nodes[bound]):
        try:
            refs = template_refs(template.text)
        except ExpressionError:
            continue  # reported on the Action itself
        for ref in refs:
            if ref.path[0] == "steps" and len(ref.path) > 1 and ref.path[1] not in allowed:
                report.error(
                    "bind_unresolvable",
                    f"{bound} reads {ref.path[1]}, which runs after approval",
                    approval,
                )
        # The call is compared with what was approved: a value that changes breaks the match.
        moving = [".".join(r.path[:2]) for r in refs if r.path[:2] in _MOVING or r.path[0] == "run"]
        moving += [
            f"{c}()" for src in expressions_in(template.text) for c in calls(src) if c == "now"
        ]
        for name in dict.fromkeys(moving):
            report.error(
                "bind_unresolvable",
                f"{bound} reads {name}, which can change after approval",
                approval,
            )


def _downstream(spec: Spec, starts: Collection[str]) -> set[str]:
    seen: set[str] = set()
    stack = [t for t in starts if t in spec.nodes]
    while stack:
        node_id = stack.pop()
        if node_id not in seen:
            seen.add(node_id)
            stack += [
                e.target for e in edges_of(node_id, spec.nodes[node_id]) if e.target in spec.nodes
            ]
    return seen


def _only_after(spec: Spec, source: str, taken: str) -> set[str]:
    """The steps reached only by `source`'s edge to `taken`, not by its other edges."""
    node = spec.nodes[source]
    others = {e.target for e in edges_of(source, node) if e.target != taken}
    return _downstream(spec, [taken]) - _downstream(spec, others) - {source}


def _check_paths(spec: Spec, report: _Report) -> None:
    """Steps that run only after a failure or a timeout read what that step left empty."""
    for source, node in spec.nodes.items():
        if isinstance(node, FinishNode):
            continue
        if node.on_error:
            for later in _only_after(spec, source, node.on_error):
                if _reads(spec.nodes[later], source, None):
                    report.warn(
                        "error_path_output",
                        f"{source} failed to get here, so its output is empty",
                        later,
                    )
        if isinstance(node, ApprovalNode) and node.timeout and node.form:
            target = (node.routes or {}).get(node.timeout.route)
            after: set[str] = _only_after(spec, source, target) if target else set()
            for later in after:
                if _reads(spec.nodes[later], source, set(node.form)):
                    report.warn(
                        "timeout_form_output",
                        f"{source} timed out to get here, so its form has no answers",
                        later,
                    )


def _reads(node: AnyNode, source: str, fields: set[str] | None) -> bool:
    """The node reads `steps.<source>.output`, or (with `fields`) one of those fields of it."""
    for template in templates_of(node):
        try:
            refs = template_refs(template.text)
        except ExpressionError:
            continue
        for r in refs:
            if r.path[:3] == ("steps", source, "output") and (
                fields is None or (len(r.path) > 3 and r.path[3] in fields)
            ):
                return True
    return False


def _check_loops(spec: Spec, report: _Report) -> None:
    budget = (spec.limits and spec.limits.budget_usd) or (
        spec.defaults and spec.defaults.budget_usd
    )
    for e in back_edges(spec):
        loop = [
            e.target,
            *(x for x in ancestors(spec, e.source) if e.target in ancestors(spec, x)),
            e.source,
        ]
        nodes = [spec.nodes[x] for x in loop if x in spec.nodes]
        capped = any(not isinstance(n, FinishNode) and n.max_visits for n in nodes)
        if not capped and not _gated(spec, set(loop)):
            report.error("loop_limit", "Loop needs max visits", e.target)
        elif not capped:
            report.warn(
                "loop_default_visits",
                f"A step in this loop stops the run on its {DEFAULT_MAX_VISITS + 1}th visit; "
                "set max_visits for more laps",
                e.target,
            )
        if not budget and any(isinstance(n, AgentNode) for n in nodes):
            report.warn("cost", "Agent loop without budget", e.target)


def _gated(spec: Spec, loop: set[str]) -> bool:
    """Every cycle through `loop` passes an Approval: a person answers before each lap, and
    the run's step, budget and deadline limits bound it. An Approval whose timeout route stays
    in the loop is no gate: a lap can run on the timeout with no answer."""
    rest = {x for x in loop if x in spec.nodes and not _person_gate(spec.nodes[x], loop)}
    state: dict[str, int] = {}

    def cycles(node_id: str) -> bool:
        state[node_id] = 1
        for e in edges_of(node_id, spec.nodes[node_id]):
            if e.target in rest and (
                state.get(e.target) == 1 or (e.target not in state and cycles(e.target))
            ):
                return True
        state[node_id] = 2
        return False

    return not any(x not in state and cycles(x) for x in rest)


def _person_gate(node: AnyNode, loop: set[str]) -> bool:
    node = node.do if isinstance(node, ForEachNode) else node
    if not isinstance(node, ApprovalNode):
        return False
    route = node.timeout and node.routes and node.routes.get(node.timeout.route)
    return not route or route not in loop


def _check_durations(spec: Spec, report: _Report) -> None:
    """Business days only time waits, approval timeouts and reminders."""
    fixed: list[tuple[str | None, str | None]] = [
        (None, spec.concurrency and spec.concurrency.debounce),
        (None, spec.limits and spec.limits.deadline),
        *((None, t.every) for t in spec.triggers or [] if isinstance(t, PollTrigger)),
    ]
    for node_id, node in spec.nodes.items():
        inner = node.do if isinstance(node, ForEachNode) else node
        if isinstance(inner, AgentNode | CodeNode | ActionNode):
            fixed.append((node_id, inner.timeout))
        if isinstance(node, WaitNode):
            fixed += [(node_id, node.timeout), (node_id, node.poll and node.poll.every)]
    for node_id, duration in fixed:
        if duration and business_days(duration) is not None:
            report.error("business_days_here", "Business days time waits and approvals", node_id)


def _check_triggers(
    spec: Spec, catalog: Catalog | None, now: datetime | None, budget: float, report: _Report
) -> None:
    run_budget = (spec.limits and spec.limits.budget_usd) or budget
    for trigger in spec.triggers or []:
        if isinstance(trigger, _Mapped):
            _check_mapping(spec, trigger, report)
            cap = trigger.spend_cap_usd or _DEFAULT_SPEND_CAP_USD
            if can_spend(spec) and run_budget >= cap:
                report.warn(
                    "spend_cap",
                    f"A run may spend {fmt_usd(run_budget)}, the whole {fmt_usd(cap)} "
                    f"daily limit of trigger {trigger.id}, so runs wait on each other",
                )
        match trigger:
            case ScheduleTrigger():
                _check_schedule(spec, trigger, now, report)
            case MentionTrigger() if not trigger.channels and not trigger.match:
                report.error("mention_shape", "A mention trigger needs channels or a match")
            case MessageTrigger() if not trigger.channels and not trigger.match:
                report.error("message_shape", "A message trigger needs channels or a match")
            case PollTrigger():
                _check_poll(None, trigger.agent, trigger.tool, trigger.every, catalog, report)
                paths = [trigger.items or ".", trigger.key, *(trigger.watch or [])]
                if not all(_is_path(x) for x in paths):
                    report.error("poll_shape", "Items, key and watched fields are paths, as .id")
                if trigger.watch and trigger.rule != "updated":
                    report.error("poll_shape", "Watched fields need the updated rule")
            case _:
                pass


def _check_mapping(
    spec: Spec,
    trigger: _Mapped,
    report: _Report,
) -> None:
    """A trigger's inputs mapping gives the keys the workflow takes, and every required one."""
    schema = spec.inputs
    given = trigger.inputs
    if schema is None:
        return
    if given is None:
        if isinstance(trigger, WebhookTrigger):
            report.warn(
                "unmapped_webhook",
                f"Trigger {trigger.id} has no inputs mapping, so the payload is the inputs",
            )
        elif isinstance(trigger, MentionTrigger | MessageTrigger) and (
            set(schema.properties) - {"message", "thread"}
        ):
            report.error(
                "unmapped_mention",
                f"Trigger {trigger.id} needs an inputs mapping: a message gives only "
                "message and thread",
            )
        return
    if not isinstance(given, dict):
        return
    for key in given:
        if key not in schema.properties:
            report.error("trigger_inputs", f"Trigger {trigger.id} maps {key}, which is no input")
    for name in schema.required or []:
        if (
            name not in given
            and name in schema.properties
            and schema.properties[name].default is None
        ):
            report.error("trigger_inputs", f"Trigger {trigger.id} gives no value for {name}")


def _check_channels(spec: Spec, platform: str | None, report: _Report) -> None:
    """Literal channel and thread ids the workspace's platform cannot have, as a placeholder
    left in: the run would fail at its first post there."""
    pattern = CHANNEL_ID.get(platform or "")
    if pattern is None:
        return
    named: list[tuple[str | None, str]] = [(None, spec.home.channel)] if spec.home else []
    for trigger in spec.triggers or []:
        if isinstance(trigger, MentionTrigger | MessageTrigger):
            named += [(None, c) for c in trigger.channels or []]
    named += [(None, d) for d in spec.destinations or [] if not d.startswith("person:")]
    for node_id, node in spec.nodes.items():
        inner = node.do if isinstance(node, ForEachNode) else node
        deliver = node.deliver if isinstance(node, FinishNode) else inner
        places = [
            deliver.to if isinstance(deliver, Deliver) else None,
            inner.at if isinstance(inner, AgentNode) else None,
            inner.channel if isinstance(inner, ApprovalNode) else None,
        ]
        named += [(node_id, p) for p in places if p is not None]
    for node_id, place in named:
        if place in _PLACE_WORDS or expressions_in(place) or pattern.fullmatch(place):
            continue
        message = f"{place} is not a {(platform or '').title()} channel or thread id"
        report.error("bad_channel", message, node_id)


def _check_platform(spec: Spec, platform: str | None, report: _Report) -> None:
    """What the workspace's chat platform can't show (`PLATFORM_LIMITS`), and Teams direct
    messages, which find the person through the home channel's team."""
    limits = PLATFORM_LIMITS.get(platform or "")
    dms = False
    elsewhere = platform not in (None, "discord")
    if elsewhere and any(isinstance(t, MessageTrigger) for t in spec.triggers or []):
        report.error("platform_limit", "Message triggers work only on Discord")
    for node_id, node in spec.nodes.items():
        inner = node.do if isinstance(node, ForEachNode) else node
        deliver = inner.deliver if isinstance(inner, FinishNode) else inner
        if isinstance(deliver, Deliver):
            if elsewhere and deliver.react is not None:
                report.error("platform_limit", "Reactions work only on Discord", node_id)
            dms = dms or bool(deliver.also) or deliver.to.startswith(("owner", "run_as", "person:"))
        if isinstance(inner, AgentNode):
            dms = dms or bool(inner.can_ask and inner.ask_in in (None, "dm"))
        if not isinstance(inner, ApprovalNode):
            continue
        dms = dms or inner.deliver in (None, "dm")
        if limits is not None:
            _check_ask_limits(platform or "", limits, node_id, inner, report)
    if platform == "teams" and dms and spec.home is None:
        report.error(
            "teams_dm_no_home",
            "On Teams, direct messages need a home channel: Daimon finds each person in its team",
        )


def _check_ask_limits(
    platform: str, limits: PlatformLimits, node_id: str, node: ApprovalNode, report: _Report
) -> None:
    name = platform.title()
    form = node.form or {}
    if limits.fields is not None and len(form) > limits.fields:
        report.error(
            "platform_limit", f"A {name} form holds at most {limits.fields} fields", node_id
        )
    for key, field in form.items():
        if limits.choices is not None and len(field.enum or []) > limits.choices:
            report.error(
                "platform_limit",
                f"{key}: a {name} pick shows at most {limits.choices} choices",
                node_id,
            )
        if (field.max_length or 0) > limits.text:
            report.warn(
                "platform_limit",
                f"{key}: a {name} answer box takes at most {limits.text} characters",
                node_id,
            )
    if limits.routes is not None and len(node.options or node.routes or {}) > limits.routes:
        report.error(
            "platform_limit", f"A {name} question shows at most {limits.routes} buttons", node_id
        )


def _check_state(spec: Spec, report: _Report) -> None:
    """A Finish that writes a saved value from its own old value: a list grown with `+` and
    never cut by `last()` fills the state limit, and runs that overlap overwrite each other."""
    serial = spec.concurrency is not None and spec.concurrency.limit == 1
    for node_id, node in spec.nodes.items():
        if not isinstance(node, FinishNode):
            continue
        templates = templates_of(node)
        for key in node.state or {}:
            sources = [
                e
                for t in templates
                if t.field.startswith(f"state.{key}")
                for e in expressions_in(t.text)
            ]
            if not any(
                r.path[:2] == ("workflow", "state") for e in sources for r in expression_refs(e)
            ):
                continue
            if any("+" in e for e in sources) and not any("last" in calls(e) for e in sources):
                message = f"{key} grows on every run; cut it with last()"
                report.warn("state_grows", message, node_id)
            if not serial:
                message = f"Runs that overlap overwrite {key}; set concurrency to 1"
                report.warn("state_race", message, node_id)


def _called(node: WorkflowNode) -> str | None:
    try:
        return str(uuid.UUID(node.workflow))
    except ValueError:
        return None


def _finish_fields(spec: Spec) -> dict[str, SchemaField] | None:
    """The fields a workflow's Finish steps give as output; None when one gives it as a
    single expression, so any field may be there."""
    fields: dict[str, SchemaField] = {}
    for node in spec.nodes.values():
        if isinstance(node, FinishNode) and node.output is not None:
            if not isinstance(node.output, dict):
                return None
            fields |= {k: SchemaField() for k in node.output}
    return fields


def _calls_of(spec: Spec) -> list[tuple[str, WorkflowNode]]:
    return [
        (node_id, inner)
        for node_id, node in spec.nodes.items()
        if isinstance(inner := node.do if isinstance(node, ForEachNode) else node, WorkflowNode)
    ]


def _check_children(
    spec: Spec, children: Mapping[str, Spec], workflow_id: str | None, report: _Report
) -> None:
    """Each call against the called workflow's own spec: its inputs, whether its concurrency
    can skip the call, and a chain that loops back or runs deeper than a run may go."""
    for node_id, node in _calls_of(spec):
        if (called := _called(node)) is None or (child := children.get(called)) is None:
            continue
        if child.sealed:
            report.error("sealed_call", "Another workflow can't call a sealed one", node_id)
        given = node.inputs or {}
        if (schema := child.inputs) is not None:
            for name in given:
                if name not in schema.properties:
                    report.error(
                        "child_inputs", f"The called workflow has no input {name}", node_id
                    )
            for name in schema.required or []:
                if name not in given and (
                    name not in schema.properties or schema.properties[name].default is None
                ):
                    report.error("child_inputs", f"The called workflow needs input {name}", node_id)
        if child.concurrency is not None:
            message = "The called workflow's concurrency setting may skip or refuse this call"
            report.warn("child_concurrency", message, node_id)
    if (depth := _chain(spec, children, workflow_id, ())) is None:
        report.error("call_cycle", "Workflows call each other in a loop")
    elif depth > _MAX_CHAIN_DEPTH:
        report.error("call_depth", f"Workflows can call others {_MAX_CHAIN_DEPTH} deep at most")


def _chain(
    spec: Spec, children: Mapping[str, Spec], own: str | None, path: tuple[str, ...]
) -> int | None:
    """The most calls one after another from `spec`; None where the chain comes back to a
    workflow it already passed through."""
    deepest = 0
    for _, node in _calls_of(spec):
        called = _called(node)
        if called is None:
            continue
        if called in path or called == own:
            return None
        child = children.get(called)
        below = 0 if child is None else _chain(child, children, own, (*path, called))
        if below is None:
            return None
        deepest = max(deepest, 1 + below)
    return deepest


def _check_calls(spec: Spec, workflows: Collection[str] | None, report: _Report) -> None:
    """A called workflow is the id of one of this workspace's workflows."""
    for node_id, node in spec.nodes.items():
        inner = node.do if isinstance(node, ForEachNode) else node
        if not isinstance(inner, WorkflowNode):
            continue
        try:
            called = str(uuid.UUID(inner.workflow))
        except ValueError:
            report.error("bad_workflow", "The called workflow is not a workflow id", node_id)
            continue
        if workflows is not None and called not in workflows:
            report.error("unknown_workflow", f"No workflow here has id {called}", node_id)


#: The least a step costs, from live runs: a Code step's sandbox session, an agent turn's
#: prompt and reply (`_TURN_TOKENS`) at its model's list rates, or `_AGENT_STEP_USD` unpriced.
_CODE_STEP_USD: Final = 0.10
_AGENT_STEP_USD: Final = 0.05
_TURN_TOKENS: Final = (20_000, 2_000)
#: Under this, a `maxLength` cuts off ordinary chat messages (Discord's message cap).
_MESSAGE_CHARS: Final = 2000


def _least_cost(spec: Spec, node: AnyNode, catalog: Catalog | None) -> float | None:
    if isinstance(node, CodeNode):
        return _CODE_STEP_USD
    if not isinstance(node, AgentNode):
        return None
    model = node.model
    if model is None and catalog is not None:
        model = catalog.models.get(agent_of(spec, node) or catalog.default_agent or "")
    rates = MODEL_PRICING.get(model) if model else None
    if rates is None:
        return _AGENT_STEP_USD
    return (_TURN_TOKENS[0] * rates.input + _TURN_TOKENS[1] * rates.output) / 1_000_000


def _check_step_budgets(spec: Spec, catalog: Catalog | None, report: _Report) -> None:
    """A step (or each For each item) whose budget is under what such a step costs."""
    default = spec.defaults.budget_usd if spec.defaults else None
    for node_id, node in spec.nodes.items():
        inner = node.do if isinstance(node, ForEachNode) else node
        budget = None if isinstance(inner, FinishNode) else inner.budget_usd or default
        least = _least_cost(spec, inner, catalog)
        if budget and least and budget < least:
            report.warn(
                "low_budget",
                f"A {inner.kind} step usually costs about {fmt_usd(least)}; "
                f"its {fmt_usd(budget)} budget may stop it",
                node_id,
            )


def _span(node: AnyNode) -> timedelta:
    """How long a step waits at most: a timer, or a wait's or approval's (an item's too) timeout."""
    texts: list[str | None] = []
    node = node.do if isinstance(node, ForEachNode) else node
    if isinstance(node, WaitNode):
        texts = [node.for_, node.timeout]
    elif isinstance(node, ApprovalNode):
        texts = [node.timeout.after if node.timeout else None]
    return max(
        (_floor(t) for t in texts if t),
        default=timedelta(),
    )


def _check_limits(
    spec: Spec,
    catalog: Catalog | None,
    run_budget_usd: float,
    caps: Caps | None,
    report: _Report,
) -> None:
    """Timeouts, waits, cost and step counts against the run's deadline, budget and steps."""
    limits = spec.limits
    deadline = _floor(limits.deadline) if limits and limits.deadline else _DEFAULT_DEADLINE
    if caps and caps.max_deadline_days:
        deadline = min(deadline, timedelta(days=caps.max_deadline_days))
    for node_id, node in spec.nodes.items():
        if _span(node) >= deadline:
            report.error(
                "timeout_over_deadline",
                f"This step may wait as long as the run's {deadline.days}-day deadline, "
                "which ends the run first",
                node_id,
            )
    back = {(e.source, e.target) for e in back_edges(spec)}
    longest: dict[str, timedelta] = {}

    def longest_from(node_id: str) -> timedelta:
        if node_id not in longest:
            longest[node_id] = timedelta()  # a cycle through here adds nothing more
            node = spec.nodes[node_id]
            onward = [
                e.target
                for e in edges_of(node_id, node)
                if e.target in spec.nodes and (node_id, e.target) not in back
            ]
            longest[node_id] = _span(node) + max(map(longest_from, onward), default=timedelta())
        return longest[node_id]

    if spec.start in spec.nodes and longest_from(spec.start) > deadline:
        report.warn(
            "waits_over_deadline", "The waits on the longest path add up to more than the deadline"
        )
    budget = (limits and limits.budget_usd) or run_budget_usd
    live = reachable(spec)
    sure = guaranteed(spec)
    ends = [n for n, node in spec.nodes.items() if isinstance(node, FinishNode) and n in live]
    always: set[str] = set(spec.nodes) if ends else set()
    for end in ends:
        always &= sure[end]
    cost = sum(_least_cost(spec, spec.nodes[n], catalog) or 0 for n in always)
    if cost > budget:
        report.warn(
            "budget_below_cost",
            f"The steps every run takes cost at least {fmt_usd(cost)}, "
            f"over the {fmt_usd(budget)} run budget",
        )
    steps = _worst_steps(spec)
    asked = (limits and limits.max_steps) or DEFAULT_MAX_STEPS
    if caps and caps.max_steps:
        asked = min(asked, caps.max_steps)
    if steps > asked:
        report.warn("many_steps", f"A run may take {steps} steps, over its {asked} step limit")
    if caps:
        _check_caps(spec, caps, report)


def _check_caps(spec: Spec, caps: Caps, report: _Report) -> None:
    limits = spec.limits
    if limits and caps.max_run_budget_usd and (limits.budget_usd or 0) > caps.max_run_budget_usd:
        held = fmt_usd(caps.max_run_budget_usd)
        report.warn("over_cap", f"A run's budget is held to {held} here")
    if limits and caps.max_steps and (limits.max_steps or 0) > caps.max_steps:
        report.warn("over_cap", f"A run takes at most {caps.max_steps} steps here")
    if (
        limits
        and limits.deadline
        and caps.max_deadline_days
        and _floor(limits.deadline) > timedelta(days=caps.max_deadline_days)
    ):
        report.warn("over_cap", f"A run's deadline is held to {caps.max_deadline_days} days here")
    if spec.retention_days and caps.retention_days and spec.retention_days > caps.retention_days:
        report.warn("over_cap", f"Runs are kept at most {caps.retention_days} days here")
    limit = spec.concurrency.limit if spec.concurrency else None
    if limit and caps.max_active_runs and limit > caps.max_active_runs:
        report.warn("over_cap", f"At most {caps.max_active_runs} runs are active at once here")


def _worst_steps(spec: Spec) -> int:
    """Steps a run takes at most, counting each step in a loop as many times as the loop's
    largest `max_visits` (3 when none is set); a For each's items count as one step."""
    visits = dict.fromkeys(spec.nodes, 1)
    for e in back_edges(spec):
        loop = {
            e.target,
            e.source,
            *(x for x in ancestors(spec, e.source) if e.target in ancestors(spec, x)),
        }
        laps = max(
            (n.max_visits or 0 for x in loop if not isinstance(n := spec.nodes[x], FinishNode)),
            default=0,
        )
        for x in loop & set(visits):
            visits[x] = max(visits[x], laps or DEFAULT_MAX_VISITS)
    return sum(visits.values())


def _check_message_inputs(spec: Spec, report: _Report) -> None:
    """A mention or message trigger's message text fed to an input that caps it short."""
    fields = spec.inputs.properties if spec.inputs else {}
    for trigger in spec.triggers or []:
        if not isinstance(trigger, MentionTrigger | MessageTrigger) or not isinstance(
            trigger.inputs, dict
        ):
            continue
        for name, value in trigger.inputs.items():
            cap = fields[name].max_length if name in fields else None
            raw = isinstance(value, str) and any(
                r.path[:2] == ("message", "text") for r in template_refs(value)
            )
            if raw and cap is not None and cap < _MESSAGE_CHARS:
                report.warn(
                    "short_input",
                    f"Input {name} takes the message text but holds {cap} characters; "
                    "a longer message is refused and no run starts",
                )


def _check_samples(spec: Spec, now: datetime | None, report: _Report) -> None:
    """A message trigger with no error yet, tried on sample messages: nobody sees a live one
    fail."""
    from daimon.core.workflows.messages import sample_problems  # it imports this module

    for trigger in spec.triggers or []:
        if isinstance(trigger, MessageTrigger) and not report.errors:
            for problem in sample_problems(spec, trigger, now=now or _SOME_DAY):
                report.warn("message_sample", f"Trigger {trigger.id}: {problem}")


def _check_schedule(
    spec: Spec, trigger: ScheduleTrigger, now: datetime | None, report: _Report
) -> None:
    if (trigger.cron is None) == (trigger.at is None):
        report.error("schedule_shape", "A schedule has a cron or a time, not both")
    if (trigger.every_weeks is None) != (trigger.anchor is None) or (
        trigger.every_weeks and trigger.cron is None
    ):
        report.error("schedule_shape", "Every few weeks needs a cron and an anchor date")
    if trigger.at and trigger.catch_up:
        report.error("schedule_shape", "A one-time schedule has no catch-up")
    if trigger.at and now and trigger.at <= now:
        report.error("at_in_past", f"{trigger.id} is set for a time already past")
    zone = trigger.timezone or spec.timezone
    if trigger.timezone and not _is_timezone(trigger.timezone):
        report.error("bad_timezone", f"Unknown timezone: {trigger.timezone}")
    elif trigger.cron and not (zone and not _is_timezone(zone)):
        try:
            if next_slot(trigger, now or _SOME_DAY) is None:
                report.error("schedule_never", f"{trigger.id} never fires")
        except InvalidScheduleError:
            report.error("bad_cron", f"{trigger.cron} is not a cron expression")
    _, problems = resolve_inputs(spec, trigger.with_ or {})
    for problem in problems:
        report.error("trigger_inputs", f"Schedule {trigger.id}: {problem}")


def _check_spec(spec: Spec, report: _Report) -> None:
    if spec.limits and _longer(spec.limits.deadline, MAX_DEADLINE):
        report.error("limit", "A run's deadline is at most 90 days")
    # Checked here, not in the schema, so a version published with a longer one still parses.
    waivers = [(None, spec.untrusted_waiver), *((k, waiver_of(n)) for k, n in spec.nodes.items())]
    for node_id, waiver in waivers:
        if waiver and len(waiver) > MAX_WAIVER:
            message = f"A waiver's reason is at most {MAX_WAIVER} characters"
            report.error("waiver_too_long", message, node_id)
    if spec.timezone and not _is_timezone(spec.timezone):
        report.error("bad_timezone", f"Unknown timezone: {spec.timezone}")
    if spec.sealed and spec.visibility != "private":
        report.error("sealed_shared", "A sealed workflow needs visibility: private")
    if spec.sealed and (spec.label or spec.card):
        # Lists and boards show them to everyone who sees the workflow, not only its owner.
        report.error("sealed_label", "A sealed workflow's runs have no label or card")
    if spec.sealed and any(isinstance(t, CallTrigger) for t in spec.triggers or []):
        report.error("sealed_call", "Another workflow can't call a sealed one")
    if spec.sealed and any(isinstance(n, FinishNode) and n.state for n in spec.nodes.values()):
        # Saved state shows to every viewer, and outlives the runs that wrote it.
        report.error("sealed_state", "A sealed workflow saves no state")
    if spec.retention_days is not None and not spec.sealed:
        report.error("retention_unsealed", "Only a sealed workflow keeps runs for its own time")
    if any(expressions_in(x) for x in spec.destinations or []):
        report.error("destination_literal", "Destinations are fixed ids")
    if spec.card and spec.card.date and spec.card.date not in spec.card.fields:
        report.error("card_date", f"The card has no field {spec.card.date}")
    if any(
        isinstance(t, EventTrigger) and not _EVENT_SOURCE.fullmatch(t.source)
        for t in spec.triggers or []
    ):
        report.error("bad_event_source", _BAD_EVENT_SOURCE)
    webhooks = [t for t in spec.triggers or [] if isinstance(t, WebhookTrigger)]
    if (
        spec.concurrency
        and spec.concurrency.on_conflict == "replace"
        and any(not t.verify for t in webhooks)
    ):
        report.error("replace_unverified", "Replace needs every webhook verified")
    if any(t.respond == "result" for t in webhooks) and any(
        isinstance(n, AgentNode) or (isinstance(n, ForEachNode) and isinstance(n.do, AgentNode))
        for n in spec.nodes.values()
    ):
        report.error(
            "respond_result", "Answering with the result needs a workflow without agent steps"
        )


def _is_timezone(name: str) -> bool:
    try:
        ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError):
        return False
    return True


def _writes(node: AnyNode) -> list[str]:
    """What a write grant names: the Action's tool, each tool an agent may write, or all."""
    if isinstance(node, ActionNode):
        return [node.tool]
    rules = node.writes if isinstance(node, AgentNode) and isinstance(node.writes, dict) else {}
    named = [t for t, r in rules.items() if r == "allow" and t != "*"]
    return [*named, "Agent writes"] if rules.get("*") == "allow" or not named else named


def grant_pins(spec: Spec, node: str | None, pin: str | None) -> dict[str, str]:
    """What a grant row pins: its step as granted, or what a workflow-wide waiver covers."""
    if node is None:
        return {"waiver_hash": pin} if pin else {}
    return {"node_hash": node_hash(spec.nodes[node])} if node in spec.nodes else {}


def _classes_and_grants(
    spec: Spec, catalog: Catalog | None, tainted: set[str], run_budget_usd: float
) -> tuple[dict[str, list[RuleClass]], list[Grant]]:
    classes: dict[str, list[RuleClass]] = {}
    grants: list[Grant] = []
    exposed: list[list[str]] = []
    for node_id, node in spec.nodes.items():
        writes = node_writes(node, catalog)
        # Every tainted step, not just `node_writes` ones: `writes: policy` writes under it too.
        if node_id in tainted and not bound_by(spec, node_id):
            exposed.append([node_id, node_hash(node)])
        scopes = node_scopes(node)
        c: list[RuleClass] = ["U"] if node_id in tainted else []
        if isinstance(node, AgentNode | ForEachNode) or (
            isinstance(node, ActionNode) and not tool_writes(node.tool, catalog)
        ):
            c.append("S")
        if writes or scopes:
            c.append("W")
        grants += [Grant(kind="scoped_write", node=node_id, detail=scope_text(s)) for s in scopes]
        classes[node_id] = c
        if writes and not bound_by(spec, node_id) and not isinstance(node, CodeNode):
            grants += [
                Grant(kind="unattended_write", node=node_id, detail=t) for t in _writes(node)
            ]
        inner = node.do if isinstance(node, ForEachNode) else node
        if isinstance(inner, AgentNode) and inner.builtins not in (None, "none"):
            detail = "All built-ins" if inner.builtins == "all" else "Read built-ins"
            grants.append(Grant(kind="builtins", node=node_id, detail=detail))
        if isinstance(inner, CodeNode) and inner.network == "on":
            grants.append(Grant(kind="code_network", node=node_id, detail="Network on"))
        if waiver := waiver_of(node):
            grants.append(Grant(kind="untrusted_waiver", node=node_id, detail=waiver))
    if spec.untrusted_waiver:
        # Pinned to what it covers, so a new or changed tainted step needs a fresh approval.
        covered = json.dumps([spec.untrusted_waiver, sorted(exposed)])
        pin = hashlib.sha256(covered.encode()).hexdigest()
        grants.append(Grant(kind="untrusted_waiver", detail=spec.untrusted_waiver, pin=pin))
    for trigger in spec.triggers or []:
        if isinstance(trigger, WebhookTrigger) and not trigger.verify:
            grants.append(Grant(kind="unverified_webhook", detail=trigger.id))
    budget = max(
        (spec.defaults and spec.defaults.budget_usd) or 0,
        (spec.limits and spec.limits.budget_usd) or 0,
    )
    if budget > run_budget_usd:
        grants.append(Grant(kind="budget_over_default", detail=f"{fmt_usd(budget)} a run"))
    if spec.sealed:
        grants.append(Grant(kind="sealed", detail=SEALED_GRANT))
    return classes, grants
