"""One rule for every third-party call a workflow makes with nobody watching: an agent
step's tool call, an Action, and the send of an approved proposal.

`decide_unattended_call` is the only place that says whether such a call goes out, is
recorded as a proposal for a person to review, or is refused. A contract test holds every
Action call and proposal send to it. `scope_allows` is the pure matcher for `writes_to`.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Final, Literal

from daimon.core.continuity.watch_projection import project
from daimon.core.daimon_actions import DAIMON_ACTIONS_SERVER, daimon_action
from daimon.core.own_tools import REPEATABLE_STEP_TOOLS
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    ToolAnnotations,
    ToolSafetyPolicy,
    classify_tool,
    operator_denied_key,
)
from daimon.core.workflows.lanes import agent_of
from daimon.core.workflows.signed_step import signed_tools
from daimon.core.workflows.spec import (
    ActionNode,
    AgentNode,
    ApprovalNode,
    ArgRule,
    OtherTools,
    Spec,
    WriteRule,
    WriteScope,
    containment,
    held_tools,
)
from daimon.core.workflows.taint import Catalog, node_scopes, step_tools, tainted_steps, waiver_of
from pydantic import JsonValue

Writes = Literal["refuse", "propose", "allow", "policy", "ask"]
#: An agent step's `writes`: one word for every write tool, or a rule per tool.
StepWrites = Writes | Mapping[str, WriteRule] | None
Verdict = Literal["allow", "propose", "refuse"]
#: Ledger event: ids an allowed call returned that a `created_by` rule may name later.
CREATED: Final = "write.created"
#: Ledger event: a write an untrusted-input waiver let go out with no person reviewing it.
WAIVED: Final = "write.waived"
#: Ledger event: a change about to leave for a company data server, saved before it does.
CHANGE_SENT: Final = "write.sent"
#: Ledger event: a sent change that certainly changed nothing.
CHANGE_FAILED: Final = "write.failed"
#: One plain address: exactly one `@`, and no display name, quotes, comments, `%` or `!` routes.
_ADDRESS: Final = re.compile(r"[A-Za-z0-9.#$&*+/=?^_{|}~-]+@([A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+)")


@dataclass(frozen=True)
class Call:
    """A third-party call as the step would make it.

    `writes` is what the step may do with writes (an Action under its grant is `allow`);
    `exposed` says untrusted data can steer it in this run (the Rule of Two at run time);
    `approved` says a person approved exactly this call (a bound approval whose hash still
    matches, or a reviewed proposal). `waived` says untrusted data can steer it but
    its maker let it go unreviewed; `exposed` is then False. `scopes` are the step's granted
    `writes_to` (empty while `workflow_scoped_writes` is off) and `created` the ids this
    run's earlier allowed calls returned, by `server/tool`.
    """

    server: str
    tool: str
    writes: Writes
    test: bool = False
    exposed: bool = False
    waived: bool = False
    approved: bool = False
    #: The server's own listing of the tool; only `readOnlyHint` can make a read of it.
    annotations: ToolAnnotations | None = None
    args: Mapping[str, JsonValue] = field(default_factory=dict[str, JsonValue])
    scopes: Sequence[WriteScope] = ()
    created: Mapping[str, Collection[str]] = field(default_factory=dict[str, Collection[str]])
    #: The step's `writes_to` names this tool, so its rule lets out only what a scope covers.
    limited: bool = False


@dataclass(frozen=True)
class Decision:
    verdict: Verdict
    reason: str | None = None
    message: str = ""


def decide_unattended_call(policy: ToolSafetyPolicy, call: Call) -> Decision:
    """Reads go out; operator denies never do; writes go out only when a person approved
    them or a grant allows them on a step untrusted data cannot steer. A test run never
    writes, though its asks still ask. Writes that need a person become proposals."""
    key = f"{call.server}/{call.tool}"
    if operator_denied_key(policy, server_name=call.server, tool_name=call.tool) is not None:
        return Decision("refuse", "denied", f"{key} is turned off here by the operator.")
    kind = classify_tool(
        policy, server_name=call.server, tool_name=call.tool, annotations=call.annotations
    )
    if kind == "read":
        return Decision("allow")
    if call.test:
        if call.writes == "ask":
            return Decision("propose", None, "A person reviews this write; a test never sends it.")
        return Decision("refuse", "test_run", "A test run never writes.")
    if call.approved or scope_allows(call.scopes, key, call.args, call.created):
        return Decision("allow")
    granted = call.writes in ("allow", "policy")
    if granted and call.limited:
        return Decision("refuse", "outside_limit", "This step's `writes_to` doesn't allow it.")
    if call.writes in ("propose", "ask") or (granted and call.exposed):
        reason = "untrusted" if call.exposed else None
        return Decision("propose", reason, "A person reviews this write before it is sent.")
    if granted:
        return Decision("allow", "waived" if call.waived else None)
    return Decision("refuse", "writes_refused", "This step may not write.")


def write_rule(writes: StepWrites, tool: str) -> Writes:
    """One write tool's rule in a step: its own entry, else `*`, else refuse; a word rules all."""
    if isinstance(writes, Mapping):
        return writes.get(tool) or writes.get("*") or "refuse"
    return writes or "refuse"


def other_tools_of(spec: Spec, node: AgentNode) -> OtherTools:
    """What a call outside the step's approved tools does: its own word, else the workflow's.
    A contained step has only its own tools."""
    if containment(node) is not None:
        return "refuse"
    return node.other_tools or (spec.defaults and spec.defaults.other_tools) or "refuse"


def unset_rule(writes: StepWrites, tool: str) -> bool:
    """Whether the step's `writes` says nothing about this tool."""
    if isinstance(writes, Mapping):
        return tool not in writes and "*" not in writes
    return writes is None


def preapproved(node: AgentNode, tool: str) -> bool:
    """Whether publishing approved this tool for the step: listed, with its writes allowed. A
    step with no `tools` list approves only what its `writes` names, never by `*` or a word.
    A contained step approves only a tool of a list that fits its profile."""
    if containment(node) is not None and tool not in held_tools(node, (tool,)):
        return False
    if isinstance(node.tools, list):
        return tool in node.tools and write_rule(node.writes, tool) == "allow"
    return isinstance(node.writes, Mapping) and node.writes.get(tool) == "allow"


def company_tools(
    spec: Spec, node: object, catalog: Catalog | None
) -> dict[str, Literal["read", "write"]]:
    """The company data tools a contained step may use now, each with its kind: those it lists that
    its agent's company server declares for such steps in this workspace, less what the operator,
    an admin (`declared_policy`), the agent's own rules (`step_tools`) or the step's own `writes`
    keep from it. A write needs the yes of publishing. Validation, its turn, its session and each
    call all ask this, and nothing else decides it. Empty without a catalog, and for every other
    node."""
    if not isinstance(node, AgentNode) or not (listed := signed_tools(node)):
        return {}
    known, held = step_tools(catalog, agent_of(spec, node)), dict[str, Literal["read", "write"]]()
    rules = node.writes if isinstance(node.writes, dict) else {}
    refused = {tool for tool, rule in rules.items() if rule == "refuse"}
    for tool in listed:
        use = known.get(tool, "unusable")
        if use == "read" and tool not in refused or use == "write" and preapproved(node, tool):
            held[tool] = use
    return held


def asks_now(node: AgentNode) -> bool:
    """A step with a rule per tool asks mid-step: the agent waits for the answer and goes on
    with it. A single word reviews the step's proposals after its turn."""
    return isinstance(node.writes, dict)


def may_run_again(policy: ToolSafetyPolicy, node: ActionNode) -> bool:
    """An Action that is safe to run twice: marked idempotent or a tool the rule reads; a
    Daimon action only when it says so (repeatable, or a read)."""
    server, tool = node.tool.split("/", 1)
    if server == DAIMON_ACTIONS_SERVER:
        # Daimon knows whether its own action is safe twice; the author cannot say so.
        action = daimon_action(server, tool)
        return action is not None and (action.repeatable or action.effect == "read")
    if server == DAIMON_SERVER_NAME and tool in REPEATABLE_STEP_TOOLS:
        # Replacing a whole feed changes nothing the second time, so a refusal or a failed
        # check is a plain failure to retry, never "it may have gone out".
        return True
    return (
        bool(node.idempotent) or classify_tool(policy, server_name=server, tool_name=tool) == "read"
    )


def scope_allows(
    scopes: Sequence[WriteScope],
    tool: str,
    args: Mapping[str, JsonValue],
    created: Mapping[str, Collection[str]],
) -> bool:
    """Some scope for `tool` covers the call: each argument is named in `free` or passes its
    `where` rule, and every `where` argument is there. A list passes when each item does."""
    return any(s.tool == tool and s.where and _fits(s, args, created) for s in scopes)


def _fits(
    scope: WriteScope, args: Mapping[str, JsonValue], created: Mapping[str, Collection[str]]
) -> bool:
    free = frozenset(scope.free or ())
    return all(_present(args, path) for path in scope.where) and all(
        _covered(scope, free, name, value, created) for name, value in args.items()
    )


def _present(args: Mapping[str, JsonValue], path: str) -> bool:
    value: JsonValue = dict(args)
    for part in path.split("."):
        if not isinstance(value, dict) or part not in value:
            return False
        value = value[part]
    return True


def _covered(
    scope: WriteScope,
    free: frozenset[str],
    path: str,
    value: JsonValue,
    created: Mapping[str, Collection[str]],
) -> bool:
    """`path` is free, passes its rule, or is an object whose every key is covered."""
    if path in free:
        return True
    if path in scope.where:
        return _passes(scope.where[path], value, created)
    deeper = any(p.startswith(f"{path}.") for p in (*scope.where, *free))
    return (
        deeper
        and isinstance(value, dict)
        and all(_covered(scope, free, f"{path}.{k}", v, created) for k, v in value.items())
    )


def _passes(rule: ArgRule, value: JsonValue, created: Mapping[str, Collection[str]]) -> bool:
    if isinstance(value, list):
        return bool(value) and all(_passes(rule, v, created) for v in value)
    # `type is` keeps True from matching 1.
    if any(type(value) is type(x) and value == x for x in rule.in_ or ()):
        return True
    if not isinstance(value, str):
        return False
    if any(value.startswith(p) for p in rule.prefix or ()):
        return True
    address = _ADDRESS.fullmatch(value)
    domains = {d.lower() for d in rule.domains or ()}
    if address and address.group(1).lower() in domains:
        return True
    return rule.created_by is not None and value in created.get(rule.created_by.tool, ())


def created_paths(spec: Spec) -> dict[str, frozenset[str]]:
    """By `server/tool`, where in its result each `created_by` rule of the spec finds an id."""
    paths: dict[str, set[str]] = {}
    for node in spec.nodes.values():
        for scope in node_scopes(node):
            for rule in scope.where.values():
                if rule.created_by is not None:
                    paths.setdefault(rule.created_by.tool, set()).add(rule.created_by.id)
    return {tool: frozenset(p) for tool, p in paths.items()}


def created_by_tool(events: Iterable[Mapping[str, JsonValue]]) -> dict[str, set[str]]:
    """The run's `CREATED` events' data as the ids each `server/tool` returned."""
    created: dict[str, set[str]] = {}
    for data in events:
        tool, ids = data.get("tool"), data.get("ids")
        if isinstance(tool, str) and isinstance(ids, list):
            created.setdefault(tool, set()).update(i for i in ids if isinstance(i, str))
    return created


def created_ids(paths: Collection[str], result: JsonValue) -> list[str]:
    """The ids at `paths` in a call's result; a path that finds no text finds nothing."""
    ids: list[str] = []
    for path in sorted(paths):
        try:
            found = project(result, path)
        except ValueError:
            continue
        if isinstance(found, str) and found not in ids:
            ids.append(found)
    return ids


def exposed_at_run(
    spec: Spec, node_id: str, *, untrusted_inputs: bool, catalog: Catalog | None = None
) -> bool:
    """Untrusted data reaches this step in this run, and no waiver covers it (the step's own
    or the workflow's)."""
    if spec.untrusted_waiver or waiver_of(spec.nodes[node_id]):
        return False
    return node_id in tainted_steps(spec, catalog, untrusted_inputs=untrusted_inputs)


def waiver_at_run(
    spec: Spec, node_id: str, *, untrusted_inputs: bool, catalog: Catalog | None = None
) -> str | None:
    """The waiver's reason when untrusted data reaches this step in this run and a waiver lets
    its writes go unreviewed: the step's own, else the workflow's."""
    reason = waiver_of(spec.nodes[node_id]) or spec.untrusted_waiver
    tainted = reason and node_id in tainted_steps(spec, catalog, untrusted_inputs=untrusted_inputs)
    return reason if tainted else None


def bound_by(spec: Spec, node_id: str) -> str | None:
    """The approval whose `binds` names this Action, if any."""
    for approval_id, node in spec.nodes.items():
        if isinstance(node, ApprovalNode):
            binds = [node.binds] if isinstance(node.binds, str) else node.binds or []
            if node_id in binds:
                return approval_id
    return None


def call_hash(tool: str, args: JsonValue) -> str:
    """The digest an approval binds: the exact tool and arguments a person approved."""
    blob = json.dumps({"tool": tool, "args": args}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode()).hexdigest()
