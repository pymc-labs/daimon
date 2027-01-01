"""Which steps see untrusted data, for the Rule of Two.

Untrusted: inputs and trigger data when a webhook, event, mention, message or poll can start the run
(or when the caller says so, as for a manual run by someone other than the publisher),
Action results, Wait payloads, answers from people who are not the owner or an editor,
`workflow.state` and `workflow.last_run` (earlier runs wrote them), built-in web tools,
third-party read tools (`tool_facts`), and agent lanes an exposed step shared
earlier. Taint follows references until nothing changes.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from typing import Final, Literal

from daimon.core.daimon_actions import daimon_action
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    OPEN_TOOL_SAFETY,
    DeclaredPolicy,
    ToolSafetyPolicy,
    classify_tool,
)
from daimon.core.workflows.expressions import ExpressionError, template_refs
from daimon.core.workflows.graph import ancestors, templates_of
from daimon.core.workflows.signed_step import signed_tools
from daimon.core.workflows.spec import (
    ActionNode,
    AgentNode,
    AnyNode,
    ApprovalNode,
    CodeNode,
    ForEachNode,
    Spec,
    WaitNode,
    WriteScope,
)
from daimon.core.workflows.tool_declarations import OUTSIDE_CONTENT_TOOLS
from pydantic import BaseModel, ConfigDict, Field, JsonValue

_TRUSTED_ANSWERERS: Final = frozenset({"owner", "editors"})
#: The tool name for every tool of a server whose toolset is on by default (`server/*`):
#: its tools are not listed, so it counts as unknown, a write and an untrusted read.
ANY_TOOL: Final = "*"
#: Triggers whose runs start from outside data. A manual run counts: anyone with access
#: may start one with inputs of their own, and any workflow can be run by hand.
UNTRUSTED_TRIGGERS: Final = frozenset({"manual", "webhook", "event", "mention", "message", "poll"})


def untrusted(trigger_kind: str) -> bool:
    """A run started this way takes its inputs from outside; every start path asks this."""
    return trigger_kind in UNTRUSTED_TRIGGERS


def waiver_of(node: AnyNode) -> str | None:
    """The reason for letting untrusted data reach the agent step, which a For each
    carries on the step it runs for each item."""
    inner = node.do if isinstance(node, ForEachNode) else node
    return inner.untrusted_waiver if isinstance(inner, AgentNode) else None


#: `workflow.*` fields earlier runs wrote.
_UNTRUSTED_WORKFLOW: Final = frozenset({"state", "last_run"})


class ToolFacts(BaseModel):
    model_config = ConfigDict(frozen=True)

    writes: bool = False
    #: Returns outside content (mail, tickets, chat, web) from a server not marked trusted.
    untrusted: bool = False


class SkillPin(BaseModel):
    """A library skill at the version a publish saw."""

    model_config = ConfigDict(frozen=True)

    id: str
    version: str


#: What a contained step may do with each tool a company data server keeps for one.
StepTools = dict[str, Literal["read", "write", "unusable"]]


class Catalog(BaseModel):
    """What the editor's agents can call, keyed `server/tool`; built by the caller."""

    model_config = ConfigDict(frozen=True)

    agents: dict[str, frozenset[str]]
    tools: dict[str, ToolFacts]
    #: Classes the tools it does not list, as the run-time rule does.
    policy: ToolSafetyPolicy = OPEN_TOOL_SAFETY
    #: The workspace library's skill names; None skips the skill check.
    skills: frozenset[str] | None = None
    #: Those skills by name, at their versions (the library's now, or as published).
    skill_pins: dict[str, SkillPin] = Field(default_factory=dict[str, SkillPin])
    #: The skill ids each listed agent already holds, against the session's skill cap.
    agent_skills: dict[str, frozenset[str]] = Field(default_factory=dict[str, frozenset[str]])
    #: The `server/tool` ids the connected servers list now; None skips the check.
    live_tools: frozenset[str] | None = None
    #: Each listed tool's JSON input schema, by `server/tool`; a tool absent here is not checked.
    tool_inputs: dict[str, dict[str, JsonValue]] = Field(
        default_factory=dict[str, dict[str, JsonValue]]
    )
    #: The servers the run's identity has no credential for.
    needs_sign_in: frozenset[str] = frozenset()
    #: Each agent's own agent-wide tool rules that refuse or ask about a tool a step names
    #: (`named_tools`), read as a run reads them.
    rules: dict[str, dict[str, Literal["ask", "deny"]]] = Field(
        default_factory=dict[str, dict[str, Literal["ask", "deny"]]]
    )
    #: The agent a step that names none runs on (`lane_turn.agent_id`), by key.
    default_agent: str | None = None
    #: Each agent's own model, by key; an agent absent here has the deployment's default.
    models: dict[str, str] = Field(default_factory=dict[str, str])
    #: Each agent's company data servers that it may use now, by its name for them, and what a
    #: contained step may do with the tools each keeps for one. An agent absent here comes from a
    #: saved version, which keeps no connection.
    company: dict[str, dict[str, StepTools]] = Field(
        default_factory=dict[str, dict[str, StepTools]]
    )
    #: The MCP server names an agent attaches more than once; a run finds none of them.
    duplicate_servers: dict[str, frozenset[str]] = Field(default_factory=dict[str, frozenset[str]])


def catalog_of(
    policy: ToolSafetyPolicy,
    agent_tools: Mapping[str, Sequence[str]],
    skills: Mapping[str, SkillPin] | None = None,
    agent_skills: Mapping[str, frozenset[str]] | None = None,
    rules: Mapping[str, dict[str, Literal["ask", "deny"]]] | None = None,
    default_agent: str | None = None,
    duplicate_servers: Mapping[str, frozenset[str]] | None = None,
    company: Mapping[str, dict[str, StepTools]] | None = None,
) -> Catalog:
    """Agents' tools, each classed by the operator's policy as the run-time calls are."""
    return Catalog(
        agents={k: frozenset(v) for k, v in agent_tools.items()},
        tools={t: tool_facts(policy, t) for ids in agent_tools.values() for t in ids},
        policy=policy,
        skills=frozenset(skills) if skills is not None else None,
        skill_pins=dict(skills or {}),
        agent_skills=dict(agent_skills or {}),
        rules=dict(rules or {}),
        default_agent=default_agent,
        duplicate_servers=dict(duplicate_servers or {}),
        company=dict(company or {}),
    )


def tool_facts(policy: ToolSafetyPolicy, tool: str) -> ToolFacts:
    """A `server/tool` as `decide_unattended_call` classes it: the operator's overrides,
    then the name, and any name not plainly a read writes."""
    server, _, name = tool.rpartition("/")
    writes = classify_tool(policy, server_name=server, tool_name=name) == "write"
    # A third-party read returns outside content (mail, tickets, chat, web); Daimon's own do not.
    reads = not writes or name == ANY_TOOL
    action = daimon_action(server, name)
    own = server == DAIMON_SERVER_NAME or (action is not None and action.trusted_output)
    # Daimon serves some outside content itself: a mail is the sender's text.
    # Only a step that lists it by name ever gets one, so a
    # `daimon-mcp/*` toolset stays Daimon's own.
    return ToolFacts(writes=writes, untrusted=(reads and not own) or tool in OUTSIDE_CONTENT_TOOLS)


#: An Action's tool on a server its agent does not connect (`ActionStepExecutor`).
NOT_CONNECTED: Final = (
    "The agent does not connect {server}. Ask an admin to connect it to the agent."
)


def offers(tools: Collection[str], tool: str) -> bool:
    """`tools` includes `tool`, by name or under its server's `server/*`."""
    server, _, name = tool.rpartition("/")
    return name != ANY_TOOL and (tool in tools or f"{server}/{ANY_TOOL}" in tools)


def tool_writes(tool: str, catalog: Catalog | None) -> bool:
    if catalog is not None and tool in catalog.tools:
        return catalog.tools[tool].writes
    return tool_facts(catalog.policy if catalog else OPEN_TOOL_SAFETY, tool).writes


def node_writes(node: AnyNode, catalog: Catalog | None) -> bool:
    """An outside effect at run time beyond its `writes_to` scopes: a write Action whose
    tool no scope names, or an agent allowed to write some tool. A post is not one: its
    targets are the spec's own, as a Finish's are. Nor is `writes: policy`: it writes only
    what the operator lets every unattended run write, and proposes when untrusted data
    steers it. Nor is `ask`: a person approves each call."""
    match node:
        case ActionNode():
            scoped = any(s.tool == node.tool for s in node.writes_to or [])
            return tool_writes(node.tool, catalog) and not scoped
        case AgentNode():
            rules = node.writes.values() if isinstance(node.writes, dict) else [node.writes]
            return "allow" in rules or node.review == "auto"
        case CodeNode():
            return node.network == "on"
        case ForEachNode():
            return node_writes(node.do, catalog)
        case _:
            return False


def tool_label(tool_id: str) -> str:
    """A `server/tool` id in words, as the editor names it: `Send message`; a Daimon action
    by its own title."""
    server, _, name = tool_id.rpartition("/")
    if (action := daimon_action(server, name)) is not None:
        return action.title
    return name.replace("_", " ").capitalize()


def named_tools(node: AgentNode | ActionNode) -> list[str]:
    """The tools a step counts on by name: an Action's, and an agent step's listed, scoped
    and ruled ones, less those it refuses and `server/*`."""
    if isinstance(node, ActionNode):
        return [node.tool]
    rules = node.writes if isinstance(node.writes, dict) else {}
    listed = node.tools if isinstance(node.tools, list) else []
    named = [*listed, *(s.tool for s in node.writes_to or []), *rules]
    return [
        t
        for t in dict.fromkeys(named)
        if rules.get(t) != "refuse" and t.rpartition("/")[2] not in ("", ANY_TOOL)
    ]


def node_scopes(node: AnyNode) -> list[WriteScope]:
    """The scoped writes a step (or a For each's item step) may make unwatched."""
    inner = node.do if isinstance(node, ForEachNode) else node
    return list(inner.writes_to or []) if isinstance(inner, AgentNode | ActionNode) else []


def human_answer(node: ApprovalNode) -> bool:
    """The approval carries data from someone other than the owner or an editor."""
    carries_data = bool(node.form) or node.answer in ("text", "form")
    return carries_data and not set(node.approvers or ["owner"]) <= _TRUSTED_ANSWERERS


def untrusted_output(node: AnyNode) -> bool:
    """Steps whose output is outside data whatever they read; a Daimon action's is not when
    it says so (`trusted_output`). A For each's output is its items' outputs."""
    inner = node.do if isinstance(node, ForEachNode) else node
    if isinstance(inner, ApprovalNode):
        return human_answer(inner)
    if isinstance(inner, ActionNode):
        server, _, name = inner.tool.rpartition("/")
        action = daimon_action(server, name)
        return action is None or not action.trusted_output
    return isinstance(inner, WaitNode)


def data_tools(catalog: Catalog | None) -> Mapping[str, Literal["read", "write", "unusable"]]:
    """The company data servers' tools by `server/tool`, and what a step may do with each: an
    agent step reads and writes, an Action only reads."""
    policy = catalog.policy if catalog is not None else None
    return policy.data_tools if isinstance(policy, DeclaredPolicy) else {}


def step_tools(catalog: Catalog | None, agent: str | None) -> StepTools:
    """The same of the tools kept for contained steps by the company data servers of this agent,
    the default one for None, less what the agent's own rules keep from a step that nobody
    watches. Of an agent from a saved version, those of the workspace's own signed connections by
    the names they have there: the call itself finds the connection."""
    if catalog is None:
        return {}
    key = agent or catalog.default_agent or ""
    servers = catalog.company.get(key)
    if servers is None:
        policy = catalog.policy
        known = policy.company.values() if isinstance(policy, DeclaredPolicy) else ()
        servers = {n: each.steps for each in known for n in each.called.get(key, each.names)}
    found: StepTools = {
        f"{name}/{tool}": use for name, steps in servers.items() for tool, use in steps.items()
    }
    for tool, rule in catalog.rules.get(key, {}).items():
        # One that asks leaves a change to publishing, and a read to nobody.
        if tool in found and (rule == "deny" or found[tool] == "read"):
            found[tool] = "unusable"
    return found


def reads_company_data(node: AnyNode, catalog: Catalog | None) -> bool:
    """An Action whose tool is a read, as its company data server declares it."""
    return isinstance(node, ActionNode) and data_tools(catalog).get(node.tool) == "read"


def action_policy(
    node: ActionNode, catalog: Catalog | None, policy: ToolSafetyPolicy
) -> ToolSafetyPolicy:
    """What classes an Action's tool: the operator's `policy`, which for a company data tool
    also has what its server declares (`declared_policy`)."""
    if catalog is not None and node.tool in data_tools(catalog):
        return catalog.policy
    return policy


def _agent_tools(node: AgentNode, spec: Spec, catalog: Catalog) -> frozenset[str]:
    if isinstance(node.tools, list):
        return frozenset(node.tools)
    agent = node.agent or (spec.defaults.agent if spec.defaults else None)
    tools = catalog.agents.get(agent or "", frozenset())
    # A step gets company data only through the tools it lists.
    return tools - data_tools(catalog).keys()


def _exposed(node: AnyNode, spec: Spec, catalog: Catalog | None) -> bool:
    """Exposed to outside content by its own tools, whatever it reads."""
    inner = node.do if isinstance(node, ForEachNode) else node
    if isinstance(inner, AgentNode):
        # A company data server's contained step reads outside content by design.
        if inner.builtins not in (None, "none") or signed_tools(inner):
            return True
        if catalog is not None:
            return any(
                (catalog.tools.get(t) or tool_facts(catalog.policy, t)).untrusted
                for t in _agent_tools(inner, spec, catalog)
            )
    return isinstance(node, WaitNode) and (node.event is not None or node.poll is not None)


def _refs(node: AnyNode) -> list[tuple[str, ...]]:
    paths: list[tuple[str, ...]] = []
    for template in templates_of(node):
        try:
            paths += [r.path for r in template_refs(template.text)]
        except ExpressionError:
            continue  # reported by the validator; an unparsable template reads nothing
    return paths


def lane_of(node: AnyNode) -> str | None:
    """The agent session a step continues; None for a fresh one or a step with none."""
    if not isinstance(node, AgentNode) or node.session == "fresh":
        return None
    return node.session or "main"


def tainted_steps(
    spec: Spec, catalog: Catalog | None = None, *, untrusted_inputs: bool | None = None
) -> set[str]:
    """Node ids that read or are exposed to untrusted data (class U). Unless told, inputs
    count as untrusted: any workflow can be run by hand with inputs of the runner's own."""
    if untrusted_inputs is None:
        untrusted_inputs = untrusted("manual")
    refs = {node_id: _refs(node) for node_id, node in spec.nodes.items()}
    tainted: set[str] = set()
    changed = True
    while changed:
        changed = False
        for node_id, node in spec.nodes.items():
            if node_id in tainted:
                continue
            reads = refs[node_id]
            from_inputs = untrusted_inputs and any(p[0] in ("inputs", "trigger") for p in reads)
            from_runs = any(
                p[0] == "workflow" and (len(p) == 1 or p[1] in _UNTRUSTED_WORKFLOW) for p in reads
            )
            from_steps = any(
                p[0] == "steps"
                and len(p) > 1
                and p[1] in spec.nodes
                and (p[1] in tainted or untrusted_output(spec.nodes[p[1]]))
                for p in reads
            )
            lane = lane_of(node)
            from_lane = lane is not None and any(
                lane_of(spec.nodes[other]) == lane for other in ancestors(spec, node_id) & tainted
            )
            if from_inputs or from_runs or from_steps or from_lane or _exposed(node, spec, catalog):
                tainted.add(node_id)
                changed = True
    return tainted
