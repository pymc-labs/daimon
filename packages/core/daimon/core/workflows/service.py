"""Workflow commands: what the web routes and the chat tools both do.

Each function takes an `Env` (who is asking, and the clock) and opens its own transaction.
The roles come from `access`; a refusal is a `WorkflowError` whose text is for the person
and names who can help. Runs start, stop and move only through `runs`.
"""

from __future__ import annotations

import contextlib
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Final, Literal, cast

import structlog
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.admin_steps import admin_only_step, may_run_admin_step
from daimon.core.agent_servers import AgentServer, reached_by, usable_by
from daimon.core.config import Settings
from daimon.core.connections.calls import ByAgent, CallDeps
from daimon.core.connections.declared import declared_policy
from daimon.core.cursor import Cursor, Page
from daimon.core.daimon_actions import COMPANY_EMAILS_TOOL
from daimon.core.routine_files import RoutineFile
from daimon.core.stores import accounts, identity, security_audit, web_people, workflow_waits
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.stores import workflow_reads as reads
from daimon.core.stores import workflow_runs as runs_store
from daimon.core.stores import workflow_triggers as triggers_store
from daimon.core.stores import workflows as store
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workflow_run_events import list_events
from daimon.core.stores.workflow_runs import GrantRow, RunRow
from daimon.core.stores.workflows import WorkflowAccessRow, WorkflowRow, WorkflowVersionRow
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ResolvedAgentToolRule, ToolCall
from daimon.core.turn.approvals import RuleLookup, agent_rule_lookup
from daimon.core.workflows import (
    board,
    exchange,
    gate,
    people,
    run_views,
    runs,
    views,
)
from daimon.core.workflows import catalog as tool_catalogs
from daimon.core.workflows import context as turn_context
from daimon.core.workflows.access import Rights, Who, holders, may_run, rights_of, who_of
from daimon.core.workflows.delivery import EACH_RUN, DestinationCheck, destination_problems
from daimon.core.workflows.lanes import agent_of
from daimon.core.workflows.preflight import (
    Cleared,
    Place,
    Refusal,
    check,
    default_agent_name,
    feature_refusals,
    member_reads,
    origin_warnings,
    private_reach,
    provider_refusals,
    spend_block,
    step_provider,
)
from daimon.core.workflows.runs import MAX_CHAIN_DEPTH, Sessions
from daimon.core.workflows.spec import (
    MACHINE_TRIGGERS,
    ActionNode,
    AgentNode,
    ApprovalNode,
    CallTrigger,
    CodeNode,
    ForEachNode,
    Spec,
    WebhookTrigger,
    WorkflowNode,
    can_spend,
    dump_spec,
    node_hash,
    parse_spec,
    same_steps,
    slug,
    spec_hash,
)
from daimon.core.workflows.taint import Catalog, data_tools, named_tools, tool_label
from daimon.core.workflows.templates import load_template
from daimon.core.workflows.tool_client import own_server_url
from daimon.core.workflows.validate import (
    Caps,
    Grant,
    Problem,
    Validation,
    grant_pins,
    validate_document,
)
from daimon.core.workflows.views import obj
from mux.contracts.config import DEFAULT_BACKEND
from mux.profiles import PROVIDER_LABELS
from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

GONE = "This workflow is gone, or it is not shared with you."
RUN_GONE = "This run is gone, or you cannot see it."
_ACTIVE = ("queued", "running", "waiting")
log = structlog.get_logger(__name__)


class WorkflowError(Exception):
    """A refusal in words for the person."""


class NotFound(WorkflowError): ...


class Forbidden(WorkflowError): ...


class Invalid(WorkflowError): ...


class Refused(WorkflowError): ...


class NotMaker(WorkflowError): ...


class Off(WorkflowError): ...


class Stale(WorkflowError):
    """The draft moved on since the caller read it; `draft` is what is there now."""

    def __init__(self, draft: views.Draft) -> None:
        super().__init__("Someone else changed this draft.")
        self.draft = draft


@dataclass(frozen=True)
class Env:
    sm: Sessions
    settings: Settings
    who: Who
    now: datetime
    #: The caller's agents; every validation classes their tools (none means no agents).
    agents: tool_catalogs.AgentLister | None = None
    #: The workspace's library skills; none means a step's `skills` cannot be checked.
    skills: tool_catalogs.SkillLister | None = None
    #: The workspace's environment names; none means a Code step's `environment` is not checked.
    environments: tool_catalogs.EnvironmentLister | None = None
    #: The surface's check that a channel or thread takes posts (`DestinationResolver`).
    destinations: DestinationCheck | None = None
    #: How to ask a server that lists tools per person for the caller's; none means a step's
    #: tool on one is checked only when it runs.
    connections: CallDeps | None = None
    #: The agent that shows the answer, where one does: that server then lists what it lists there.
    reader: Callable[[], Awaitable[ByAgent | None]] | None = None


class Patch(BaseModel):
    name: str | None = None
    visibility: Literal["private", "shared"] | None = None
    monthly_cap_usd: float | None = None
    paused: bool | None = None
    editors: list[str] | None = None
    runners: list[str] | None = None


class NewWorkflow(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    from_: Literal["template", "blank", "import"] = Field(alias="from")
    template: str | None = None
    name: str | None = None
    yaml: str | None = None


async def ensure_on(env: Env) -> None:
    if not await gate.enabled(env.sm, env.settings, env.who.tenant_id):
        raise Off(gate.OFF)


# ---------- loading and rights ----------


async def _owner_name(session: AsyncSession, workflow: WorkflowRow) -> str:
    names = await views.people_of(session, workflow.tenant_id, [workflow.owner_account_id])
    return views.person(names, workflow.owner_account_id).name


async def _load(
    session: AsyncSession, env: Env, workflow_id: uuid.UUID, *, lock: bool = False
) -> tuple[WorkflowRow, list[WorkflowAccessRow], Rights]:
    workflow = await store.get_workflow(
        session, tenant_id=env.who.tenant_id, workflow_id=workflow_id, lock=lock
    )
    if workflow is None:
        raise NotFound(GONE)
    access = await store.list_access(session, tenant_id=workflow.tenant_id, workflow_id=workflow.id)
    rights = rights_of(workflow, access, env.who)
    if not rights.view:
        raise NotFound(GONE)
    return workflow, access, rights


async def _need(session: AsyncSession, workflow: WorkflowRow, allowed: bool, what: str) -> None:
    if not allowed:
        raise Forbidden(f"Only {what} can do this. Ask {await _owner_name(session, workflow)}.")


async def _budget(env: Env, workflow_id: uuid.UUID | None = None) -> float:
    """The default run budget at the workflow's home (the workspace's for a list); a spec
    over it needs its maker's grant, as each run's preflight reads it."""
    features = (
        await gate.home_features(env.sm, env.settings, env.who.tenant_id, workflow_id)
        if workflow_id is not None
        else await gate.features_at(env.sm, env.settings, env.who.tenant_id)
    )
    return float(features.run_budget_usd) if features else 5.0


async def _view(
    env: Env,
    session: AsyncSession,
    workflow: WorkflowRow,
    access: Sequence[WorkflowAccessRow] | None = None,
    *,
    budget: float,
) -> views.Workflow:
    """`budget` is read before the transaction opens: its read takes a connection of its own."""
    return await views.workflow_view(
        session,
        workflow,
        env.who,
        now=env.now,
        default_budget_usd=budget,
        policy=await declared_policy(session, env.settings, env.who.tenant_id),
        dm_policies=env.settings.direct_message_policies,
        access=access,
    )


_STRICTNESS = {"allow": 0, "ask": 1, "deny": 2}


def _rule_channels(spec: object) -> list[str | None]:
    """Where a run reads its agents' tool rules: agent-wide, home, and each channel a mention
    or message trigger names (the run's origin, `action_step._origin_channel`)."""
    raw = obj(spec)
    home = obj(raw.get("home")).get("channel")
    found: list[str | None] = [None, home if isinstance(home, str) else None]
    triggers = raw.get("triggers")
    for trigger in cast("list[object]", triggers) if isinstance(triggers, list) else []:
        channels = obj(trigger).get("channels")
        if obj(trigger).get("kind") in ("mention", "message") and isinstance(channels, list):
            found += [c for c in cast("list[object]", channels) if isinstance(c, str)]
    return list(dict.fromkeys(found))


async def _servers(
    env: Env, agents: Sequence[BetaManagedAgentsAgent], account_id: uuid.UUID
) -> dict[str, list[AgentServer]]:
    """What each agent has for the person its runs act as, by agent id. What a server lists for
    that person alone is read only where they are the caller."""
    if not agents:
        return {}
    calls = env.connections if account_id == env.who.account_id else None
    reader = None if calls is None or env.reader is None else await env.reader()
    reached = await reached_by(
        env.sm, tenant_id=env.who.tenant_id, account_id=account_id, calls=calls, reader=reader
    )
    return {agent.id: usable_by(agent, reached) for agent in agents}


async def _catalog(env: Env, spec: object, account_id: uuid.UUID) -> Catalog:
    channels = _rule_channels(spec)
    listed = await env.agents() if env.agents is not None else ()
    held = await _servers(env, listed, account_id)

    async def again() -> Sequence[BetaManagedAgentsAgent]:
        return listed

    def rules_of(agent: BetaManagedAgentsAgent) -> RuleLookup:
        servers = {s.name: s.address for s in held.get(agent.id, ())}
        lookups = [
            agent_rule_lookup(
                env.sm,
                tenant_id=env.who.tenant_id,
                agent_id=agent.id,
                server_urls=servers,
                channel_id=channel,
            )
            for channel in channels
        ]

        async def strictest(call: ToolCall) -> ResolvedAgentToolRule | None:
            found = [r for lookup in lookups if (r := await lookup(call)) is not None]
            return max(found, key=lambda r: _STRICTNESS[r.rule], default=None)

        return strictest

    async with env.sm() as session:
        policy = await declared_policy(session, env.settings, env.who.tenant_id)
    return await tool_catalogs.tool_catalog(
        policy,
        None if env.agents is None else again,
        env.skills,
        spec=spec,
        rules_of=rules_of,
        default_agent=slug(default_agent_name(env.settings)),
        servers=held,
    )


def _calls_workflow(spec: dict[str, Any]) -> bool:
    nodes = obj(spec.get("nodes")).values()
    return any(
        obj(node).get("kind") == "workflow" or obj(obj(node).get("do")).get("kind") == "workflow"
        for node in nodes
    )


#: What publish only warns about: what it can't know (the scheduler's keys, a platform read
#: that didn't answer), which the run refuses.
_UNKNOWABLE: Final = frozenset(
    {
        "provider_not_configured",
        "code_unavailable",
        "member_read_unverified",
        "admin_unverified",
    }
)


def _caps(settings: Settings) -> Caps:
    """The deployment's run limits, which each run holds a spec's own to."""
    held = settings.workflows
    return Caps(
        max_steps=held.max_steps,
        max_run_budget_usd=float(held.max_run_budget_usd),
        max_deadline_days=held.max_deadline_days,
        max_active_runs=held.max_active_runs,
    )


@dataclass
class _ListedOnce:
    """One agents listing per check: the catalog, live tools and lane checks share it."""

    of: tool_catalogs.AgentLister
    got: Sequence[BetaManagedAgentsAgent] | None = None

    async def __call__(self) -> Sequence[BetaManagedAgentsAgent]:
        if self.got is None:
            self.got = await self.of()
        return self.got


def listed_once(env: Env) -> Env:
    if env.agents is None or isinstance(env.agents, _ListedOnce):
        return env
    return replace(env, agents=_ListedOnce(env.agents))


def _parsed(document: dict[str, Any]) -> Spec | None:
    try:
        return parse_spec(cast("JsonValue", document))
    except ValidationError:
        return None


def _keep_published(
    validation: Validation, spec: Spec, versions: Sequence[WorkflowVersionRow]
) -> Validation:
    """`contained` is asked only of a step this publish adds or changes: one that some
    published version of this workflow already held, hash for hash, was published before the
    field and publishes as before, so such a version can be restored."""
    held = {
        (node_id, node_hash(node))
        for version in versions
        if (before := _parsed(version.spec)) is not None
        for node_id, node in before.nodes.items()
    }
    errors = [
        e
        for e in validation.errors
        if not (
            e.code == "needs_contained"
            and e.node in spec.nodes
            and (e.node, node_hash(spec.nodes[e.node])) in held
        )
    ]
    return validation.model_copy(update={"errors": errors})


async def publish_checks(
    env: Env,
    workflow: WorkflowRow,
    document: dict[str, Any],
    *,
    probe: bool,
    publisher: uuid.UUID | None = None,
    catalog: Catalog | None = None,
) -> Validation:
    """Every check publish makes, the one list validate, the draft view, Ask Daimon, publish,
    a request and its decision all show: the static validation, then the rules each run's
    preflight applies, run as the maker a publish by `publisher` (the caller unless named)
    would leave (`_maker`), each refusal a problem on its step. `probe` asks the chat
    platform who can read a channel; the draft view and Ask Daimon pass False and make no
    platform call."""
    env = listed_once(env)
    spec = _parsed(document)
    # At the spec's home, read off the row in hand: a routine's move checks one not yet made.
    features = await gate.home_features(env.sm, env.settings, env.who.tenant_id, workflow, spec)
    calls = _calls_workflow(document)
    async with env.sm() as session:
        tenant = await get_tenant(session, env.who.tenant_id)
        # Ids only, and only for a spec that calls a workflow: nothing else reads them.
        ids = await store.workflow_ids(session, tenant_id=env.who.tenant_id) if calls else None
        by = (
            await _maker(session, env, workflow, spec, publisher or env.who.account_id)
        ).account_id
        children = (
            await _called_specs(session, env.who.tenant_id, spec, by) if spec and calls else {}
        )
    catalog = catalog or await _catalog(env, document, by)
    listed = await env.agents() if env.agents is not None else ()
    if probe and spec is not None:
        default = slug(default_agent_name(env.settings))
        live, inputs, sign_in = await tool_catalogs.live_listing(
            env.sm,
            env.settings,
            env.who.tenant_id,
            listed,
            spec,
            default,
            await _servers(env, listed, by),
        )
        catalog = catalog.model_copy(
            update={"live_tools": live, "tool_inputs": inputs, "needs_sign_in": sign_in}
        )
    validation = validate_document(
        document,
        catalog,
        run_budget_usd=float(features.run_budget_usd) if features else 5.0,
        now=env.now,
        platform=tenant.platform if tenant is not None else None,
        workflows=ids,
        children=children,
        workflow_id=str(workflow.id),
        caps=_caps(env.settings).model_copy(
            update={"retention_days": features.retention_days if features else None}
        ),
    )
    if spec is None or tenant is None or features is None:
        return validation
    if any(e.code == "needs_contained" for e in validation.errors):
        async with env.sm() as session:
            versions = await store.list_versions(
                session, tenant_id=workflow.tenant_id, workflow_id=workflow.id
            )
        validation = _keep_published(validation, spec, versions)
    homed = workflow.model_copy(update=_sync(document))
    place = Place(workflow.tenant_id, homed, spec, workflow.live_version or 0, "live", by)
    errors = [*feature_refusals(features, spec)]
    if spec.sealed and workflow.status != "needs_owner" and by != workflow.owner_account_id:
        # Its runs act as the publisher, and only as its owner.
        errors.append(Refusal("sealed", "Only its owner can publish a sealed workflow."))
    steps = [n.do if isinstance(n, ForEachNode) else n for n in spec.nodes.values()]
    if own_server_url(env.settings) is None and any(
        isinstance(n, ActionNode) and n.tool.startswith(f"{DAIMON_SERVER_NAME}/") for n in steps
    ):
        errors.append(
            Refusal("own_tools_unserved", "This server can't call Daimon's own tools from a step.")
        )
    warnings: list[Refusal] = []
    async with env.sm() as session:
        errors += await provider_refusals(session, env.settings, place, tenant.platform)
        errors += await _publisher_refusals(session, tenant.platform, spec, by)
        errors += await _approver_refusals(session, tenant, spec)
        errors += await _children_refusals(env, session, spec, by, probe=probe)
        errors += await _admission_refusals(env, session, place, tenant.platform, probe=probe)
        warnings += await origin_warnings(session, env.settings, place, tenant.platform)
        warnings += await _lost_warnings(session, env.settings, place, tenant.platform, listed)
        warnings += await _webhook_warnings(session, workflow, spec, env.now)
        maker = by if by == (publisher or env.who.account_id) else None
        warnings += await _access_warnings(session, homed, spec, catalog, maker)
        home = place.workflow.home_channel_id
        if (
            can_spend(spec)
            and (
                block := await spend_block(
                    session, env.settings, tenant.id, tenant.platform, home, by, now=env.now
                )
            )
            is not None
        ):
            warnings.append(Refusal(block.reason, f"Runs wait for now: {block.message}"))
        if probe:
            errors += await _environment_refusals(env, spec)
            reads = member_reads(env.sm, env.settings, workflow.tenant_id)
            if (private := await private_reach(session, place, by, reads)) is not None:
                errors.append(private)
    if probe:  # It asks the platform, so with no transaction open.
        errors += await _admin_step_refusals(env, spec, by)
    # The surface checks as its caller: another publisher's places are left to the run.
    resolve = env.destinations if probe and by == env.who.account_id else None
    places = await destination_problems(
        env.sm,
        spec,
        tenant_id=tenant.id,
        publisher_id=by,
        resolve=resolve,
    )
    errors += [Refusal("destination_unavailable", p) for p in places.errors]
    warnings += [Refusal("destination_unseen", p) for p in places.warnings]
    warnings += [
        Refusal("destination_unchecked", f"Daimon couldn't check {p} just now. {EACH_RUN}")
        for p in places.unchecked
    ]
    warnings += [r for r in errors if r.reason in _UNKNOWABLE]
    errors = [r for r in errors if r.reason not in _UNKNOWABLE]
    return validation.model_copy(
        update={
            "errors": [*validation.errors, *(_problem("error", r) for r in errors)],
            "warnings": [*validation.warnings, *(_problem("warning", r) for r in warnings)],
        }
    )


async def _visible(
    session: AsyncSession, child: WorkflowRow | None, account_id: uuid.UUID
) -> WorkflowRow | None:
    """`child` when `account_id` may see it: a check reads nothing else's fields."""
    who = await who_of(session, child.tenant_id, account_id) if child is not None else None
    if child is None or who is None:
        return None
    access = await store.list_access(session, tenant_id=child.tenant_id, workflow_id=child.id)
    return child if rights_of(child, access, who).view else None


async def _called_specs(
    session: AsyncSession, tenant_id: uuid.UUID, spec: Spec, publisher: uuid.UUID
) -> dict[str, Spec]:
    """The specs of the workflows `spec` calls that `publisher` may see, and theirs down the
    chain, by id: the version each call pins, else the live one, as `triggers.start_called`
    starts it."""
    found: dict[str, Spec] = {}
    todo = [spec]
    while todo:
        for node in todo.pop().nodes.values():
            call = node.do if isinstance(node, ForEachNode) else node
            if not isinstance(call, WorkflowNode) or call.workflow in found:
                continue
            try:
                child_id = uuid.UUID(call.workflow)
            except ValueError:
                continue  # the validator names it
            child = await _visible(
                session,
                await store.get_workflow(session, tenant_id=tenant_id, workflow_id=child_id),
                publisher,
            )
            number = call.version if isinstance(call.version, int) else None
            number = number or (child.live_version if child is not None else None)
            row = (
                await store.get_version(
                    session, tenant_id=tenant_id, workflow_id=child_id, number=number
                )
                if number
                else None
            )
            if row is not None:
                found[call.workflow] = parse_spec(row.spec)
                todo.append(found[call.workflow])
    return found


#: Admission's refusals in workflow words; its own errors are routine words or codes.
_ADMIT_WORDS: Final = {
    "mail_step_held": (
        "it is closed, but its channel is limited to itself. Move it to another channel."
    ),
    "no_owner": "it has nobody to run as.",
    "tenant_not_found": "this team is gone.",
    "tenant_archived": "Daimon was removed from here.",
    "routine_dms_closed": "it posts to a DM that is closed to Daimon.",
    "owner_not_allowed": "it posts to a DM its agent may not use. Ask an admin.",
    "routine_destination_parent_unknown": "Daimon can't tell which channel its thread is in.",
    "access_policy_unreadable": "the team's access rules can't be read just now. Try again.",
    "invoker_not_allowed": "its agent can't run there as you. Ask an admin.",
    "restricted_source": "its place takes runs from its own people only. Ask an admin.",
    "runs_elsewhere": "its agent runs in another channel. Pick a place where it runs.",
    "bot_access_unavailable": "Daimon can't post there. Ask an admin to let it in.",
    "ask_held": "it can ask people questions, but its channel is limited to itself. "
    "Turn off its questions, or move it to another channel.",
}
_LAPSED_WORDS: Final = "you no longer have the role its agent needs. Ask an admin."


async def _no_bot_wait(*_: object, **__: object) -> bool:
    """The draft view's stand-in for the bot-access read: no platform call."""
    return False


async def _admission_refusals(
    env: Env, session: AsyncSession, place: Place, platform: str, *, probe: bool
) -> list[Refusal]:
    """Each agent step admitted at its place as the publisher, as its run admits it
    (`place.admit_step`): pinned agents, isolation, the bot locked out (asked of the
    platform only with `probe`), DMs closed, a role lapsed. Membership only the platform
    can tell, and a wait, are left to the run."""
    from daimon.core.fire.admit import AdmitReads
    from daimon.core.fire.admit import Refused as Denied
    from daimon.core.workflows.place import admit_step, workflow_subject

    by = place.run_as_account_id
    ids = await identity.platform_external_ids(
        session, tenant_id=place.tenant_id, platform=platform, account_ids=[by] if by else []
    )
    if by is None or (run_as := ids.get(by)) is None:
        return []  # `run_as_unlinked` names it
    reads = AdmitReads(env.sm, env.settings, None)
    if not probe:
        reads = replace(reads, bot_access_wait_on=_no_bot_wait)
    found: list[Refusal] = []
    for node_id, node in place.spec.nodes.items():
        inner = node.do if isinstance(node, ForEachNode) else node
        if not isinstance(inner, AgentNode):
            continue
        subject = workflow_subject(
            place.workflow,
            inner,
            home=place.workflow.home_channel_id,
            run_as=run_as,
            agent_name=agent_of(place.spec, inner) or default_agent_name(env.settings),
            agent_id="",
            platform=platform,
        )
        verdict = await admit_step(inner, subject, reads)
        if not isinstance(verdict, Denied) or (
            verdict.reason == "invoker_not_allowed" and platform == "discord"
        ):
            continue
        reason = "run_as_lapsed" if verdict.lapsed else verdict.reason
        why = _LAPSED_WORDS if verdict.lapsed else _ADMIT_WORDS.get(reason)
        why = why or "it can't run there as you. Ask an admin."
        found.append(Refusal(reason, f"Step {node_id}: {why}", node_id))
    return found


async def _access_warnings(
    session: AsyncSession,
    workflow: WorkflowRow,
    spec: Spec,
    catalog: Catalog,
    maker: uuid.UUID | None,
) -> list[Refusal]:
    """Who else reaches the publisher's access: people named to run the workflow use it, and
    all who can open its runs see what a company data step read. Admins always can, unsaid.
    `maker` is None when this publish leaves another person's access in use."""
    access = await store.list_access(session, tenant_id=workflow.tenant_id, workflow_id=workflow.id)
    shared = workflow.visibility == "shared"
    runs = maker is not None and (
        workflow.owner_account_id not in (None, maker)
        or (shared and any(r.role != "viewer" and r.account_id != maker for r in access))
    )
    known = data_tools(catalog).keys()
    steps = {k: n.do if isinstance(n, ForEachNode) else n for k, n in spec.nodes.items()}
    shown = {
        k: "company data this step reads"
        for k, n in steps.items()
        if isinstance(n, AgentNode | ActionNode) and not known.isdisjoint(named_tools(n))
    } | {
        k: "work emails this step lists"
        for k, n in steps.items()
        if isinstance(n, ActionNode) and n.tool == COMPANY_EMAILS_TOOL
    }
    if shown and shared:
        tail = ", and anyone who can run it uses your access." if runs else "."
        return [
            Refusal(
                "data_shown", f"Everyone who can open this workflow can see the {what}{tail}", k
            )
            for k, what in shown.items()
        ]
    return [Refusal("runs_as_you", "Anyone who can run it uses your access.")] if runs else []


async def _lost_warnings(
    session: AsyncSession,
    settings: Settings,
    place: Place,
    platform: str,
    agents: Sequence[BetaManagedAgentsAgent],
) -> list[Refusal]:
    """An agent step on an OpenAI or Gemini lane goes without what its agent has that the
    lane can't carry (`template_mcp.lost_tools`)."""
    from daimon.core.turn.template_mcp import lost_tools

    by_key = {tool_catalogs.agent_key(a): a for a in agents}
    default = slug(default_agent_name(settings))
    found: list[Refusal] = []
    for node_id, node in place.spec.nodes.items():
        inner = node.do if isinstance(node, ForEachNode) else node
        if not isinstance(inner, AgentNode):
            continue
        if (agent := by_key.get(agent_of(place.spec, inner) or default)) is None:
            continue
        provider = await step_provider(session, settings, place, inner, platform)
        if provider == DEFAULT_BACKEND or not (lost := lost_tools(agent, provider)):
            continue
        name = PROVIDER_LABELS.get(provider, provider)
        found.append(Refusal("tools_lost", lost_message(node_id, name, lost), node_id))
    return found


def lost_message(node_id: str, name: str, lost: Sequence[str]) -> str:
    keep = "it" if len(lost) == 1 else "them"
    return (
        f"Step {node_id} runs on {name}, which goes without {', '.join(lost)}. "
        f"Move the step to a channel on Anthropic to keep {keep}."
    )


def _problem(severity: Literal["error", "warning"], refusal: Refusal) -> Problem:
    return Problem(
        severity=severity, code=refusal.reason, message=refusal.message, node=refusal.node
    )


async def _publisher_refusals(
    session: AsyncSession, platform: str, spec: Spec, publisher: uuid.UUID
) -> list[Refusal]:
    """Runs act as the publisher: someone suspended can't, nor for a run nobody starts by
    hand, someone with no account on the chat platform (the CLI's operator)."""
    account = await accounts.get_account(session, publisher)
    if account is None or await who_of(session, account.tenant_id, publisher) is None:
        return [Refusal("run_as_not_allowed", "The person who publishes this is not on the team.")]
    automatic = any(t.kind in MACHINE_TRIGGERS for t in spec.triggers or [])
    if not automatic or platform not in ("discord", "slack", "teams"):
        return []
    linked = await identity.list_platform_principals_for_account(session, account_id=publisher)
    if any(p.platform == platform for p in linked):
        return []
    return [
        Refusal(
            "run_as_unlinked",
            f"Its scheduled and automatic runs act as whoever publishes it, and you have no "
            f"{platform.capitalize()} account here. Ask someone with one to publish it.",
        )
    ]


async def _admin_step_refusals(env: Env, spec: Spec, publisher: uuid.UUID) -> list[Refusal]:
    """Runs act as the publisher, so a step only an admin may run needs a publisher who is
    one now (`admin_steps`). A platform that cannot answer is a warning: each run asks again."""
    steps = {k: n.do if isinstance(n, ForEachNode) else n for k, n in spec.nodes.items()}
    found = {
        k: n.tool for k, n in steps.items() if isinstance(n, ActionNode) and admin_only_step(n.tool)
    }
    if not found:
        return []
    answer = await may_run_admin_step(
        env.sm, env.settings, tenant_id=env.who.tenant_id, account_id=publisher
    )
    if answer == "allowed":
        return []
    if answer == "unknown":
        return [
            Refusal(
                "admin_unverified",
                f"Step {k}: Daimon couldn't check just now whether you are an admin, which "
                f"{tool_label(tool)} needs. {EACH_RUN}",
                k,
            )
            for k, tool in found.items()
        ]
    return [
        Refusal(
            "admin_only_step",
            f"Step {k}: only an admin can use {tool_label(tool)}, and you are not one. "
            f"Ask an admin to publish this workflow.",
            k,
        )
        for k, tool in found.items()
    ]


async def _approver_refusals(session: AsyncSession, tenant: TenantRow, spec: Spec) -> list[Refusal]:
    """A named approver must be an account on the team with a chat account, or nobody they
    stand for can answer (`waits` drops them)."""
    found: list[Refusal] = []
    for node_id, node in spec.nodes.items():
        inner = node.do if isinstance(node, ForEachNode) else node
        if not isinstance(inner, ApprovalNode):
            continue
        for approver in inner.approvers or []:
            # One templated from item data is known only when the item runs.
            if not approver.startswith("person:") or "${{" in approver:
                continue
            if not await _reachable(session, tenant.id, tenant.platform, approver[7:]):
                found.append(
                    Refusal(
                        "approver_unavailable",
                        f"Step {node_id} names an approver who is not on the team here.",
                        node_id,
                    )
                )
    return found


async def _reachable(
    session: AsyncSession, tenant_id: uuid.UUID, platform: str, account: str
) -> bool:
    account_id = (await people.resolve(session, tenant_id, [account])).get(account)
    if account_id is None:
        return False
    row = await accounts.get_account(session, account_id)
    if row is None or row.tenant_id != tenant_id:
        return False
    linked = await identity.list_platform_principals_for_account(session, account_id=account_id)
    if platform == "web" or any(p.platform == platform for p in linked):
        return True
    # A member signed in to the web answers in its inbox.
    person = await web_people.get_person_for_account(
        session, tenant_id=tenant_id, account_id=account_id
    )
    return person is not None and person.kind == "member" and person.status == "active"


async def _children_refusals(
    env: Env,
    session: AsyncSession,
    spec: Spec,
    publisher: uuid.UUID,
    *,
    probe: bool,
    depth: int = 1,
) -> list[Refusal]:
    """Each called workflow as its call would start it (`triggers.start_called`): published
    with a call trigger, active, runnable by the publisher (who the caller's run acts as),
    within `MAX_CHAIN_DEPTH`, and clear of its own preflight, as its own maker, but the spend
    gate; its calls too."""
    found: list[Refusal] = []
    for node_id, node in spec.nodes.items():
        call = node.do if isinstance(node, ForEachNode) else node
        if not isinstance(call, WorkflowNode):
            continue
        try:
            child_id = uuid.UUID(call.workflow)
        except ValueError:
            continue  # the validator names it
        child = await store.get_workflow(session, tenant_id=env.who.tenant_id, workflow_id=child_id)
        if child is None:
            continue
        if await _visible(session, child, publisher) is None:
            message = f"Step {node_id} calls a workflow you can't see. Ask its owner to share it."
            found.append(Refusal("run_as_not_allowed", message, node_id))
            continue
        number = call.version if isinstance(call.version, int) else child.live_version
        row = (
            await store.get_version(
                session, tenant_id=child.tenant_id, workflow_id=child.id, number=number
            )
            if number is not None
            else None
        )
        called = parse_spec(row.spec) if row is not None else None
        refusal: Refusal | Cleared | None = None
        if (
            row is None
            or called is None
            or not any(isinstance(t, CallTrigger) for t in called.triggers or [])
        ):
            refusal = Refusal("not_callable", "it is not published with a call trigger.")
        elif depth > MAX_CHAIN_DEPTH:
            refusal = Refusal("too_deep", f"workflows call others {MAX_CHAIN_DEPTH} deep at most.")
        elif child.status != "active":
            refusal = Refusal("paused", "it is paused. Ask its owner.")
        elif not await may_run(session, child, publisher):
            refusal = Refusal("run_as_not_allowed", "you can't run it. Ask its owner.")
        elif (maker := row.maker_account_id) is None:
            refusal = Refusal("run_as_not_allowed", "whoever published it left. Ask its owner.")
        else:
            place = Place(child.tenant_id, child, called, row.number, "live", maker)
            reads = None if probe else _unprobed
            refusal = await check(
                env.sm, env.settings, place, now=env.now, may_read=reads, spend=False
            )
            found += await _children_refusals(
                env, session, called, maker, probe=probe, depth=depth + 1
            )
        if isinstance(refusal, Refusal):
            message = f"Step {node_id} calls {child.name}: {refusal.message}"
            found.append(Refusal(refusal.reason, message, node_id))
    return found


async def _unprobed(account_id: uuid.UUID, channel_id: str) -> bool | None:
    """The draft view's stand-in for a platform read: it asks nobody."""
    del account_id, channel_id
    return True


async def _webhook_warnings(
    session: AsyncSession, workflow: WorkflowRow, spec: Spec, now: datetime
) -> list[Refusal]:
    """A webhook that checks signatures refuses every delivery until it has a secret."""
    found: list[Refusal] = []
    for trigger in spec.triggers or []:
        if not isinstance(trigger, WebhookTrigger) or trigger.verify is None:
            continue
        row = await triggers_store.find_trigger(
            session, tenant_id=workflow.tenant_id, workflow_id=workflow.id, key=trigger.id
        )
        if row is None or not await triggers_store.live_secrets(
            session, trigger_id=row.id, now=now
        ):
            found.append(
                Refusal(
                    "no_secret",
                    f"The {trigger.id} webhook checks signatures but has no secret yet, so it "
                    "refuses every delivery. Add one in its settings.",
                )
            )
    return found


async def _environment_refusals(env: Env, spec: Spec) -> list[Refusal]:
    """A Code step's `environment` must be one the workspace has, or one Daimon seeds."""
    named = {
        node_id: inner.environment
        for node_id, node in spec.nodes.items()
        if isinstance(inner := node.do if isinstance(node, ForEachNode) else node, CodeNode)
        and inner.environment
    }
    if not named or env.environments is None:
        return []
    known = {*await env.environments(), *tool_catalogs.seeded_environments(env.settings)}
    return [
        Refusal(
            "unknown_environment",
            f"Step {node_id} runs in {name}, which this team has no cloud computer "
            "called. Pick one it has.",
            node_id,
        )
        for node_id, name in named.items()
        if name not in known
    ]


def _sync(spec: dict[str, Any]) -> store.Settings:
    """The columns a spec names: its name, visibility and home channel."""
    changes: store.Settings = {}
    if isinstance(spec.get("name"), str) and spec["name"]:
        changes["name"] = spec["name"][:120]
    if spec.get("visibility") in ("private", "shared"):
        changes["visibility"] = spec["visibility"]
    home = obj(spec.get("home")).get("channel")
    if isinstance(home, str):
        changes["home_channel_id"] = home
    return changes


# ---------- workflows ----------


async def list_workflows(env: Env) -> list[views.WorkflowSummary]:
    async with env.sm() as session:
        return await views.list_summaries(
            session,
            env.who,
            now=env.now,
            default_budget_usd=await _budget(env),
            policy=await declared_policy(session, env.settings, env.who.tenant_id),
        )


async def get(env: Env, workflow_id: uuid.UUID) -> views.Workflow:
    budget = await _budget(env, workflow_id)
    async with env.sm() as session:
        workflow, access, _ = await _load(session, env, workflow_id)
        return await _view(env, session, workflow, access=access, budget=budget)


BLANK: dict[str, Any] = {
    "schema": "daimon.workflow/v1",
    "triggers": [{"id": "manual", "kind": "manual"}],
    "start": "done",
    "nodes": {"done": {"kind": "finish", "title": "Done"}},
}


MADE_OUTSIDE_CHAT = store.MadeIn(known=True, channel_id=None, thread_id=None)
"""For a workflow made in the web app, the CLI or by a client, not in a channel or thread."""


async def create(
    env: Env, body: NewWorkflow, defaults_root: Path, *, made_in: store.MadeIn
) -> views.Workflow:
    """Create a draft. `made_in` is where the call came from, from its surface; a surface
    that cannot tell passes `known=False`, which keeps the workflow from posting by DM."""
    match body.from_:
        case "template":
            spec = load_template(defaults_root, body.template or "")
            if spec is None:
                raise NotFound("There is no such starter workflow.")
        case "blank":
            name = (body.name or "").strip()
            if not name:
                raise Invalid("Give the workflow a name.")
            spec = {**BLANK, "name": name[:120]}
        case "import":
            try:
                spec = exchange.parse(body.yaml or "")
            except exchange.NotAWorkflow as err:
                raise Invalid(str(err)) from err
    columns = _sync(spec)
    budget = await _budget(env)
    async with env.sm.begin() as session:
        workflow = await store.create_workflow(
            session,
            tenant_id=env.who.tenant_id,
            owner_account_id=env.who.account_id,
            name=columns.get("name", "Untitled"),
            spec=spec,
            home_channel_id=columns.get("home_channel_id"),
            visibility=columns.get("visibility", "private"),
            made_in=made_in,
        )
        return await _view(env, session, workflow, budget=budget)


async def patch(env: Env, workflow_id: uuid.UUID, body: Patch) -> views.Workflow:
    budget = await _budget(env, workflow_id)
    async with env.sm.begin() as session:
        workflow, _, rights = await _load(session, env, workflow_id, lock=True)
        given = body.model_fields_set
        if given - {"name"}:
            await _need(session, workflow, rights.manage, "the owner or an admin")
        else:
            await _need(session, workflow, rights.edit, "the owner or an editor")
        changes: store.Settings = {}
        draft = dict(workflow.draft_spec)
        if body.name is not None:
            name = body.name.strip()
            if not name:
                raise Invalid("Give the workflow a name.")
            changes["name"], draft["name"] = name[:120], name[:120]
        if body.visibility is not None:
            if body.visibility == "shared" and await _sealed_anywhere(session, workflow):
                raise Refused("A sealed workflow stays private.")
            changes["visibility"] = body.visibility
            if "visibility" in draft:
                draft["visibility"] = body.visibility
        if "monthly_cap_usd" in given:
            cap = body.monthly_cap_usd
            changes["monthly_cap_usd"] = None if cap is None else Decimal(str(cap))
        if draft != workflow.draft_spec:
            changes["draft_spec"] = draft
        await store.update_settings(
            session, tenant_id=workflow.tenant_id, workflow_id=workflow.id, **changes
        )
        if body.paused is not None:
            if workflow.live_version is None:
                raise Refused("Publish this workflow before pausing it.")
            await store.set_status(
                session,
                tenant_id=workflow.tenant_id,
                workflow_id=workflow.id,
                status="paused" if body.paused else "active",
            )
        if body.editors is not None:
            await _set_role(session, workflow, "editor", body.editors, env.who.account_id)
        if body.runners is not None:
            await _set_role(session, workflow, "runner", body.runners, env.who.account_id)
        fresh, access, _ = await _load(session, env, workflow_id)
        return await _view(env, session, fresh, access=access, budget=budget)


async def _set_role(
    session: AsyncSession,
    workflow: WorkflowRow,
    role: Literal["editor", "runner"],
    accounts: Sequence[str],
    granted_by: uuid.UUID,
) -> None:
    try:
        wanted = {uuid.UUID(a) for a in accounts}
    except ValueError as err:
        raise Invalid("Pick people from the list.") from err
    current = holders(
        await store.list_access(session, tenant_id=workflow.tenant_id, workflow_id=workflow.id),
        role,
    )
    for account_id in set(current) - wanted:
        await store.remove_access(
            session, tenant_id=workflow.tenant_id, workflow_id=workflow.id, account_id=account_id
        )
    for account_id in wanted - set(current):
        await store.set_access(
            session,
            tenant_id=workflow.tenant_id,
            workflow_id=workflow.id,
            role=role,
            granted_by=granted_by,
            account_id=account_id,
        )


async def delete(env: Env, workflow_id: uuid.UUID) -> None:
    async with env.sm.begin() as session:
        workflow, _, rights = await _load(session, env, workflow_id, lock=True)
        await _need(session, workflow, rights.manage, "the owner or an admin")
        if await runs_store.count_active_runs(session, workflow_id=workflow.id):
            raise Refused("This workflow has runs in progress. Cancel them first.")
        await store.delete_workflow(session, tenant_id=workflow.tenant_id, workflow_id=workflow.id)


# ---------- the draft ----------


async def _draft(env: Env, workflow: WorkflowRow) -> views.Draft:
    """The draft as shown; call it after your transaction ends, it opens its own."""
    validation = await publish_checks(env, workflow, workflow.draft_spec, probe=False)
    async with env.sm() as session:
        spec = _parsed(workflow.draft_spec)
        maker = await _maker(session, env, workflow, spec, env.who.account_id)
        new: list[Grant] = []
        if spec is not None and validation.grants:
            new = (await _held_grants(session, workflow, spec, validation.grants, maker))[1]
        return await views.draft_view(session, workflow, validation, new, maker.account_id)


async def get_draft(env: Env, workflow_id: uuid.UUID) -> views.Draft:
    async with env.sm() as session:
        workflow, _, _ = await _load(session, env, workflow_id)
    return await _draft(env, workflow)


async def context(
    env: Env, workflow_id: uuid.UUID, selected_node: str | None
) -> turn_context.WorkflowContext | None:
    """The workflow as Ask Daimon sees it; None when it is gone or no longer visible."""
    if not await gate.enabled(env.sm, env.settings, env.who.tenant_id):
        return None
    try:
        async with env.sm() as session:
            workflow, _, _ = await _load(session, env, workflow_id)
    except NotFound:
        return None
    problems = await publish_checks(env, workflow, workflow.draft_spec, probe=False)
    node = obj(obj(workflow.draft_spec.get("nodes")).get(selected_node or ""))
    chosen = (
        turn_context.SelectedNode(
            id=str(selected_node),
            kind=str(node.get("kind", "")),
            title=turn_context.clip(str(node.get("title", ""))),
        )
        if selected_node and node
        else None
    )
    return turn_context.WorkflowContext(
        id=str(workflow.id),
        name=turn_context.clip(workflow.name),
        revision=workflow.draft_revision,
        live_version=workflow.live_version,
        status=views.status_of(workflow),
        errors=len(problems.errors),
        warnings=len(problems.warnings),
        selected_node=chosen,
    )


async def save_draft(
    env: Env, workflow_id: uuid.UUID, *, base_revision: int, spec: dict[str, Any]
) -> views.Draft:
    """Replace the draft. A draft may be invalid: it saves with its problems listed."""
    async with env.sm.begin() as session:
        workflow, _, rights = await _load(session, env, workflow_id)
        await _need(session, workflow, rights.edit, "the owner or an editor")
        saved = await store.save_draft(
            session,
            tenant_id=workflow.tenant_id,
            workflow_id=workflow.id,
            base_revision=base_revision,
            spec=spec,
            account_id=env.who.account_id,
        )
        current: WorkflowRow | None = None
        if saved is None:
            current = await store.get_workflow(
                session, tenant_id=workflow.tenant_id, workflow_id=workflow.id
            )
        else:
            name = _sync(spec).get("name")
            if name and name != workflow.name:
                await store.update_settings(
                    session, tenant_id=workflow.tenant_id, workflow_id=workflow.id, name=name
                )
    if saved is None:
        assert current is not None, "a refused save finds the workflow it names"
        raise Stale(await _draft(env, current))
    return await _draft(env, saved)


async def discard_draft(env: Env, workflow_id: uuid.UUID) -> views.Draft:
    """Back to the live version; a workflow never published keeps its draft."""
    async with env.sm.begin() as session:
        workflow, _, rights = await _load(session, env, workflow_id, lock=True)
        await _need(session, workflow, rights.edit, "the owner or an editor")
        if workflow.live_version is not None:
            await _copy_version(session, env, workflow, workflow.live_version)
        fresh = await store.get_workflow(
            session, tenant_id=workflow.tenant_id, workflow_id=workflow.id
        )
        assert fresh is not None
    return await _draft(env, fresh)


async def _copy_version(
    session: AsyncSession, env: Env, workflow: WorkflowRow, number: int
) -> None:
    version = await store.get_version(
        session, tenant_id=workflow.tenant_id, workflow_id=workflow.id, number=number
    )
    if version is None:
        raise NotFound("That version is gone.")
    saved = await store.save_draft(
        session,
        tenant_id=workflow.tenant_id,
        workflow_id=workflow.id,
        base_revision=workflow.draft_revision,
        spec=version.spec,
        account_id=env.who.account_id,
    )
    assert saved is not None, "the workflow row is locked"


async def validate(env: Env, workflow_id: uuid.UUID, spec: dict[str, Any]) -> Validation:
    """Publish's checks; only an editor's run the platform and tool probes."""
    async with env.sm() as session:
        workflow, _, rights = await _load(session, env, workflow_id)
    return await publish_checks(env, workflow, spec, probe=rights.edit)


# ---------- versions, publish, export ----------


async def versions(env: Env, workflow_id: uuid.UUID) -> list[views.Version]:
    async with env.sm() as session:
        workflow, _, _ = await _load(session, env, workflow_id)
        return await views.version_views(session, workflow)


async def version_spec(env: Env, workflow_id: uuid.UUID, number: int) -> views.VersionSpec:
    async with env.sm() as session:
        workflow, _, _ = await _load(session, env, workflow_id)
        row = await store.get_version(
            session, tenant_id=workflow.tenant_id, workflow_id=workflow.id, number=number
        )
        shown = next(
            (v for v in await views.version_views(session, workflow) if v.number == number), None
        )
        if row is None or shown is None:
            raise NotFound("That version is gone.")
        return views.VersionSpec(version=shown, spec=row.spec)


async def restore(env: Env, workflow_id: uuid.UUID, number: int) -> views.Draft:
    async with env.sm.begin() as session:
        workflow, _, rights = await _load(session, env, workflow_id, lock=True)
        await _need(session, workflow, rights.edit, "the owner or an editor")
        await _copy_version(session, env, workflow, number)
        fresh = await store.get_workflow(
            session, tenant_id=workflow.tenant_id, workflow_id=workflow.id
        )
        assert fresh is not None
    return await _draft(env, fresh)


def _refuse(workflow: WorkflowRow, validation: Validation, words: str) -> None:
    """Raise `Invalid` for a version with errors, logged with each code."""
    if not validation.errors:
        return
    codes = [p.code for p in validation.errors]
    log.info(
        "workflow_publish.refused",
        workflow_id=str(workflow.id),
        reason=codes[0],
        rule="publish_checks",
        codes=codes,
    )
    raise Invalid(f"Fix {len(codes)} problem(s) {words}: {validation.errors[0].message}")


@dataclass(frozen=True)
class _Maker:
    """Whose access and approvals a publish's runs use, and the live version it keeps both
    of, when it changes only that version's data."""

    account_id: uuid.UUID
    kept: WorkflowVersionRow | None = None


async def _maker(
    session: AsyncSession, env: Env, workflow: WorkflowRow, spec: Spec | None, publisher: uuid.UUID
) -> _Maker:
    """The live version's maker when `publisher` changes only its data (`same_steps`), so an
    editor of a list or a schedule approves nothing; else the publisher, so nobody's change
    to a step runs with another person's access. A sealed workflow is only its owner's to
    change; a maker who left or can't run it any more keeps nothing, nor does a live version
    that lacks an approval, so whoever publishes next can give it."""
    own = _Maker(publisher)
    if spec is None or spec.sealed or workflow.status == "needs_owner":
        return own
    live = await _live_version(session, workflow)
    if live is None or live.maker_account_id in (None, publisher):
        return own
    before = _parsed(live.spec)  # None when published under older rules
    if (
        before is None
        or not same_steps(before, spec)
        or not await may_run(session, workflow, live.maker_account_id)
    ):
        return own
    policy = await declared_policy(session, env.settings, workflow.tenant_id)
    budget = await _budget(env, workflow.id)
    if await views.unreviewed(session, workflow, live, budget, policy):
        return own
    return _Maker(live.maker_account_id, live)


async def _live_version(session: AsyncSession, workflow: WorkflowRow) -> WorkflowVersionRow | None:
    if workflow.live_version is None:
        return None
    return await store.get_version(
        session, tenant_id=workflow.tenant_id, workflow_id=workflow.id, number=workflow.live_version
    )


@dataclass(frozen=True)
class _Probed:
    """A spec checked with its platform probes before any row is locked: a slow platform
    holds no lock and no transaction."""

    workflow: WorkflowRow
    maker: _Maker
    catalog: Catalog
    validation: Validation


async def _probe(env: Env, workflow: WorkflowRow, document: dict[str, Any]) -> _Probed:
    async with env.sm() as session:
        maker = await _maker(session, env, workflow, _parsed(document), env.who.account_id)
    catalog = await _catalog(env, document, maker.account_id)
    validation = await publish_checks(env, workflow, document, probe=True, catalog=catalog)
    return _Probed(workflow, maker, catalog, validation)


#: One change to a spec (the live one, or else the draft), as a new spec; a LookupError where
#: the spec has no place for it.
Change = Callable[[dict[str, Any], bool], dict[str, Any]]


async def _changed(
    session: AsyncSession, env: Env, workflow: WorkflowRow, change: Change
) -> WorkflowRow:
    """`workflow` with the live version plus `change` as its draft, at the live version's number.
    Only for whoever made that version: publishing a changed step makes its publisher the
    maker of every step (`_maker`), and these are another person's."""
    live = await _live_version(session, workflow)
    if live is None or live.maker_account_id != env.who.account_id:
        raise NotMaker("somebody else has published this workflow since.")
    return workflow.model_copy(
        update={"draft_spec": change(live.spec, True), "draft_revision": live.number}
    )


async def _probed(
    env: Env, workflow_id: uuid.UUID, words: str, change: Change | None = None
) -> _Probed:
    async with env.sm() as session:
        workflow, _, rights = await _load(session, env, workflow_id)
        await _need(session, workflow, rights.edit, "the owner or an editor")
        if change is not None:
            workflow = await _changed(session, env, workflow, change)
    probed = await _probe(env, workflow, workflow.draft_spec)
    _refuse(workflow, probed.validation, words)
    return probed


async def _rechecked(env: Env, locked: WorkflowRow, probed: _Probed, words: str) -> None:
    """Under the lock: the same draft, still clear of every check that needs no probe."""
    if locked.draft_revision != probed.workflow.draft_revision:
        raise Stale(await _draft(env, locked))
    again = await publish_checks(
        env, locked, locked.draft_spec, probe=False, catalog=probed.catalog
    )
    _refuse(locked, again, words)


async def _still(
    session: AsyncSession,
    env: Env,
    locked: WorkflowRow,
    spec: Spec,
    probed: _Probed,
    publisher: uuid.UUID,
) -> _Probed:
    """`probed` with its maker read again under the lock, still the one it was checked for."""
    maker, before = await _maker(session, env, locked, spec, publisher), probed.maker
    if (maker.account_id, maker.kept is None) != (before.account_id, before.kept is None):
        raise Refused("This workflow changed just now. Try again.")
    return replace(probed, maker=maker)


async def publish(
    env: Env,
    workflow_id: uuid.UUID,
    note: str,
    *,
    source: Literal["web", "chat"] = "web",
    change: Change | None = None,
) -> views.Workflow:
    """Publish the draft as the caller, who approves what it needs (`_maker`). With a `change`,
    publish the live version with only that change instead; the draft gets it too, and keeps
    its own edits."""
    budget = await _budget(env, workflow_id)
    env = listed_once(env)
    if env.who.external:
        raise Forbidden("Publishing needs a person. Ask the workflow's owner to publish.")
    probed = await _probed(env, workflow_id, "before publishing", change)
    async with env.sm.begin() as session:
        kept, access, rights = await _load(session, env, workflow_id, lock=True)
        await _need(session, kept, rights.edit, "the owner or an editor")
        workflow = kept if change is None else await _changed(session, env, kept, change)
        await _rechecked(env, workflow, probed, "before publishing")
        parsed = parse_spec(workflow.draft_spec)
        probed = await _still(session, env, workflow, parsed, probed, env.who.account_id)
        if await _is_live(session, workflow, parsed, probed, env.who.account_id):
            # A repeat (a double press, a retry): the live version stays, and its runs' steps.
            # The triggers still sync: a republish wakes a paused poll and reseeds a schedule.
            log.info("workflow_publish.unchanged", workflow_id=str(workflow.id))
            await store.sync_triggers(
                session,
                tenant_id=workflow.tenant_id,
                workflow_id=workflow.id,
                spec=dump_spec(parsed),
                now=env.now,
            )
            return await _view(env, session, kept, access=access, budget=budget)
        await _go_live(
            session,
            env,
            workflow,
            parsed,
            probed,
            published_by=env.who.account_id,
            note=note.strip()[:500],
            source=source,
            settings=change is None,
        )
        if change is not None:
            with contextlib.suppress(LookupError):  # the draft no longer has that step
                await store.save_draft(
                    session,
                    tenant_id=kept.tenant_id,
                    workflow_id=kept.id,
                    base_revision=kept.draft_revision,
                    spec=change(kept.draft_spec, False),
                    # The rest of it stays its last editor's words (`step_data._author`).
                    account_id=kept.draft_updated_by_account_id,
                )
        fresh, access, _ = await _load(session, env, workflow_id)
        return await _view(env, session, fresh, access=access, budget=budget)


async def _go_live(
    session: AsyncSession,
    env: Env,
    workflow: WorkflowRow,
    parsed: Spec,
    probed: _Probed,
    *,
    published_by: uuid.UUID,
    note: str,
    source: Literal["web", "chat"],
    approved_by: uuid.UUID | None = None,
    settings: bool = True,
) -> int:
    """Publish `parsed` for its maker, with their approvals and pins; the version's number.
    Without `settings` the workflow keeps the name, visibility and home it has now."""
    maker, kept = probed.maker, probed.maker.kept
    spec = dump_spec(parsed)
    tools = tool_catalogs.spec_agent_tools(parsed, probed.catalog)
    skills = tool_catalogs.spec_skills(parsed, probed.catalog)
    held, new = await _held_grants(session, workflow, parsed, probed.validation.grants, maker)
    row = await store.publish_version(
        session,
        tenant_id=workflow.tenant_id,
        workflow_id=workflow.id,
        spec=spec,
        spec_hash=spec_hash(parsed),
        source=source,
        published_by=published_by,
        maker=maker.account_id,
        approved_by=approved_by,
        note=note,
        now=env.now,
        agent_tools=tools if kept is None else kept.agent_tools,
        skills=skills if kept is None else kept.skills,
    )
    for approver, grants in [
        *((g.approved_by_account_id, [_carried(g)]) for g in held),
        (maker.account_id, grant_rows(parsed, [g.model_dump() for g in new], maker.account_id)),
    ]:
        await publish_requests.add_grants(
            session,
            tenant_id=workflow.tenant_id,
            workflow_id=workflow.id,
            version=row.number,
            grants=grants,
            approved_by=approver or maker.account_id,
            now=env.now,
        )
    changes = _sync(spec) if settings else store.Settings()
    if workflow.status == "needs_owner":
        changes["owner_account_id"] = maker.account_id
        await store.set_status(
            session, tenant_id=workflow.tenant_id, workflow_id=workflow.id, status="active"
        )
    await store.update_settings(
        session, tenant_id=workflow.tenant_id, workflow_id=workflow.id, **changes
    )
    return row.number


async def _is_live(
    session: AsyncSession, workflow: WorkflowRow, spec: Spec, probed: _Probed, publisher: uuid.UUID
) -> bool:
    """The live version is `spec`, and no owner is waiting to be set by a publish: kept for
    its maker, or published by `publisher`, its maker, with the same tools, skills and
    approvals."""
    live = await _live_version(session, workflow)
    if live is None or workflow.status == "needs_owner" or live.spec_hash != spec_hash(spec):
        return False
    if probed.maker.kept is not None:
        return True
    catalog = probed.catalog
    return (
        {live.published_by_account_id, live.maker_account_id} == {publisher}
        and (live.agent_tools or {}) == tool_catalogs.spec_agent_tools(spec, catalog)
        and (live.skills or {}) == tool_catalogs.spec_skills(spec, catalog)
        and not (
            await _held_grants(session, workflow, spec, probed.validation.grants, probed.maker)
        )[1]
    )


def grant_rows(
    spec: Spec, grants: Sequence[Mapping[str, Any]], maker: uuid.UUID
) -> list[dict[str, Any]]:
    """Grant rows pinned to the node as published and to the version's maker."""
    return [
        {
            "kind": g["kind"],
            "node_id": g.get("node"),
            "pins": {"published_by": str(maker)} | grant_pins(spec, g.get("node"), g.get("pin")),
        }
        for g in grants
    ]


def _carried(grant: GrantRow) -> dict[str, Any]:
    return {
        "kind": grant.kind,
        "node_id": grant.node_id,
        "tool": grant.tool,
        "params": grant.params,
        "pins": grant.pins,
    }


async def _held_grants(
    session: AsyncSession,
    workflow: WorkflowRow,
    spec: Spec,
    needed: Sequence[Grant],
    maker: _Maker,
) -> tuple[list[GrantRow], list[Grant]]:
    """Of the grants a spec needs, those its maker already gave the live version for the same
    unchanged node (carried over), and those publishing it approves. A data change carries
    every one and approves nothing."""
    live = await _live_version(session, workflow)
    held = (
        await runs_store.live_grants(session, workflow_id=workflow.id, version=live.number)
        if live is not None and live.maker_account_id == maker.account_id
        else []
    )
    if maker.kept is not None:
        return held, []
    carried: list[GrantRow] = []
    new: list[Grant] = []
    for grant in needed:
        # A row without the pin a workflow-wide waiver now has covers something else.
        key = "waiver_hash" if grant.pin else "node_hash"
        pinned = grant_pins(spec, grant.node, grant.pin).get(key)
        match = next(
            (
                g
                for g in held
                if g.kind == grant.kind
                and g.node_id == grant.node
                and (g.pins or {}).get(key) == pinned
            ),
            None,
        )
        if match is None:
            new.append(grant)
        else:
            carried.append(match)
    return carried, new


async def request_publish(env: Env, workflow_id: uuid.UUID, note: str) -> views.Workflow:
    """Ask a person to publish the draft, for a caller that may not (`Who.external`)."""
    budget = await _budget(env, workflow_id)
    env = listed_once(env)
    if not env.who.external:
        raise Refused("You can publish this yourself.")
    probed = await _probed(env, workflow_id, "first")
    async with env.sm.begin() as session:
        workflow, _, rights = await _load(session, env, workflow_id, lock=True)
        await _need(session, workflow, rights.edit, "the owner or an editor")
        await _rechecked(env, workflow, probed, "first")
        await publish_requests.open_request(
            session,
            tenant_id=workflow.tenant_id,
            workflow_id=workflow.id,
            revision=workflow.draft_revision,
            spec=workflow.draft_spec,
            note=note.strip()[:500],
            grants=[g.model_dump() for g in probed.validation.grants],
            requested_by=env.who.account_id,
        )
        fresh, access, _ = await _load(session, env, workflow_id)
        return await _view(env, session, fresh, access=access, budget=budget)


def _check_requested(validation: Validation, requested: Sequence[Mapping[str, Any]]) -> None:
    """The spec still validates with today's tools and needs exactly the grants requested,
    a workflow waiver over the same writers (its pin) included."""
    if validation.errors:
        raise Invalid(f"This version no longer validates: {validation.errors[0].message}")
    asked = {(g.get("kind"), g.get("node"), g.get("pin")) for g in requested}
    if any((g.kind, g.node, g.pin) not in asked for g in validation.grants):
        raise Refused(
            "What this version needs changed since it was asked. "
            "Ask the requester to send it again."
        )


async def request_of(
    session: AsyncSession, env: Env, request_id: uuid.UUID, *, lock: bool = False
) -> tuple[publish_requests.PublishRequestRow, WorkflowRow]:
    """A publish request the caller may decide, and its workflow: the workflow's owner, the
    person whose agent asked, or an admin, each while they may publish it. Never an agent."""
    request = await publish_requests.get_request(
        session, tenant_id=env.who.tenant_id, request_id=request_id
    )
    if request is None:
        raise NotFound("This request is gone.")
    # The workflow's row first, as `publish` takes them.
    workflow, _, rights = await _load(session, env, request.workflow_id, lock=lock)
    decides = rights.manage or (
        rights.edit and request.requested_by_account_id == env.who.account_id
    )
    if env.who.external:
        raise Forbidden("Deciding needs a person.")
    if not decides:
        owner = await _owner_name(session, workflow)
        raise Forbidden(f"Only the workflow's owner or an admin can decide this. Ask {owner}.")
    if lock:
        request = await publish_requests.get_request(
            session, tenant_id=env.who.tenant_id, request_id=request_id, lock=True
        )
        assert request is not None, "a request is never deleted while its workflow is locked"
    if request.status == "replaced":
        raise Refused("A newer request replaced this one.")
    if request.status != "pending":
        raise Refused("This request was already decided.")
    return request, workflow


async def decide_publish_request(
    env: Env, request_id: uuid.UUID, *, approve: bool, comment: str | None
) -> publish_requests.PublishRequestRow:
    """Decline a request, or approve it (`request_of` says who may). Approving publishes the
    requested spec as the approver (`_maker`): whoever wrote it must not get to use the
    access of the person whose agent asked."""
    note = (comment or "").strip()[:500] or None
    env = listed_once(env)
    probed: _Probed | None = None
    if approve:
        async with env.sm() as session:
            asked, target = await request_of(session, env, request_id)
        probed = await _probe(env, target, asked.spec)
        _check_requested(probed.validation, asked.grants)
    async with env.sm.begin() as session:
        request, workflow = await request_of(session, env, request_id, lock=True)
        version = None
        if probed is not None:
            checked = await publish_checks(
                env, workflow, request.spec, probe=False, catalog=probed.catalog
            )
            _check_requested(checked, request.grants)
            parsed = parse_spec(request.spec)
            probed = await _still(session, env, workflow, parsed, probed, env.who.account_id)
            version = await _go_live(
                session,
                env,
                workflow,
                parsed,
                probed,
                published_by=request.requested_by_account_id or env.who.account_id,
                approved_by=env.who.account_id,
                note=request.note,
                source="web",
            )
        await publish_requests.decide_request(
            session,
            request.id,
            status="approved" if approve else "rejected",
            by=env.who.account_id,
            comment=note,
            version=version,
            now=env.now,
        )
        decided = await publish_requests.get_request(
            session, tenant_id=env.who.tenant_id, request_id=request.id
        )
    assert decided is not None
    return decided


async def export(
    env: Env, workflow_id: uuid.UUID, fmt: exchange.Format, version: int | None
) -> tuple[str, str]:
    """The spec as a file: text and a file name. A version, or the draft when none is named."""
    async with env.sm() as session:
        workflow, _, _ = await _load(session, env, workflow_id)
        spec = workflow.draft_spec
        if version is not None:
            row = await store.get_version(
                session, tenant_id=workflow.tenant_id, workflow_id=workflow.id, number=version
            )
            if row is None:
                raise NotFound("That version is gone.")
            spec = row.spec
        return exchange.dump(spec, fmt), exchange.filename(
            str(spec.get("name") or workflow.name), fmt
        )


async def _sealed_anywhere(session: AsyncSession, workflow: WorkflowRow) -> bool:
    """Whether the draft or the live version is sealed."""
    if workflow.draft_spec.get("sealed"):
        return True
    if workflow.live_version is None:
        return False
    row = await store.get_version(
        session, tenant_id=workflow.tenant_id, workflow_id=workflow.id, number=workflow.live_version
    )
    return row is not None and bool(row.spec.get("sealed"))


# ---------- saved state ----------


def _saved(workflow: WorkflowRow) -> views.SavedState:
    return views.SavedState(state=workflow.state, updated_at=views.iso(workflow.state_updated_at))


async def saved_state(env: Env, workflow_id: uuid.UUID) -> views.SavedState:
    """What the workflow's runs saved; runners, who see only their own runs, do not see it."""
    async with env.sm() as session:
        workflow, _, rights = await _load(session, env, workflow_id)
        await _need(
            session, workflow, rights.sees_run(own=False), "the owner, an editor or a viewer"
        )
        return _saved(workflow)


async def clear_state(env: Env, workflow_id: uuid.UUID) -> views.SavedState:
    async with env.sm.begin() as session:
        workflow, _, rights = await _load(session, env, workflow_id, lock=True)
        await _need(session, workflow, rights.edit, "the owner or an editor")
        await store.clear_state(
            session, tenant_id=workflow.tenant_id, workflow_id=workflow.id, now=env.now
        )
        await security_audit.append_event(
            session,
            tenant_id=workflow.tenant_id,
            account_id=env.who.account_id,
            agent_id=None,
            platform=None,
            platform_user_id=None,
            tool_name="workflow_state",
            operation="cleared",
            outcome="allowed",
            reason=f"workflow {workflow.id} state cleared",
            occurred_at=env.now,
        )
        return views.SavedState(state={}, updated_at=views.iso(env.now))


# ---------- runs ----------


async def _run(
    session: AsyncSession, env: Env, run_id: uuid.UUID
) -> tuple[RunRow, WorkflowRow, Rights]:
    run = await runs_store.get_run(session, run_id, tenant_id=env.who.tenant_id)
    if run is None:
        raise NotFound(RUN_GONE)
    try:
        workflow, _, rights = await _load(session, env, run.workflow_id)
    except NotFound as err:
        raise NotFound(RUN_GONE) from err
    if not rights.sees_run(own=run_views.started_by_me(run, env.who.account_id)):
        raise NotFound(RUN_GONE)
    return run, workflow, rights


async def run_scope(
    session: AsyncSession, env: Env, workflow_id: uuid.UUID | None = None
) -> tuple[reads.RunScope, dict[uuid.UUID, str]]:
    """Whose runs the caller may list, and the names of those workflows. One workflow's
    rights when `workflow_id` is given (not found if unseen), else every workflow's."""
    found: list[tuple[WorkflowRow, Rights]] = []
    if workflow_id is not None:
        workflow, _, rights = await _load(session, env, workflow_id)
        found.append((workflow, rights))
    else:
        access = await store.access_by_workflow(session, tenant_id=env.who.tenant_id)
        for workflow in await store.list_workflows(session, tenant_id=env.who.tenant_id):
            rights = rights_of(workflow, access.get(workflow.id, []), env.who)
            if rights.view:
                found.append((workflow, rights))
    return _scope_of(env, found), {w.id: w.name for w, _ in found}


def _scope_of(env: Env, found: Sequence[tuple[WorkflowRow, Rights]]) -> reads.RunScope:
    whole = frozenset(w.id for w, r in found if r.sees_run(own=False))
    own_only = frozenset(w.id for w, r in found if r.view and w.id not in whole)
    return reads.RunScope(env.who.account_id, whole, own_only)


async def runs_page(
    env: Env,
    workflow_id: uuid.UUID | None = None,
    *,
    limit: int = 100,
    before: Cursor | None = None,
) -> Page[run_views.RunSummary]:
    """The runs the caller may see, newest first: `limit` of them after the cursor `before`,
    and the cursor of the next page when more follow."""
    async with env.sm() as session:
        scope, names = await run_scope(session, env, workflow_id)
        found = await reads.list_runs(
            session,
            tenant_id=env.who.tenant_id,
            scope=scope,
            workflow_id=workflow_id,
            before=before,
            limit=limit + 1,
        )
        kept = found[:limit]
        more = (kept[-1].created_at, kept[-1].id) if len(found) > limit else None
        return Page(await run_views.summaries(session, kept, names), more)


async def list_runs(
    env: Env, workflow_id: uuid.UUID | None = None, *, limit: int = 100
) -> list[run_views.RunSummary]:
    return (await runs_page(env, workflow_id, limit=limit)).rows


async def runs_view(
    env: Env,
    workflow_id: uuid.UUID,
    view: Literal["board", "calendar"],
    month: str | None = None,
) -> run_views.Board | run_views.Calendar:
    """A workflow's live runs by stage, or by the day on their card (`month` is `YYYY-MM`)."""
    if month is not None and not board.valid_month(month):
        raise Invalid("The month is written YYYY-MM.")
    async with env.sm() as session:
        workflow, _, rights = await _load(session, env, workflow_id)
        version = (
            await store.get_version(
                session,
                tenant_id=workflow.tenant_id,
                workflow_id=workflow.id,
                number=workflow.live_version,
            )
            if workflow.live_version is not None
            else None
        )
        live = parse_spec(version.spec) if version else None
        date_field = live.card.date if live and live.card else None
        month = month or env.now.strftime("%Y-%m")
        found = (
            []
            if view == "calendar" and not date_field
            else await reads.board_runs(
                session,
                tenant_id=workflow.tenant_id,
                workflow_id=workflow.id,
                scope=_scope_of(env, [(workflow, rights)]),
                month=month if view == "calendar" else None,
                date_field=date_field,
            )
        )
        cards = await run_views.run_cards(session, found, {workflow.id: workflow.name}, date_field)
        if view == "board":
            return run_views.board_of(cards, board.stages_of(live) if live else [])
        return run_views.Calendar(month=month, cards=cards)


async def get_run(env: Env, run_id: uuid.UUID) -> run_views.RunDetail:
    async with env.sm() as session:
        run, workflow, _ = await _run(session, env, run_id)
        private = await run_views.hides_output(session, run, env.who.account_id)
        return await run_views.detail(session, run, workflow.name, private=private)


async def get_run_by_number(env: Env, workflow_id: uuid.UUID, number: int) -> run_views.RunDetail:
    async with env.sm() as session:
        await _load(session, env, workflow_id)
        run = await reads.run_by_number(
            session, tenant_id=env.who.tenant_id, workflow_id=workflow_id, number=number
        )
    if run is None:
        raise NotFound(RUN_GONE)
    return await get_run(env, run.id)


async def run_events(
    env: Env, run_id: uuid.UUID, after_seq: int = 0
) -> tuple[list[run_views.RunEvent], bool]:
    """The ledger rows after `after_seq`, and whether the run has ended."""
    async with env.sm() as session:
        run, _, _ = await _run(session, env, run_id)
        private = await run_views.hides_output(session, run, env.who.account_id)
        events = await run_views.event_views(session, run, after_seq=after_seq, private=private)
        return events, run.status not in _ACTIVE


async def verify_run(env: Env, run_id: uuid.UUID) -> run_views.Verify:
    async with env.sm() as session:
        run, _, _ = await _run(session, env, run_id)
        return run_views.verify(run, await list_events(session, run.id))


async def step(env: Env, run_id: uuid.UUID, key: str, attempt: int | None) -> run_views.StepDetail:
    async with env.sm() as session:
        run, _, _ = await _run(session, env, run_id)
        private = await run_views.hides_output(session, run, env.who.account_id)
        found = await run_views.step_detail(
            session, run, key, attempt, now=env.now, private=private
        )
    if found is None:
        raise NotFound("That step has not run.")
    return found


async def run_file(env: Env, run_id: uuid.UUID, file_id: str) -> RoutineFile:
    """A file the run holds, a step's or an answer's, for a viewer of the run to download."""
    async with env.sm() as session:
        run, _, _ = await _run(session, env, run_id)
        # A private step's files are the run-as person's alone (`hides_output`).
        hidden = (
            run_views.secret_steps(await runs.run_spec(session, run))
            if await run_views.hides_output(session, run, env.who.account_id)
            else frozenset[str]()
        )
        refs: list[Any] = []
        for step_row in await runs_store.list_steps(session, run.id):
            if step_row.node_id in hidden:
                continue
            refs += step_row.files or []
            for wait in await workflow_waits.waits_of_step(session, step_row.id):
                refs += wait.answer_files or []
    for ref in refs:
        if isinstance(ref, dict) and ref.get("file_id") == file_id:  # pyright: ignore[reportUnknownMemberType]  # JSONB refs
            return RoutineFile.model_validate(ref)
    raise NotFound("There is no such file.")


def _refused(refusal: Refusal) -> WorkflowError:
    error = NotFound if refusal.reason == "not_found" else Refused
    return error(refusal.message)


async def _summary_of(env: Env, run: RunRow) -> run_views.RunSummary:
    async with env.sm() as session:
        workflow = await store.get_workflow(
            session, tenant_id=run.tenant_id, workflow_id=run.workflow_id
        )
        assert workflow is not None
        (summary,) = await run_views.summaries(session, [run], {workflow.id: workflow.name})
        return summary


async def _pins(env: Env, from_run: uuid.UUID, nodes: Sequence[str]) -> dict[str, dict[str, Any]]:
    async with env.sm() as session:
        run, _, _ = await _run(session, env, from_run)
        steps = await runs_store.list_steps(session, run.id)
        # Another person's test pins none of the run-as person's private results.
        if await run_views.hides_output(session, run, env.who.account_id):
            secret = run_views.secret_steps(await runs.run_spec(session, run))
            steps = [s for s in steps if s.node_id not in secret]
    wanted = set(nodes)
    return {
        s.node_id: {"route": s.route, "output": s.output}
        for s in steps
        if s.node_id in wanted and s.status == "succeeded"
    }


async def _draft_skills(env: Env, workflow: WorkflowRow) -> dict[str, dict[str, str]]:
    """The library skills a test run of the draft loads, at their versions now."""
    catalog = await _catalog(env, workflow.draft_spec, env.who.account_id)
    return tool_catalogs.spec_skills(parse_spec(workflow.draft_spec), catalog)


async def start(
    env: Env,
    workflow_id: uuid.UUID,
    inputs: dict[str, Any],
    *,
    test: dict[str, Any] | None = None,
    origin: dict[str, Any] | None = None,
) -> run_views.RunSummary:
    """A manual run of the live version, or a test run of the draft (`test` options).
    `origin` is the chat message it started from, which `deliver.to: origin` posts under."""
    async with env.sm() as session:
        workflow, _, rights = await _load(session, env, workflow_id)
    if test is not None:
        if not rights.edit:
            raise Forbidden("Only the owner or an editor can test a workflow.")
        if test.get("live_writes"):
            raise Refused("Test runs cannot write for real yet. Leave live writes off.")
    elif not rights.run:
        raise Forbidden("You can see this workflow but not run it. Ask its owner.")
    pinned_from = uuid.UUID(test["pinned_from"]) if test and test.get("pinned_from") else None
    pins = await _pins(env, pinned_from, test.get("pinned") or []) if pinned_from and test else {}
    # The inputs are untrusted whoever typed them: the maker's grants never vouch for a form.
    result = await runs.start_run(
        env.sm,
        env.settings,
        tenant_id=workflow.tenant_id,
        start=runs.Start(
            workflow_id=workflow.id,
            run_as_account_id=env.who.account_id,
            triggered_by={"kind": "person", "account_id": str(env.who.account_id)},
            inputs=inputs,
            mode="test" if test is not None else "live",
            untrusted_inputs=True,
            pinned=pins,
            pinned_from=pinned_from,
            origin=origin,
            skills=await _draft_skills(env, workflow) if test is not None else None,
            may_resume=rights.manage,
        ),
        now=env.now,
    )
    if isinstance(result, Refusal):
        raise _refused(result)
    return await _summary_of(env, result)


async def _control(env: Env, run_id: uuid.UUID) -> tuple[RunRow, WorkflowRow, Rights]:
    async with env.sm() as session:
        run, workflow, rights = await _run(session, env, run_id)
    if not rights.controls_run(own=run_views.started_by_me(run, env.who.account_id)):
        raise Forbidden(
            "Only the owner or an editor can do this to a run. Ask the workflow's owner."
        )
    return run, workflow, rights


async def cancel(env: Env, run_id: uuid.UUID) -> run_views.RunSummary:
    run, _, _ = await _control(env, run_id)
    if not await runs.cancel_run(
        env.sm, env.settings, run_id=run.id, account_id=env.who.account_id, now=env.now
    ):
        raise Refused("This run has already ended.")
    return await _fresh(env, run.id)


async def _as_run_as(env: Env, run: RunRow) -> None:
    """A run with private steps goes on only for whoever it runs as or started it, or an
    admin: its steps read a person's own memory."""
    if run_views.started_by_me(run, env.who.account_id):
        return
    async with env.sm() as session:
        hidden = await run_views.hides_output(session, run, env.who.account_id)
    if hidden and not env.who.admin:
        raise Forbidden("Only the person who started this run, or an admin, can restart it.")


async def redrive(env: Env, run_id: uuid.UUID) -> run_views.RunSummary:
    run, _, _ = await _control(env, run_id)
    await _as_run_as(env, run)
    result = await runs.redrive(
        env.sm, env.settings, run_id=run.id, account_id=env.who.account_id, now=env.now
    )
    if isinstance(result, Refusal):
        raise _refused(result)
    return await _fresh(env, run.id)


async def decide(
    env: Env,
    run_id: uuid.UUID,
    decision: Literal["retry", "skip", "fail"],
    output: JsonValue = None,
) -> run_views.RunSummary:
    run, _, rights = await _control(env, run_id)
    if env.who.external:
        raise Forbidden("Deciding a step needs a person.")
    if decision == "skip" and not rights.edit:
        # A skip's output feeds the steps after it: only someone who can edit writes it.
        raise Forbidden("Only the owner or an editor can skip a step with an output.")
    if decision == "retry":
        await _as_run_as(env, run)
    async with env.sm() as session:
        steps = await runs_store.list_steps(session, run.id)
    unknown = next((s for s in steps if s.status == "unknown"), None)
    if unknown is None or not await runs.decide_unknown(
        env.sm,
        env.settings,
        step_id=unknown.id,
        decision=decision,
        account_id=env.who.account_id,
        now=env.now,
        output=output,
    ):
        raise Refused("This step is no longer waiting.")
    return await _fresh(env, run.id)


async def rerun(
    env: Env,
    run_id: uuid.UUID,
    *,
    step: str | None = None,
    inputs: dict[str, Any] | None = None,
    version: str | int | None = None,
) -> run_views.RunSummary:
    """Run again, or from `step`: a new run that reuses the finished steps upstream of it."""
    run, workflow, rights = await _control(env, run_id)
    test = version == "draft" or run.mode == "test"
    picked = version if isinstance(version, int) else None  # None: the fork's source version
    # The version this runs: a fork keeps its source's unless one is named, a rerun the live.
    runs_version = (
        workflow.live_version if version == "live" else picked or (run.version if step else None)
    )
    if (test or runs_version not in (None, workflow.live_version)) and not rights.edit:
        raise Forbidden("Only the owner or an editor can run the draft or an older version.")
    result = await runs.start_run(
        env.sm,
        env.settings,
        tenant_id=workflow.tenant_id,
        start=runs.Start(
            workflow_id=workflow.id,
            run_as_account_id=env.who.account_id,
            triggered_by={"kind": "person", "account_id": str(env.who.account_id)},
            inputs=inputs,
            mode="test" if test else "live",
            untrusted_inputs=True,
            fork_of=(run.id, step) if step else None,
            rerun_of=None if step else run.id,
            label=run.label,
            version=workflow.live_version if version == "live" else picked,
            skills=await _draft_skills(env, workflow) if test else None,
            may_resume=rights.manage,
        ),
        now=env.now,
    )
    if isinstance(result, Refusal):
        raise _refused(result)
    return await _summary_of(env, result)


async def _fresh(env: Env, run_id: uuid.UUID) -> run_views.RunSummary:
    async with env.sm() as session:
        run = await runs_store.get_run(session, run_id, tenant_id=env.who.tenant_id)
    assert run is not None
    return await _summary_of(env, run)


class Attention(BaseModel):
    kind: str
    workflow: dict[str, str]
    run: dict[str, Any] | None
    step: str | None
    since: str
    expires_at: str | None
    detail: str


async def attention(env: Env) -> list[Attention]:
    """What waits for this person: failed or stuck runs and workflows without an owner."""
    async with env.sm() as session:
        out: list[Attention] = []
        latest_runs: dict[uuid.UUID, dict[str, str]] = {}
        for summary in await views.list_summaries(
            session,
            env.who,
            now=env.now,
            default_budget_usd=await _budget(env),
            policy=await declared_policy(session, env.settings, env.who.tenant_id),
        ):
            ref = {"id": summary.id, "name": summary.name}
            workflow_id = uuid.UUID(summary.id)
            if summary.status in ("needs_owner", "needs_review"):
                out.append(
                    Attention(
                        kind=summary.status,
                        workflow=ref,
                        run=None,
                        step=None,
                        since=views.iso(env.now) or "",
                        expires_at=None,
                        detail="The owner left"
                        if summary.status == "needs_owner"
                        else "Changed grants",
                    )
                )
            latest_runs[workflow_id] = ref
        latest = await reads.recent_runs(
            session, tenant_id=env.who.tenant_id, workflow_ids=list(latest_runs), per=1
        )
        for workflow_id, found in latest.items():
            run = found[0]
            if run.status in ("failed", "timed_out"):
                workflow, _, rights = await _load(session, env, workflow_id)
                if rights.controls_run(own=run_views.started_by_me(run, env.who.account_id)):
                    hidden = await run_views.failure_hidden(session, run, env.who.account_id)
                    out.append(
                        Attention(
                            kind="failed",
                            workflow=latest_runs[workflow_id],
                            run={"id": str(run.id), "number": run.number},
                            step=run.failure_step,
                            since=views.iso(run.ended_at or run.created_at) or "",
                            expires_at=None,
                            detail=run_views.PRIVATE_FAILED
                            if hidden
                            else run.failure_message or "The run failed.",
                        )
                    )
        for run in await reads.unknown_step_runs(session, tenant_id=env.who.tenant_id):
            try:
                workflow, _, rights = await _load(session, env, run.workflow_id)
            except NotFound:
                continue
            if rights.controls_run(own=run_views.started_by_me(run, env.who.account_id)):
                steps = await runs_store.list_steps(session, run.id)
                unknown = next((s for s in steps if s.status == "unknown"), None)
                hidden = await run_views.hides_output(session, run, env.who.account_id)
                said = unknown.error_message if unknown and not hidden else None
                out.append(
                    Attention(
                        kind="unknown",
                        workflow={"id": str(workflow.id), "name": workflow.name},
                        run={"id": str(run.id), "number": run.number},
                        step=unknown.node_id if unknown else run.failure_step,
                        since=views.iso(run.started_at or run.created_at) or "",
                        expires_at=None,
                        detail=said or "A step may or may not have happened. Say what to do.",
                    )
                )
    return sorted(out, key=lambda a: a.since, reverse=True)
