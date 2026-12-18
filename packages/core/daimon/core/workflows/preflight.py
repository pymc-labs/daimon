"""What must hold before a run starts or a step spends: feature, each step's provider,
run-as, grants, budget and the spend gate. A refusal names its reason; nothing is created or spent.

A run start checks every rule for the whole spec; a step checks only its own part
(`check(node_id=)`), so a feature or channel another step uses never fails it. Publish runs
the same rule functions as the publisher (`service.publish_checks`).
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import Final, Literal

import httpx
import structlog
from daimon.core.billing_panel import fmt_usd
from daimon.core.channel_member_check import fetch_member_reads
from daimon.core.config import Settings
from daimon.core.github_credentials import build_multifernet
from daimon.core.models_catalog import priced_claude_ids
from daimon.core.permissions import agent_permissions, effective_channel_rule
from daimon.core.pricing import SNAPSHOT_SUFFIX
from daimon.core.provider_keys import DEFAULT_KEY_ENV, provider_key_present
from daimon.core.selfhosted_models import load_model_offer
from daimon.core.spend_gate import (
    SpendPerson,
    SpendRequest,
    spend_gate,
    spend_person_of_account,
)
from daimon.core.stores import accounts, agent_backends, identity, tenants, workflow_runs, workflows
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.workflows import WorkflowRow
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.runtime_manifest import ManifestUnreadable, manifest_rows
from daimon.core.turn.unattended import require_explicit_execution
from daimon.core.workflows.access import who_of
from daimon.core.workflows.delivery import target_for
from daimon.core.workflows.expressions import expressions_in
from daimon.core.workflows.features import WorkflowFeatures
from daimon.core.workflows.gate import home_features
from daimon.core.workflows.lanes import agent_of
from daimon.core.workflows.spec import (
    ActionNode,
    AgentNode,
    CodeNode,
    Deliver,
    FinishNode,
    ForEachNode,
    MentionTrigger,
    Spec,
    WaitNode,
    WebhookTrigger,
    node_hash,
    slug,
)
from daimon.core.workflows.taint import catalog_of
from daimon.core.workflows.validate import Grant, validate_spec
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.ids import Provider
from mux.profiles import PROVIDER_LABELS, backend_profile, open_models, selectable_models
from mux.profiles.selfhosted import LOOP
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

GATE_REASONS: Final = frozenset(
    {
        "balance_depleted",
        "budget_exceeded",
        "allowance_exhausted",
        "cap_exceeded",
        "member_read_unverified",
    }
    # A provider's daily cap resets at midnight UTC: the step waits on it too (M23).
    | {"provider_daily_cap_reached", "provider_daily_ceiling_reached"}
)
DM_TARGETS: Final = ("owner", "run_as")
#: What a grant without a step is about, for its refusal.
_GRANT_LABELS: Final = {
    "budget_over_default": "A run budget of {detail}",
    "unverified_webhook": "The {detail} webhook without a signature check",
    "untrusted_waiver": "Trusting outside input in every step ({detail})",
    "sealed": "Sealed runs",
}
_GATE_MESSAGES: Final = {
    "balance_depleted": "The team's balance is used up. Ask an admin to add funds.",
    "budget_exceeded": "The home channel's budget is used up. Ask an admin to raise it.",
    "allowance_exhausted": "The person this runs as has no allowance left. Ask an admin.",
    "cap_exceeded": "The person this runs as reached their monthly limit. Ask an admin.",
}


@dataclass(frozen=True)
class Refusal:
    reason: str
    message: str
    #: The step it is about; None for the whole workflow.
    node: str | None = None

    @property
    def gate(self) -> bool:
        """A spend gate refusal: a step waits `blocked` on it instead of failing."""
        return self.reason in GATE_REASONS


@dataclass(frozen=True)
class Cleared:
    """Preflight passed; the workspace's default run budget for a new run."""

    run_budget_usd: Decimal


@dataclass(frozen=True)
class Place:
    """Where a run spends: its workspace, home channel and run-as account."""

    tenant_id: uuid.UUID
    workflow: WorkflowRow
    spec: Spec
    version: int
    mode: Literal["live", "test"]
    run_as_account_id: uuid.UUID | None

    def __post_init__(self) -> None:
        object.__setattr__(self, "workflow", homed(self.workflow, self.spec))


def homed(workflow: WorkflowRow, spec: Spec) -> WorkflowRow:
    """`workflow` at its spec's home: a test run's draft or an in-flight run's version, not
    the column the live version last set."""
    home = spec.home.channel if spec.home is not None else workflow.home_channel_id
    if home == workflow.home_channel_id:
        return workflow
    return workflow.model_copy(update={"home_channel_id": home})


def has_code(spec: Spec) -> bool:
    """Any Code step, a For each's included."""
    return any(
        isinstance(n, CodeNode) or (isinstance(n, ForEachNode) and isinstance(n.do, CodeNode))
        for n in spec.nodes.values()
    )


def uses_polls(spec: Spec) -> bool:
    """Any poll trigger or poll wait."""
    return any(t.kind == "poll" for t in spec.triggers or []) or any(
        isinstance(n, WaitNode) and n.poll is not None for n in spec.nodes.values()
    )


def uses_mentions(spec: Spec) -> bool:
    return any(t.kind == "mention" for t in spec.triggers or [])


def uses_webhooks(spec: Spec) -> bool:
    return any(isinstance(t, WebhookTrigger) for t in spec.triggers or [])


def uses_scoped_writes(spec: Spec) -> bool:
    """Any step with `writes_to`, a For each's included."""
    nodes = [n.do if isinstance(n, ForEachNode) else n for n in spec.nodes.values()]
    return any(isinstance(n, ActionNode | AgentNode) and n.writes_to for n in nodes)


#: The features a run needs, checked at its start and each step. Webhooks are checked where
#: a delivery arrives and scoped writes at the call, so neither refuses a whole run.
RUN_FEATURES: Final = frozenset({"workflows_off", "code_off", "polls_off", "mentions_off"})


def feature_refusals(features: WorkflowFeatures, spec: Spec) -> list[Refusal]:
    """Each workflow feature `spec` uses that is off at its home; publish shows them all."""
    if not features.enabled:
        return [Refusal("workflows_off", "Workflows are off here. Ask an admin to turn them on.")]
    off = [
        (features.code or not has_code(spec), "code_off", "Code steps are off"),
        (features.polls or not uses_polls(spec), "polls_off", "Polls are off"),
        (features.mentions or not uses_mentions(spec), "mentions_off", "Mention triggers are off"),
        (features.webhooks or not uses_webhooks(spec), "webhooks_off", "Webhook triggers are off"),
        (
            features.scoped_writes or not uses_scoped_writes(spec),
            "scoped_writes_off",
            "Writes limited to what the run made are off",
        ),
    ]
    return [
        Refusal(reason, f"{words} here. Ask an admin to turn them on.")
        for ok, reason, words in off
        if not ok
    ]


def spend_user_id(person: SpendPerson, account_id: uuid.UUID) -> str:
    """The id the run-as person's step spend is gated and recorded under. An allowance
    counts what they spent under any of their ids, so any one of them serves."""
    return min(person.identities, default=str(account_id))


def node_only(spec: Spec, node_id: str) -> Spec:
    """The part of `spec` one step's checks read: that step, without triggers or the
    destinations other steps post to."""
    return spec.model_copy(
        update={"nodes": {node_id: spec.nodes[node_id]}, "triggers": None, "destinations": None}
    )


async def spend_block(
    session: AsyncSession,
    settings: Settings,
    tenant_id: uuid.UUID,
    platform: str,
    channel: str | None,
    account_id: uuid.UUID,
    *,
    now: datetime,
) -> Refusal | None:
    """The spend gate's refusal for a step spent as `account_id` in `channel`, if it blocks."""
    person = await spend_person_of_account(session, tenant_id=tenant_id, account_id=account_id)
    block = await spend_gate(
        session,
        request=SpendRequest(
            tenant_id=tenant_id,
            platform_user_id=spend_user_id(person, account_id),
            platform=platform,
            channel_id=channel,
            agent_id=None,
            person=person,
        ),
        markup=settings.billing.markup,
        now=now,
    )
    return None if block is None else Refusal(block, _GATE_MESSAGES[block])


async def check(
    sm: async_sessionmaker[AsyncSession],
    settings: Settings,
    place: Place,
    *,
    now: datetime,
    budget_usd: Decimal | None = None,
    cost_usd: Decimal = Decimal(0),
    may_read: MayRead | None = None,
    node_id: str | None = None,
    spend: bool = True,
) -> Refusal | Cleared:
    """The first rule that stops this run or step. Steps pass the run's budget and spend, and
    `node_id`: only that step's features, provider, channels and grants are checked. Publish
    checks a called workflow with `spend=False`: the gate decides each run, not a version."""
    scoped = place if node_id is None else replace(place, spec=node_only(place.spec, node_id))
    async with sm() as session:
        tenant = await tenants.get_tenant(session, place.tenant_id)
        if tenant is None:
            return Refusal("workflows_off", "This team is gone.")
        channel = place.workflow.home_channel_id
        features = await home_features(sm, settings, tenant.id, place.workflow.id, place.spec)
        if features is None:
            return Refusal("not_found", "This workflow is gone.")
        refused = [r for r in feature_refusals(features, scoped.spec) if r.reason in RUN_FEATURES]
        refused += [
            r
            for r in await provider_refusals(session, settings, scoped, tenant.platform)
            if r.reason not in GOES_WITHOUT
        ]
        if refused:
            return refused[0]
        account_id = place.run_as_account_id
        account = None if account_id is None else await accounts.get_account(session, account_id)
        if (
            account_id is None
            or account is None
            or account.tenant_id != tenant.id
            or await who_of(session, tenant.id, account_id) is None
        ):
            return Refusal("run_as_not_allowed", "The person this runs as is not on the team.")
        reads = may_read or member_reads(sm, settings, tenant.id)
        if (private := await private_reach(session, scoped, account_id, reads)) is not None:
            return private
        default = features.run_budget_usd
        if place.mode == "live" and (
            missing := await missing_grant(
                session,
                place.workflow,
                place.version,
                place.spec,
                float(default),
                settings.tool_safety,
                node_id=node_id,
            )
        ):
            return Refusal("grant_needs_review", f"{missing} needs approval. Ask the owner.")
        if budget_usd is not None and cost_usd >= budget_usd:
            return Refusal("over_budget", f"The run spent its {fmt_usd(budget_usd)} budget.")
        block = (
            await spend_block(
                session, settings, tenant.id, tenant.platform, channel, account_id, now=now
            )
            if spend
            else None
        )
        return Cleared(default) if block is None else block


#: What a step goes without instead of refusing: personal memory off Anthropic, which a
#: routine fire there goes without too (`mounts_personal_memory` is Anthropic's).
GOES_WITHOUT: Final = frozenset({"memory_unavailable"})


def default_agent_name(settings: Settings) -> str:
    """The agent a step that names none runs on: the deployment default, as the run resolves it."""
    from daimon.core.defaults.loader import parse_deployment_default
    from daimon.core.defaults.metadata import BUILTIN_AGENT_NAME
    from daimon.core.errors import DefaultsError

    try:
        name = parse_deployment_default(settings.defaults_root).agent_name
    except DefaultsError:
        name = None
    return name or BUILTIN_AGENT_NAME


async def provider_refusals(
    session: AsyncSession, settings: Settings, place: Place, platform: str
) -> list[Refusal]:
    """Each step its provider can't run: Code with no Managed Agents sandbox (Code always runs
    there); a provider this server has no key or runtime for; a model the provider lacks;
    personal memory off Anthropic, which only its sessions read; OpenAI's always-on shell
    without a built-ins grant (`require_explicit_execution`, the rule the turn applies).
    A test run holds no grants up front, so its turn applies that rule to the one step
    (`builtins_grant`)."""
    found: list[Refusal] = []
    if has_code(place.spec) and settings.anthropic.api_key is None:
        found.append(
            Refusal(
                "code_unavailable", "Code steps can't run on this server. Ask whoever runs Daimon."
            )
        )
    home = place.workflow.home_channel_id
    harness: bool | None = None
    for node_id, node in place.spec.nodes.items():
        inner = node.do if isinstance(node, ForEachNode) else node
        if not isinstance(inner, AgentNode):
            continue
        provider = await _provider(session, settings, place, inner, platform, home)
        if provider == LOOP.provider and harness is None:
            # The tenant's own harness setup is its runtime, not a key of this process.
            offer = await load_model_offer(
                session, place.tenant_id, settings=settings, now=datetime.now(UTC)
            )
            harness = offer.selfhosted is not None
        if (refused := _step_refusal(node_id, inner, provider, place, bool(harness))) is not None:
            found.append(refused)
        elif provider != DEFAULT_BACKEND and inner.model is not None:
            found += await _step_model(session, place, node_id, inner, provider, platform)
    return found


async def _step_model(
    session: AsyncSession,
    place: Place,
    node_id: str,
    node: AgentNode,
    provider: Provider,
    platform: str,
) -> list[Refusal]:
    """A step's own model on an OpenAI, Gemini or self-hosted lane must be its lane's: the channel's
    revision, else the agent's own preference, as admission picks the lane's
    (`lane_turn` refuses others as `step_model`)."""
    from daimon.core.channel_backend import (
        AgentBackendRefused,
        channel_ref,
        current_backend,
        revision_selection,
    )
    from daimon.core.rule_views import routine_destination_channel
    from daimon.core.workflows.place import workflow_subject

    # The channel admission places the step in (a thread under its channel); a private
    # step is configured by its workflow's home, as at run time.
    home = place.workflow.home_channel_id
    facts = workflow_subject(
        place.workflow, node, home=home, run_as=None, agent_name="", agent_id="", platform=platform
    )
    channel = routine_destination_channel(facts) or facts.channel_id or home
    revision = (
        await current_backend(session, channel_ref(place.tenant_id, platform, channel))
        if channel
        else None
    )
    model = revision.model if revision is not None else None
    if revision is None:
        name = agent_of(place.spec, node)
        own = (
            await agent_backends.current_by_name(
                session, tenant_id=place.tenant_id, agent_name=name
            )
            if name
            else None
        )
        if own is None or own.backend != provider:
            return []
        try:  # the provider's default is stored as no model
            selected = revision_selection(own)
        except AgentBackendRefused:  # admission refuses the lane itself
            return []
        model = selected.model if selected is not None else None
    if model == node.model:
        return []
    name = PROVIDER_LABELS.get(provider, provider)
    return [
        Refusal(
            "step_model",
            f"Step {node_id} runs on {name}, where a step can't pick its own model yet. "
            "Remove the step's model, or change the agent's.",
            node_id,
        )
    ]


def _step_refusal(
    node_id: str, node: AgentNode, provider: Provider, place: Place, harness: bool
) -> Refusal | None:
    name = PROVIDER_LABELS.get(provider, provider)
    move = "Move it to a channel on Anthropic."
    if provider == DEFAULT_BACKEND:
        if (
            node.model is not None
            and SNAPSHOT_SUFFIX.sub("", node.model) not in priced_claude_ids()
        ):
            return Refusal(
                "model_unavailable",
                f"Step {node_id} asks for {node.model}, which Anthropic doesn't run here. "
                "Pick one of its models.",
                node_id,
            )
        return None
    # An open backend runs what its host offers: the lane's model decides (`_step_model`).
    if (
        node.model is not None
        and not open_models(provider)
        and node.model not in selectable_models(provider)
    ):
        return Refusal(
            "model_unavailable",
            f"Step {node_id} asks for {node.model}, which {name} doesn't run. "
            "Pick one of its models.",
            node_id,
        )
    if node.memory == "personal":
        return Refusal(
            "memory_unavailable",
            f"Step {node_id} reads personal memory, which {name} steps can't, so it runs "
            f"without it, as a routine there does. {move}",
            node_id,
        )
    # A test run's turn refuses the one step instead (`ProviderLaneTurn`).
    granted = place.mode == "test" or node.builtins not in (None, "none")
    try:
        require_explicit_execution(backend_profile(provider), sandbox=granted)
    except AdmissionDenied:
        return Refusal(
            "backend_unsupported",
            f"Step {node_id} runs on {name}, which always gives its agent a shell. "
            "Turn on built-in tools for it, or move it to a channel on Anthropic.",
            node_id,
        )
    if not _provider_configured(place.tenant_id, provider, harness):
        return Refusal(
            "provider_not_configured",
            f"Step {node_id} runs on {name}, which this server isn't set up for. "
            "Ask whoever runs Daimon.",
            node_id,
        )
    return None


async def origin_warnings(
    session: AsyncSession, settings: Settings, place: Place, platform: str
) -> list[Refusal]:
    """A step `at: origin` runs where its run started; a mention channel on another provider
    than home runs it there, under that provider's rules, which publish checked only at home."""
    triggers = place.spec.triggers or []
    channels = [c for t in triggers if isinstance(t, MentionTrigger) for c in t.channels or []]
    home = place.workflow.home_channel_id
    found: list[Refusal] = []
    for node_id, node in place.spec.nodes.items():
        inner = node.do if isinstance(node, ForEachNode) else node
        if not channels or not isinstance(inner, AgentNode) or inner.at != "origin":
            continue
        here = inner.model_copy(update={"at": None})
        at_home = await _provider(session, settings, place, here, platform, home)
        other = [
            c
            for c in sorted(set(channels))
            if await _provider(session, settings, place, here, platform, c) != at_home
        ]
        if other:
            name = PROVIDER_LABELS.get(at_home, at_home)
            found.append(
                Refusal(
                    "origin_provider",
                    f"Step {node_id} runs where the run starts, and {', '.join(other)} uses "
                    f"another provider than {name} at home. Check it can run there.",
                    node_id,
                )
            )
    return found


async def step_provider(
    session: AsyncSession, settings: Settings, place: Place, node: AgentNode, platform: str
) -> Provider:
    """The provider agent step `node` of `place` runs on."""
    return await _provider(session, settings, place, node, platform, place.workflow.home_channel_id)


async def _provider(
    session: AsyncSession,
    settings: Settings,
    place: Place,
    node: AgentNode,
    platform: str,
    home: str | None,
) -> Provider:
    """The provider agent step `node` runs on, with `home` as its workflow's home."""
    from daimon.core.routine_provider import place_provider
    from daimon.core.workflows.place import workflow_subject

    facts = workflow_subject(
        place.workflow,
        node,
        home=home,
        run_as=None,
        agent_name=agent_of(place.spec, node) or default_agent_name(settings),
        agent_id="",
        platform=platform,
    )
    return await place_provider(session, facts, platform=platform, home=home)


def _provider_configured(tenant_id: uuid.UUID, provider: Provider, harness: bool) -> bool:
    """Whether a turn on `provider` finds a runtime: the tenant's harness setup (`harness`)
    for self-hosted, the deployment's key for it, or an operator manifest row for this
    workspace's profile (`select_runtime_manifest`). An unreadable manifest is left to the
    turn, which refuses it."""
    if provider == LOOP.provider:
        return harness
    if provider not in DEFAULT_KEY_ENV or provider_key_present(provider):
        return True
    profile = backend_profile(provider)
    try:
        rows = manifest_rows()
    except ManifestUnreadable:
        return True
    return any(r.get("tenant_id") == str(tenant_id) and r.get("profile") == profile for r in rows)


def _reached(spec: Spec, home_channel_id: str | None) -> tuple[list[str], set[str]]:
    """The channels a workflow posts to or works in (home, literal delivery targets and `at`
    places, destinations) and its step agents."""
    home = spec.home.channel if spec.home is not None else home_channel_id
    channels = [home] if home else []
    agents = {spec.defaults.agent} if spec.defaults and spec.defaults.agent else set[str]()
    for node in spec.nodes.values():
        inner = node.do if isinstance(node, ForEachNode) else node
        if isinstance(inner, AgentNode) and inner.agent:
            agents.add(inner.agent)
        deliver = node.deliver if isinstance(node, FinishNode) else inner
        place = deliver.to if isinstance(deliver, Deliver) else None
        if isinstance(inner, AgentNode):
            place = inner.at
        if place is not None and place not in DM_TARGETS and not expressions_in(place):
            target = target_for(place, home=home, mode="live", run_as=None, owner=None)
            if isinstance(target.get("channel_id"), str):
                channels.append(target["channel_id"])
    channels += [d for d in spec.destinations or [] if not d.startswith("person:")]
    return channels, agents


#: Whether an account can read a channel (or thread) on the workspace's platform; None when
#: the platform could not say.
MayRead = Callable[[uuid.UUID, str], Awaitable[bool | None]]


def member_reads(
    sm: async_sessionmaker[AsyncSession], settings: Settings, tenant_id: uuid.UUID
) -> MayRead:
    """The platform's own answer, asked live with the account's id on the workspace's platform."""

    async def may_read(account_id: uuid.UUID, channel_id: str) -> bool | None:
        async with sm() as session:
            tenant = await tenants.get_tenant(session, tenant_id)
            ids = await identity.list_platform_principals_for_account(
                session, account_id=account_id
            )
        user_id = next(
            (p.external_id for p in ids if tenant and p.platform == tenant.platform), None
        )
        if tenant is None or user_id is None:
            return False
        keys = tuple(k.get_secret_value() for k in settings.crypto.keys)
        async with httpx.AsyncClient(timeout=10) as http:
            return await fetch_member_reads(
                http,
                settings=settings,
                sessionmaker=sm,
                fernet=build_multifernet(keys) if keys else None,
                platform=tenant.platform,
                workspace_id=tenant.external_id,
                user_id=user_id,
                channel_id=channel_id,
            )

    return may_read


async def private_reach(
    session: AsyncSession, place: Place, account_id: uuid.UUID, may_read: MayRead
) -> Refusal | None:
    """The refusal for the first channel with limited readers (inside or own, a narrow room
    included) that the workflow posts to or whose own agent it runs, when `account_id` cannot
    read it on the platform; None when there is none. The seal rule: admins are not exempt.
    A read the platform could not answer is `member_read_unverified`, a wait, not a no."""
    channels, agents = _reached(place.spec, place.workflow.home_channel_id)
    policy = await load_access_policy(session, tenant_id=place.tenant_id)
    names = [n for n in policy.agent_rules if slug(n) in agents or n in agents]
    sealed = [c for c in channels if effective_channel_rule(policy, c).readers != "any"]
    if (home := agent_permissions(policy, names).home) is not None:
        sealed.append(home)
    tenant = await tenants.get_tenant(session, place.tenant_id) if sealed else None
    for channel in dict.fromkeys(sealed):
        if tenant is not None and tenant.platform == "teams":
            return Refusal(
                "private_channel",
                f"This workflow reaches {channel}, which has limited readers, and this chat app "
                "can't tell Daimon who can read it. Ask an admin.",
            )
        can = await may_read(account_id, channel)
        if can is None:
            return Refusal(
                "member_read_unverified",
                f"Daimon couldn't check who can read {channel} just now. Try again in a minute.",
            )
        if not can:
            return Refusal(
                "private_channel",
                f"This workflow reaches {channel}, which the person it runs as cannot read. "
                "Ask an admin.",
            )
    return None


def _agent_and_home(spec: Spec, node_id: str) -> tuple[str | None, str | None]:
    """The agent a step runs as and the home channel it works from, in `spec`."""
    node = spec.nodes[node_id]
    inner = node.do if isinstance(node, ForEachNode) else node
    agent = agent_of(spec, inner) if isinstance(inner, AgentNode | ActionNode) else None
    return agent, spec.home.channel if spec.home is not None else None


def builtins_grant(
    grants: Sequence[workflow_runs.GrantRow], spec: Spec, node_id: str, *, live: Spec | None
) -> workflow_runs.GrantRow | None:
    """The live built-ins grant step `node_id` runs its sandbox under. A test run (`live`:
    the published spec its grants belong to) holds it only while the draft's step, its agent
    and its home are as they were granted; a grant that never ran live pins from the draft,
    which would match whatever the draft is."""
    pinned = node_hash(spec.nodes[node_id])
    if live is not None and (
        node_id not in live.nodes
        or pinned != node_hash(live.nodes[node_id])
        or _agent_and_home(spec, node_id) != _agent_and_home(live, node_id)
    ):
        return None
    return next(
        (
            g
            for g in grants
            if g.kind == "builtins"
            and g.node_id == node_id
            and (live is None or (g.pins or {}).get("node_hash") == pinned)
        ),
        None,
    )


async def _grandfathered(
    session: AsyncSession, workflow: WorkflowRow, version: int, spec: Spec, grant: Grant
) -> bool:
    """A For each's waiver needs a grant only since versions record one: a version that
    never held it was published before, when none was asked, and keeps running."""
    node = spec.nodes.get(grant.node) if grant.node is not None else None
    if grant.kind != "untrusted_waiver" or grant.node is None or not isinstance(node, ForEachNode):
        return False
    if await workflow_runs.ever_granted(
        session, workflow_id=workflow.id, version=version, kind=grant.kind, node_id=grant.node
    ):
        return False
    log.info(
        "workflow_grant.grandfathered",
        workflow_id=str(workflow.id),
        version=version,
        node=grant.node,
        reason="grant_needs_review",
        rule="for_each_waiver_before_grants",
    )
    return True


async def missing_grant(
    session: AsyncSession,
    workflow: WorkflowRow,
    version: int,
    spec: Spec,
    budget: float,
    policy: ToolSafetyPolicy,
    *,
    node_id: str | None = None,
) -> str | None:
    """What the first grant the spec needs (`node_id`'s alone, for a step) that this version
    has no live, matching row for is about; its agents' tools as published, classed by the
    operator's policy now, as the calls will be."""
    row = await workflows.get_version(
        session, tenant_id=workflow.tenant_id, workflow_id=workflow.id, number=version
    )
    catalog = catalog_of(policy, (row.agent_tools if row else None) or {})
    needed = [
        g
        for g in validate_spec(spec, catalog, run_budget_usd=budget).grants
        # The workflow's waiver covers every step, so each step needs it held.
        if node_id is None or g.node == node_id or (g.node is None and g.kind == "untrusted_waiver")
    ]
    if not needed:
        return None
    held = await workflow_runs.live_grants(session, workflow_id=workflow.id, version=version)
    for grant in needed:
        pinned = node_hash(spec.nodes[grant.node]) if grant.node in spec.nodes else None
        if not any(
            g.kind == grant.kind
            and g.node_id == grant.node
            and (
                # A workflow-wide waiver holds only for what it was approved to cover.
                (g.pins or {}).get("waiver_hash") == grant.pin
                if grant.pin
                else (not g.pins or g.pins.get("node_hash") in (None, pinned))
            )
            for g in held
        ):
            if await _grandfathered(session, workflow, version, spec, grant):
                continue
            if grant.node:
                return spec.nodes[grant.node].title or grant.node
            return _GRANT_LABELS.get(grant.kind, "{detail}").format(detail=grant.detail)
    return None
