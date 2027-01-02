"""The one gate for turns nobody is watching.

Two halves, both from the current policy. Before every unattended send,
`gate_session_snapshot` rewrites the session's own tool config so every gated
call pauses: a frozen `always_allow` would otherwise skip the decision
entirely. Every pause is then decided by `unattended_posture`, which always
answers through `unattended_decider` and never `AutoApprove`. Safety off is
the explicit `enabled=False` policy from settings, under which the decider
allows ordinary third-party calls. Prepared fleet/wake turns require a fresh
Managed Agents snapshot before every confirmation batch; a Managed Agents
runtime without that read is refused before its first message
(`run_prepared_turn`). A non-Anthropic runtime refuses every unattended
confirmation, even with safety off; it never falls back to an allow decision.

What the session may still do beyond gated MCP tools (a coordinator, the
built-in sandbox, skills, fields this release does not know) is decided per
entry point in `unattended_capabilities`, the one place for it.

Daimon's own protected actions (`protected_tools`) ask in these sessions and
their final call is refused, since nobody is there to press the card: a
backend switch and Microsoft sends with safety on or off, Microsoft writes
with it on, the same selection a chat turn asks on.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import replace
from typing import TYPE_CHECKING, Protocol

from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsSession
from cryptography.fernet import MultiFernet
from daimon.core.authz import holds_agent_roles
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_CHANNEL,
    MA_METADATA_KEY_PRIVATE_DM,
    MA_METADATA_KEY_TENANT,
)
from daimon.core.execution_grant import current_routine_fire
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_tool_annotations import (
    RelayCatalogues,
    RelayToken,
    agent_mcp_token_for,
    mcp_annotation_lookup,
    no_mcp_token,
    session_relay_token,
    tenant_relay_catalogues,
)
from daimon.core.membership_subject import membership_refusal, resolve_subject
from daimon.core.mux_backend import resource_scope
from daimon.core.session_ports_compat import retrieve_session_record
from daimon.core.tool_safety import (
    ToolCall,
    ToolSafetyPolicy,
    daimon_endpoint,
    trusted_servers_for,
)
from daimon.core.turn.approvals import (
    AnnotationLookup,
    agent_rule_lookup,
    channel_for_tool_rules,
    unattended_decider,
)
from daimon.core.turn.errors import SHELL_UNATTENDED, AdmissionDenied
from daimon.core.turn.mutation_gate import SharedGate
from daimon.core.turn.posture import PolicyApproval, ToolCallDecider, ToolConfirmationResult
from daimon.core.turn.unattended_capabilities import (
    StepTools,
    UnattendedEntryPoint,
    apply_capabilities,
    capability_policy,
    capability_posture,
    constrain_capabilities,
    protected_tools,
    session_reads_windows,
)
from mux.contracts.ids import Scope
from mux.contracts.resources import AgentSpec
from mux.profiles import get_profile
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.authz import AgentRef, Subject
    from daimon.core.membership import MembershipResolver
    from daimon.core.routine_approval import ApprovalCheck
    from daimon.core.routine_sandbox import RoutineSandbox
    from daimon.core.stores.domain import TurnOriginRow
    from daimon.core.turn.admission import Admission
    from daimon.core.turn.deps import TurnDeps


def is_provider_turn(admission: Admission) -> bool:
    """A turn on another model provider than Managed Agents: OpenAI, Gemini or a
    self-hosted harness."""
    from mux.profiles import MANAGED_AGENTS

    revision = admission.backend_revision
    return revision is not None and revision.profile != MANAGED_AGENTS.profile_id


@asynccontextmanager
async def provider_origin(
    sessionmaker: async_sessionmaker[AsyncSession],
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    attended: bool,
) -> AsyncIterator[TurnOriginRow]:
    """An origin for a provider turn its caller registered none for, for its lifetime.

    The MCP server judges each gated call by its origin (`origin.attended`), so a
    turn nobody watches reaches the unattended verdict at once, and a sealed or
    read-only turn's credential binds to it. A turn with no origin channel (a wizard's
    submit) is placed at its thread, as a private chat is, never at the channel it is
    charged to. Managed Agents turns keep no origin: their session gate already decides.
    """
    from daimon.core.stores.domain import Role
    from daimon.core.turn_origin import turn_origin

    async with turn_origin(
        sessionmaker,
        tenant_id=tenant_id,
        account_id=admission.account_id,
        platform=platform,
        parent_channel_id=admission.origin_channel_id or thread_id,
        thread_id=thread_id,
        responder_ma_agent_id=admission.agent.id,
        responder_name=admission.config.agent_name or admission.agent.name,
        role=Role.USER,
        sender_foreign=admission.hold is not None,
        shared_channel=admission.shared_channel,
        attended=attended,
    ) as origin:
        yield origin


def without_builtins(spec: AgentSpec) -> AgentSpec:
    """`spec` with no built-in tool, as a routine fire without its opt-in runs."""
    if spec.tools is None:
        return spec
    return spec.model_copy(update={"tools": tuple(t for t in spec.tools if t.kind != "builtin")})


def shell_always_on(profile_id: str) -> bool:
    """A provider whose hosted shell runs whatever the agent lists (OpenAI).

    Its empty agent.tools readback does not prove execution is off. A self-hosted
    harness has the same readback, but the host denies its built-ins on each request
    nobody waits on (`ConfiguredTransport`), so a turn there runs without them.
    """
    from mux.profiles.selfhosted import LOOP as SELFHOSTED_LOOP

    return get_profile(profile_id).implicit_execution and profile_id != SELFHOSTED_LOOP.profile_id


def runs_scope_timers(profile_id: str) -> bool:
    """Whether a timer can fire on `profile_id`: any provider whose shell can be
    left out of a turn nobody waits on (Managed Agents, Gemini, a self-hosted harness)."""
    return not shell_always_on(profile_id)


def require_explicit_execution(profile_id: str, *, sandbox: bool) -> None:
    """Refuse a provider whose shell is always on (`shell_always_on`) unless built-ins
    are granted. Preflight reads the same rule, so a workflow step is refused before its
    run starts.
    """
    if shell_always_on(profile_id) and not sandbox:
        raise AdmissionDenied(reason="backend_unsupported", detail=SHELL_UNATTENDED)


def automatic_native_tools_refused(
    spec: AgentSpec, *, profile_id: str, gated: bool = False, sandbox: bool = False
) -> bool:
    """The automatic-tool clause of the native unattended send gate."""
    profile = get_profile(profile_id)
    return any(
        tool.permission == "auto"
        and (
            tool.kind == "custom"
            or (tool.kind == "builtin" and tool.name in profile.execution_tools and not sandbox)
            or (tool.kind == "builtin" and not gated)
        )
        for tool in spec.tools or ()
    )


def require_native_unattended_capabilities(
    spec: AgentSpec | None, *, profile_id: str, gated: bool = False, sandbox: bool = False
) -> None:
    """Refuse unreviewed or automatic native sandbox/custom tools before send.

    Selfhosted inspects every call at its host boundary and Managed Agents
    rewrites its session. Other providers must expose a reviewed native
    target; their automatic tools cannot be stopped by refusing a pause.
    `gated`: the host call gate is on, so every gated Daimon MCP call reaches
    the unattended verdict at the server and MCP, automatic tools and
    extensions may run. `sandbox`: the entry point opted in to sandbox tools
    (`capability_policy`), the only way hosted execution runs unattended.
    """
    profile = get_profile(profile_id)
    require_explicit_execution(profile_id, sandbox=sandbox)
    if spec is None:
        raise AdmissionDenied(
            reason="backend_unsupported",
            detail="The tool configuration cannot be checked for a reply nobody is watching.",
        )
    if automatic_native_tools_refused(spec, profile_id=profile_id, gated=gated, sandbox=sandbox):
        raise AdmissionDenied(
            reason="backend_unsupported",
            detail="Automatic sandbox or custom tools cannot run without someone watching.",
        )
    if profile.undeclared_model_options(spec.model.options) or (
        not gated
        and (
            any(tool.permission == "auto" for tool in spec.tools or ())
            or spec.mcp_servers
            or spec.extensions
        )
    ):
        # Without the gate these runtimes have no host inspection of automatic
        # MCP calls or provider-specific capabilities. Refusing their
        # confirmation pauses would not prevent an automatic call from executing.
        raise AdmissionDenied(
            reason="backend_unsupported",
            detail=(
                "This model provider cannot inspect these tools before running "
                "without someone watching."
            ),
        )


def require_unattended_send(
    spec: AgentSpec | None, *, profile_id: str, gated: bool, sandbox: bool
) -> None:
    """The send gate for a provider turn; managed sessions and the harness gate elsewhere."""
    if unattended_spec_required(profile_id):
        require_native_unattended_capabilities(
            spec, profile_id=profile_id, gated=gated, sandbox=sandbox
        )


def unattended_spec_required(profile_id: str) -> bool:
    """Whether unattended admission inspects the prepared native agent."""
    from mux.profiles import MANAGED_AGENTS
    from mux.profiles.selfhosted import LOOP

    return profile_id not in (MANAGED_AGENTS.profile_id, LOOP.profile_id)


def require_unattended_work(
    spec: AgentSpec | None,
    *,
    profile_id: str,
    reason: str,
    gated: bool,
    sandbox: bool,
) -> None:
    """The profile and prepared-tool admission used by unattended sends."""
    from daimon.core.provider_switch_rules import wake_profile_supported

    if not wake_profile_supported(profile_id, reason):
        raise AdmissionDenied(reason="backend_unsupported")
    require_unattended_send(spec, profile_id=profile_id, gated=gated, sandbox=sandbox)


async def refuse_ungated_confirmation(call: ToolCall) -> ToolConfirmationResult:
    """Refuse a prepared unattended call whose runtime cannot refresh its gate."""
    return ToolConfirmationResult(
        allow=False,
        deny_message=(
            f"Refused {call.label}: this model provider cannot refresh the conversation's "
            "tool safety "
            "gate before unattended confirmations. The tool call did not run."
        ),
    )


type PolicyRead = Callable[[], Awaitable[TenantAccessPolicy]]


def policy_reader(
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    db: AsyncSession | None = None,
) -> PolicyRead:
    """Reads the workspace's access policy as it is at each call, on the caller's connection
    `db` or in a short session."""

    async def read() -> TenantAccessPolicy:
        from daimon.core.stores.access_policy import load_access_policy

        async with sessionmaker() if db is None else nullcontext(db) as reader:
            return await load_access_policy(reader, tenant_id=tenant_id)

    return read


class PrincipalCheck(Protocol):
    """Whether the owner holds the roles `agent` needs by `policy`, which the caller read before
    this waits for the owner's membership, and by what `read` then returns. A change made during
    the wait can refuse the run and never admit it: a rename moves the rule to a name that
    `agent` does not have. `db` is the caller's connection, when it already holds one."""

    async def __call__(
        self,
        policy: TenantAccessPolicy,
        read: PolicyRead,
        agent: AgentRef,
        db: AsyncSession | None = None,
    ) -> bool: ...


#: Longest a verified owner is trusted between re-reads of their membership.
PRINCIPAL_RECHECK_SECONDS = 60.0


def owner_principal_check(
    sessionmaker: async_sessionmaker[AsyncSession] | None,
    resolver: MembershipResolver | None,
    *,
    tenant_id: uuid.UUID | None,
    owner_user_id: str | None,
    clock: Callable[[], float] = time.monotonic,
) -> PrincipalCheck:
    """A per-send check that the runs-as owner still holds the agent's roles.

    It re-reads the owner's membership from the platform at most once per
    `PRINCIPAL_RECHECK_SECONDS`; a failed or unavailable read denies, and a
    denial is never remembered past the next send.
    """
    held: tuple[float, Subject] | None = None

    async def check(
        policy: TenantAccessPolicy,
        read: PolicyRead,
        agent: AgentRef,
        db: AsyncSession | None = None,
    ) -> bool:
        nonlocal held
        if owner_user_id is None or sessionmaker is None or tenant_id is None:
            return False
        now = clock()
        if held is None or now - held[0] >= PRINCIPAL_RECHECK_SECONDS:
            subject = await resolve_subject(
                sessionmaker,
                resolver,
                tenant_id=tenant_id,
                user_id=owner_user_id,
                require_fresh=True,
                session=db,
            )
            refusal = membership_refusal(subject)
            if refusal == "membership_unavailable":
                raise AdmissionDenied(reason=refusal)
            held = (now, subject)
        subject = held[1]
        ok = holds_agent_roles(policy, agent.names, subject) and holds_agent_roles(
            await read(), agent.names, subject
        )
        if not ok:
            held = None
        return ok

    return check


async def gate_session_snapshot(
    client: AsyncAnthropic,
    session: BetaManagedAgentsSession,
    policy: ToolSafetyPolicy,
    *,
    scope: Scope,
    public_url: str | None,
    session_factory: async_sessionmaker[AsyncSession] | None,
    tenant_id: uuid.UUID | None,
    entry_point: UnattendedEntryPoint | None = None,
    routine_sandbox_tools: bool = False,
    principal_check: PrincipalCheck | None = None,
    step_tools: StepTools | None = None,
    reads_windows: bool = False,
) -> None:
    """Make `session`'s gated calls pause under `policy`, before anything is sent.

    Works from the session's own frozen arrays, so hidden servers and the
    caller's resources stay as they are; nothing is restored from the
    agent's deployment-wide definition. `constrain_capabilities` refuses a
    session it cannot constrain (a coordinator, skills the `entry_point`
    does not allow, an unknown field) before any update, turns built-ins off
    unless `routine_sandbox_tools` opts a `routine` in (`capability_policy`),
    rewrites
    both the toolset defaults and every per-tool config, makes Daimon's
    `protected_tools` ask, and heals a foreign `daimon-mcp` URL, policy on or
    off. A refusal or a failed update raises, so the send never happens on an
    ungated session. An `entry_point` of None gets no built-ins and no skills.
    A role-gated agent is refused unless `principal_check` confirms the runs-as
    owner still holds its roles; without one (the CLI, a transfer) it is refused.
    `reads_windows` lets a routine's run read a room's whole window (`session_reads_windows`).
    """
    # Attended turns are admitted and reauthorized by the turn driver. Of the
    # unattended entry points, only MCP chat has proved a principal.
    # New entry points must fail closed until their own admission is reviewed.
    if entry_point != "mcp_chat" and session_factory is not None and tenant_id is not None:
        from daimon.core.access_policy import agent_invoker_roles
        from daimon.core.authz import build_agent_ref
        from daimon.core.mux_compat import retrieve_agent
        from daimon.core.turn.errors import AdmissionDenied

        read = policy_reader(session_factory, tenant_id)
        access = await read()
        if any(rule.invoker_role_ids for rule in access.agent_rules.values()):
            target = await retrieve_agent(
                client, session.agent.id, scope=scope, records=session_factory
            )
            ref = build_agent_ref(target.name, target.metadata, session.agent.name)
            if agent_invoker_roles(access, ref.names) and not (
                principal_check is not None and await principal_check(access, read, ref)
            ):
                raise AdmissionDenied(reason="invoker_not_allowed")
    allowed = capability_policy(entry_point, routine_sandbox_tools=routine_sandbox_tools)
    constrained = await constrain_capabilities(
        session,
        policy,
        public_url=public_url,
        session_factory=session_factory,
        tenant_id=tenant_id,
        allow_builtins=allowed.allow_builtins,
        allow_skills=allowed.allow_skills,
        tool_allowlist=frozenset() if entry_point == "long_job" else None,
        step_tools=step_tools,
        reads_windows=reads_windows,
    )
    await apply_capabilities(
        client, session, constrained, scope=scope, session_factory=session_factory
    )


def session_annotations(
    policy: ToolSafetyPolicy,
    session: BetaManagedAgentsSession,
    *,
    session_factory: async_sessionmaker[AsyncSession] | None,
    tenant_id: uuid.UUID | None,
    fernet: MultiFernet | None = None,
    agent_id: uuid.UUID | None = None,
    relays: RelayCatalogues | None = None,
    relay_token: RelayToken | None = None,
) -> AnnotationLookup | None:
    """Bind trusted catalogues and credentials to the session being executed."""
    if not policy.enabled or not policy.trusted_annotations:
        return None
    return mcp_annotation_lookup(
        server_urls={s.name: s.url for s in session.agent.mcp_servers},
        trusted=policy.trusted_annotations,
        token_for=agent_mcp_token_for(
            session_factory,
            fernet=fernet,
            tenant_id=tenant_id,
            agent_id=agent_id
            or derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=session.agent.id),
        )
        if session_factory is not None and tenant_id is not None
        else no_mcp_token,
        relays=relays,
        relay_token=relay_token,
    )


def unattended_agent_decider(
    policy: ToolSafetyPolicy,
    sessions: async_sessionmaker[AsyncSession] | None,
    *,
    tenant_id: uuid.UUID | None,
    agent_id: str,
    server_urls: Mapping[str, str],
    public_url: str | None,
    channel_id: str | None,
    annotations_for: AnnotationLookup | None = None,
    owner_tools: frozenset[str] = frozenset(),
    routine_approval: Callable[[ToolCall], Awaitable[bool]] | None = None,
) -> ToolCallDecider:
    """The live rules of one agent for a run nobody watches, on the servers it was given: its
    own, its channel's and the agent-wide deny, with `protected_tools` refused."""
    return unattended_decider(
        policy,
        trusted_servers=trusted_servers_for(public_url, server_urls),
        confirmed_tools=protected_tools(policy),
        rules_for=agent_rule_lookup(
            sessions,
            tenant_id=tenant_id,
            agent_id=agent_id,
            server_urls=server_urls,
            also_urls=daimon_endpoint(public_url),
            channel_id=channel_id,
        )
        if sessions is not None and tenant_id is not None
        else None,
        daimon_rules=True,
        annotations_for=annotations_for,
        owner_tools=owner_tools,
        routine_approval=routine_approval,
    )


def unattended_posture(
    policy: ToolSafetyPolicy,
    *,
    session: BetaManagedAgentsSession,
    public_url: str | None,
    session_factory: async_sessionmaker[AsyncSession] | None,
    tenant_id: uuid.UUID | None,
    channel_id: str | None = None,
    annotations_for: AnnotationLookup | None = None,
    fernet: MultiFernet | None = None,
    agent_id: uuid.UUID | None = None,
    entry_point: UnattendedEntryPoint | None = None,
    routine_sandbox_tools: bool = False,
    relays: RelayCatalogues | None = None,
    relay_token: RelayToken | None = None,
    step_tools: StepTools | None = None,
    owner_tools: frozenset[str] = frozenset(),
    routine_approval: ApprovalCheck | None = None,
) -> PolicyApproval:
    """How an unattended turn on `session` answers its pauses.

    Always `unattended_decider` over `policy`, with the agent's rules bound to
    the servers this session really talks to and to `channel_id`, the
    channel whose rules the turn runs under (`channel_for_tool_rules`; None
    for a DM or no channel); with no database or tenant there are no rules to
    read. `protected_tools` are refused. `annotations_for`
    is the seam for operator-trusted MCP hints; it must answer only for
    trusted servers. A built-in or custom call is refused (`capability_posture`)
    unless `routine_sandbox_tools` opts a `routine` in; no other `entry_point`
    can be opted in. `owner_tools` are protected tools whose owner a verified rule counts
    as present (`compute_sessions.agent_chat_owner`); every deny and ask still decides
    them, and the session keeps asking on each, so this posture sees every call.
    `routine_approval` is a routine fire's approved writes (`daimon.core.routine_approval`).
    """
    posture = PolicyApproval(
        decide=unattended_agent_decider(
            policy,
            session_factory,
            tenant_id=tenant_id,
            agent_id=session.agent.id,
            server_urls={s.name: s.url for s in session.agent.mcp_servers},
            public_url=public_url,
            channel_id=channel_id,
            owner_tools=owner_tools,
            routine_approval=routine_approval,
            annotations_for=annotations_for
            or session_annotations(
                policy,
                session,
                session_factory=session_factory,
                tenant_id=tenant_id,
                fernet=fernet,
                agent_id=agent_id,
                relays=relays,
                relay_token=relay_token,
            ),
        )
    )
    return capability_posture(
        posture,
        allow_builtins=capability_policy(
            entry_point, routine_sandbox_tools=routine_sandbox_tools
        ).allow_builtins,
        tool_allowlist=frozenset() if entry_point == "long_job" else None,
        step_tools=step_tools,
    )


def session_gate(
    client: AsyncAnthropic,
    session_id: str,
    policy: ToolSafetyPolicy,
    *,
    scope: Scope,
    public_url: str | None,
    session_factory: async_sessionmaker[AsyncSession] | None,
    tenant_id: uuid.UUID | None,
    read_session: Callable[[], Awaitable[BetaManagedAgentsSession]] | None = None,
    entry_point: UnattendedEntryPoint | None = None,
    routine_sandbox_tools: bool = False,
    principal_check: PrincipalCheck | None = None,
    step_tools: StepTools | None = None,
    reads_windows: bool = False,
) -> Callable[[], Awaitable[None]]:
    """The gate a driven unattended turn runs before each send (`unattended_sends`).

    It reads the session as it is now and gates that snapshot, so a policy or
    rule that changed while the turn was paused reaches its next call. A
    failed read or update raises, and the send it guards does not happen.
    An injected mux backend supplies its own `read_session`; its snapshot is
    never replaced by a read through a different runtime. `entry_point`
    and `routine_sandbox_tools` pick the `CapabilityPolicy`
    (`gate_session_snapshot`).
    """

    async def gate() -> None:
        await gate_session_snapshot(
            client.with_options(max_retries=0),
            await read_session()
            if read_session is not None
            else await retrieve_session_record(client, session_id, scope=scope),
            policy,
            scope=scope,
            public_url=public_url,
            session_factory=session_factory,
            tenant_id=tenant_id,
            entry_point=entry_point,
            routine_sandbox_tools=routine_sandbox_tools,
            principal_check=principal_check,
            step_tools=step_tools,
            reads_windows=reads_windows,
        )

    return gate


def session_rules_channel(session: BetaManagedAgentsSession, *, platform: str) -> str | None:
    """The channel whose tool rules a turn on `session` runs under.

    The conversation's own stamped channel, a Slack thread's parent, and never
    a DM's source channel (`channel_for_tool_rules`); not the channel its spend
    is billed to.
    """
    metadata = session.metadata or {}
    return channel_for_tool_rules(
        platform=platform,
        channel_id=metadata.get(MA_METADATA_KEY_CHANNEL),
        private_dm_id=metadata.get(MA_METADATA_KEY_PRIVATE_DM),
    )


#: A DM routine's agent-level sandbox opt-in, set by `run_dm_routine` for its one turn.
dm_routine_sandbox: ContextVar[RoutineSandbox | None] = ContextVar(
    "dm_routine_sandbox", default=None
)
#: Whether the DM routine is a private job, set by `run_dm_routine` for its one turn.
dm_private_run: ContextVar[bool] = ContextVar("dm_private_run", default=False)


def grant_owner_check(deps: TurnDeps, admission: Admission, tenant_id: uuid.UUID) -> PrincipalCheck:
    """The per-send role check for the person a turn runs as."""
    grant = admission.grant
    return owner_principal_check(
        deps.sessionmaker,
        deps.membership_resolver,
        tenant_id=tenant_id,
        owner_user_id=grant.subject.platform_user_id if grant is not None else None,
    )


def native_owner_gate(deps: TurnDeps, admission: Admission, tenant_id: uuid.UUID) -> SharedGate:
    """The per-send gate that refuses a role-gated agent once its owner lost a role.

    A turn on a native (OpenAI, Gemini) session re-checks the runs-as owner before
    each send, as `gate_session_snapshot` does for a Managed Agents session.
    """
    owner_check = grant_owner_check(deps, admission, tenant_id)

    async def gate(db: AsyncSession | None) -> None:
        from daimon.core.access_policy import agent_invoker_roles
        from daimon.core.authz import build_agent_ref
        from daimon.core.turn.errors import AdmissionDenied

        read = policy_reader(deps.sessionmaker, tenant_id, db)
        access = await read()
        ref = build_agent_ref(admission.agent.name, admission.agent.metadata)
        if agent_invoker_roles(access, ref.names) and not await owner_check(access, read, ref, db):
            raise AdmissionDenied(reason="invoker_not_allowed")

    return SharedGate(gate)


async def _note_private_tools(deps: TurnDeps, tenant_id: uuid.UUID) -> None:
    """Record on the running fire that its session took the private list. A fire that is gone,
    or that took another list before, refuses the send."""
    from daimon.core.routine_approval import note_private_tools

    fire = current_routine_fire()
    if fire is not None:
        routine_id, execution_id = fire
        async with deps.sessionmaker.begin() as db:
            if await note_private_tools(
                db,
                deps.settings,
                tenant_id=tenant_id,
                routine_id=routine_id,
                execution_id=execution_id,
            ):
                return
    raise AdmissionDenied(reason="private_job_unconfirmed")


async def dm_session_authority(
    deps: TurnDeps,
    admission: Admission,
    session_id: str,
    *,
    tenant_id: uuid.UUID,
    read_session: Callable[[], Awaitable[BetaManagedAgentsSession]] | None = None,
    entry_point: UnattendedEntryPoint | None = None,
    sandbox: RoutineSandbox | None = None,
    private: bool = False,
) -> tuple[PolicyApproval, Callable[[], Awaitable[None]], bool]:
    """Authorize unattended DMs entirely from their actual session snapshot.

    A replacement gets a new authority; an in-place identity or endpoint change
    refuses the batch instead of combining rules and hints from different agents.
    The third value is whether built-ins stay on: only for a `routine` whose agent
    an operator opted in (`sandbox`), whose session matches it, and that
    `unattended_capabilities` still allows. A `private` job's session keeps only
    `private_job.private_tools`, and the gate notes that on the run once the provider took it,
    before the send: without the note the run reads as a shared job's
    (`routine_approval.private_run`).
    """
    from daimon.core.private_job import private_tools
    from daimon.core.turn.admission import decide_before_send

    scope = resource_scope(
        tenant_id=str(tenant_id),
        account_id=str(admission.account_id),
        authorization_id="dm-unattended",
    )

    async def read() -> BetaManagedAgentsSession:
        return (
            await read_session()
            if read_session is not None
            else await retrieve_session_record(deps.anthropic, session_id, scope=scope)
        )

    actual = await read()
    metadata = actual.metadata or {}
    if (
        actual.id != session_id
        or actual.agent.id != admission.agent.id
        or metadata.get(MA_METADATA_KEY_TENANT) != str(tenant_id)
        or metadata.get(MA_METADATA_KEY_ACCOUNT) != str(admission.account_id)
    ):
        raise AdmissionDenied(reason="invoker_not_allowed")
    if admission.grant is not None:
        grant = admission.grant
        admission = replace(
            admission,
            grant=replace(
                grant, agent=replace(grant.agent, names=(*grant.agent.names, actual.agent.name))
            ),
        )
    urls = {server.name: server.url for server in actual.agent.mcp_servers}
    builtins = False
    if sandbox is not None and entry_point == "routine":
        from daimon.core.routine_sandbox import builtins_allowed, run_matches_pin

        builtins = await run_matches_pin(
            deps.anthropic, sandbox.pin, actual, tenant_id=tenant_id, records=deps.sessionmaker
        )
        if not builtins:
            await sandbox.on_drift()
        builtins = builtins and await builtins_allowed(
            deps.sessionmaker, deps.settings, tenant_id, "discord", actual.agent.id
        )
    step_tools = private_tools(builtins=builtins) if private else None
    posture = unattended_posture(
        deps.tool_safety,
        session=actual,
        public_url=deps.public_url,
        session_factory=deps.sessionmaker,
        tenant_id=tenant_id,
        channel_id=None,
        fernet=deps.fernet,
        entry_point=entry_point,
        routine_sandbox_tools=builtins,
        relays=await tenant_relay_catalogues(
            deps.settings.mcp_identity,
            public_url=deps.public_url,
            sessionmaker=deps.sessionmaker,
            tenant_id=tenant_id,
            agent_name=actual.agent.name,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=actual.agent.id),
        )
        if deps.settings is not None
        else None,
        relay_token=session_relay_token(
            deps.anthropic,
            vault_ids=actual.vault_ids,
            account_id=admission.account_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=actual.agent.id),
            jwt_secret=deps.mcp.jwt_secret,
            sessionmaker=deps.sessionmaker,
            scope=scope,
        ),
        step_tools=step_tools,
    )

    async def gate() -> None:
        await decide_before_send(deps, admission, attended=False)()
        current = await read()
        current_urls = {server.name: server.url for server in current.agent.mcp_servers}
        # An earlier send took the servers off a private job's session that it may not use.
        same_servers = current_urls.items() <= urls.items() if private else current_urls == urls
        if (
            current.id != actual.id
            or current.agent.id != actual.agent.id
            or current.agent.name != actual.agent.name
            or current.metadata != actual.metadata
            or not same_servers
        ):
            raise AdmissionDenied(reason="invoker_not_allowed")
        await gate_session_snapshot(
            deps.anthropic.with_options(max_retries=0),
            current,
            deps.tool_safety,
            scope=scope,
            public_url=deps.public_url,
            session_factory=deps.sessionmaker,
            tenant_id=tenant_id,
            entry_point=entry_point,
            routine_sandbox_tools=builtins,
            principal_check=grant_owner_check(deps, admission, tenant_id),
            step_tools=step_tools,
            reads_windows=session_reads_windows(
                entry_point, platform="discord", hold=admission.hold
            ),
        )
        if private:
            await _note_private_tools(deps, tenant_id)

    return posture, gate, builtins
