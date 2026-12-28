"""Tool surface for the hub mounts: every Daimon a logged-in person can reach.

A hub caller is one platform user across several tenants, so no tool here
takes a bare agent name: names are unique only within a tenant and two guilds
can both have a ``helper``. ``list_daimons`` hands out the derived per-agent
UUID as ``id`` and every other tool takes it back as ``daimon_id``. Resolution
walks only the caller's own tenants, so an id from anywhere else is
indistinguishable from a nonexistent one.

Once a Daimon is resolved the tool builds an ordinary ``AuthIdentity`` for the
caller's account in that tenant and hands off to the agent-chat implementation
functions. That is what makes a hub turn run with the person's channel
visibility and bill the right tenant, exactly as a per-agent token does.

Session handles are scoped one step tighter than on the per-agent surface.
There, the token *is* the agent, so "the agent's sessions" and "the caller's
sessions" coincide. Here every member of a workspace shares one Daimon, so a
handle is only usable by the account that created the session: the
``daimon_account`` metadata ``create_session`` stamps on every session is
compared to the caller's account before any read or continuation, and
``list_my_sessions`` filters on it. Channel threads driven by the chat
adapters carry the thread starter's account, so they are invisible to
everyone else through the hub -- except to a workspace admin (stored role,
refreshed by their next platform turn), who may list and read every channel
conversation of the Daimon, sealed ones included, but continue none that is
channels they administer (docs/architecture.md, "Trust model").
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Literal

import structlog
from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsSession
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.company_data_changes import ChangeDesk
from daimon.adapters.mcp.file_access import FileDesk
from daimon.adapters.mcp.hub.identity import (
    HubIdentity,
    _hub_auth,  # pyright: ignore[reportPrivateUsage]
    workspaces_now,
)
from daimon.adapters.mcp.resource_ports import mcp_scope, walk_sessions
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import _provider_chat
from daimon.adapters.mcp.tools._ctx import (
    _admission_recheck,  # pyright: ignore[reportPrivateUsage]
    _admit,  # pyright: ignore[reportPrivateUsage]
    _shared_with,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools._hub_budget import in_time, keep, request_budget, uncut
from daimon.adapters.mcp.tools._hub_labels import HUB_LABELS
from daimon.adapters.mcp.tools._pagination import Page
from daimon.adapters.mcp.tools._session_access import (
    admin_readable_legacy_sessions,
    hub_session_access,
    load_hub_subject,
    session_belongs_to_caller,
    sessions_outside_seals,
)
from daimon.adapters.mcp.tools.agent_chat import (
    _STILL_RUNNING_HINT,  # pyright: ignore[reportPrivateUsage]
    AgentDescription,
    AskStillRunning,
    TurnNews,
    _ask_impl,  # pyright: ignore[reportPrivateUsage]
    _ask_tool_result,  # pyright: ignore[reportPrivateUsage]
    _await_turn_impl,  # pyright: ignore[reportPrivateUsage]
    _continue_turn_impl,  # pyright: ignore[reportPrivateUsage]
    _describe_agent_impl,  # pyright: ignore[reportPrivateUsage]
    _get_session_impl,  # pyright: ignore[reportPrivateUsage]
    _list_events_impl,  # pyright: ignore[reportPrivateUsage]
    _start_turn_impl,  # pyright: ignore[reportPrivateUsage]
    _turn_news_result,  # pyright: ignore[reportPrivateUsage]
    _verify_agent_owns_session,  # pyright: ignore[reportPrivateUsage]
    agent_pin_names,
    still_waiting,
)
from daimon.adapters.mcp.tools.artifacts import register_hub_artifact_tools
from daimon.adapters.mcp.tools.hub_changes import register_change_tools, with_waiting_changes
from daimon.adapters.mcp.tools.sessions import SessionEventOut, SessionInfo
from daimon.core.agent_chat_turns import conversation_of
from daimon.core.authz import Subject
from daimon.core.billing import BillingConfig
from daimon.core.connections.access import agents_shared, shareable_agent
from daimon.core.connections.model import Person
from daimon.core.db_transient import database_failure_fields, is_database_io_failure
from daimon.core.defaults.ma_index import list_agents_by_tenants
from daimon.core.features.snapshot import FeaturePlace, feature_in
from daimon.core.hub_identity import HubTenant
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.membership_subject import resolve_subject
from daimon.core.native_admins import read_stored_admin
from daimon.core.permissions import hub_sees
from daimon.core.scope import ScopeContext
from daimon.core.stores.access_policy import AccessPolicyUnreadable, load_access_policy
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.stores.answering import answering, person_for_request
from daimon.core.stores.domain import Role
from daimon.core.stores.scoped_config_read import resolve
from daimon.core.stores.session_settle_state import conversation_grant_of
from daimon.core.stores.tenants import get_tenant
from daimon.core.who_answers import Answers, Place, Setup
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.tools import ToolResult
from pydantic import BaseModel

from mcp.types import TextContent

log = structlog.get_logger(__name__)

HUB_REQUEST_S = 50.0
HUB_FINISH_S = 5.0
HUB_WAIT_S = HUB_REQUEST_S - HUB_FINISH_S

_WORKING = (
    "Daimon is still working on this. Call await_turn with handle {handle} to get the answer. "
    "Don't ask again."
)
_TAKING = (
    "Daimon is still taking your message. Wait a moment, then call list_events with handle "
    "{handle}. Check for your message and send it again only if your message isn't there."
)
_STARTING = (
    "Daimon is still starting. Wait a moment, call list_my_sessions to find this conversation, "
    "then call await_turn with its id. Don't ask again before you looked."
)

_NOT_FOUND = "daimon not found"
_SESSION_NOT_FOUND = "conversation not found"
_START_NEW = "Start a new conversation."


def _unfinished(text: str, handle: str | None) -> ToolResult:
    message = text.format(handle=handle)
    return ToolResult(
        content=[TextContent(type="text", text=message)],
        structured_content={
            "handle": handle,
            "status": "starting" if handle is None else "running",
            "message": message,
            "chart_urls": [],
        },
    )


class DaimonSummary(BaseModel):
    model_config = {"frozen": True}

    id: str
    name: str
    platform: str
    workspace_id: str
    workspace: str
    role_summary: str
    skill_names: list[str]


def _summary(tenant: HubTenant, hub: HubIdentity, agent: BetaManagedAgentsAgent) -> DaimonSummary:
    agent_id = derive_agent_uuid(tenant_id=tenant.tenant_id, ma_agent_id=str(agent.id))
    return DaimonSummary(
        id=str(agent_id),
        name=agent.name,
        platform=hub.platform,
        workspace_id=tenant.workspace_id,
        workspace=tenant.workspace_name,
        role_summary=(agent.system or "")[:200],
        skill_names=[sk.skill_id for sk in agent.skills],
    )


async def _agents_by_tenant(
    runtime: McpRuntime, hub: HubIdentity
) -> list[tuple[HubTenant, list[BetaManagedAgentsAgent]]]:
    """Each tenant's agents, less those an isolated channel keeps to itself.

    A hub call runs outside every channel, so an isolated channel's own agents
    are neither listed nor resolvable here, except for an admin of that
    workspace (the isolation exemption in their own hub). A tenant whose access policy can't
    be read is left out whole, so one bad workspace doesn't hide the others. So is one the
    caller left (`workspaces_now`).
    """
    async with runtime.session_factory() as session:
        tenants = await workspaces_now(session, hub)
    by_id = await list_agents_by_tenants(
        runtime.client,
        tenant_ids=[t.tenant_id for t in tenants],
        records=runtime.session_factory,
    )
    out: list[tuple[HubTenant, list[BetaManagedAgentsAgent]]] = []
    for tenant in tenants:
        try:
            async with runtime.session_factory() as session:
                policy = await load_access_policy(session, tenant_id=tenant.tenant_id)
                stored = await read_stored_admin(
                    session,
                    tenant_id=tenant.tenant_id,
                    platform=hub.platform,
                    account_id=tenant.account_id,
                    platform_user_id=hub.platform_user_id,
                )
                config = await resolve(
                    session,
                    context=ScopeContext(tenant_id=tenant.tenant_id),
                    default=runtime.deployment_default,
                )
                shares_on = await feature_in(
                    session,
                    runtime.settings,
                    FeaturePlace(tenant_id=tenant.tenant_id, platform=hub.platform),
                    "connections",
                )
        except AccessPolicyUnreadable:
            log.warning("hub.tenant_skipped.policy_unreadable", tenant_id=str(tenant.tenant_id))
            continue
        subject = (
            await resolve_subject(
                runtime.session_factory,
                runtime.membership_resolver,
                tenant_id=tenant.tenant_id,
                user_id=hub.platform_user_id,
                require_fresh=True,
            )
            if hub.platform == "discord"
            else stored.subject()
        )
        shared = frozenset[uuid.UUID]()
        if shares_on.on:
            person = Person(tenant.tenant_id, tenant.account_id, hub.platform, hub.platform_user_id)
            shared = await agents_shared(runtime.session_factory, person, now=datetime.now(UTC))
        out.append(
            (
                tenant,
                [
                    a
                    for a in by_id[tenant.tenant_id]
                    if hub_sees(
                        policy,
                        is_admin=subject.is_admin,
                        names=agent_pin_names(a),
                        responder=config.agent_name,
                    )
                    or (
                        derive_agent_uuid(tenant_id=tenant.tenant_id, ma_agent_id=str(a.id))
                        in shared
                        and shareable_agent(policy, a) is None
                    )
                ],
            )
        )
    return out


async def _list_daimons_impl(runtime: McpRuntime, hub: HubIdentity) -> list[DaimonSummary]:
    out: list[DaimonSummary] = []
    for tenant, agents in await _agents_by_tenant(runtime, hub):
        out.extend(_summary(tenant, hub, agent) for agent in agents)
    out.sort(key=lambda d: (d.workspace.lower(), d.name.lower()))
    return out


async def _resolve_daimon(
    runtime: McpRuntime, hub: HubIdentity, daimon_id: str
) -> tuple[HubTenant, BetaManagedAgentsAgent]:
    try:
        wanted = uuid.UUID(daimon_id)
    except ValueError as e:
        raise ToolError(_NOT_FOUND) from e
    for tenant, agents in await _agents_by_tenant(runtime, hub):
        for agent in agents:
            if derive_agent_uuid(tenant_id=tenant.tenant_id, ma_agent_id=str(agent.id)) == wanted:
                return tenant, agent
    raise ToolError(_NOT_FOUND)


async def _auth_for(
    runtime: McpRuntime,
    hub: HubIdentity,
    tenant: HubTenant,
    agent: BetaManagedAgentsAgent | None,
) -> AuthIdentity:
    """Identity for the caller's account in ``tenant``, talking to ``agent``, or acting alone:
    then it also says whether they are from another organisation, as their own chat turn does.

    ``role`` and ``is_admin`` are both pinned to the non-admin value rather
    than copied from the account row: the hub registers no admin tools, and
    every admin gate in the codebase expects the pair to agree.

    The tenant's readiness is re-checked here rather than trusted from the
    login-time claims, so a workspace that uninstalls daimon or is archived
    stops being reachable on the next call instead of when the token expires.
    """
    async with runtime.session_factory() as session:
        row = await get_account_with_tenant(session, account_id=tenant.account_id)
        live = await get_tenant(session, tenant.tenant_id)
    if (
        row is None
        or live is None
        or live.archived_at is not None
        or live.provision_status != "ready"
    ):
        raise ToolError(_NOT_FOUND)
    return AuthIdentity(
        account_id=tenant.account_id,
        tenant_id=tenant.tenant_id,
        role=Role.USER,
        platform=hub.platform,
        external_id=tenant.workspace_id,
        agent_id=None
        if agent is None
        else derive_agent_uuid(tenant_id=tenant.tenant_id, ma_agent_id=str(agent.id)),
        foreign_home_id=row.foreign_home_id if agent is None else None,
        platform_user_id=hub.platform_user_id,
        is_admin=False,
        # The hub token is the person's own platform login, verified at sign-in.
        signed_in_person=True,
    )


async def _identity(
    runtime: McpRuntime, ctx: Context, daimon_id: str
) -> tuple[HubTenant, BetaManagedAgentsAgent, AuthIdentity]:
    hub = await _hub_auth(ctx)
    tenant, agent = await _resolve_daimon(runtime, hub, daimon_id)
    return tenant, agent, await _auth_for(runtime, hub, tenant, agent)


async def _handle_identity(
    runtime: McpRuntime, ctx: Context, daimon_id: str
) -> tuple[HubTenant, BetaManagedAgentsAgent, AuthIdentity]:
    """An old agent id may disappear from the hub after the answer changes."""
    try:
        return await _identity(runtime, ctx, daimon_id)
    except ToolError as error:
        if str(error) == _NOT_FOUND:
            raise ToolError(_START_NEW) from None
        raise


async def _check_handle_answer(
    runtime: McpRuntime, auth: AuthIdentity, agent: BetaManagedAgentsAgent
) -> None:
    """A saved MCP handle can continue only under the current answer."""
    if auth.platform_user_id is None or auth.platform is None:
        raise ToolError(_START_NEW)
    async with runtime.session_factory() as session:
        person = await person_for_request(
            session,
            tenant_id=auth.tenant_id,
            platform=auth.platform,
            channel_id=None,
            user_id=auth.platform_user_id,
        )
        config = await resolve(
            session,
            context=ScopeContext(tenant_id=auth.tenant_id),
            default=runtime.deployment_default,
        )
        answer = await answering(
            session,
            tenant_id=auth.tenant_id,
            place=Place("mcp", auth.platform),
            person=person,
            setup=Setup(
                workspace_agent=config.agent_name,
                deployment_agent=runtime.deployment_default.agent_name,
            ),
        )
    if not isinstance(answer, Answers) or answer.agent_name not in agent_pin_names(agent):
        raise ToolError(_START_NEW)


def _owned_by(session: BetaManagedAgentsSession, auth: AuthIdentity) -> bool:
    return session_belongs_to_caller(session, auth)


async def _verify_account_owns_session(
    runtime: McpRuntime, auth: AuthIdentity, handle: str
) -> None:
    """Reject a handle unless the caller's account created the session.

    Same message as an unknown handle, so a session's existence is not leaked
    to other members of the workspace.
    """
    if conversation_of(handle) is not None:
        await _provider_chat.conversation(runtime, auth, handle)
        return
    if handle.startswith(_provider_chat.THREAD_PREFIX):
        await _provider_chat.thread(runtime, auth, handle)
        return
    session = await _verify_agent_owns_session(runtime, auth, handle)
    if not _owned_by(session, auth) and session.id not in await admin_readable_legacy_sessions(
        runtime, auth, [session]
    ):
        raise ToolError(_SESSION_NOT_FOUND)


async def _list_my_sessions_impl(
    runtime: McpRuntime, auth: AuthIdentity, agent: BetaManagedAgentsAgent
) -> list[SessionInfo]:
    owned: list[BetaManagedAgentsSession] = []
    others: list[BetaManagedAgentsSession] = []
    async for session in walk_sessions(
        runtime.client, agent_id=str(agent.id), scope=mcp_scope(auth)
    ):
        (owned if _owned_by(session, auth) else others).append(session)
    legacy = await admin_readable_legacy_sessions(runtime, auth, others)
    owned.extend(s for s in others if s.id in legacy)
    # The hub runs outside every channel: sealed conversations stay hidden,
    # which also opens other members' channel conversations, an admin's legacy
    # ones included.
    return [
        SessionInfo.from_ma(s) for s in await sessions_outside_seals(runtime, auth, owned)
    ] + await _provider_chat.listed(runtime, auth, agent_id=str(agent.id), agent_name=agent.name)


def wait_left() -> float:
    """How long this request may still wait for something that goes on without it."""
    return request_budget(HUB_REQUEST_S, HUB_FINISH_S).wait_left()


def register_hub_tools(
    mcp: FastMCP,
    runtime: McpRuntime,
    *,
    billing_config: BillingConfig | None,
    desk: ChangeDesk | None = None,
    files: FileDesk | None = None,
) -> None:
    if desk is not None:
        register_change_tools(
            mcp,
            desk,
            files,
            wait_left=wait_left,
        )

    async def _with_changes(
        ctx: Context,
        auth: AuthIdentity,
        handle: str,
        result: ToolResult,
        turn_began: datetime | None,
    ) -> ToolResult:
        if desk is None or turn_began is None:
            return result
        try:
            async with runtime.session_factory() as db:
                grant = await conversation_grant_of(db, managed_session_id=handle)
            return await with_waiting_changes(
                ctx,
                desk,
                result,
                grant,
                auth.account_id,
                turn_began,
                file_edits_available=files is not None,
            )
        except Exception as error:
            if not is_database_io_failure(error):
                raise
            log.warning("mcp.company_data.waiting_changes_unread", **database_failure_fields(error))
            return result

    _provider_chat.install(runtime, billing_config)

    async def _admitted(
        ctx: Context, daimon_id: str, tool_name: str, *, is_handle: bool = False
    ) -> tuple[AuthIdentity, Subject, Callable[[], Awaitable[None]]]:
        """Admit a hub turn; returns the identity, the caller's native rights,
        and the re-check the turn runs right before its create and send.

        Discord rights use fresh membership evidence; other platforms use
        stored roles. The re-check runs the current admission policy again.
        """
        _, agent, auth = await (
            _handle_identity(runtime, ctx, daimon_id)
            if is_handle
            else _identity(runtime, ctx, daimon_id)
        )
        if is_handle:
            await _check_handle_answer(runtime, auth, agent)
        subject = await load_hub_subject(runtime, auth)

        async def names() -> tuple[str | None, ...]:
            return agent_pin_names(agent)

        # The pin gives way only to an admin, or to a person this agent is shared with.
        hub_exempt = subject.is_admin or await _shared_with(runtime.session_factory, auth)

        admitted = await _admit(
            auth,
            sessionmaker=runtime.session_factory,
            membership_resolver=runtime.membership_resolver,
            billing_config=billing_config,
            markup=runtime.settings.billing.markup,
            tool_name=tool_name,
            agent_names=names,
            pin_exempt=hub_exempt,
            agent_id=agent.id,
        )
        recheck = _admission_recheck(
            admitted,
            sessionmaker=runtime.session_factory,
            membership_resolver=runtime.membership_resolver,
            tool_name=tool_name,
            agent_names=names,
            pin_exempt=hub_exempt,
        )
        return admitted, subject, recheck

    async def _page_caller(ctx: Context, daimon_id: str) -> tuple[AuthIdentity, str]:
        _, agent, auth = await _identity(runtime, ctx, daimon_id)
        return auth, str(agent.id)

    register_hub_artifact_tools(mcp, runtime, _page_caller)

    @mcp.tool(annotations=HUB_LABELS["list_daimons"])
    async def list_daimons(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
    ) -> list[DaimonSummary]:
        """List every Daimon you can reach on this platform, across all your workspaces.

        Call this first. ``id`` is what every other tool takes as ``daimon_id``;
        ``workspace`` tells you which workspace the Daimon lives in. Two Daimons may
        share a ``name`` in different workspaces.
        """
        return await _list_daimons_impl(runtime, await _hub_auth(ctx))

    @mcp.tool(annotations=HUB_LABELS["describe_daimon"])
    async def describe_daimon(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, daimon_id: str
    ) -> AgentDescription:
        """Describe one Daimon: role, skills, repo, environment, platform and workspace."""
        tenant, _, auth = await _identity(runtime, ctx, daimon_id)
        base = await _describe_agent_impl(runtime, auth)
        return base.model_copy(update={"workspace": tenant.workspace_name})

    @mcp.tool(annotations=HUB_LABELS["ask"])
    async def ask(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, daimon_id: str, message: str, handle: str | None = None
    ) -> ToolResult:
        """Ask a Daimon one question and wait up to about 45 seconds for its answer.

        Runs as you, in that Daimon's workspace: it reads only what you can see
        and spends that workspace's credit. Pass ``handle`` from a previous
        result to continue the same conversation. Replies require current membership
        and invoker-policy access at delivery. When the reply takes longer, this
        returns ``status`` ``running`` and the ``handle``, and the Daimon keeps
        working: wait for it with ``await_turn`` rather than asking again.
        ``status`` ``starting`` has no handle yet: find it with ``list_my_sessions``. For a
        long job (a code review, a test run), use ``start_turn`` and ``await_turn``.
        Only handles opened through agent chat can be continued here; platform
        conversations and legacy sessions without this provenance are refused.
        """
        budget = request_budget(HUB_REQUEST_S, HUB_FINISH_S)
        sent: list[str] = []

        async def work() -> ToolResult:
            auth, subject, recheck = await _admitted(
                ctx, daimon_id, "ask", is_handle=handle is not None
            )
            with hub_session_access(subject, "continue"):
                if handle is not None:
                    await _verify_account_owns_session(runtime, auth, handle)
                try:
                    answer = await _ask_impl(
                        runtime,
                        auth,
                        message,
                        handle=handle,
                        recheck=recheck,
                        # A hub caller is a person, verified by their platform login.
                        personal_memory=True,
                        deadline=budget.wait_until,
                        on_started=sent.append,
                    )
                except AskStillRunning as running:
                    return _unfinished(_WORKING, running.handle)
                return await _with_changes(
                    ctx, auth, answer.handle, _ask_tool_result(answer), answer.turn_began
                )

        task = keep(work())
        if await in_time(task, budget):
            return await task
        if sent:
            return _unfinished(_WORKING, sent[0])
        return _unfinished(_TAKING, handle) if handle is not None else _unfinished(_STARTING, None)

    @mcp.tool(annotations=HUB_LABELS["start_turn"])
    async def start_turn(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, daimon_id: str, message: str
    ) -> dict[str, str]:
        """Start a turn without waiting.

        Returns ``{"handle": ...}``. If starting takes over 50 seconds it returns
        ``status`` ``starting``. Find the conversation with ``list_my_sessions``.
        Wait for the reply with ``await_turn``: it
        returns when the Daimon says something or the turn ends, so there is
        nothing to poll.
        """
        budget = request_budget(HUB_REQUEST_S, HUB_FINISH_S)

        async def work() -> dict[str, str]:
            auth, subject, recheck = await _admitted(ctx, daimon_id, "start_turn")
            # On the hub surface, as an admin's admission was (`_admitted`).
            with hub_session_access(subject, "continue"):
                # A hub caller is a person, verified by their platform login.
                return await _start_turn_impl(
                    runtime, auth, message, recheck=recheck, personal_memory=True
                )

        task = keep(work())
        if await in_time(task, budget):
            return await task
        return {"status": "starting", "hint": _STARTING}

    @mcp.tool(annotations=HUB_LABELS["continue_turn"])
    async def continue_turn(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, daimon_id: str, handle: str, message: str | None = None
    ) -> dict[str, str]:
        """Send a follow-up on an existing session without waiting.

        Wait for the reply with ``await_turn``.
        On a session ``get_session`` reports ``paused`` with the hint to call
        ``continue_turn`` (a turn started here, waiting on tool confirmations
        after a restart), this resumes it first: the waiting calls are decided
        by the current tool policy, and ``message`` is then optional; a
        ``message`` is sent once the resumed turn ends, waiting for it up to about
        90 seconds. After 50 seconds this returns ``status`` ``running`` and the
        send goes on. Only the session's own account can continue or resume it,
        and never a turn waiting on an approval card in chat.
        Only handles opened through agent chat can be continued here; platform
        conversations and legacy sessions without this provenance are refused.
        """
        budget = request_budget(HUB_REQUEST_S, HUB_FINISH_S)

        async def work() -> dict[str, str]:
            auth, subject, recheck = await _admitted(
                ctx, daimon_id, "continue_turn", is_handle=True
            )
            with hub_session_access(subject, "continue"):
                await _verify_account_owns_session(runtime, auth, handle)
                return await _continue_turn_impl(runtime, auth, handle, message, recheck=recheck)

        task = keep(work())
        if await in_time(task, budget):
            return await task
        return {"handle": handle, "status": "running", "hint": _TAKING.format(handle=handle)}

    @mcp.tool(annotations=HUB_LABELS["await_turn"])
    async def await_turn(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        daimon_id: str,
        handle: str,
        after: str | None = None,
        wait_seconds: float = HUB_WAIT_S,
    ) -> ToolResult:
        """Wait for news from the turn running on ``handle``, without polling.

        Call this after ``start_turn`` or ``continue_turn``, and again each time
        it returns ``running``. It returns as soon as one of these happens:

        - the Daimon said something: ``status`` ``running``, the new text in
          ``messages``. Pass ``cursor`` back as ``after`` on the next call;
        - the turn ended: ``status`` ``idle``. The last of ``messages`` is the
          final answer, with any chart images and links;
        - the turn stopped and cannot go on: ``status`` ``paused``, and ``hint``
          says why and what to do;
        - the conversation is over: ``status`` ``terminated``;
        - ``wait_seconds`` passed (at most about 45 seconds): ``status``
          ``running`` with no new messages. Call it again.

        A turn paused on tool confirmations nobody is answering is resumed by
        this call, as ``continue_turn`` does. So a long job runs to its end
        while you wait, with no ``get_session`` loop and no ``continue_turn``.
        ``activity``, when set, names the tool call running now and for how
        long. ``wait_seconds=0`` only reads where the turn stands: it waits
        for nothing and resumes nothing.
        Only your own conversations opened through agent chat can be waited on.
        """
        budget = request_budget(HUB_REQUEST_S, HUB_FINISH_S)

        async def resume() -> None:
            async def work() -> None:
                admitted, subject, recheck = await _admitted(
                    ctx, daimon_id, "continue_turn", is_handle=True
                )
                with hub_session_access(subject, "continue"):
                    await _verify_account_owns_session(runtime, admitted, handle)
                    await _continue_turn_impl(runtime, admitted, handle, None, recheck=recheck)

            await uncut(keep(work()))

        cut = asyncio.timeout(budget.left())
        try:
            async with cut:
                _, agent, auth = await _handle_identity(runtime, ctx, daimon_id)
                await _check_handle_answer(runtime, auth, agent)
                # The driver's tool, so the driver's access: an admin's read of someone
                # else's conversation goes through `get_session` and `list_events`.
                with hub_session_access(await load_hub_subject(runtime, auth), "continue"):
                    await _verify_account_owns_session(runtime, auth, handle)
                    # A caller willing to wait still resumes a paused turn after slow checks.
                    wait = (
                        0.0
                        if wait_seconds <= 0
                        else max(1.0, min(wait_seconds, budget.wait_left()))
                    )
                    news = await _await_turn_impl(
                        runtime,
                        auth,
                        handle,
                        after=after,
                        wait_seconds=wait,
                        resume=resume,
                        on_tick=still_waiting(ctx),
                    )
                    return await _with_changes(
                        ctx, auth, handle, _turn_news_result(news), news.turn_began
                    )
        except TimeoutError:
            if not cut.expired():
                raise
            return _turn_news_result(
                TurnNews(handle=handle, status="running", cursor=after, hint=_STILL_RUNNING_HINT)
            )

    @mcp.tool(annotations=HUB_LABELS["get_session"])
    async def get_session(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, daimon_id: str, handle: str
    ) -> SessionInfo:
        """Status of one session, read once. To wait for a turn, use ``await_turn``.

        ``idle`` means the turn ended and ``list_events`` has its transcript.

        ``paused`` means the turn waits on tool confirmations; ``hint`` says
        whether its owner resumes it with ``continue_turn`` or it waits for an
        approval in chat. Reading never answers them.
        """
        _, _, auth = await _identity(runtime, ctx, daimon_id)
        with hub_session_access(await load_hub_subject(runtime, auth), "read"):
            await _verify_account_owns_session(runtime, auth, handle)
            return await _get_session_impl(runtime, auth, handle)

    @mcp.tool(annotations=HUB_LABELS["list_events"])
    async def list_events(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        daimon_id: str,
        handle: str,
        page: str | None = None,
        limit: int | None = None,
        order: Literal["asc", "desc"] | None = None,
    ) -> Page[SessionEventOut]:
        """A session's transcript. The Daimon's reply is in ``agent.message`` events.

        Callers must still pass current membership and invoker-policy checks.
        """
        _, _, auth = await _identity(runtime, ctx, daimon_id)
        with hub_session_access(await load_hub_subject(runtime, auth), "read"):
            await _verify_account_owns_session(runtime, auth, handle)
            return await _list_events_impl(runtime, auth, handle, page, limit, order)

    @mcp.tool(annotations=HUB_LABELS["list_my_sessions"])
    async def list_my_sessions(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, daimon_id: str
    ) -> list[SessionInfo]:
        """Sessions you started with this Daimon, for resuming with ``handle``.

        Other people's conversations with the same Daimon are not listed and
        their handles are not accepted; nor are conversations from a sealed
        channel, which can only be read from inside it. An admin also
        sees everyone's open channel conversations with this Daimon, and can
        read them with ``get_session``/``list_events``. No one, admins
        included, sees another person's conversation from a sealed channel.
        """
        _, agent, auth = await _identity(runtime, ctx, daimon_id)
        with hub_session_access(await load_hub_subject(runtime, auth), "read"):
            return await _list_my_sessions_impl(runtime, auth, agent)
