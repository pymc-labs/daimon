"""Private conversations using the ordinary admission, scope and turn pipeline."""

from __future__ import annotations

import asyncio
import uuid
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import (
    AbstractAsyncContextManager,
    AsyncExitStack,
    asynccontextmanager,
    nullcontext,
    suppress,
)
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta

import anthropic
import httpx
import structlog
from anthropic.types.beta.sessions import BetaManagedAgentsImageBlockParam
from daimon.core.access_policy import (
    CHANNEL_SCOPE_PREFIX,
    DM_SCOPE_PREFIX,
    TenantAccessPolicy,
)
from daimon.core.authz import build_subject
from daimon.core.confirmation import ConfirmationHook
from daimon.core.context_prompt import TurnContext
from daimon.core.continuity.continuation import (
    HANDOFF_WORK_LEFT_OUT,
    NothingLeftToRun,
    approved_calls_left,
    check_wake_responder,
    continuation_attended,
    handoff_work_may_cross,
    load_asking_agent_id,
)
from daimon.core.dm_access import (
    DMS_OFF,
    dm_agent_of,
    permits_dm,
    private_chat_refusal,
    sealed_since,
)
from daimon.core.dm_access import SEALED_SINCE_MESSAGE as SEALED_SINCE_MESSAGE
from daimon.core.dm_access import source_is_sealed as _source_is_sealed
from daimon.core.dm_access import tenant_ready as tenant_ready
from daimon.core.errors import UserFacingError
from daimon.core.features.model_input import DEFAULT_DM_HISTORY, DmHistoryCap
from daimon.core.handoff_context import TranscriptTurn, render_previous_session
from daimon.core.ma import interrupt_orphaned_session
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.mcp_identity import DmRoutineRelay
from daimon.core.media.files import WorkspaceFile
from daimon.core.media.video import VideoAttachment
from daimon.core.membership_subject import resolve_subject
from daimon.core.mux_backend import resource_scope
from daimon.core.ops_events import OpsEvent, report_ops_event
from daimon.core.output_runtime import OutputRuntime
from daimon.core.permissions import limited_among, limited_ids
from daimon.core.platform_words import words_for
from daimon.core.private_job_words import (
    PRIVATE_CHAT_REFUSAL,
    PRIVATE_CHAT_UNAVAILABLE,
    PRIVATE_JOB_REFUSALS,
)
from daimon.core.provider_switch_rules import (
    dm_turn_profile_supported,
    private_job_refusal,
)
from daimon.core.routine_sandbox import RoutineSandbox
from daimon.core.scope import ChannelScopeRef
from daimon.core.session_fence_retry import FenceUnavailable, retry_fences, try_fence_or_busy
from daimon.core.setup_conversations import BoundAgentUnavailable
from daimon.core.stores.access_policy import AccessPolicyUnreadable, load_access_policy
from daimon.core.stores.direct_messages import (
    COLD_DM_ORIGIN,
    PRIVATE_ANSWER_ORIGIN,
    DirectMessageRow,
    OwnerDmFence,
    claim_message,
    dm_enabled,
    fence_held,
    finish_message,
    get_conversation,
    get_conversation_in_scope,
    get_dm_agent_name,
    holds_claim,
    lock_route,
    owner_dm_fence,
    quarantine_conversation,
    start_conversation,
)
from daimon.core.stores.dm_access import set_pick
from daimon.core.stores.dm_carry_overs import take_carry_over
from daimon.core.stores.domain import ChatPlatform, Role, TaskContinuationRow, ThreadSessionRow
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.slack_turn_contexts import (
    create_slack_turn_context,
    delete_slack_turn_context,
)
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.thread_agent_bindings import create_binding
from daimon.core.stores.thread_sessions import (
    get_live_thread_session,
    mark_dead,
    retire_dm_scope,
    update_watermark,
)
from daimon.core.turn.admission import (
    Admission,
    AdmissionGrant,
    DmSource,
    admit,
    counterpart_pin,
    decide_who_may,
    reauthorize,
)
from daimon.core.turn.approvals import RoomWriteHost
from daimon.core.turn.ceiling import LONGEST_TURN_CEILING_S, TURN_CEILING_S, turn_deadline
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import (
    AdmissionDenied,
    DmSourceSealedError,
    OutputRefused,
    SessionBusyError,
    is_decided,
)
from daimon.core.turn.io import turn_io
from daimon.core.turn.lifecycle import TurnLifecycle
from daimon.core.turn.prepare import (
    PreparedTurn,
    admitted_session_scope,
    bind_session,
    owner_dm_binding_enabled,
)
from daimon.core.turn.reply_links import display_reply_links
from daimon.core.turn.run import run_prepared_turn
from daimon.core.turn.runtime_manifest import RuntimePlace, pinned_row
from daimon.core.turn.state import TurnState, extract_final_response
from daimon.core.turn.termination import STOPPED_ENDS, TerminationReason
from daimon.core.turn.unattended import dm_private_run, dm_routine_sandbox, is_provider_turn
from daimon.core.turn_hold import RequesterOrg
from daimon.core.turn_origin import (
    HandoffNotice,
    build_handoff_notice,
    render_turn_origin,
    turn_origin,
)
from mux.profiles.selfhosted import LOOP as SELFHOSTED_LOOP
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)


#: A person this agent's DM grant, or a lock, does not admit.
DM_AGENT_REFUSED = (
    "You can't have a private conversation with this agent here.\n\n"
    "Ask an admin if you think you should have access."
)
COLD_DM_START_LOST = "Your message wasn't answered. Send it again."


class DirectMessageAccessRevoked(UserFacingError):
    """Private access failed closed: the answer stays unsent, and the log has the reason."""

    def __init__(self, reason: str, *, message: str) -> None:
        super().__init__(message)
        self.reason = reason


class DirectMessageClaimLost(UserFacingError):
    """The turn's owner fence dropped, so a later message may own the conversation."""

    def __init__(self) -> None:
        super().__init__("This reply was interrupted.\n\nSend your message again.")


class DirectMessageMembershipUnknown(DirectMessageAccessRevoked):
    """The recipient's membership lookup failed; nothing proved their access gone."""

    def __init__(self) -> None:
        super().__init__("delivery_membership_unknown", message="Private access unverified.")


@dataclass(frozen=True)
class DirectMessageReply:
    """Text and the exact agent authority used for this private model turn.

    ``outputs`` is the session whose saved files the adapter delivers after
    the answer; None when the turn has none. A reply under way
    carries the claimed ``conversation``, so a later claim stops its output;
    a finished reply's has its claim released, and still goes out after the person
    started another conversation, unless they ``stopped`` it.
    """

    text: str
    conversation: DirectMessageRow
    grant: AdmissionGrant
    outputs: OutputRuntime | None = None
    stopped: bool = False


async def load_dm_access_policy(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> TenantAccessPolicy:
    """Private-route policy failures are typed denials, never setup instructions."""
    try:
        return await load_access_policy(session, tenant_id=tenant_id)
    except AccessPolicyUnreadable as error:
        raise DirectMessageAccessRevoked("policy_unreadable", message=str(error)) from error


def files_unsent_message(place: str) -> str:
    """Told once when an answer's files stay behind on `DirectMessageMembershipUnknown`."""
    return (
        f"I couldn't check that you're still in {place}, so this answer's files weren't sent."
        "\n\nAsk for them again in a minute."
    )


async def require_dm_delivery(
    deps: TurnDeps, reply: DirectMessageReply, *, member_groups: frozenset[str] | None = None
) -> None:
    """Recheck recipient and exact answering agent immediately before private output.

    Cold chats check agent access with member privileges. Moved chats use live
    admin standing, and the original source can still seal their context.
    A failed membership lookup is decided on the roles and admin standing the
    turn was admitted with: any refusal on those is proved revocation, and
    only when everything else passes does it raise `DirectMessageMembershipUnknown`.
    Both refuse this output, as does a claim the conversation no longer holds. A
    finished reply also passes after a switch, for the same person's account.

    `member_groups` are the groups of a person the adapter just found to be a member, for a
    platform that can't be asked from here (Slack); None proves nothing.
    """
    conversation = reply.conversation
    subject = await resolve_subject(
        deps.sessionmaker,
        deps.membership_resolver,
        tenant_id=conversation.tenant_id,
        user_id=conversation.external_user_id,
        require_fresh=True,
    )
    looked_up = subject.verified_membership is not None
    resolved_roles = subject.role_ids
    if not looked_up:
        admitted = reply.grant.subject
        subject = replace(
            subject,
            is_admin=admitted.is_admin,
            role_ids=admitted.role_ids if member_groups is None else tuple(member_groups),
            verified_membership=True,
        )
    async with deps.sessionmaker() as session:
        policy = await load_dm_access_policy(session, tenant_id=conversation.tenant_id)
        reason = await private_chat_refusal(
            session,
            deps.settings,
            policy,
            conversation=conversation,
            subject=subject,
            resolved_roles=resolved_roles,
            agent=reply.grant.agent,
            cold_dm=reply.grant.cold_dm,
            unattended=reply.grant.act_for_creator or not reply.grant.human_invocation,
            check_claim=True,
            stopped=reply.stopped,
        )
    if reason == "source_sealed":
        await _quarantine(deps, conversation)
    if reason == "delivery_outsider":
        _log.info(
            "audience.private_delivery_refused",
            tenant_id=str(conversation.tenant_id),
            scope_id=conversation.scope_id,
        )
    if reason is not None:
        raise DirectMessageAccessRevoked(reason, message=private_delivery_refusal_message(reason))
    if not looked_up and member_groups is None:
        raise DirectMessageMembershipUnknown()


def private_delivery_refusal_message(reason: str) -> str:
    return {
        "delivery_access_revoked": "Private access revoked.",
        "delivery_outsider": "Private access revoked.",
        "claim_superseded": "This reply was replaced.",
    }.get(reason, "Private agent access revoked.")


async def require_dm_turn_grant(
    deps: TurnDeps,
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    user_id: str,
    groups: frozenset[str] | None,
    queued: bool = False,
) -> None:
    """The admitted agent must still admit this person; unknown groups fail closed, and `queued`
    work they may have kept out is refused so that it is tried again.

    An admin keeps their exemption from the agent's pins, except in a cold DM, as before.
    """
    async with deps.sessionmaker() as session:
        permitted = await permits_dm(
            session,
            deps.settings,
            await load_dm_access_policy(session, tenant_id=tenant_id),
            tenant_id=tenant_id,
            platform=platform,
            agent=dm_agent_of(admission.agent, admission.config.agent_name),
            subject=admission.grant.subject
            if admission.grant is not None
            else build_subject(is_admin=False, platform_user_id=user_id),
            groups=groups,
            admin_exempt=admission.grant is not None and not admission.grant.cold_dm,
        )
    if not permitted and queued and groups is None:
        raise AdmissionDenied(reason="membership_unavailable")
    if not permitted:
        raise DirectMessageAccessRevoked("dm_grant", message=DM_AGENT_REFUSED)


#: How many people one process remembers having told that private chats are off.
COLD_DM_NOTICE_LIMIT = 10_000


class ColdDmNotices:
    """People already answered in this process, so a cold DM gets one reply, not a stream.

    In memory and bounded: the oldest person is forgotten first, and a restart
    forgets everyone, which at worst repeats the answer once."""

    def __init__(self, limit: int = COLD_DM_NOTICE_LIMIT) -> None:
        self._limit = limit
        self._told: OrderedDict[str, None] = OrderedDict()

    def first_time(self, person: str) -> bool:
        """True the first time `person` is asked about; remembers them."""
        if person in self._told:
            self._told.move_to_end(person)
            return False
        self._told[person] = None
        if len(self._told) > self._limit:
            self._told.popitem(last=False)
        return True

    def forget(self, person: str) -> None:
        """Let `person` be answered again, e.g. after the reply could not be sent."""
        self._told.pop(person, None)


def cold_dm_text(platform: ChatPlatform, *, dms_on: bool | None) -> str:
    """The two-line answer to a private message that has no conversation to continue.

    `dms_on` is whether the person's space has private chats on; None when the
    platform cannot tell which space they mean (a Discord DM names no server)."""
    words = words_for(platform)
    command = words.commands["dm_me"].word
    if dms_on:
        return (
            "I answer in channels first.\n"
            f"Mention me in a channel, or run `{command}` in one to continue here."
        )
    if dms_on is None:
        return (
            "I can't start a private chat from here.\n"
            f"Mention me in a {words.space} channel, or run `{command}` there. "
            f"If it says private chats are off, ask {words.admin} to run `{command} enable`."
        )
    return (
        "Private chats with Daimon are off here.\n"
        f"Mention me in a channel, or ask {words.admin} to run `{command} enable`."
    )


def dm_permission_text(platform: ChatPlatform) -> str:
    """The answer to a member whose server refused them private chats for lack of access.

    Sent only after their membership was verified, so it tells them nothing about
    a server they are not in."""
    words = words_for(platform)
    return (
        "You don't have permission to DM Daimon.\n"
        f"Ask {words.admin} for access if you think you should have it."
    )


def bounded_turns(
    turns: Sequence[TranscriptTurn], cap: DmHistoryCap = DEFAULT_DM_HISTORY
) -> list[TranscriptTurn]:
    """Keep a bounded text-only context, newest selected, oldest rendered first."""
    remaining = cap.chars
    selected: list[TranscriptTurn] = []
    for turn in reversed(turns[-cap.turns :]):
        if remaining <= 0:
            break
        text = turn.text[:remaining]
        selected.append(TranscriptTurn(role=turn.role, text=text))
        remaining -= len(text)
    return list(reversed(selected))


SEALED_SOURCE_MESSAGE = (
    "Only conversations inside this channel can read it, so this one can't move to a DM. "
    "Keep working here."
)


SHARED_SOURCE_MESSAGE = (
    "This channel is shared with another organisation, so it can't move to a DM. Keep working here."
)


async def sealed_channel_ids(deps: TurnDeps, *, tenant_id: uuid.UUID) -> frozenset[str]:
    """The tenant's current seal list, for filtering history a /dm-me move copies. It lists
    known rooms only (Slack keys and Discord rooms with facts); see `sealed_among`."""
    async with deps.sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=tenant_id)
    return limited_ids(policy)


async def sealed_among(
    deps: TurnDeps, *, tenant_id: uuid.UUID, ids: Iterable[str]
) -> frozenset[str]:
    """The channels among `ids` that are sealed now, a room with no fact counting as narrow."""
    async with deps.sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=tenant_id)
    return limited_among(policy, ids)


def is_sealed_slack_message(
    sealed: frozenset[str], *, channel_id: str, message: Mapping[str, object]
) -> bool:
    """A sealed Slack thread's root or broadcast reply seen in its channel's history.

    Both carry the thread's ``thread_ts`` (a root's is its own ts), the same
    predicate the MCP read tools use to withhold them.
    """
    thread_ts = message.get("thread_ts") or message.get("ts")
    return f"{channel_id}:{thread_ts}" in sealed


def dm_source_of(conversation: DirectMessageRow) -> DmSource | None:
    """The place a conversation was moved from, which its turns stay bound to; None if cold."""
    if conversation.is_cold:
        return None
    return DmSource(
        channel_id=conversation.source_channel_id,
        thread_id=conversation.source_thread_id,
        thread_keys=tuple(conversation.source_thread_keys or ()),
    )


async def dm_watch_source(
    deps: TurnDeps, *, tenant_id: uuid.UUID, scope_id: str, owner: str
) -> tuple[DmSource | None, str | None]:
    """The source and budget channel a watch made in the DM `scope_id` reports under.

    The same rules as the conversation's own turns (seal, hold, budget). Raises
    `DirectMessageAccessRevoked("dm_gone")` when the conversation is no longer the owner's.
    """
    async with deps.sessionmaker() as session:
        conversation = await get_conversation_in_scope(
            session, tenant_id=tenant_id, scope_id=scope_id
        )
    if conversation is None or conversation.external_user_id != owner:
        raise DirectMessageAccessRevoked(
            "dm_gone", message="The DM conversation this watch was made in is gone."
        )
    source = dm_source_of(conversation)
    return source, None if source is None else conversation.source_channel_id


async def _quarantine(deps: TurnDeps, conversation: DirectMessageRow) -> None:
    """Delete the conversation and retire its sessions, then refuse with the sealed copy."""
    async with deps.sessionmaker.begin() as session:
        closed, retired = await quarantine_conversation(session, conversation=conversation)
    for session_id in retired:
        with suppress(anthropic.APIError):
            scope = resource_scope(
                tenant_id=str(conversation.tenant_id),
                account_id=str(conversation.account_id),
                authorization_id="sealed-dm-retirement",
            )
            ref = (
                deps.backend_session_ref(session_id, scope)
                if deps.backend_session_ref is not None
                else None
            )
            await turn_io(
                deps.anthropic,
                session_id,
                backend=deps.backend,
                scope=scope,
                session_ref=ref,
            ).archive()
    if not closed:
        raise DirectMessageAccessRevoked(
            "delivery_access_revoked", message="Private access revoked."
        )
    raise DirectMessageAccessRevoked("source_sealed", message=sealed_since(conversation))


async def _require_source_still_unsealed(deps: TurnDeps, conversation: DirectMessageRow) -> None:
    """Quarantine the conversation when its source has been sealed since.

    Deletes the row and retires the scope's sessions; a fresh /dm-me is required.
    """
    async with deps.sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=conversation.tenant_id)
    if not _source_is_sealed(policy, conversation):
        return
    await _quarantine(deps, conversation)


def require_unsealed_source(admission: Admission) -> None:
    """Refuse /dm-me from a sealed channel or thread before any history is read.

    A DM sits outside the seal: copying the channel's recent messages into it
    would carry sealed content into a conversation that can reach unsealed
    channels. A channel shared with another organisation is refused the same way.
    """
    if admission.source_sealed:
        raise UserFacingError(SEALED_SOURCE_MESSAGE)
    if admission.source_shared:
        raise UserFacingError(SHARED_SOURCE_MESSAGE)


async def start_dm(
    deps: TurnDeps,
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    workspace_id: str,
    route_key: str,
    channel_id: str,
    external_user_id: str,
    source_url: str,
    source_channel_id: str,
    source_thread_id: str | None,
    context: Sequence[TranscriptTurn],
    source_thread_keys: Sequence[str] = (),
    groups: frozenset[str] | None = None,
) -> DirectMessageRow:
    """Select a workspace explicitly and give the DM a new thread-like scope.

    Caller admits the source (is_dm=True, `dm_source_channel_id`) and calls
    `require_unsealed_source` before reading history. The DM bills
    `source_channel_id`; each move resets the scope and replays no prior history.
    `groups` are the person's looked-up groups (`lookup_dm_groups`), if the platform has them.
    """
    require_unsealed_source(admission)
    await require_dm_enabled(deps, tenant_id=tenant_id)
    async with deps.sessionmaker() as session:
        permitted = await permits_dm(
            session,
            deps.settings,
            await load_dm_access_policy(session, tenant_id=tenant_id),
            tenant_id=tenant_id,
            platform=platform,
            agent=dm_agent_of(admission.agent, admission.config.agent_name),
            subject=admission.grant.subject
            if admission.grant is not None
            else build_subject(is_admin=False, platform_user_id=external_user_id),
            groups=groups,
        )
    if not permitted:
        raise UserFacingError(DM_AGENT_REFUSED)
    scope_id = f"{DM_SCOPE_PREFIX}{uuid.uuid4()}"
    conversation = DirectMessageRow(
        platform=platform,
        route_key=route_key,
        external_user_id=external_user_id,
        tenant_id=tenant_id,
        account_id=admission.account_id,
        workspace_id=workspace_id,
        channel_id=channel_id,
        scope_id=scope_id,
        source_url=source_url,
        source_channel_id=source_channel_id,
        source_thread_id=source_thread_id,
        source_thread_keys=sorted(set(source_thread_keys)),
        context=render_previous_session(
            [
                TranscriptTurn(role="user", text=f"Source: {source_url}"),
                *bounded_turns(context, admission.dm_history),
            ],
            from_agent_name="source conversation",
        ),
        memory_read_only=admission.memory_read_only,
        history=[],
        recent_message_ids=[],
        claimed_at=None,
        card_shown_at=datetime.now(UTC),
    )
    async with deps.sessionmaker.begin() as session:
        await start_conversation(session, conversation=conversation)
        await set_fields(
            session,
            scope=ChannelScopeRef(tenant_id=tenant_id, channel_id=channel_id),
            tenant_id=tenant_id,
            agent_name=admission.config.agent_name,
            environment_name=admission.config.environment_name,
        )
        await create_binding(
            session,
            tenant_id=tenant_id,
            platform=platform,
            parent_channel_id=channel_id,
            thread_id=scope_id,
            responder_ma_agent_id=admission.agent.id,
            responder_name=admission.agent.name,
            creator_account_id=admission.account_id,
            kind="handoff",
        )
    return conversation


async def admit_cold_dm(
    deps: TurnDeps,
    *,
    tenant_id: uuid.UUID,
    external_user_id: str,
    channel_id: str,
    role: Role,
    role_ids: tuple[str, ...],
    event_role_ids: tuple[str, ...] | None,
    verified_membership: bool | None,
    agent_name: str | None = None,
    platform: str = "discord",
    requester_org: RequesterOrg = RequesterOrg.HOST,
    dm_no_source: bool = False,
) -> Admission:
    """Check a cold agent without creating one or changing channel routing.

    `agent_name` is the agent routing chose; without one the workspace default answers.
    `dm_no_source` admits a Private answer: a DM with no source by design.
    """
    await require_dm_enabled(deps, tenant_id=tenant_id)
    async with deps.sessionmaker() as session:
        tenant = await get_tenant(session, tenant_id)
        name = agent_name or await get_dm_agent_name(session, tenant_id=tenant_id)
    if not tenant_ready(tenant, platform=platform) or name is None:
        raise AdmissionDenied(reason="invoker_not_allowed")
    return await admit(
        deps,
        event_role_ids=event_role_ids,
        origin="chat",
        tenant_id=tenant_id,
        requester_org=requester_org,
        platform=platform,
        external_user_id=external_user_id,
        channel_id=channel_id,
        now=datetime.now(UTC),
        role=role,
        role_ids=role_ids,
        verified_membership=verified_membership,
        is_dm=True,
        dm_agent_name=name,
        dm_no_source=dm_no_source,
    )


async def start_cold_dm(
    deps: TurnDeps,
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    workspace_id: str,
    route_key: str,
    external_user_id: str,
    expected_scope_id: str | None = None,
    remember_pick: bool = False,
    platform: str = "discord",
    groups: frozenset[str] | None = None,
    channel_id: str | None = None,
    private_answer: bool = False,
) -> DirectMessageRow | None:
    """Create a source-free private scope, compare-and-setting the active route.

    A concurrent first message must reuse the winning conversation. An explicit
    switch names the scope it replaces, so a stale control cannot replace a
    newer selection. No configuration is written to the physical DM channel.
    The agent must still admit the person when the route is set; `remember_pick`
    saves it as their agent in this workspace (they chose it from a list). `groups` are
    the person's looked-up groups (`lookup_dm_groups`); None takes them from the admission.
    `channel_id` is the platform's DM channel when the route key is not it (Slack).
    `private_answer` records the scope as a Private answer: no source by design, and no
    imported earlier conversation.
    """
    conversation = DirectMessageRow(
        platform=platform,
        route_key=route_key,
        external_user_id=external_user_id,
        tenant_id=tenant_id,
        account_id=admission.account_id,
        workspace_id=workspace_id,
        channel_id=channel_id or route_key,
        scope_id=f"{DM_SCOPE_PREFIX}{uuid.uuid4()}",
        source_url=PRIVATE_ANSWER_ORIGIN if private_answer else COLD_DM_ORIGIN,
        context="",
        memory_read_only=admission.memory_read_only,
        history=[],
        recent_message_ids=[],
        claimed_at=None,
        card_shown_at=datetime.now(UTC),
    )
    async with deps.sessionmaker.begin() as session:
        await lock_route(
            session, platform=platform, route_key=route_key, external_user_id=external_user_id
        )
        current = await get_conversation(
            session, platform=platform, route_key=route_key, external_user_id=external_user_id
        )
        if (current.scope_id if current else None) != expected_scope_id:
            return None
        dm_agent = dm_agent_of(admission.agent, admission.config.agent_name)
        if not await dm_enabled(session, tenant_id=tenant_id) or not await permits_dm(
            session,
            deps.settings,
            await load_dm_access_policy(session, tenant_id=tenant_id),
            tenant_id=tenant_id,
            platform=platform,
            agent=dm_agent,
            subject=admission.grant.subject
            if admission.grant is not None
            else build_subject(is_admin=False, platform_user_id=external_user_id),
            groups=groups,
        ):
            raise AdmissionDenied(reason="invoker_not_allowed")
        # An imported earlier conversation is used once, by the first private start on
        # the agent it was imported for: with several DM agents, a start on another
        # agent must not use it up.
        carried = (
            None
            if private_answer
            else await take_carry_over(
                session,
                tenant_id=tenant_id,
                platform=conversation.platform,
                external_user_id=external_user_id,
                agent_name=dm_agent.name,
            )
        )
        if carried is not None:
            conversation = conversation.model_copy(
                update={"history": carried.history, "context": carried.context}
            )
        if remember_pick:
            await set_pick(
                session,
                tenant_id=tenant_id,
                account_id=admission.account_id,
                agent_name=dm_agent.name,
                now=datetime.now(UTC),
            )
        await start_conversation(session, conversation=conversation)
        if current is not None:
            # Retired mappings can never be reused by a later private turn.
            await retire_dm_scope(
                session,
                tenant_id=current.tenant_id,
                platform=current.platform,
                scope_id=current.scope_id,
            )
        await create_binding(
            session,
            tenant_id=tenant_id,
            platform=platform,
            parent_channel_id=conversation.channel_id,
            thread_id=conversation.scope_id,
            responder_ma_agent_id=admission.agent.id,
            responder_name=admission.agent.name,
            creator_account_id=admission.account_id,
            kind="handoff",
        )
    return conversation


async def winning_cold_dm(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    route_key: str,
    external_user_id: str,
) -> DirectMessageRow | None:
    """Re-read a lost cold start, using its winner only in the same workspace.

    A route can change while a first message discovers its agent. The winning
    conversation may answer that message if it belongs to the workspace that
    admitted it; a different workspace must get a refusal from the adapter.
    """
    async with sessions() as session:
        current = await get_conversation(
            session, platform=platform, route_key=route_key, external_user_id=external_user_id
        )
    return current if current is not None and current.tenant_id == tenant_id else None


#: Builds the progress card for an admitted DM turn from its admission and the
#: turn's cancel event (the card's Stop button sets it). Async: the adapter records the
#: turn before its card can show.
DmTurnCard = Callable[[Admission, asyncio.Event], Awaitable[TurnLifecycle]]


class _CollectReply(TurnLifecycle):
    async def on_render(self, state: TurnState) -> None:
        pass

    async def on_terminal_success(self, state: TurnState) -> None:
        pass

    async def on_terminal_failure(self, state: TurnState, err: Exception) -> None:
        pass


@asynccontextmanager
async def _dm_destination(
    deps: TurnDeps, conversation: DirectMessageRow, context_id: uuid.UUID | None
) -> AsyncIterator[None]:
    """Register the physical Slack destination; delete only this turn's row.

    Only the isolated session credential bearing this signed row ID can use it.
    Other account credentials have no grant, regardless of concurrent callers.
    """
    if conversation.platform != "slack":
        yield
        return
    async with deps.sessionmaker.begin() as session:
        context = await create_slack_turn_context(
            session,
            tenant_id=conversation.tenant_id,
            account_id=conversation.account_id,
            channel_id=conversation.channel_id,
            thread_ts=conversation.scope_id,
            started_at=datetime.now(UTC),
            id=context_id,
        )
    try:
        yield
    finally:
        # Match ordinary Slack turns: stale rows fail closed and age out by TTL.
        with suppress(SQLAlchemyError):
            async with deps.sessionmaker.begin() as session:
                await delete_slack_turn_context(session, id=context.id)


async def _reseed_prompt(context: str, prefix: Callable[[], Awaitable[str]], text: str) -> str:
    part = await prefix()
    return f"{context}\n\n{part}\n{text}" if part else f"{context}\n\n{text}"


@dataclass(frozen=True)
class _DmTurn:
    """A finished private turn: its text, and the session and mapping that answered."""

    text: str
    session_id: str
    mapping_id: uuid.UUID | None
    outputs: OutputRuntime | None
    #: The admission that produced it.
    admission: Admission
    #: The finished turn, its tool calls included.
    state: TurnState | None = None


async def _run_admitted_dm_turn(
    deps: TurnDeps,
    prepared: PreparedTurn,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    parent_channel_id: str,
    scope_id: str,
    external_user_id: str,
    role: Role,
    prompt: str,
    deadline: datetime,
    on_sealed: Callable[[], Awaitable[None]],
    destination: AbstractAsyncContextManager[None] | None = None,
    origin: TurnContext = "chat",
    watch_row: TaskContinuationRow | None = None,
    continues: TaskContinuationRow | None = None,
    handoff: HandoffNotice | None = None,
    confirm_write: ConfirmationHook | None = None,
    approval_host: RoomWriteHost | None = None,
    card_for: DmTurnCard | None = None,
    request_text: str | None = None,
    request_ref: str | None = None,
    platform_channel_id: str | None = None,
    platform_message_id: str | None = None,
    image_blocks: Sequence[BetaManagedAgentsImageBlockParam] | None = None,
    video_attachments: Sequence[VideoAttachment] = (),
    workspace_files: Sequence[WorkspaceFile] = (),
    reseed_prompt: Callable[[], Awaitable[str]] | None = None,
    own_dm_reach: bool = False,
    may_end_empty: bool = False,
) -> _DmTurn:
    """Run one admitted, bound private turn and return its final text and session.

    Shared by live DM replies, DM routines and DM watch reports (`watch_row`,
    which runs under watch posture). `on_sealed` runs when the DM's source was
    sealed during the turn (it may raise its own refusal). Without `card_for`
    nothing is rendered while the turn runs and the caller delivers the answer;
    with it, the adapter's lifecycle shows progress and may deliver the answer
    itself. A recovery after a dead session renders nothing either way. `continues` is the
    queued work of the person's own that the turn carries on, unattended when nobody waits on
    it (`continuation_attended`), and `handoff` says who handed it over. Without
    `confirm_write` a write that needs approval is refused, as on any surface with
    no card. `request_text` is the person's own words, for the turn's MCP context, and
    `request_ref` their message's id; `platform_channel_id` and `platform_message_id`
    are recorded on the turn's origin, with `own_dm_reach` (see `turn_origin`): only the
    two callers that name an owner's own DM turn set it; a watch or a timer never does.
    With `may_end_empty` a turn that ends without text returns empty text, which the
    routine outbox posts nowhere; every other caller gets a placeholder to show.
    """
    unattended = watch_row is not None or (
        continues is not None and not continuation_attended(continues)
    )
    async with (
        destination if destination is not None else nullcontext(),
        turn_origin(
            deps.sessionmaker,
            tenant_id=tenant_id,
            account_id=prepared.admission.account_id,
            platform=platform,
            parent_channel_id=parent_channel_id,
            thread_id=scope_id,
            responder_ma_agent_id=prepared.admission.agent.id,
            responder_name=prepared.admission.agent.name,
            role=Role.ADMIN if prepared.admission.is_platform_admin else Role.USER,
            attended=origin != "routine" and (continues is None or not unattended),
            sender_foreign=prepared.admission.hold is not None and prepared.admission.hold.client,
            shared_channel=prepared.admission.shared_channel,
            platform_channel_id=platform_channel_id,
            platform_message_id=platform_message_id,
            own_dm_reach=own_dm_reach,
        ) as turn_origin_row,
    ):
        controls = render_turn_origin(
            turn_origin_row,
            effective_is_admin=prepared.admission.is_admin,
            web=prepared.admission.web,
            features=prepared.admission.features,
            daimon_tools=prepared.admission.toolset.daimon_tools,
            private=origin == "routine" and dm_private_run.get(),
            handoff=handoff,
        )
        user_message = f"{controls}\n{prompt}"

        async def reseed() -> str:
            # A recovery rebuilds the prompt, without what ended the dead session.
            return f"{controls}\n{await reseed_prompt()}" if reseed_prompt else user_message

        cancel = asyncio.Event()
        lifecycle = (
            await card_for(prepared.admission, cancel) if card_for is not None else _CollectReply()
        )
        try:
            outcome = await run_prepared_turn(
                deps,
                prepared,
                tenant_id=tenant_id,
                platform=platform,
                thread_id=scope_id,
                external_user_id=external_user_id,
                user_message=user_message,
                request_text=None if watch_row is not None else request_text,
                request_ref=request_ref,
                continues=watch_row or continues,
                image_blocks=image_blocks,
                video_attachments=video_attachments,
                workspace_files=workspace_files,
                lifecycle=lifecycle,
                cancel=cancel,
                reseed_user_message=reseed,
                recovery_lifecycle=lambda _: _CollectReply(),
                origin="handoff" if handoff is not None else origin,
                deadline=deadline,
                attended=False if unattended else None,
                watch_row=watch_row,
                job_row=(
                    continues
                    if continues is not None and continues.reason == "job_finished"
                    else None
                ),
                confirm_write=confirm_write,
                room_write=approval_host,
            )
        except DmSourceSealedError:
            # Decided again during a dead-session recovery.
            await on_sealed()
            raise
    refusal = None if outcome.refusal is None else OutputRefused(outcome.refusal)
    if isinstance(outcome.state.error, DmSourceSealedError) or (
        refusal is not None and refusal.decided and isinstance(refusal.refusal, DmSourceSealedError)
    ):
        await on_sealed()
    if refusal is not None:
        raise refusal
    if outcome.state.error is not None:
        raise outcome.state.error
    if origin == "routine" and outcome.state.termination != TerminationReason.COMPLETED:
        raise DirectMessageAccessRevoked(
            "execution_incomplete", message="The run did not complete."
        )
    answer = extract_final_response(outcome.state.content)
    if not (origin == "routine" and own_dm_reach):
        # Owner routines go to the routine outbox, which formats them on delivery.
        answer = display_reply_links(answer)
    if not answer and not may_end_empty:
        answer = "The reply finished without text."
    return _DmTurn(
        answer,
        outcome.ma_session_id,
        outcome.mapping_id,
        outcome.outputs,
        outcome.admission or prepared.admission,
        outcome.state,
    )


async def reply_to_dm(
    deps: TurnDeps,
    *,
    platform: str,
    route_key: str,
    external_user_id: str,
    message_id: str,
    expected_scope_id: str,
    text: str,
    role: Role,
    role_ids: tuple[str, ...] = (),
    merged_message_ids: Sequence[str] = (),
    verified_membership: bool | None = None,
    on_agent: Callable[[str], Awaitable[None]] | None = None,
    platform_channel_id: str | None = None,
    groups: frozenset[str] | None = None,
    requester_org: RequesterOrg = RequesterOrg.HOST,
) -> str | None:
    """Compatibility text API for adapters that do not consume a delivery grant."""
    reply = await reply_to_dm_result(
        deps,
        requester_org=requester_org,
        platform=platform,
        route_key=route_key,
        external_user_id=external_user_id,
        message_id=message_id,
        merged_message_ids=merged_message_ids,
        expected_scope_id=expected_scope_id,
        text=text,
        role=role,
        role_ids=role_ids,
        verified_membership=verified_membership,
        on_agent=on_agent,
        platform_channel_id=platform_channel_id,
        groups=groups,
    )
    return reply.text if reply is not None else None


async def reply_to_dm_result(
    deps: TurnDeps,
    *,
    platform: str,
    route_key: str,
    external_user_id: str,
    message_id: str,
    expected_scope_id: str,
    text: str,
    role: Role = Role.USER,
    role_ids: tuple[str, ...] = (),
    merged_message_ids: Sequence[str] = (),
    prefix: str = "",
    reseed_prefix: Callable[[], Awaitable[str]] | None = None,
    image_blocks: Sequence[BetaManagedAgentsImageBlockParam] | None = None,
    video_attachments: Sequence[VideoAttachment] = (),
    workspace_files: Sequence[WorkspaceFile] = (),
    history_notes: Sequence[str] = (),
    verified_membership: bool | None = None,
    on_agent: Callable[[str], Awaitable[None]] | None = None,
    confirmation_for: Callable[[Admission], ConfirmationHook] | None = None,
    approval_host_for: Callable[[DirectMessageRow], RoomWriteHost] | None = None,
    card_for: Callable[[DirectMessageRow], DmTurnCard] | None = None,
    platform_channel_id: str | None = None,
    groups: frozenset[str] | None = None,
    standing: Callable[[], Awaitable[tuple[Role, frozenset[str] | None]]] | None = None,
    requester_org: RequesterOrg = RequesterOrg.HOST,
    continues: TaskContinuationRow | None = None,
) -> DirectMessageReply | None:
    """Admit every DM, serialize its scope, run a billed turn, retain bounded history.

    `platform_channel_id` is the DM channel as the platform's API names it, recorded
    on the turn's origin with `message_id`. A turn that merges several messages
    names the others in `merged_message_ids`.

    `text` is the person's own words. `prefix` is what the adapter adds before it
    (attachment lines, quoted or forwarded content) and `image_blocks` are inline
    images; both go to this turn only. The stored history keeps `text` and
    `history_notes` (such as `[attachment: name]`), never the prefix, whose
    signed links expire. `reseed_prefix` builds the prefix again when a dead
    session is rebuilt, so it can leave out what ended that session (an
    oversized image's link).

    A duplicate delivery returns None. The adapter verifies live membership
    and supplies the current role before entering; stored admin roles never
    authorize a private turn. Platform API errors must fail that check closed.
    `confirmation_for` builds the approval-card hook for the admitted turn; an
    adapter that cannot show a card in a DM omits it and approvals are refused.
    `card_for` builds the turn's progress card for the claimed conversation; the
    card must recheck delivery for it before each write, as the adapter does before
    sending the answer. A turn whose fence drops raises `DirectMessageClaimLost`.
    Off Discord, the bound agent's DM grant and locks are rechecked here with
    `groups` (`lookup_dm_groups`); Discord rechecks them in `require_dm_delivery`.
    `standing` reads the role and the groups once the turn has waited for the person's
    other replies, in place of `role` and `groups`, which may have changed meanwhile.

    `continues` is the queued work this turn carries on after a request card
    or a finished job (`continuity.private_chats`), with `text` its seed and `message_id` its
    key. The person wrote nothing, so the turn has no message to act for them by, it is
    admitted as that work is in a thread, and it runs only as the agent the work is for.
    Nobody answers a card in a turn nobody waits on, so that one gets no approvals.
    """
    attended = None if continues is None else continuation_attended(continues)
    async with owner_dm_turn(deps, platform=platform, owner=external_user_id, wait=True) as fence:
        now = datetime.now(UTC)
        async with deps.sessionmaker.begin() as session:
            conversation = await claim_message(
                session,
                fence=fence,
                route_key=route_key,
                message_ids=(message_id, *merged_message_ids),
                expected_scope_id=expected_scope_id,
                # Old images read this as a deadline: keep it live for them, and unique per claim.
                claimed_at=now + timedelta(seconds=LONGEST_TURN_CEILING_S + 60),
            )
        if conversation is None:
            return None
        history: list[dict[str, str]] | None = None
        answered: uuid.UUID | None = None
        bound = False
        try:
            if continues is not None and not await approved_calls_left(
                deps.sessionmaker, continues, now=now
            ):
                raise NothingLeftToRun("The approved calls ran in an earlier turn.")
            if standing is not None:
                role, groups = await standing()
            async with deps.sessionmaker() as session:
                if not await dm_enabled(session, tenant_id=conversation.tenant_id):
                    raise DirectMessageAccessRevoked(
                        "dm_disabled",
                        message=DMS_OFF,
                    )
            async with deps.sessionmaker() as session:
                tenant = await get_tenant(session, conversation.tenant_id)
            if not tenant_ready(tenant):
                raise DirectMessageAccessRevoked(
                    "tenant_unavailable",
                    message="This workspace is not available. No DM turn was started.",
                )
            await _require_source_still_unsealed(deps, conversation)
            admission = await admit(
                deps,
                event_role_ids=role_ids if verified_membership is True else None,
                tenant_id=conversation.tenant_id,
                requester_org=requester_org,
                platform=platform,
                external_user_id=external_user_id,
                origin="chat" if continues is None else continues.reason,
                attended=attended,
                channel_id=conversation.channel_id,
                thread_id=conversation.scope_id,
                role=role,
                role_ids=role_ids,
                verified_membership=verified_membership,
                is_dm=True,
                dm_source_channel_id=conversation.source_channel_id,
                cold_dm=conversation.is_cold,
                # A Private answer has no source on its follow-ups either.
                dm_no_source=conversation.private_answer,
                now=now,
                # Its pin reads what its preparation will (`bind_session` below).
                reuse_existing=platform != "slack",
            )
            if admission.account_id != conversation.account_id:
                raise DirectMessageAccessRevoked(
                    "account_changed",
                    message=(
                        "Your account changed, so this DM can't continue.\n\n"
                        "Run /dm-me again in the channel you came from."
                    ),
                )
            if platform != "discord":
                await require_dm_turn_grant(
                    deps,
                    admission,
                    tenant_id=conversation.tenant_id,
                    platform=conversation.platform,
                    user_id=conversation.external_user_id,
                    groups=groups,
                    queued=continues is not None,
                )
            left: ThreadSessionRow | None = None
            if continues is not None:
                # Read before the bind, which supersedes the session of an agent that left.
                async with deps.sessionmaker() as session:
                    left = await get_live_thread_session(
                        session,
                        tenant_id=conversation.tenant_id,
                        platform=platform,
                        thread_id=conversation.scope_id,
                        account_id=conversation.account_id,
                    )
                    asking = await load_asking_agent_id(
                        session, continues, live_ma_agent_id=left.ma_agent_id if left else None
                    )
                check_wake_responder(
                    reason=continues.reason,
                    target_ma_agent_id=continues.target_ma_agent_id,
                    target_name=continues.target_name,
                    admitted_ma_agent_id=admission.agent.id,
                    admitted_name=admission.agent.name,
                    asking_ma_agent_id=asking,
                )
            if on_agent is not None:
                await on_agent(admission.config.agent_name or admission.agent.name)
            execution_id = uuid.uuid4() if platform == "slack" else None
            admission = replace(
                admission,
                memory_read_only=admission.memory_read_only or conversation.memory_read_only,
                slack_turn_context_id=execution_id,
                private_dm_id=str(execution_id) if execution_id else conversation.scope_id,
                # Re-asked by `reauthorize` right before the DM's session is built.
                grant=replace(
                    admission.grant,
                    dm_source=dm_source_of(conversation),
                )
                if admission.grant is not None
                else None,
            )
            deadline = turn_deadline(now=now, ceiling_s=admission.turn_ceiling_s)
            try:
                prepared = await bind_session(
                    deps,
                    admission,
                    tenant_id=conversation.tenant_id,
                    platform=platform,
                    external_user_id=external_user_id,
                    thread_id=conversation.scope_id,
                    session_account_id=admission.account_id,
                    # Never attach a later Slack turn to a prior turn's bearer credential.
                    reuse_existing=platform != "slack",
                    deadline=deadline,
                )
            except DmSourceSealedError:
                # The source was sealed after admission: same quarantine as above.
                await _quarantine(deps, conversation)
                raise
            bound = True
            handoff: HandoffNotice | None = None
            if continues is not None and continues.reason == "task_handoff":
                if not handoff_work_may_cross(continues, destination=prepared.space_binding):
                    text = HANDOFF_WORK_LEFT_OUT
                config = left.effective_config if left is not None else None
                handoff = build_handoff_notice(
                    from_name=config.agent_name if config is not None else None,
                    from_ma_agent_id=left.ma_agent_id if left is not None else None,
                    requested_by="the requester",
                    requested_work=text,
                    transfer_kind=prepared.continuity.transfer_kind,
                )
            previous = [
                TranscriptTurn(
                    role="user" if item["role"] == "user" else "agent", text=item["text"]
                )
                for item in conversation.history
            ]
            context = (
                conversation.context
                + "\n"
                + render_previous_session(
                    bounded_turns(previous, prepared.admission.dm_history),
                    from_agent_name="private conversation",
                )
            )
            whole = f"{context}\n\n{prefix}\n{text}" if prefix else f"{context}\n\n{text}"
            # A session that answered a turn here (its watermark) holds the earlier turns;
            # a new or replaced one, or one whose first turn never got through, has seen
            # none, and a recovery rebuilds `whole` for the same reason.
            holds_history = (
                prepared.reused
                and prepared.watermark is not None
                and prepared.continuity.state in ("continued", "updated")
            )
            sent = (f"{prefix}\n{text}" if prefix else text) if holds_history else whole

            async def reseed_whole() -> str:
                return whole

            done = await _run_admitted_dm_turn(
                deps,
                prepared,
                tenant_id=conversation.tenant_id,
                platform=platform,
                parent_channel_id=conversation.channel_id,
                scope_id=conversation.scope_id,
                external_user_id=external_user_id,
                role=role,
                prompt=sent,
                deadline=deadline,
                destination=_dm_destination(deps, conversation, admission.slack_turn_context_id),
                on_sealed=lambda: _quarantine(deps, conversation),
                confirm_write=(
                    confirmation_for(prepared.admission)
                    if confirmation_for is not None and attended is not False
                    else None
                ),
                approval_host=(
                    approval_host_for(conversation)
                    if approval_host_for is not None and attended is not False
                    else None
                ),
                card_for=card_for(conversation) if card_for is not None else None,
                continues=continues,
                handoff=handoff,
                request_text=text if continues is None else None,
                request_ref=message_id,
                platform_channel_id=platform_channel_id,
                platform_message_id=(
                    message_id if platform_channel_id is not None and continues is None else None
                ),
                image_blocks=image_blocks,
                video_attachments=video_attachments,
                workspace_files=workspace_files,
                reseed_prompt=(
                    reseed_whole
                    if reseed_prefix is None
                    else lambda: _reseed_prompt(context, reseed_prefix, text)
                ),
                own_dm_reach=platform == "discord" and continues is None,
            )
            turns = bounded_turns(
                [
                    *previous,
                    TranscriptTurn(role="user", text="\n".join([text, *history_notes]).strip()),
                    TranscriptTurn(role="agent", text=done.text),
                ],
                prepared.admission.dm_history,
            )
            history = [{"role": turn.role, "text": turn.text} for turn in turns]
            answered = done.mapping_id
            grant = prepared.admission.grant
            if grant is None:
                raise DirectMessageAccessRevoked(
                    "authorization_missing", message="Private authority unavailable."
                )
            reply = DirectMessageReply(
                text=done.text,
                conversation=conversation.model_copy(update={"claimed_at": None}),
                grant=grant,
                outputs=done.outputs,
                stopped=done.state is not None and done.state.termination in STOPPED_ENDS,
            )
        except (BoundAgentUnavailable, AccessPolicyUnreadable, MAResolverMissError) as error:
            raise _revoked(error) from error
        except asyncio.CancelledError:
            if bound and (deps.running_turns.is_drain_cancel() or fence.lost.is_set()):
                await _settle_cancelled_dm(deps, conversation)
            raise
        finally:
            async with deps.sessionmaker.begin() as session:
                finished = await finish_message(session, conversation=conversation, history=history)
                if finished and history is not None and answered is not None:
                    # The session now holds this conversation; its next turn sends only new words.
                    await update_watermark(session, id=answered, watermark_message_id=message_id)
        if not finished:
            # A later message took the claim over: this turn's fence dropped mid-turn.
            raise DirectMessageClaimLost()
        return reply


async def _nothing_may_leave() -> None:
    raise AdmissionDenied(reason="invoker_not_allowed")


@dataclass(frozen=True)
class DmRoutineReply:
    """A DM routine's final text, the session and the agent that produced it."""

    text: str
    session_id: str
    producing_agent_id: str
    #: False for an OpenAI or Gemini routine, whose session has no Anthropic files.
    on_managed_agents: bool = True
    #: That other provider's session outputs, staged for delivery while it is live.
    outputs: OutputRuntime | None = None
    #: The finished turn, its tool calls included (`routine_delivery.reported_problem`).
    state: TurnState | None = None
    #: Asks the turn's own access question again, of the platform too (`decide_who_may`). It
    #: raises what refuses the answer now, as a refusal during the turn does.
    may_leave: Callable[[], Awaitable[None]] = _nothing_may_leave


#: Recorded on a watch whose agent runs on OpenAI or Gemini.
MANAGED_AGENTS_ONLY = "This needs a Managed Agents agent"


async def run_dm_routine(
    deps: TurnDeps,
    *,
    tenant_id: uuid.UUID,
    owner_user_id: str,
    agent_name: str,
    prompt: str,
    source: DmSource | None,
    budget_channel_id: str | None,
    requester_org: RequesterOrg,
    sandbox: RoutineSandbox | None = None,
    private: bool = False,
    relay: DmRoutineRelay | None = None,
    open_dm: Callable[[], Awaitable[str]] | None = None,
) -> DmRoutineReply:
    """Run a DM routine's fire as a fresh, unattended private DM turn of its owner.

    Ordinary cold-DM admission and session (personal memory included), in a new
    scope with no history. Every session is gated, so a call needing Approve is
    refused; it runs on Managed Agents, OpenAI or Gemini. `source` is
    rechecked for a seal whenever the session is built; `budget_channel_id` only
    bills. `requester_org` is the owner's standing at this fire, so an owner who lost the
    internal role starts no private turn. Nothing is posted here: the caller queues the
    final output. Built-ins stay off unless `sandbox` is an operator's agent-level opt-in
    the session matches. A `private` job's session keeps only
    `private_job.private_tools`; on another provider its run is contained
    (`_contained_fire`). With `relay` and `open_dm` (a deployment with a signed server, or a
    contained run), the owner's DM is opened, sending nothing, and bound into the turn's
    relay credential (`_with_owner_dm`).
    """
    token = dm_routine_sandbox.set(sandbox)
    private_token = dm_private_run.set(private)
    try:
        return await _run_dm_fire(
            deps,
            requester_org=requester_org,
            tenant_id=tenant_id,
            owner_user_id=owner_user_id,
            agent_name=agent_name,
            prompt=prompt,
            source=source,
            budget_channel_id=budget_channel_id,
            own_dm_reach=True,
            relay=relay,
            open_dm=open_dm,
        )
    finally:
        dm_private_run.reset(private_token)
        dm_routine_sandbox.reset(token)


async def run_dm_watch(
    deps: TurnDeps,
    row: TaskContinuationRow,
    *,
    owner_user_id: str,
    prompt: str,
    source: DmSource | None,
    budget_channel_id: str | None,
    requester_org: RequesterOrg = RequesterOrg.HOST,
    open_dm: Callable[[], Awaitable[str]] | None = None,
) -> DmRoutineReply:
    """Run a DM watch's fire as a fresh private DM turn of its owner, under watch posture.

    The same cold-DM admission and `dm_enabled` rules as a DM routine, on Managed
    Agents or a self-hosted harness, serialised per owner the same way. The turn
    reads and reports only (`watch_turn.watch_posture`), never routine posture. The fresh session is
    recorded on the firing before anything is sent, and each send checks it.
    `source` is the DM conversation's own source (`dm_watch_source`), None for a cold
    DM; nothing is posted there. While the
    owner has a DM turn running, which may be waiting on an approval card, it
    raises `SessionBusyError` so the report is offered again later.

    With `open_dm` (a deployment with a signed server), the owner's DM is opened after
    admission, sending nothing, and bound into the turn's relay credential, so the relay
    can sign the report's `wake` with that DM (`DmRoutineRelay.watch_report`).
    """
    if row.reason != "watch_report" or row.requester_external_user_id != owner_user_id:
        raise DirectMessageAccessRevoked("invoker_not_allowed", message="Watch owner changed.")
    try:
        return await _run_dm_fire(
            deps,
            requester_org=requester_org,
            tenant_id=row.tenant_id,
            owner_user_id=owner_user_id,
            agent_name=row.target_name,
            prompt=prompt,
            source=source,
            budget_channel_id=budget_channel_id,
            watch_row=row,
            relay=None if open_dm is None else DmRoutineRelay.watch_report(owner_user_id),
            open_dm=open_dm,
        )
    except DirectMessageAccessRevoked as error:
        if error.reason != "owner_busy":
            raise
        raise SessionBusyError(
            pending_reasons=("watch_report",), retry_after=datetime.now(UTC)
        ) from error


async def run_dm_timer(
    deps: TurnDeps,
    row: TaskContinuationRow,
    *,
    prompt: str,
    requester_org: RequesterOrg = RequesterOrg.HOST,
) -> DmRoutineReply:
    """Run a due DM timer as a fresh private DM turn of its owner.

    The same admission and provider rules as a DM routine, without its sandbox
    opt-in, in a new scope with no history. Nothing is posted here. While the owner has a DM turn
    running it raises `SessionBusyError` so the timer is offered again later.
    """
    if row.reason != "timer":
        raise DirectMessageAccessRevoked("invoker_not_allowed", message="Not a timer.")
    try:
        return await _run_dm_fire(
            deps,
            requester_org=requester_org,
            tenant_id=row.tenant_id,
            owner_user_id=row.requester_external_user_id,
            agent_name=row.target_name,
            prompt=prompt,
            source=None,
            budget_channel_id=None,
            timer_row=row,
        )
    except DirectMessageAccessRevoked as error:
        if error.reason != "owner_busy":
            raise
        raise SessionBusyError(pending_reasons=("timer",), retry_after=datetime.now(UTC)) from error


async def run_channel_timer(
    deps: TurnDeps,
    row: TaskContinuationRow,
    *,
    prompt: str,
    role: Role,
    role_ids: tuple[str, ...] = (),
    category_id: str | None = None,
    category_unresolved: bool = False,
    requester_org: RequesterOrg = RequesterOrg.HOST,
) -> DmRoutineReply:
    """Run a due channel timer as a fresh, unattended turn of its owner in that channel.

    The row's parent is the channel; its thread is only a queue scope. The caller has
    proved over REST that the owner still sees the channel and the agent may post there,
    and passes the owner's role. Admission asks again, so a changed agent, a protected
    channel or a lost allowance refuses it. Nothing is posted here.
    """
    if row.reason != "timer":
        raise DirectMessageAccessRevoked("invoker_not_allowed", message="Not a timer.")
    if requester_org is RequesterOrg.OUTSIDER:
        # A timer is a standing task, and a person with no internal role has room turns only.
        raise DirectMessageAccessRevoked("client_requester", message="Timers are for the team.")
    channel_id = row.parent_channel_id
    # Its own per timer: one that is offered again finds the session its last try never used.
    scope_id = f"{CHANNEL_SCOPE_PREFIX}{row.idempotency_key}"
    owner = row.requester_external_user_id
    now = datetime.now(UTC)
    async with deps.sessionmaker() as session:
        tenant = await get_tenant(session, row.tenant_id)
    if not tenant_ready(tenant, platform="discord"):
        raise DirectMessageAccessRevoked(
            "tenant_unavailable", message="This workspace is not available."
        )
    try:
        admission = await admit(
            deps,
            event_role_ids=role_ids,
            tenant_id=row.tenant_id,
            requester_org=requester_org,
            platform="discord",
            external_user_id=owner,
            channel_id=channel_id,
            role=role,
            role_ids=role_ids,
            verified_membership=True,
            origin="routine",
            attended=False,
            now=now,
            category_id=category_id,
            category_unresolved=category_unresolved,
        )
        if admission.agent.id != row.target_ma_agent_id:
            raise DirectMessageAccessRevoked(
                "invoker_not_allowed", message="The timer's agent changed."
            )
        provider = is_provider_turn(admission)
        if provider:
            from daimon.core.provider_routine import TIMER_NEEDS_NO_SHELL, with_routine_sandbox

            # A timer has no sandbox opt-in: no built-ins, and OpenAI refuses.
            admission = await with_routine_sandbox(
                deps,
                admission,
                None,
                tenant_id=row.tenant_id,
                platform="discord",
                refusal=TIMER_NEEDS_NO_SHELL,
            )
        deadline = turn_deadline(now=now, ceiling_s=admission.turn_ceiling_s)
        prepared = await bind_session(
            deps,
            admission,
            tenant_id=row.tenant_id,
            platform="discord",
            external_user_id=owner,
            thread_id=scope_id,
            session_account_id=admission.account_id,
            reuse_existing=True,
            deadline=deadline,
        )
    except (BoundAgentUnavailable, AccessPolicyUnreadable, MAResolverMissError) as error:
        raise _revoked(error) from error
    if (prepared.backend is not None) != provider:
        raise DirectMessageAccessRevoked(MANAGED_AGENTS_ONLY, message=MANAGED_AGENTS_ONLY)
    return await _run_unattended_turn(
        deps,
        prepared,
        tenant_id=row.tenant_id,
        parent_channel_id=channel_id,
        scope_id=scope_id,
        owner=owner,
        prompt=prompt,
        deadline=deadline,
        account_id=admission.account_id,
    )


async def _run_dm_fire(
    deps: TurnDeps,
    *,
    tenant_id: uuid.UUID,
    owner_user_id: str,
    agent_name: str,
    prompt: str,
    source: DmSource | None,
    budget_channel_id: str | None,
    watch_row: TaskContinuationRow | None = None,
    timer_row: TaskContinuationRow | None = None,
    requester_org: RequesterOrg = RequesterOrg.HOST,
    own_dm_reach: bool = False,
    relay: DmRoutineRelay | None = None,
    open_dm: Callable[[], Awaitable[str]] | None = None,
) -> DmRoutineReply:
    async with owner_dm_turn(deps, platform="discord", owner=owner_user_id, wait=False) as fence:
        now = datetime.now(UTC)
        async with deps.sessionmaker() as session:
            enabled = await dm_enabled(session, tenant_id=tenant_id)
            tenant = await get_tenant(session, tenant_id)
        if not enabled:
            raise DirectMessageAccessRevoked("dm_disabled", message="Daimon DMs are off here.")
        if not tenant_ready(tenant, platform="discord"):
            raise DirectMessageAccessRevoked(
                "tenant_unavailable", message="This workspace is not available."
            )
        # A wake that is offered again finds the session its last try made and never used.
        wake = watch_row or timer_row
        scope_id = f"{DM_SCOPE_PREFIX}{uuid.uuid4() if wake is None else wake.idempotency_key}"
        try:
            admission = await admit(
                deps,
                event_role_ids=None,
                tenant_id=tenant_id,
                requester_org=requester_org,
                platform="discord",
                external_user_id=owner_user_id,
                origin="routine" if watch_row is None else watch_row.reason,
                attended=False,
                channel_id=scope_id,
                now=now,
                is_dm=True,
                dm_source_channel_id=budget_channel_id,
                dm_agent_name=agent_name,
                cold_dm=True,
            )
            # A routine or timer also runs on OpenAI, Gemini or a self-hosted harness,
            # gated at the host (`run_prepared_turn`); a watch's read-only turn needs
            # Managed Agents or a self-hosted harness, which the host gates the same way.
            provider = is_provider_turn(admission) and watch_row is None
            revision = admission.backend_revision
            private = dm_private_run.get()
            if private and (
                refused := private_job_refusal(
                    revision.backend if revision is not None else None,
                    deps.settings,
                    profile=revision.profile if revision is not None else None,
                    pinned=revision is not None
                    and pinned_row(
                        revision,
                        RuntimePlace.admitted(
                            admitted_session_scope(
                                admission, tenant_id=tenant_id, session_id="preparation"
                            ),
                            tenant_id,
                            admission,
                        ),
                        deps.openai_project,
                    ),
                )
            ):
                raise DirectMessageAccessRevoked(refused, message=PRIVATE_JOB_REFUSALS[refused])
            hosted = provider or (
                watch_row is not None
                and revision is not None
                and revision.profile == SELFHOSTED_LOOP.profile_id
            )
            if revision is not None and not dm_turn_profile_supported(
                revision.profile, hosted=hosted
            ):
                raise DirectMessageAccessRevoked(MANAGED_AGENTS_ONLY, message=MANAGED_AGENTS_ONLY)
            # A private job has no built-in, so its run asks for no sandbox.
            if provider and not private:
                from daimon.core.provider_routine import (
                    SHELL_NEEDS_SANDBOX,
                    TIMER_NEEDS_NO_SHELL,
                    with_routine_sandbox,
                )

                admission = await with_routine_sandbox(
                    deps,
                    admission,
                    dm_routine_sandbox.get(),
                    tenant_id=tenant_id,
                    platform="discord",
                    refusal=SHELL_NEEDS_SANDBOX if timer_row is None else TIMER_NEEDS_NO_SHELL,
                )
            if admission.grant is None:
                raise DirectMessageAccessRevoked(
                    "authorization_missing", message="Private authority unavailable."
                )
            admission = replace(
                admission,
                private_dm_id=scope_id,
                # Re-asked by `reauthorize` right before the session is built.
                grant=replace(admission.grant, dm_source=source, act_for_creator=True),
            )
            if deps.backend is not None and not hosted:
                from mux.drivers.anthropic import (
                    SESSION_READS_NAMESPACE,
                    SessionReads,
                )
                from mux.errors import UnsupportedCapability

                try:
                    deps.backend.extension(
                        SessionReads, namespace=SESSION_READS_NAMESPACE, version=1
                    )
                except UnsupportedCapability as error:
                    raise DirectMessageAccessRevoked(
                        MANAGED_AGENTS_ONLY,
                        message="DM routines require a gateable Managed Agents runtime.",
                    ) from error
            if private and provider:
                admission = await _contained_fire(
                    deps, admission, relay, open_dm, tenant_id=tenant_id, scope_id=scope_id
                )
            elif (
                relay is not None
                and relay.receiver
                and open_dm is not None
                and owner_dm_binding_enabled(admission, deps.settings)
            ):
                admission = await _with_owner_dm(
                    deps, admission, relay, open_dm, tenant_id=tenant_id
                )
            deadline = turn_deadline(now=now, ceiling_s=admission.turn_ceiling_s)
            prepared = await bind_session(
                deps,
                admission,
                tenant_id=tenant_id,
                platform="discord",
                external_user_id=owner_user_id,
                thread_id=scope_id,
                session_account_id=admission.account_id,
                reuse_existing=wake is not None,
                deadline=deadline,
            )
        except DmSourceSealedError as error:
            raise DirectMessageAccessRevoked(
                "source_sealed", message=SEALED_SINCE_MESSAGE
            ) from error
        except (BoundAgentUnavailable, AccessPolicyUnreadable, MAResolverMissError) as error:
            raise _revoked(error) from error
        grant = prepared.admission.grant
        if grant is None or (prepared.backend is not None) != hosted:
            raise DirectMessageAccessRevoked(MANAGED_AGENTS_ONLY, message=MANAGED_AGENTS_ONLY)
        if timer_row is not None and prepared.admission.agent.id != timer_row.target_ma_agent_id:
            raise DirectMessageAccessRevoked(
                "invoker_not_allowed", message="The timer's agent changed."
            )
        if watch_row is not None:
            from daimon.core.stores.watches import record_delivery_session

            if prepared.admission.agent.id != watch_row.target_ma_agent_id:
                raise DirectMessageAccessRevoked(
                    "invoker_not_allowed", message="The watch's agent changed."
                )
            async with deps.sessionmaker.begin() as session:
                recorded = await record_delivery_session(
                    session, watch_row.idempotency_key, prepared.ma_session_id
                )
            if not recorded:
                raise DirectMessageAccessRevoked(
                    "invoker_not_allowed", message="This report already ran."
                )

        return await _run_unattended_turn(
            deps,
            prepared,
            tenant_id=tenant_id,
            parent_channel_id=scope_id,
            scope_id=scope_id,
            owner=owner_user_id,
            prompt=prompt,
            deadline=deadline,
            account_id=admission.account_id,
            watch_row=watch_row,
            fence=fence,
            # A watch or a timer shares this path but never reaches.
            own_dm_reach=own_dm_reach and watch_row is None and timer_row is None,
            # Someone waits for a watch's report or a timer's reminder, so those say something.
            may_end_empty=watch_row is None and timer_row is None,
        )


async def _contained_fire(
    deps: TurnDeps,
    admission: Admission,
    relay: DmRoutineRelay | None,
    open_dm: Callable[[], Awaitable[str]] | None,
    *,
    tenant_id: uuid.UUID,
    scope_id: str,
) -> Admission:
    """A private job's admission on another provider: bound to its owner's DM, and held to
    the policy of this one fire. Without either nothing is made at the provider."""
    from daimon.core.channel_skills import new_session_skills
    from daimon.core.private_run import private_run_policy
    from daimon.core.skill_loading import session_identity

    if (
        deps.settings is None
        or relay is None
        or relay.routine_id is None
        or relay.execution is None
        or open_dm is None
    ):
        raise DirectMessageAccessRevoked(
            "authorization_missing", message="Private authority unavailable."
        )
    admission = await _with_owner_dm(
        deps, admission, relay, open_dm, tenant_id=tenant_id, required=True
    )
    # All a session of the agent would have here. Nothing mounts, so the loader has them all.
    held = new_session_skills(session_identity(admission, deps.mcp), admission)
    policy, run = await private_run_policy(
        deps.sessionmaker,
        deps.settings,
        deps.anthropic,
        tenant_id=tenant_id,
        account_id=admission.account_id,
        agent=admission.agent,
        skills=(*held.attached, *held.loadable),
        toolset=admission.toolset,
        routine_id=relay.routine_id,
        execution_id=relay.execution,
        platform="discord",
        scope_id=scope_id,
    )
    admission = replace(admission, contained=policy, contained_identity=run)
    if admission.backend_counterpart is None:
        return admission
    # The policy narrows what the pinned copy was read for.
    pinned = await counterpart_pin(
        deps,
        admission,
        tenant_id=tenant_id,
        platform="discord",
        external_user_id=relay.owner,
        thread_id=scope_id,
        now=datetime.now(UTC),
        reuse_existing=False,
    )
    return replace(admission, backend_counterpart=pinned)


async def _with_owner_dm(
    deps: TurnDeps,
    admission: Admission,
    relay: DmRoutineRelay,
    open_dm: Callable[[], Awaitable[str]],
    *,
    tenant_id: uuid.UUID,
    required: bool = False,
) -> Admission:
    """`admission` carrying a DM routine's relay binding with its owner's DM.

    The DM is opened only once the owner is admitted again now (`reauthorize` raises
    for an owner refused since), and opening sends nothing. An open that fails is
    reported and the turn runs with today's binding: never another destination. With
    `required` that run is refused instead, before anything is made for it.
    """
    admission = await reauthorize(deps, admission)
    try:
        channel = await open_dm()
    except (httpx.HTTPError, ValueError) as error:
        reason = (
            str(error.response.status_code)
            if isinstance(error, httpx.HTTPStatusError)
            else type(error).__name__
        )
        _log.warning(
            "routine.dm_open_failed",
            routine_id=str(relay.routine_id) if relay.routine_id else None,
            tenant_id=str(tenant_id),
            reason=reason,
        )
        report_ops_event(
            deps.sessionmaker,
            OpsEvent(
                code="bridge.relay_failed",
                tenant_id=tenant_id,
                reason=reason,
                routine_id=relay.routine_id,
                platform="discord",
                subject_key="dm_routine_open",
            ),
            logged=False,
        )
        if required:
            # Only this answer is the owner's own setting; any other is for Discord or Daimon.
            if reason == "403":
                raise DirectMessageAccessRevoked(
                    "private_job_chat_closed", message=PRIVATE_CHAT_REFUSAL
                ) from error
            raise DirectMessageAccessRevoked(
                "private_job_chat_unavailable", message=PRIVATE_CHAT_UNAVAILABLE
            ) from error
        return admission
    return replace(admission, dm_routine_relay=replace(relay, channel=channel))


async def _run_unattended_turn(
    deps: TurnDeps,
    prepared: PreparedTurn,
    *,
    tenant_id: uuid.UUID,
    parent_channel_id: str,
    scope_id: str,
    owner: str,
    prompt: str,
    deadline: datetime,
    account_id: uuid.UUID,
    watch_row: TaskContinuationRow | None = None,
    fence: OwnerDmFence | None = None,
    own_dm_reach: bool = False,
    may_end_empty: bool = False,
) -> DmRoutineReply:
    """Run an admitted unattended fire in its fresh scope; a drain or lost fence settles it.

    `own_dm_reach` is true only for a routine of the scheduler's owner-DM path
    (`run_dm_routine`): watches, timers and channel timers never reach. `may_end_empty`
    is true only there too: a quiet routine run delivers nothing.
    """

    async def sealed() -> None:
        raise DirectMessageAccessRevoked("source_sealed", message=SEALED_SINCE_MESSAGE)

    try:
        done = await _run_admitted_dm_turn(
            deps,
            prepared,
            tenant_id=tenant_id,
            platform="discord",
            parent_channel_id=parent_channel_id,
            scope_id=scope_id,
            external_user_id=owner,
            role=Role.ADMIN if prepared.admission.is_platform_admin else Role.USER,
            prompt=prompt,
            deadline=deadline,
            on_sealed=sealed,
            origin="routine",
            watch_row=watch_row,
            own_dm_reach=own_dm_reach,
            may_end_empty=may_end_empty,
        )
    except asyncio.CancelledError:
        if deps.running_turns.is_drain_cancel() or (fence is not None and fence.lost.is_set()):
            await _settle_cancelled_dm_scope(
                deps,
                tenant_id=tenant_id,
                platform="discord",
                scope_id=scope_id,
                account_id=account_id,
            )
        raise

    async def may_leave() -> None:
        try:
            await decide_who_may(deps, done.admission, fresh=True)
        except DmSourceSealedError as error:
            if is_decided(error):
                await sealed()
            raise

    return DmRoutineReply(
        text=done.text,
        session_id=done.session_id,
        producing_agent_id=prepared.admission.agent.id,
        on_managed_agents=prepared.backend is None,
        outputs=None if prepared.backend is None else done.outputs,
        state=done.state,
        may_leave=may_leave,
    )


def _revoked(
    error: BoundAgentUnavailable | AccessPolicyUnreadable | MAResolverMissError,
) -> DirectMessageAccessRevoked:
    reason = (
        "policy_unreadable" if isinstance(error, AccessPolicyUnreadable) else "agent_unavailable"
    )
    return DirectMessageAccessRevoked(reason, message=str(error))


#: A shutdown drain gives each cancelled turn's cleanup 5 s in total.
_SHUTDOWN_INTERRUPT_TIMEOUT_S = 3.0


async def _settle_cancelled_dm(deps: TurnDeps, conversation: DirectMessageRow) -> None:
    """Interrupt the MA turn a shutdown or a lost fence cancelled, marking it dead if unconfirmed.

    Only while this delivery still holds the conversation's claim, so the live
    mapping is this turn's own. Best effort: a database failure is only logged.
    """
    await _settle_cancelled_dm_scope(
        deps,
        tenant_id=conversation.tenant_id,
        platform=conversation.platform,
        scope_id=conversation.scope_id,
        account_id=conversation.account_id,
        conversation=conversation,
    )


async def _settle_cancelled_dm_scope(
    deps: TurnDeps,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    scope_id: str,
    account_id: uuid.UUID,
    conversation: DirectMessageRow | None = None,
) -> None:
    """Best-effort settle of a cancelled DM turn, scoped to the claim/owner guard's own mapping."""
    try:
        async with deps.sessionmaker.begin() as session:
            if conversation is not None and not await holds_claim(
                session, conversation=conversation
            ):
                return
            mapping = await get_live_thread_session(
                session,
                tenant_id=tenant_id,
                platform=platform,
                thread_id=scope_id,
                account_id=account_id,
            )
            if mapping is None:
                return
            interrupted = await interrupt_orphaned_session(
                deps.anthropic,
                session_id=mapping.ma_session_id,
                scope=resource_scope(
                    tenant_id=str(tenant_id),
                    account_id=str(account_id),
                    authorization_id="dm-cancelled-turn",
                ),
                timeout_s=_SHUTDOWN_INTERRUPT_TIMEOUT_S,
            )
            if not interrupted:
                await mark_dead(session, id=mapping.id)
            _log.info(
                "dm.cancelled_turn_settled",
                session_id=mapping.ma_session_id,
                interrupted=interrupted,
            )
    except SQLAlchemyError as err:
        _log.warning("dm.cancelled_settle_failed", error_type=type(err).__name__)


async def require_dm_enabled(deps: TurnDeps, *, tenant_id: uuid.UUID) -> None:
    async with deps.sessionmaker() as session:
        enabled = await dm_enabled(session, tenant_id=tenant_id)
    if not enabled:
        raise UserFacingError(DMS_OFF)


#: How often a held owner fence is checked: a turn whose fence dropped stops within it.
_FENCE_CHECK_S = 15.0


async def _watch_fence(deps: TurnDeps, fence: OwnerDmFence, stop: asyncio.Timeout) -> None:
    """Stop the holder's turn once its fence is gone, so a waiting turn never runs beside it."""
    failed_pings = 0
    while True:
        await asyncio.sleep(_FENCE_CHECK_S)
        if fence.db is not None:
            # The fence connection idles in its transaction all turn, so an infrastructure
            # idle drop would end it; a ping keeps it alive and proves it is still up.
            try:
                async with asyncio.timeout(_FENCE_CHECK_S):
                    await fence.db.execute(text("SELECT 1"))
                failed_pings = 0
            except Exception as err:
                # Boundary: a driver reports a dropped connection in many types. One slow or
                # failed ping under load proves little; two in a row mean the hold is unusable.
                failed_pings += 1
                _log.warning(
                    "dm.owner_fence_ping_failed", error_type=type(err).__name__, count=failed_pings
                )
                if failed_pings >= 2:
                    fence.lost.set()
                    stop.reschedule(asyncio.get_running_loop().time())
                    return
        try:
            async with deps.sessionmaker() as session:
                held = await fence_held(session, fence)
        except (SQLAlchemyError, OSError) as err:
            # An unread lock table proves nothing; the turn's own writes need the database too.
            _log.warning("dm.owner_fence_check_failed", error_type=type(err).__name__)
            continue
        if not held:
            _log.warning("dm.owner_fence_lost", platform=fence.platform)
            fence.lost.set()
            stop.reschedule(asyncio.get_running_loop().time())
            return


@asynccontextmanager
async def owner_dm_turn(
    deps: TurnDeps, *, platform: str, owner: str, wait: bool
) -> AsyncIterator[OwnerDmFence]:
    """Serialize local owner turns across tenants and adapter processes; yield the held fence.

    An existing transaction advisory lock is sufficient: no persistent turn
    outcome or promise about remote activity after process loss is introduced.
    Failed tries release their connection before live-DM queue retries. If the
    fence drops while held (its connection lost), the body is cancelled and
    `DirectMessageClaimLost` raised: a waiting turn may already own the owner's DMs.
    """

    async def acquire() -> tuple[AsyncExitStack, OwnerDmFence]:
        stack = AsyncExitStack()
        try:
            bind = deps.sessionmaker.kw.get("bind")
            engine = bind.engine if isinstance(bind, AsyncConnection) else bind
            if not isinstance(engine, AsyncEngine):
                raise RuntimeError("DM owner exclusion requires an async database engine")
            connection = await stack.enter_async_context(engine.connect())
            db = await stack.enter_async_context(AsyncSession(bind=connection))
            await stack.enter_async_context(db.begin())
            # The holder may run for hours; a sender waits at most the standard window.
            await try_fence_or_busy(
                db,
                owner_dm_fence(platform, owner),
                schema_scoped=True,
                timeout_s=TURN_CEILING_S,
            )
            pid: int = (await db.execute(text("SELECT pg_backend_pid()"))).scalar_one()
            # Detach so the lock does not hold a work-pool slot; closing the
            # detached connection releases the lock on every local exit.
            await connection.run_sync(lambda sync: sync.detach())
        except BaseException:
            await stack.aclose()
            raise
        return stack, OwnerDmFence(platform, owner, pid, db)

    if wait:
        stack, fence = await retry_fences(acquire)
    else:
        try:
            stack, fence = await acquire()
        except FenceUnavailable as error:
            raise DirectMessageAccessRevoked(
                "owner_busy",
                message="The owner already has a DM turn running; this slot was skipped.",
            ) from error
    try:
        async with asyncio.timeout(None) as stop:
            watch = asyncio.create_task(_watch_fence(deps, fence, stop), name="dm.owner_fence")
            try:
                yield fence
            finally:
                watch.cancel()
                await asyncio.wait({watch})
    except TimeoutError:
        if not fence.lost.is_set():
            raise
    finally:
        if fence.lost.is_set():
            # Cleanup boundary (guideline:architecture): the connection is already gone, and
            # closing it fails in driver-specific ways or never answers; none of it matters.
            with suppress(Exception):
                async with asyncio.timeout(_FENCE_CHECK_S):
                    await stack.aclose()
        else:
            await stack.aclose()
    if fence.lost.is_set():
        raise DirectMessageClaimLost()
