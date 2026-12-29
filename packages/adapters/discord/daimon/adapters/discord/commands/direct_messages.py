"""Opt-in /dm-me move command and private-message listener."""

import asyncio
import contextlib
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from time import monotonic
from typing import Any, Literal
from weakref import WeakValueDictionary

import anthropic
import structlog
from cachetools import TTLCache
from daimon.adapters.discord.attachments import (
    attached,
    prepare_attachments,
    video_attachments,
    workspace_files,
)
from daimon.adapters.discord.bot import (
    GLOBAL_CAP_NOTICE,
    DaimonBot,
    admission_refusal_message,
    log_anthropic_overload,
)
from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.checks import (
    is_member_daimon_admin,
    is_member_guild_admin,
    member_role_ids,
    require_registered_guild,
    require_registered_guild_or_dm,
)
from daimon.adapters.discord.commands.cold_dm_views import (
    EXPIRED_TEXT,
    AgentPanel,
    AgentRow,
    ServerSelector,
    change_card,
    identity_card,
)
from daimon.adapters.discord.context import (
    compose_queued_content,
    forwarded_lines,
    forwarded_names,
    input_context,
)
from daimon.adapters.discord.document_versions import SweepOwner
from daimon.adapters.discord.feedback_seed import seed_feedback_reactions
from daimon.adapters.discord.lifecycle import DiscordTurnLifecycle
from daimon.adapters.discord.private_answer import PrivateOffers
from daimon.adapters.discord.reactions import remove_own_reaction
from daimon.adapters.discord.tool_confirmation import discord_confirmation_hook
from daimon.adapters.discord.views import CancelView
from daimon.adapters.discord.workflow_asks import claim_message
from daimon.core.admin_actions import DelegatedAction
from daimon.core.agent_identity import agent_display_name
from daimon.core.authz import Action, Subject, authorize
from daimon.core.channel_audience import (
    audience_mode,
    log_shadow,
    requester_standing,
    settled_audience,
)
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.config import Settings, env_admits, env_dm_policy
from daimon.core.continuity.messages import render_fresh_start
from daimon.core.direct_messages import (
    SEALED_SINCE_MESSAGE,
    ColdDmNotices,
    DirectMessageAccessRevoked,
    DirectMessageMembershipUnknown,
    DirectMessageReply,
    DmTurnCard,
    admit_cold_dm,
    cold_dm_text,
    dm_permission_text,
    load_dm_access_policy,
    reply_to_dm_result,
    require_dm_delivery,
    require_dm_enabled,
    require_unsealed_source,
    start_cold_dm,
    start_dm,
    tenant_ready,
)
from daimon.core.dm_access import (
    DmAgent,
    decide_dm,
    list_dm_agents,
    list_routable_dm_agents,
)
from daimon.core.dm_debounce import DmBurst, DmBursts, debounce_seconds
from daimon.core.dm_failures import DmStage, report_dm_issue
from daimon.core.dm_reminder import reminder_due
from daimon.core.dm_routing import DmDecision, DmRefused, DmStart, DmUnchecked
from daimon.core.dm_settings import DmActor, set_default
from daimon.core.errors import DaimonError
from daimon.core.features.snapshot import FeaturePlace, place_feature
from daimon.core.handoff_context import TranscriptTurn
from daimon.core.logging_setup import is_shutting_down
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.membership_subject import membership_refusal, resolve_subject
from daimon.core.platform_words import DESCRIPTIONS
from daimon.core.setup_conversations import BoundAgentUnavailable
from daimon.core.stores.access_policy import AccessPolicyUnreadable, load_access_policy
from daimon.core.stores.direct_messages import (
    DirectMessageRow,
    dm_enabled,
    get_conversation,
    get_dm_agent_name,
    mark_card_shown,
)
from daimon.core.stores.domain import Role, TaskContinuationRow, TenantRow
from daimon.core.stores.identity import find_platform_principal, get_or_create_platform_principal
from daimon.core.stores.tenants import get_tenant, list_tenants_by_platform
from daimon.core.stores.thread_agent_bindings import get_binding
from daimon.core.stores.thread_session_lineage import request_fresh_start
from daimon.core.stores.thread_sessions import get_live_thread_session, record_model_marks
from daimon.core.turn.admission import Admission, admit
from daimon.core.turn.errors import AdmissionDenialReason, AdmissionDenied
from daimon.core.turn.notices import ai_service_copy
from daimon.core.turn.output import OutputAuthorization
from daimon.core.turn.shown_model import shown_model
from daimon.core.turn.slots import QUEUE_TIMED_OUT_TEXT
from daimon.core.turn_hold import RequesterOrg
from daimon.core.workspace_settings import set_dms
from mux.errors import MuxError
from sqlalchemy.exc import SQLAlchemyError

import discord
from discord import app_commands
from discord.ext import commands

log = structlog.get_logger(__name__)
_CONVERSATION_TYPES = frozenset({discord.MessageType.default, discord.MessageType.reply})
# DMs never had a per-tenant cap; only the process-wide cap bounds them.
_DM_LANE_CAP = 1_000_000
DISCOVERY_BURST = 3
DISCOVERY_REFILL_SECONDS = 20
SELECTION_SECONDS = 300
_ACCESS_DENIALS: frozenset[AdmissionDenialReason] = frozenset(
    {
        "invoker_not_allowed",
        "writers_none",
        "runs_elsewhere",
        "own_agents_only",
        # A person with no internal role has room turns only (`audience_hold` on).
        "client_requester",
    }
)
_DM_FAILURES = (
    DaimonError,
    MuxError,
    MAResolverMissError,
    discord.HTTPException,
    anthropic.APIError,
    SQLAlchemyError,
)
_DISCOVERY_FAILURE_NOTICE = "Couldn't open a private conversation. Please retry or ask an admin."
_BUSY_NOTICE = "I'm still answering your last message.\nTry again once it's done, or press Stop."
_DROPPED_NOTICE = "Your message wasn't sent. Please send it again."
_CHANGE_AGAIN = "Press Change to choose again."
_MOVED_NOTICE = f"This conversation changed before the switch.\n\n{_CHANGE_AGAIN}"
_PICK_FIRST_NOTICE = "Choose who to talk to in the message above first."
_UNCHECKED_NOTICE = (
    "I can't check who answers you here right now.\n\nPress Change to see who you can talk to."
)
_REMIND_SECONDS = 2.0
"""The most a card may delay a reply while the person's other servers are asked."""
_TOO_FAST_NOTICE = "That was a lot of changes at once.\n\nTry again in a minute."
_RESTARTING_NOTICE = "Daimon is restarting.\n\nTry again in a minute."
_NOBODY_NOTICE = "No agent can answer your DMs right now.\n\nAsk an admin to check your access."
_EMPTY_NOTICE = "Send a text message to continue this conversation."
_SEEN_REACTION = "👀"

PrivateAnswerStart = Literal[
    "started", "busy", "dm_failed", "refused", "membership_unavailable", "failed"
]
"""How a Private answer press went: the turn ran, the DM was busy, the DM could not be
opened, access refused it, or it failed."""


@dataclass(frozen=True)
class _DmRequest:
    """An explicit switch retains only its route and requester, never an old prompt.

    `continues` is the queued work a turn no message asked for carries on, with its key as
    `id`."""

    id: int | uuid.UUID
    author: discord.User | discord.Member
    channel: discord.DMChannel
    content: str = ""
    continues: TaskContinuationRow | None = None


def _attachments(message: discord.Message | _DmRequest) -> list[discord.Attachment]:
    """The files a message carries; a voice message is one, as in a thread."""
    return list(getattr(message, "attachments", None) or ())


@dataclass(eq=False)
class _PendingSelection:
    message: discord.Message | _DmRequest
    expires_at: float
    selector_id: int | None = None
    view: ServerSelector | None = None
    consumed: bool = False
    started_scope_id: str | None = None
    waiting: bool = False
    refusal: str | None = None

    @property
    def drop_notice(self) -> str:
        return f"{self.refusal}\n\n{_DROPPED_NOTICE}" if self.refusal else _DROPPED_NOTICE


def _error_text(exc: Exception, fallback: str, *, settings: Settings) -> str:
    """Person-facing copy for a failure; an admission refusal is never shown as its code."""
    if isinstance(exc, AdmissionDenied):
        return admission_refusal_message(
            exc.reason, settings, in_dm=True, cause=exc.cause, provider=exc.provider
        )
    if (service := ai_service_copy(exc)) is not None:
        return "\n\n".join(service)
    return str(exc) if isinstance(exc, DaimonError) else fallback


@dataclass(frozen=True)
class _Eligibility:
    """What admitting a DM through one server found.

    `agents` is set when several agents fit and the person must pick; `admission`
    when exactly one route was settled; `unknown` when membership could not be
    checked; `failed` when discovery broke and the person was told. `remember` when the
    admitted agent is a choice of the person's that routing would not make by itself.
    `by_choice` when nothing there starts a DM by itself, but a person may pick an agent.
    """

    admission: Admission | None = None
    remember: bool = False
    unknown: bool = False
    failed: bool = False
    by_choice: bool = False
    agents: tuple[str, ...] = ()


@dataclass(frozen=True)
class _Access:
    """One server's answer to who may answer a person's DMs there, before any admission.

    `refused` is why nobody may. `denied` when the server knows the person and refuses
    them for lack of access; `unknown` when their membership or groups could not be checked.
    """

    refused: str | None = None
    denied: bool = False
    unknown: bool = False
    subject: Subject | None = None
    decision: DmDecision | None = None
    standing: RequesterOrg = RequesterOrg.HOST
    agents: tuple[DmAgent, ...] = ()
    """The agents they may use, a lock included."""


@dataclass(eq=False)
class _Move:
    """An admitted switch to another agent, waiting for whoever holds the conversation."""

    tenant: TenantRow
    admission: Admission
    remember: bool
    close: Callable[[str | None], Awaitable[None]]
    """Take the panel away, or put why the switch failed in its place."""
    ask_again: bool = True
    """Whether the reply it stops is asked again; not one the person had stopped already."""


@dataclass(frozen=True)
class _Choice:
    """One row of the discovery dropdown: a server, and an agent when it offers several."""

    tenant: TenantRow
    admission: Admission | None
    agent: str | None

    @property
    def value(self) -> str:
        return str(self.tenant.id) if self.agent is None else f"{self.tenant.id}/{self.agent}"


class DirectMessageCog(commands.Cog):
    def __init__(self, bot: DaimonBot) -> None:
        self.bot = bot
        self._cold_dm_notices = ColdDmNotices()
        self._unloaded = False
        self._locks: WeakValueDictionary[tuple[int, int], asyncio.Lock] = WeakValueDictionary()
        self._pending: dict[tuple[int, int], _PendingSelection] = {}
        self._bursts = DmBursts[object, discord.Message](lambda m: m.content, lambda m: str(m.id))
        self._moves: dict[tuple[int, int], _Move] = {}
        #: Stops the reply under way in each conversation, as its Stop button does.
        self._stops: dict[tuple[int, int], asyncio.Event] = {}
        #: Cards still waiting for the person's other servers, by conversation scope.
        self._cards_due: dict[str, asyncio.Task[None]] = {}
        self._buckets: TTLCache[int, tuple[float, float]] = TTLCache[int, tuple[float, float]](
            10_000, 300
        )
        #: The Private answer offers shown in rooms (`private_answer`).
        self.private_offers = PrivateOffers()

    async def cog_unload(self) -> None:
        self._unloaded = True
        self._bursts.stop()
        for card in self._cards_due.values():
            card.cancel()
        for pending in self._pending.values():
            if pending.view is not None:
                pending.view.complete()
        self._pending.clear()
        self._buckets.clear()

    def _lock(self, key: tuple[int, int]) -> asyncio.Lock:
        lock = self._locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[key] = lock
        return lock

    async def _busy(self, interaction: discord.Interaction, key: tuple[int, int]) -> bool:
        """Answer a control at once while a reply holds the conversation.

        A turn holds the lock through its queue wait and any approval card,
        far past the three seconds Discord gives an interaction to respond.
        """
        if not self._lock(key).locked():
            return False
        await interaction.response.send_message(view=notice_card(_BUSY_NOTICE), ephemeral=True)
        return True

    def _claim_discovery(self, user_id: int) -> bool:
        now = monotonic()
        tokens, last = self._buckets.get(user_id, (float(DISCOVERY_BURST), now))
        tokens = min(DISCOVERY_BURST, tokens + (now - last) / DISCOVERY_REFILL_SECONDS)
        allowed = tokens >= 1
        self._buckets[user_id] = (tokens - 1 if allowed else tokens, now)
        if not allowed:
            log.info("discord.dm.discovery_suppressed", user_id=str(user_id), reason="rate_limited")
        return allowed

    def _suppress(self, message: discord.Message | _DmRequest, reason: str) -> None:
        log.info(
            "discord.dm.suppressed",
            user_id=str(message.author.id),
            route_key=str(message.channel.id),
            message_id=str(message.id),
            reason=reason,
        )

    async def _subject(self, tenant_id: uuid.UUID, user_id: int) -> Subject:
        runtime = self.bot.runtime
        return await resolve_subject(
            runtime.sessionmaker,
            runtime.turn_deps.membership_resolver,
            tenant_id=tenant_id,
            user_id=str(user_id),
            require_fresh=True,
        )

    async def _access(self, tenant: TenantRow, user_id: int, *, choosing: bool = False) -> _Access:
        """Which agents of `tenant` this person may DM. Reads only, and tells nobody.

        `choosing` when the person names the agent: a server where nothing starts a DM by
        itself, such as one with no default agent, then answers with those they may use.
        """
        runtime = self.bot.runtime
        if not tenant_ready(tenant):
            return _Access(refused="tenant_unavailable")
        if not self.bot.allows_tenant(tenant):
            return _Access(refused="guild_not_allowed")
        async with runtime.sessionmaker() as session:
            enabled = await dm_enabled(session, tenant_id=tenant.id)
            try:
                policy = await load_access_policy(session, tenant_id=tenant.id)
            except AccessPolicyUnreadable:
                return _Access(refused="policy_unreadable")
        recipient_policy = env_dm_policy(runtime.settings.direct_message_policies, tenant.id)
        if not enabled or not recipient_policy.allows(str(user_id)):
            return _Access(refused="dm_policy")
        subject = await self._subject(tenant.id, user_id)
        if subject.verified_membership is not True:
            refusal = membership_refusal(subject)
            if refusal == "membership_unavailable":
                return _Access(unknown=True)
            return _Access(refused=refusal)
        if not authorize(policy, subject=subject, action=Action.START_TURN):
            return _Access(refused="invoker_not_allowed", denied=True)
        async with runtime.sessionmaker() as session:
            standing = await requester_standing(
                session,
                tenant_id=tenant.id,
                user_id=str(user_id),
                is_dm=True,
                event_role_ids=subject.role_ids,
                resolver=runtime.turn_deps.membership_resolver,
            )
        if standing is not RequesterOrg.HOST:
            # Admission refuses them a DM here: nothing to offer or count.
            return _Access(refused="client_requester")
        async with runtime.sessionmaker() as session:
            agents = await (list_dm_agents if choosing else list_routable_dm_agents)(
                session,
                tenant_id=tenant.id,
                anthropic=runtime.turn_deps.anthropic,
                records=runtime.turn_deps.sessionmaker,
            )
            principal = await find_platform_principal(
                session, tenant_id=tenant.id, platform="discord", external_id=str(user_id)
            )
            decision = await decide_dm(
                session,
                runtime.settings,
                policy,
                tenant_id=tenant.id,
                platform="discord",
                agents=agents,
                subject=subject,
                account_id=None if principal is None else principal.account_id,
            )
        route = decision.route
        if isinstance(route, DmUnchecked):
            return _Access(unknown=True)
        usable = tuple(agent for agent in agents if decision.may_use(agent.name))
        if isinstance(route, DmRefused) and not (choosing and usable):
            # An agent named for them refuses them.
            named = route.reason in {"locked_unavailable", "default_unavailable"}
            return _Access(refused=route.reason, denied=named)
        return _Access(subject=subject, decision=decision, standing=standing, agents=usable)

    async def _eligible(
        self,
        tenant: TenantRow,
        message: discord.Message | _DmRequest,
        *,
        denied: set[uuid.UUID] | None = None,
        agent: str | None = None,
        keep: str | None = None,
        tell_failure: Callable[[str], Awaitable[None]] | None = None,
    ) -> _Eligibility:
        """Admit `message` through `tenant`, or say why not.

        A verified member refused for lack of access is added to `denied`, so
        discovery can tell them they lack permission rather than give the generic
        guidance. `agent` is the one the person picked; it must still be offered.
        `keep` is the Managed Agents id of the agent to stay with while they may use it.
        """
        runtime = self.bot.runtime
        try:
            access = await self._access(
                tenant, message.author.id, choosing=agent is not None or keep is not None
            )
            if access.unknown:
                return _Eligibility(unknown=True)
            subject, decision = access.subject, access.decision
            if subject is None or decision is None:
                self._suppress(message, access.refused or "no_agent")
                if access.denied and denied is not None:
                    denied.add(tenant.id)
                return _Eligibility(by_choice=access.refused in {"unrouted", "default_unavailable"})
            route = decision.route
            routed_to = route.agent if isinstance(route, DmStart) else None
            kept = next((a.name for a in access.agents if a.ma_agent_id == keep), None)
            if agent is not None and agent not in {a.name for a in access.agents}:
                self._suppress(message, "agent_unavailable")
                return _Eligibility()
            name = agent or kept or routed_to
            if name is None:
                return _Eligibility(agents=tuple(sorted(a.name for a in access.agents)))
            admission = await admit_cold_dm(
                runtime.turn_deps,
                requester_org=access.standing,
                tenant_id=tenant.id,
                external_user_id=str(message.author.id),
                channel_id=str(message.channel.id),
                role=Role.ADMIN if subject.is_admin else Role.USER,
                role_ids=subject.role_ids,
                event_role_ids=subject.role_ids,
                verified_membership=subject.verified_membership,
                agent_name=name,
            )
        except (DaimonError, MAResolverMissError, anthropic.APIError) as exc:
            if isinstance(exc, AdmissionDenied) and exc.reason == "membership_unavailable":
                return _Eligibility(unknown=True)
            if (isinstance(exc, AdmissionDenied) and exc.reason in _ACCESS_DENIALS) or isinstance(
                exc,
                (
                    DirectMessageAccessRevoked,
                    BoundAgentUnavailable,
                    MAResolverMissError,
                    AccessPolicyUnreadable,
                ),
            ):
                self._suppress(
                    message, exc.reason if isinstance(exc, AdmissionDenied) else type(exc).__name__
                )
                if (
                    denied is not None
                    and isinstance(exc, AdmissionDenied)
                    and exc.reason == "invoker_not_allowed"
                ):
                    denied.add(tenant.id)
                return _Eligibility()
            # Membership and invoker eligibility were established above. Do not
            # disclose which candidate failed, or include exception/resource text.
            log.warning(
                "discord.dm.discovery_failed",
                tenant_id=str(tenant.id),
                causes=backend_refusal_causes(exc),
                error_type=type(exc).__name__,
            )
            try:
                if tell_failure is not None:
                    await tell_failure(_DISCOVERY_FAILURE_NOTICE)
                else:
                    await message.channel.send(
                        _DISCOVERY_FAILURE_NOTICE, allowed_mentions=discord.AllowedMentions.none()
                    )
            finally:
                # After the notice: a failing database must not delay it.
                await self._report(tenant.id, "discovery", message)
            return _Eligibility(failed=True)
        return _Eligibility(admission=admission, remember=agent is not None and agent != routed_to)

    async def _discover(
        self,
        message: discord.Message | _DmRequest,
        *,
        tried: list[uuid.UUID] | None = None,
    ) -> DirectMessageRow | _PendingSelection | None:
        """`tried` collects each server looked at, so a failure can name the last one."""
        if self._unloaded or not self._claim_discovery(message.author.id):
            return None
        tenants = await list_tenants_by_platform(self.bot.runtime.sessionmaker, platform="discord")
        candidates: list[_Choice] = []
        by_choice: list[TenantRow] = []
        denied: set[uuid.UUID] = set()
        unknown = False
        for tenant in tenants:
            if tried is not None:
                tried.append(tenant.id)
            found = await self._eligible(tenant, message, denied=denied)
            if found.failed:
                return None
            unknown |= found.unknown
            if found.admission is not None:
                candidates.append(_Choice(tenant, found.admission, None))
            candidates.extend(_Choice(tenant, None, name) for name in found.agents)
            if found.by_choice:
                by_choice.append(tenant)
        if self._unloaded:
            return None
        if unknown:
            await message.channel.send(
                admission_refusal_message("membership_unavailable", self.bot.runtime.settings),
                allowed_mentions=discord.AllowedMentions.none(),
            )
            return None
        if not candidates:
            self._suppress(message, "no_eligible_tenant")
            await self._explain_no_private_chat(message, dms_on=None, permission=bool(denied))
            return None
        # With one server there is nothing to tell apart, so its answer comes alone.
        several = len({choice.tenant.id for choice in candidates}) > 1
        show = several or (None if by_choice else False)
        if len(candidates) == 1:
            only = candidates[0]
            if only.admission is not None:
                if tried is not None:
                    tried.append(only.tenant.id)
                return await self._start(
                    message, only.tenant, only.admission, expected_scope_id=None, show=show
                )
        return await self._offer(message, candidates, show=show)

    async def _offer(
        self,
        message: discord.Message | _DmRequest,
        candidates: list[_Choice],
        *,
        show: bool | None,
    ) -> _PendingSelection:
        """Post a selector of servers or agents; a click starts the chosen conversation.

        `show` is `_start`'s. The rows name their server unless it is surely the only one."""
        key = (message.author.id, message.channel.id)
        pending = _PendingSelection(message, monotonic() + SELECTION_SECONDS)
        self._pending[key] = pending
        self._bursts.rekey(key, pending)

        async def tell_failure(text: str) -> None:
            if pending.waiting:
                pending.refusal = text
                return
            await message.channel.send(
                view=notice_card(text),
                allowed_mentions=discord.AllowedMentions.none(),
            )

        async def start_pick(interaction: discord.Interaction, selected: str) -> None:
            await interaction.response.defer()
            await interaction.edit_original_response(view=None)
            tenant_part, _, agent_part = selected.partition("/")
            agent = agent_part or None
            async with self.bot.runtime.sessionmaker() as session:
                tenant = await get_tenant(session, uuid.UUID(tenant_part))
            if await self._conversation(message) is not None:
                self._suppress(message, "selection_superseded")
                return
            if tenant is None:
                self._suppress(message, "tenant_unavailable")
                return
            found = await self._eligible(tenant, message, agent=agent, tell_failure=tell_failure)
            if found.failed:
                return
            if found.unknown:
                await tell_failure(
                    admission_refusal_message("membership_unavailable", self.bot.runtime.settings)
                )
                return
            if found.admission is None:
                return
            started = await self._start(
                message,
                tenant,
                found.admission,
                expected_scope_id=None,
                remember_pick=found.remember,
                show=show,
            )
            if started is not None:
                pending.started_scope_id = started.scope_id

        async def choose(interaction: discord.Interaction, selected: str) -> None:
            async with self._lock(key):
                if (
                    self._pending.get(key) is not pending
                    or pending.consumed
                    or monotonic() >= pending.expires_at
                    or interaction.message is None
                    or interaction.message.id != pending.selector_id
                    or interaction.user.id != key[0]
                    or interaction.channel_id != key[1]
                ):
                    await interaction.response.send_message(EXPIRED_TEXT, ephemeral=True)
                    return
                if selected not in {choice.value for choice in candidates}:
                    await interaction.response.defer()
                    self._suppress(message, "invalid_selection")
                    return
                # Keep the consumed selector visible to arriving messages until it settles.
                pending.consumed = True
                try:
                    view.complete()
                    await start_pick(interaction, selected)
                finally:
                    if self._pending.get(key) is pending:
                        del self._pending[key]
                    self._bursts.wake(pending)

        picking_agent = any(choice.agent is not None for choice in candidates)
        servers: list[tuple[str, str]] = []
        for choice in candidates:
            server_name = self._server_name(choice.tenant.external_id)
            if choice.agent is None:
                label = server_name
            else:
                label = choice.agent if show is False else f"{choice.agent} in {server_name}"
            servers.append((choice.value, label))

        def expire() -> None:
            if not pending.consumed:
                if self._pending.get(key) is pending:
                    del self._pending[key]
                self._bursts.wake(pending)

        view = ServerSelector(
            user_id=key[0],
            route_id=key[1],
            servers=servers,
            choose=choose,
            expire=expire,
            placeholder="Choose an agent" if picking_agent else "Choose a server",
        )
        pending.view = view
        try:
            sent = await message.channel.send(
                "Choose who to talk to for this private conversation."
                if picking_agent
                else "Choose a server for this private conversation.",
                view=view,
                allowed_mentions=discord.AllowedMentions.none(),
            )
        except BaseException:
            expire()
            view.complete()
            self._bursts.rekey(pending, key)
            raise
        pending.selector_id = sent.id
        view.message = sent
        return pending

    async def _start(
        self,
        message: discord.Message | _DmRequest,
        tenant: TenantRow,
        admission: Admission,
        *,
        expected_scope_id: str | None,
        remember_pick: bool = False,
        show: bool | None = True,
    ) -> DirectMessageRow | None:
        """Start the conversation in place of `expected_scope_id`, and `show` who answers it.

        `show` None when another server might answer them too: only if it does."""
        conversation = await start_cold_dm(
            self.bot.runtime.turn_deps,
            admission,
            tenant_id=tenant.id,
            workspace_id=tenant.external_id,
            route_key=str(message.channel.id),
            external_user_id=str(message.author.id),
            expected_scope_id=expected_scope_id,
            remember_pick=remember_pick,
        )
        if conversation is not None and show is None:
            await self._show_if_several(message, conversation, at=datetime.now(UTC))
        elif conversation is not None and show:
            try:
                await message.channel.send(
                    view=await self._identity_card(conversation),
                    allowed_mentions=discord.AllowedMentions.none(),
                )
            except Exception as exc:
                # The conversation has started: no card failure may undo it, its answer comes.
                log.warning("discord.dm.card_failed", error_type=type(exc).__name__)
        return conversation

    def _server_name(self, workspace_id: str) -> str:
        guild = self.bot.get_guild(int(workspace_id))
        return guild.name if guild else workspace_id

    async def _identity_card(
        self, conversation: DirectMessageRow, *, source_url: str | None = None
    ) -> discord.ui.LayoutView:
        """Who answers `conversation`: the agent bound to it, not the server's default."""
        sessions = self.bot.runtime.sessionmaker
        async with sessions() as session:
            binding = await get_binding(
                session,
                tenant_id=conversation.tenant_id,
                platform="discord",
                parent_channel_id=conversation.channel_id,
                thread_id=conversation.scope_id,
            )
        name = await agent_display_name(
            sessions,
            tenant_id=conversation.tenant_id,
            agent_id=binding.responder_ma_agent_id if binding is not None else None,
            fallback=binding.responder_name if binding is not None else "Daimon",
        )
        return identity_card(
            name, self._server_name(conversation.workspace_id), source_url=source_url
        )

    async def _usable_agents(self, tenant: TenantRow, user_id: int) -> tuple[DmAgent, ...]:
        """The agents of `tenant` this person may switch to.

        Empty when it refuses them or cannot be asked, without a word to them."""
        try:
            return (await self._access(tenant, user_id, choosing=True)).agents
        except _DM_FAILURES as exc:
            log.warning(
                "discord.dm.server_unchecked",
                tenant_id=str(tenant.id),
                causes=backend_refusal_causes(exc),
                error_type=type(exc).__name__,
            )
            return ()

    async def _has_another_server(self, user_id: int, tenant_id: uuid.UUID) -> bool:
        """Whether this person may DM agents of a server besides `tenant_id`, so that
        naming the server tells them anything; False when unsure."""
        try:
            for tenant in await list_tenants_by_platform(
                self.bot.runtime.sessionmaker, platform="discord"
            ):
                if tenant.id != tenant_id and await self._usable_agents(tenant, user_id):
                    return True
        except Exception as exc:
            log.warning("discord.dm.servers_uncounted", error_type=type(exc).__name__)
        return False

    async def _remind(self, message: discord.Message, conversation: DirectMessageRow) -> None:
        """Show someone with several servers who answers, when they are back after a while."""
        now = discord.utils.snowflake_time(message.id)
        previous = [
            discord.utils.snowflake_time(int(seen))
            for seen in conversation.recent_message_ids
            if seen.isdigit()  # queued work that went on by itself has a UUID
        ]
        if not reminder_due(previous, shown_at=conversation.card_shown_at, now=now):
            return
        await self._show_if_several(message, conversation, at=now)

    async def _show_if_several(
        self,
        message: discord.Message | _DmRequest,
        conversation: DirectMessageRow,
        *,
        at: datetime,
    ) -> None:
        """Show who answers if the person has another server too, above the reply.

        When asking takes over `_REMIND_SECONDS` the reply goes on without waiting, and the
        card follows once the servers have answered."""
        scope = conversation.scope_id
        if scope in self._cards_due:
            return
        self._cards_due[scope] = card = asyncio.create_task(
            self._ask_then_show(message, conversation, at=at)
        )
        card.add_done_callback(lambda _: self._cards_due.pop(scope, None))
        await asyncio.wait({card}, timeout=_REMIND_SECONDS)

    async def _ask_then_show(
        self,
        message: discord.Message | _DmRequest,
        conversation: DirectMessageRow,
        *,
        at: datetime,
    ) -> None:
        """Ask the other servers, then post the card unless the chat was replaced meanwhile.

        The check is recorded for everyone, so the servers are asked once a window."""
        try:
            several = await self._has_another_server(message.author.id, conversation.tenant_id)
            async with self.bot.runtime.sessionmaker.begin() as session:
                current = await mark_card_shown(session, conversation=conversation, at=at)
            if several and current:
                await message.channel.send(
                    view=await self._identity_card(conversation),
                    allowed_mentions=discord.AllowedMentions.none(),
                )
        except Exception as exc:
            log.warning("discord.dm.reminder_failed", error_type=type(exc).__name__)

    async def open_panel(self, interaction: discord.Interaction) -> None:
        """Answer a Change press, already deferred: the agents to switch to."""
        channel = interaction.channel
        if self._unloaded or self.bot.draining:
            text = _RESTARTING_NOTICE
        elif not isinstance(channel, discord.DMChannel):
            text = "This only works in your DMs with me."
        elif self._open_pick((interaction.user.id, channel.id)) is not None:
            text = _PICK_FIRST_NOTICE
        elif not self._claim_discovery(interaction.user.id):
            text = _TOO_FAST_NOTICE
        elif not (rows := await self._agent_rows(interaction, channel)):
            text = _NOBODY_NOTICE
        else:
            await interaction.edit_original_response(view=self._panel(interaction, rows))
            return
        await interaction.edit_original_response(view=notice_card(text))

    def _panel(self, opened: discord.Interaction, rows: list[AgentRow]) -> AgentPanel:
        return AgentPanel(
            rows,
            opened=opened,
            pick=self._pick,
            restart=partial(self._new_conversation, from_panel=True),
        )

    async def _agent_rows(
        self, interaction: discord.Interaction, channel: discord.DMChannel
    ) -> list[AgentRow]:
        """Every agent the person may switch to: this server first, then its default first."""
        sessions = self.bot.runtime.sessionmaker
        current = await self._conversation(
            _DmRequest(id=interaction.id, author=interaction.user, channel=channel)
        )
        binding = None
        if current is not None:
            async with sessions() as session:
                binding = await get_binding(
                    session,
                    tenant_id=current.tenant_id,
                    platform="discord",
                    parent_channel_id=current.channel_id,
                    thread_id=current.scope_id,
                )
        reachable = [
            (tenant, agents)
            for tenant in await list_tenants_by_platform(sessions, platform="discord")
            if (agents := await self._usable_agents(tenant, interaction.user.id))
        ]
        servers = {tenant.id for tenant, _ in reachable}
        if current is not None:
            servers.add(current.tenant_id)  # a switch may leave it, so the rows name theirs
        rows: list[tuple[tuple[bool, str, str, bool, str], AgentRow]] = []
        for tenant, agents in reachable:
            here = current is not None and current.tenant_id == tenant.id
            server = self._server_name(tenant.external_id)
            async with sessions() as session:
                default = await get_dm_agent_name(session, tenant_id=tenant.id)
            for agent in agents:
                name = await agent_display_name(
                    sessions, tenant_id=tenant.id, agent_id=agent.ma_agent_id, fallback=agent.name
                )
                row = AgentRow(
                    tenant_id=tenant.id,
                    agent=agent.name,
                    label=f"{name} in {server}" if len(servers) > 1 else name,
                    is_default=agent.name == default,
                    is_current=here
                    and binding is not None
                    and binding.responder_ma_agent_id == agent.ma_agent_id,
                )
                order = (
                    not here,
                    server.casefold(),
                    str(tenant.id),
                    not row.is_default,
                    name.casefold(),
                )
                rows.append((order, row))
        return [row for _, row in sorted(rows, key=lambda ranked: ranked[0])]

    async def _pick(self, interaction: discord.Interaction, row: AgentRow) -> None:
        """Switch to `row`, stopping the reply under way once the new agent is admitted.

        That reply's owner holds the conversation, so it makes the switch and asks the new
        agent (`_turns`); with no reply under way, or once it let go, the switch is made here.
        """
        await interaction.response.defer()

        async def close(text: str | None) -> None:
            with contextlib.suppress(discord.HTTPException):
                if text is None:
                    await interaction.delete_original_response()
                else:
                    await interaction.edit_original_response(view=notice_card(text))

        channel = interaction.channel
        if self._unloaded or self.bot.draining or not isinstance(channel, discord.DMChannel):
            await close(_RESTARTING_NOTICE)
            return
        request = _DmRequest(id=interaction.id, author=interaction.user, channel=channel)
        async with self.bot.runtime.sessionmaker() as session:
            tenant = await get_tenant(session, row.tenant_id)
        found = (
            _Eligibility()
            if tenant is None
            else await self._eligible(tenant, request, agent=row.agent, tell_failure=close)
        )
        if found.failed:
            return
        if found.unknown:
            await close(
                admission_refusal_message("membership_unavailable", self.bot.runtime.settings)
            )
            return
        if tenant is None or found.admission is None:
            await close(f"{row.label} can't answer your DMs right now.\n\n{_CHANGE_AGAIN}")
            return
        key = (interaction.user.id, channel.id)
        if self._open_pick(key) is not None:
            # Its messages wait for that choice: a switch here would leave them unanswered.
            await close(_PICK_FIRST_NOTICE)
            return
        replaced, stop = self._moves.get(key), self._stops.get(key)
        self._moves[key] = move = _Move(
            tenant,
            found.admission,
            found.remember,
            close,
            ask_again=replaced.ask_again
            if replaced is not None
            else stop is None or not stop.is_set(),
        )
        if stop is not None:
            stop.set()
        if replaced is not None:
            await replaced.close(None)  # picked again before the first switch was made
        try:
            async with self._lock(key):
                if self._moves.get(key) is move:
                    # A first message's selector may have opened meanwhile.
                    if self._open_pick(key) is not None:
                        await close(_PICK_FIRST_NOTICE)
                    else:
                        await self._make_move(request, self._moves.pop(key))
        finally:
            if self._moves.get(key) is move:
                del self._moves[key]

    async def _make_move(
        self, message: discord.Message | _DmRequest, move: _Move
    ) -> DirectMessageRow | None:
        """Start the conversation a pick asked for; None when it failed, as the panel says."""
        moved, text = None, None
        try:
            current = await self._conversation(message)
            moved = await self._start(
                message,
                move.tenant,
                move.admission,
                expected_scope_id=current.scope_id if current is not None else None,
                remember_pick=move.remember,
            )
            if moved is None:
                text = _MOVED_NOTICE
        except _DM_FAILURES as exc:
            log.warning(
                "discord.dm.switch_failed",
                causes=backend_refusal_causes(exc),
                error_type=type(exc).__name__,
            )
            text = _error_text(
                exc, f"Couldn't switch.\n\n{_CHANGE_AGAIN}", settings=self.bot.runtime.settings
            )
        await move.close(text)
        return moved

    async def _new_conversation(
        self, interaction: discord.Interaction, *, from_panel: bool = False
    ) -> bool:
        """Replace the current private conversation with an empty one in the same server.

        Access is checked as for a first DM, so the new scope gets a fresh session. The
        agent now answering stays while the person may use it; else routing decides.
        Returns whether the answer took the place of the panel it was pressed in.
        """
        channel = interaction.channel
        if not isinstance(channel, discord.DMChannel):
            await interaction.response.send_message("Run /new in your DMs with me.", ephemeral=True)
            return False
        key = (interaction.user.id, channel.id)
        if await self._busy(interaction, key):
            return False
        if from_panel:
            await interaction.response.defer()
        else:
            await interaction.response.defer(ephemeral=True, thinking=True)
        async with self._lock(key):
            view = await self._restart(interaction, channel, paid=from_panel)
        if view is None and from_panel:
            await interaction.delete_original_response()
        else:
            await interaction.edit_original_response(
                view=view or notice_card("Started a new conversation.")
            )
        return True

    async def _restart(
        self, interaction: discord.Interaction, channel: discord.DMChannel, *, paid: bool
    ) -> discord.ui.LayoutView | None:
        """Start the person's conversation over; what to show instead when it can't be.

        `paid` when opening the panel already counted as this attempt."""
        user_id = interaction.user.id
        request = _DmRequest(id=interaction.id, author=interaction.user, channel=channel)
        if self._open_pick((user_id, channel.id)) is not None:
            return notice_card(_PICK_FIRST_NOTICE)
        if self._unloaded or not (paid or self._claim_discovery(user_id)):
            return notice_card(_TOO_FAST_NOTICE)
        text = "Couldn't start a new conversation."
        try:
            current = await self._conversation(request)
            if current is None:
                return notice_card(
                    "There is no conversation to replace.\n\nSend a message to start one."
                )
            async with self.bot.runtime.sessionmaker() as session:
                tenant = await get_tenant(session, current.tenant_id)
                binding = await get_binding(
                    session,
                    tenant_id=current.tenant_id,
                    platform="discord",
                    parent_channel_id=current.channel_id,
                    thread_id=current.scope_id,
                )
            if tenant is None:
                self._suppress(request, "tenant_unavailable")
                return notice_card(text)
            found = await self._eligible(
                tenant, request, keep=binding.responder_ma_agent_id if binding else None
            )
            if found.unknown:
                text = admission_refusal_message(
                    "membership_unavailable", self.bot.runtime.settings
                )
            elif found.agents:
                # The agent they had is gone and nothing chooses another: they do.
                return self._panel(interaction, await self._agent_rows(interaction, channel))
            elif found.admission is not None:
                if await self._start(
                    request, tenant, found.admission, expected_scope_id=current.scope_id
                ):
                    return None
                text = "This conversation changed. Use its latest controls."
        except _DM_FAILURES as exc:
            log.warning(
                "discord.dm.restart_failed",
                causes=backend_refusal_causes(exc),
                error_type=type(exc).__name__,
            )
            text = _error_text(
                exc,
                "Couldn't start a new conversation. Please retry.",
                settings=self.bot.runtime.settings,
            )
        return notice_card(text)

    async def start_private_answer(
        self,
        user: discord.User | discord.Member,
        *,
        request_id: int,
        tenant_id: uuid.UUID,
        agent: str,
        question: str,
        started: Callable[[], Awaitable[None]],
    ) -> PrivateAnswerStart:
        """Ask `question` again as a new DM turn of `user`: a Private answer (C4).

        The new conversation has no source and no room history, and replaces the
        person's current DM conversation. Nothing is posted in the room. `started`
        runs once the conversation exists, before the turn; the turn then runs here,
        holding the conversation as a DM's own turn does. "dm_failed" when the DM
        cannot be opened: then no conversation is made. `request_id` (the press) is
        the turn's message id.
        """
        if self._unloaded or self.bot.draining:
            return "failed"
        try:
            channel = await user.create_dm()
        except discord.HTTPException:
            return "dm_failed"
        key = (user.id, channel.id)
        if self._lock(key).locked() or self._open_pick(key) is not None:
            return "busy"
        runtime = self.bot.runtime
        request = _DmRequest(id=request_id, author=user, channel=channel, content=question)
        with runtime.turn_deps.running_turns.track():
            async with self._lock(key):
                try:
                    async with runtime.sessionmaker() as session:
                        tenant = await get_tenant(session, tenant_id)
                        current = await get_conversation(
                            session,
                            platform="discord",
                            route_key=str(channel.id),
                            external_user_id=str(user.id),
                        )
                    if (
                        tenant is None
                        or not tenant_ready(tenant)
                        or not self.bot.allows_tenant(tenant)
                        or not env_dm_policy(
                            runtime.settings.direct_message_policies, tenant.id
                        ).allows(str(user.id))
                    ):
                        return "refused"
                    async with runtime.sessionmaker() as session:
                        policy = await load_dm_access_policy(session, tenant_id=tenant.id)
                    # The same access a DM turn checks, so a start is never a silent turn.
                    subject = await self._subject(tenant.id, user.id)
                    if subject.verified_membership is not True:
                        if membership_refusal(subject) == "membership_unavailable":
                            return "membership_unavailable"
                        return "refused"
                    if not authorize(policy, subject=subject, action=Action.START_TURN):
                        return "refused"
                    async with runtime.sessionmaker() as session:
                        standing = await requester_standing(
                            session,
                            tenant_id=tenant.id,
                            user_id=str(user.id),
                            is_dm=True,
                            event_role_ids=subject.role_ids,
                            resolver=runtime.turn_deps.membership_resolver,
                        )
                    admission = await admit_cold_dm(
                        runtime.turn_deps,
                        requester_org=standing,
                        tenant_id=tenant.id,
                        external_user_id=str(user.id),
                        channel_id=str(channel.id),
                        role=Role.ADMIN if subject.is_admin else Role.USER,
                        role_ids=subject.role_ids,
                        event_role_ids=subject.role_ids,
                        verified_membership=subject.verified_membership,
                        agent_name=agent,
                        dm_no_source=True,
                    )
                except AdmissionDenied as exc:
                    self._suppress(request, exc.reason)
                    if exc.reason == "membership_unavailable":
                        return exc.reason
                    return "refused"
                except _DM_FAILURES as exc:
                    log.warning(
                        "discord.dm.private_answer_failed",
                        causes=backend_refusal_causes(exc),
                        error_type=type(exc).__name__,
                    )
                    return "failed"
                guild = self.bot.get_guild(int(tenant.external_id))
                server_name = guild.name if guild else tenant.external_id
                shown = admission.display_name(admission.config.agent_name or admission.agent.name)
                try:
                    # First, so a closed DM makes no conversation.
                    await channel.send(
                        view=notice_card(
                            f"Private answer from {shown} in "
                            f"{server_name}.\n\nReply here to follow up.",
                        ),
                        allowed_mentions=discord.AllowedMentions.none(),
                    )
                except discord.HTTPException:
                    return "dm_failed"
                try:
                    conversation = await start_cold_dm(
                        runtime.turn_deps,
                        admission,
                        tenant_id=tenant.id,
                        workspace_id=tenant.external_id,
                        route_key=str(channel.id),
                        external_user_id=str(user.id),
                        expected_scope_id=current.scope_id if current else None,
                        private_answer=True,
                    )
                except _DM_FAILURES as exc:
                    log.warning(
                        "discord.dm.private_answer_failed",
                        causes=backend_refusal_causes(exc),
                        error_type=type(exc).__name__,
                    )
                    return "refused" if isinstance(exc, AdmissionDenied) else "failed"
                if conversation is None:
                    return "busy"  # another start replaced the conversation first
                await started()
                await self._turns(request, conversation, [])
        return "started"

    async def go_on(
        self, row: TaskContinuationRow, conversation: DirectMessageRow, seed: str
    ) -> None:
        """Go on with queued work of `conversation`'s person, as its next turn."""
        user_id = int(conversation.external_user_id)
        user = self.bot.get_user(user_id) or await self.bot.fetch_user(user_id)
        channel = await user.create_dm()
        request = _DmRequest(row.idempotency_key, user, channel, seed, continues=row)
        with self.bot.runtime.turn_deps.running_turns.track():
            async with self._lock((user.id, channel.id)):
                current = await self._conversation(request)
                if current is None or current.scope_id != conversation.scope_id:
                    self._suppress(request, "conversation_moved")
                    return
                await self._turn(request, current, ())

    @app_commands.command(name="new", description=DESCRIPTIONS["new"])
    # Listed in servers too, for threads where `thread_new` is on; elsewhere in a
    # server the handler refuses it.
    @app_commands.allowed_contexts(guilds=True, dms=True, private_channels=False)
    @require_registered_guild_or_dm
    async def new(self, interaction: discord.Interaction[commands.Bot]) -> None:
        channel = interaction.channel
        if isinstance(channel, discord.Thread) and await self._fresh_thread(interaction, channel):
            return
        await self._new_conversation(interaction)

    async def _fresh_thread(
        self, interaction: discord.Interaction[commands.Bot], thread: discord.Thread
    ) -> bool:
        """Start the caller's conversation in a thread Daimon started afresh, as Teams'
        `new` does; False where `thread_new` is off or the thread is someone else's."""
        runtime, me = self.bot.runtime, self.bot.user
        if me is None or thread.owner_id != me.id:
            return False
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(thread.guild.id))
        place = FeaturePlace.of(tenant_id, "discord", str(thread.parent_id), str(thread.id))
        if not (
            await place_feature(runtime.sessionmaker, runtime.settings, place, "thread_new")
        ).on:
            return False
        async with runtime.sessionmaker.begin() as session:
            principal = await find_platform_principal(
                session,
                tenant_id=tenant_id,
                platform="discord",
                external_id=str(interaction.user.id),
            )
            live = (
                await get_live_thread_session(
                    session,
                    tenant_id=tenant_id,
                    platform="discord",
                    thread_id=str(thread.id),
                    account_id=principal.account_id,
                )
                if principal is not None
                else None
            )
            if live is not None:
                await request_fresh_start(session, id=live.id, at=datetime.now(UTC))
        await interaction.response.send_message(
            view=notice_card(render_fresh_start("the agent")),
            ephemeral=True,
        )
        return True

    @app_commands.command(name="dm-settings", description=DESCRIPTIONS["dm_settings"])
    @app_commands.allowed_contexts(guilds=False, dms=True, private_channels=False)
    async def dm_settings(self, interaction: discord.Interaction[commands.Bot]) -> None:
        """Show who answers this DM, and Change."""
        channel = interaction.channel
        if not isinstance(channel, discord.DMChannel):
            await interaction.response.send_message(
                "Run /dm-settings in your DMs with me.", ephemeral=True
            )
            return
        await interaction.response.defer()
        current = await self._conversation(
            _DmRequest(id=interaction.id, author=interaction.user, channel=channel)
        )
        if current is None:
            await interaction.edit_original_response(
                view=notice_card("There is no conversation yet.\n\nSend a message to start one.")
            )
            return
        # Membership alone: a chat moved here by /dm-me goes on where routing would start none.
        subject = await self._subject(current.tenant_id, interaction.user.id)
        if subject.verified_membership is not True:
            await interaction.edit_original_response(view=change_card(_UNCHECKED_NOTICE))
            return
        await interaction.edit_original_response(
            view=await self._identity_card(current),
            allowed_mentions=discord.AllowedMentions.none(),
        )
        async with self.bot.runtime.sessionmaker.begin() as session:
            await mark_card_shown(session, conversation=current, at=datetime.now(UTC))

    @app_commands.command(name="dm-me", description=DESCRIPTIONS["dm_me"])
    @app_commands.guild_only()
    @require_registered_guild
    async def dm(
        self,
        interaction: discord.Interaction[commands.Bot],
        action: Literal["move", "enable", "disable", "agent", "clear-agent"] = "move",
        agent_name: str | None = None,
    ) -> None:
        await interaction.response.defer(ephemeral=True)
        guild = interaction.guild
        channel = interaction.channel
        if guild is None or not isinstance(channel, (discord.TextChannel, discord.Thread)):
            await interaction.followup.send(
                view=notice_card(
                    "You can't start a private conversation from here.\n\n"
                    "Run /dm-me in the channel you want to continue from."
                ),
                ephemeral=True,
            )
            return
        runtime = self.bot.runtime
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(guild.id))
        try:
            member = await guild.fetch_member(interaction.user.id)
            is_admin = await is_member_daimon_admin(
                member, runtime=self.bot.runtime, action=DelegatedAction.AGENT_SETTINGS
            )
            if action in {"enable", "disable", "agent", "clear-agent"}:
                permitted = (
                    is_member_guild_admin(member, guild_owner_id=guild.owner_id)
                    if action in {"enable", "disable"}
                    else is_admin
                )
                if not permitted:
                    await interaction.followup.send(
                        view=notice_card(
                            "Only a platform admin can turn Daimon DMs on or off here."
                        ),
                        ephemeral=True,
                    )
                    return
                if action == "agent" and not agent_name:
                    raise DaimonError("Choose a tenant-owned agent name.")
                async with runtime.sessionmaker.begin() as session:
                    principal = await get_or_create_platform_principal(
                        session,
                        tenant_id=tenant_id,
                        platform="discord",
                        external_id=str(member.id),
                    )
                    if action in {"agent", "clear-agent"}:
                        agents = await list_dm_agents(
                            session,
                            tenant_id=tenant_id,
                            anthropic=runtime.turn_deps.anthropic,
                            records=runtime.turn_deps.sessionmaker,
                        )
                        # The one writer `daimon dm default` and the web app use: the
                        # name is checked against the server's agents and audited.
                        await set_default(
                            session,
                            DmActor(tenant_id, principal.account_id, datetime.now(UTC)),
                            agents,
                            agent_name if action == "agent" else None,
                        )
                    else:
                        await set_dms(
                            session,
                            tenant_id=tenant_id,
                            subject=Subject(is_admin=True, platform_user_id=str(member.id)),
                            platform="discord",
                            enabled=action == "enable",
                            account_id=principal.account_id,
                        )
                if action in {"agent", "clear-agent"}:
                    await interaction.followup.send(
                        view=notice_card("DM default agent updated."), ephemeral=True
                    )
                    return
                await interaction.followup.send(
                    view=notice_card(
                        "Daimon DMs are on for this server."
                        if action == "enable"
                        else "Daimon DMs are off for this server.",
                    ),
                    ephemeral=True,
                )
                return
            await require_dm_enabled(runtime.turn_deps, tenant_id=tenant_id)
            permissions = channel.permissions_for(member)
            if not permissions.view_channel or not permissions.read_message_history:
                raise DaimonError("You need access to this channel's history to move it to DMs.")
            parent_id = channel.parent_id if isinstance(channel, discord.Thread) else channel.id
            source_channel_id = str(parent_id or channel.id)
            async with runtime.sessionmaker() as session:
                mode = await audience_mode(session, FeaturePlace(tenant_id, "discord"))
                standing = await requester_standing(
                    session,
                    tenant_id=tenant_id,
                    user_id=str(member.id),
                    channel_id=source_channel_id,
                    is_dm=True,
                    event_role_ids=member_role_ids(member),
                    resolver=runtime.turn_deps.membership_resolver,
                    mode=mode,
                )
                # A contained room (an unknown one too) does not move to a DM. Reads only
                # in this session: the wait for a republish may commit it.
                room = (
                    await settled_audience(
                        session,
                        tenant_id=tenant_id,
                        platform="discord",
                        channel_id=source_channel_id,
                        thread_id=str(channel.id) if isinstance(channel, discord.Thread) else None,
                        mode=mode,
                        wait=True,
                    )
                    if mode != "off"
                    else None
                )
            if room is not None and room.source == "facts" and room.contained:
                raise DaimonError(
                    "This room has people outside the team, so it can't move to a DM."
                )
            if room is not None and room.shadow is not None and room.shadow.contained:
                log_shadow(
                    "dm_refused",
                    tenant_id=tenant_id,
                    channel_id=source_channel_id,
                    agent=None,
                    reason="room_contained",
                )
            admission = await admit(
                runtime.turn_deps,
                event_role_ids=tuple(member_role_ids(member)),
                origin="chat",
                tenant_id=tenant_id,
                requester_org=standing,
                platform="discord",
                external_user_id=str(member.id),
                channel_id=source_channel_id,
                thread_id=str(channel.id) if isinstance(channel, discord.Thread) else None,
                role=Role.ADMIN if is_admin else Role.USER,
                is_dm=True,
                dm_source_channel_id=source_channel_id,
                now=datetime.now(UTC),
            )
            require_unsealed_source(admission)
            messages = [message async for message in channel.history(limit=12)]
            context = [
                TranscriptTurn(
                    role="agent"
                    if self.bot.user is not None and message.author.id == self.bot.user.id
                    else "user",
                    text=f"{message.author.display_name}: {message.content}",
                )
                for message in reversed(messages)
                # System notices (thread created, pins, joins) are not the
                # conversation, and a thread-created notice names the thread.
                if message.content and message.type in _CONVERSATION_TYPES
            ]
            dm_channel = await member.create_dm()
            source_url = f"https://discord.com/channels/{guild.id}/{channel.id}"
            moved = await start_dm(
                runtime.turn_deps,
                admission,
                tenant_id=tenant_id,
                platform="discord",
                workspace_id=str(guild.id),
                route_key=str(dm_channel.id),
                channel_id=str(dm_channel.id),
                external_user_id=str(member.id),
                source_url=source_url,
                source_channel_id=source_channel_id,
                source_thread_id=str(channel.id) if isinstance(channel, discord.Thread) else None,
                context=context,
            )
            named = await self._has_another_server(member.id, tenant_id)
            await dm_channel.send(
                view=await self._identity_card(moved, source_url=source_url)
                if named
                else notice_card(
                    f"Continuing from {source_url}.\n\nSend your next message here. "
                    "To start a new private conversation, run /dm-me in a channel.",
                ),
                allowed_mentions=discord.AllowedMentions.none(),
            )
            await interaction.followup.send(view=notice_card("Ready in your DMs."), ephemeral=True)
        except _DM_FAILURES as exc:
            log.warning(
                "discord.dm.move_failed",
                causes=backend_refusal_causes(exc),
                error_type=type(exc).__name__,
            )
            message = _error_text(
                exc,
                "Couldn't open the conversation. Check that your DMs are open and retry.",
                settings=self.bot.runtime.settings,
            )
            await interaction.followup.send(view=notice_card(message), ephemeral=True)

    @commands.Cog.listener()
    async def on_drain(self) -> None:
        """The process is stopping: answer what is held without waiting for more."""
        self._bursts.stop()

    @commands.Cog.listener()
    async def on_message(self, message: discord.Message) -> None:
        if (
            self._unloaded
            or self.bot.draining
            or message.author.bot
            or not isinstance(message.channel, discord.DMChannel)
        ):
            return
        key = (message.author.id, message.channel.id)
        pending = self._open_pick(key)
        # A reply to a workflow's ask answers it, before any conversation starts.
        tenants = tuple(
            derive_tenant_uuid(platform="discord", workspace_id=str(g.id))
            for g in message.author.mutual_guilds
        )
        if await claim_message(self.bot.runtime, message, tenants):
            return
        if pending is None:
            pending = self._open_pick(key)
        # A workflow lookup can outlast the pick. Such a message still belongs to
        # that picker, but it no longer joins a burst.
        burst_key: object = key
        if pending is not None:
            burst_key = pending if self._open_pick(key) is pending else object()
        if (burst := self._bursts.join(burst_key, message)) is not None:
            # The turn waiting or running here answers this message too; a running one
            # may take it at once, files and all (`daimon.core.turn.steering`).
            if burst.answer_identity is not None:
                from daimon.core.stores.answering import current_answer_name

                tenant_id, scope_id, _ = burst.answer_identity

                async def answer_name() -> str | None:
                    return await current_answer_name(
                        self.bot.runtime.sessionmaker,
                        tenant_id=tenant_id,
                        platform="discord",
                        channel_id=str(message.channel.id),
                        thread_id=scope_id,
                        user_id=str(message.author.id),
                        default=self.bot.runtime.deployment_default,
                    )

                await burst.offer_for_answer(
                    str(message.author.id),
                    message,
                    answer_name,
                    partial(attached, message) if message.attachments else None,
                )
            await burst.mark(message, self._react)
            return
        # The whole accepted DM -- slot wait, preparation, the pick, the turn and its
        # reply -- is in progress for the shutdown drain, not only the turn.
        with self.bot.runtime.turn_deps.running_turns.track():
            burst = self._bursts.open(burst_key, message)
            found: DirectMessageRow | None = None
            fresh = False
            selected_scope: str | Literal[False] | None = None
            try:
                if pending is None:
                    async with self._lock(key):
                        found = await self._conversation(message)
                        fresh = found is None
                        if fresh and self._open_pick(key) is None:
                            opened = await self._open(message)
                            if isinstance(opened, _PendingSelection):
                                pending = burst_key = opened
                            else:
                                found = opened
                if pending is not None:
                    pending.waiting = True
                    try:
                        selected_scope = await burst.hold(
                            partial(self._settled, key, pending), self._react, SELECTION_SECONDS
                        )
                    finally:
                        pending.waiting = False
                    if burst.stopped:
                        return  # The drain reports what was held.
                if found is not None or selected_scope:
                    async with self._lock(key):
                        if pending is not None:
                            found = await self._conversation(message)
                            if found is not None and found.scope_id != selected_scope:
                                found = None
                        if found is not None:
                            tenant_id = found.tenant_id
                            seconds = 0.0
                            if not fresh:
                                seconds = await debounce_seconds(
                                    self.bot.runtime.sessionmaker,
                                    self.bot.runtime.settings,
                                    found.tenant_id,
                                    "discord",
                                )
                            scope_id: str | None = found.scope_id

                            async def answer(group: list[discord.Message]) -> None:
                                nonlocal scope_id
                                scope_id = await self._answer(
                                    group,
                                    scope_id,
                                    tenant_id,
                                    burst=burst,
                                    # A pick's messages go nowhere a move did not take them.
                                    follow=pending is None,
                                )

                            if pending is not None and self._bursts.rekey(
                                burst_key, key, replace_existing=False
                            ):
                                burst_key = key
                            await burst.answer(seconds, self._react, answer)
                            return
                await self._bursts.end(burst_key, burst)
                if pending is not None and pending.consumed:
                    await self._tell_dropped(
                        message,
                        reason="pick_failed",
                        tenant_id=None,
                        notice=pending.drop_notice,
                    )
            finally:
                # An error no turn handled, or a cancellation: nothing left goes unheard.
                if left := await self._bursts.end(burst_key, burst):
                    await self._tell_dropped(
                        left[0],
                        reason="burst_interrupted",
                        tenant_id=found.tenant_id if found is not None else None,
                        notice=pending.drop_notice if pending is not None else _DROPPED_NOTICE,
                    )

    async def _open(self, message: discord.Message) -> DirectMessageRow | _PendingSelection | None:
        """Open a first chat or offer a picker. Return None if discovery refused it."""
        tried: list[uuid.UUID] = []
        try:
            return await self._discover(message, tried=tried)
        except _DM_FAILURES as exc:
            tenant_id = tried[-1] if tried else None
            log.warning(
                "discord.dm.discovery_failed",
                tenant_id=str(tenant_id) if tenant_id is not None else None,
                causes=backend_refusal_causes(exc),
                error_type=type(exc).__name__,
                user_id=str(message.author.id),
                reason="discovery_unavailable",
            )
            with contextlib.suppress(discord.HTTPException):
                await message.channel.send(
                    _DISCOVERY_FAILURE_NOTICE, allowed_mentions=discord.AllowedMentions.none()
                )
            await self._report(tenant_id, "discovery", message)
            return None

    def _open_pick(self, key: tuple[int, int]) -> _PendingSelection | None:
        pending = self._pending.get(key)
        if pending is not None and (pending.consumed or monotonic() < pending.expires_at):
            return pending
        return None

    async def _settled(
        self, key: tuple[int, int], pending: _PendingSelection
    ) -> str | Literal[False] | None:
        """Return this pick's scope, False on failure, or None while it can still finish."""
        if self._open_pick(key) is pending:
            return None
        return pending.started_scope_id or False

    async def _conversation(self, message: discord.Message | _DmRequest) -> DirectMessageRow | None:
        async with self.bot.runtime.sessionmaker() as session:
            return await get_conversation(
                session,
                platform="discord",
                route_key=str(message.channel.id),
                external_user_id=str(message.author.id),
            )

    async def _react(self, message: discord.Message, on: bool) -> None:
        """Put the mark that says a message is held on, or take it off."""
        with contextlib.suppress(discord.HTTPException):
            if on:
                await message.add_reaction(_SEEN_REACTION)
            elif self.bot.user is not None:
                await message.remove_reaction(_SEEN_REACTION, self.bot.user)

    async def _answer(
        self,
        group: list[discord.Message],
        scope_id: str | None,
        tenant_id: uuid.UUID,
        *,
        burst: DmBurst[discord.Message],
        follow: bool,
    ) -> str | None:
        """One turn for `group`, sent into `scope_id`; the conversation the next one goes to."""
        first = group[0]
        try:
            return await self._reply(group, expected_scope_id=scope_id, burst=burst, follow=follow)
        except _DM_FAILURES as exc:
            log.warning(
                "discord.dm.reply_failed",
                tenant_id=str(tenant_id),
                causes=backend_refusal_causes(exc),
                error_type=type(exc).__name__,
                user_id=str(first.author.id),
            )
            with contextlib.suppress(discord.HTTPException):
                await first.channel.send(
                    _DISCOVERY_FAILURE_NOTICE, allowed_mentions=discord.AllowedMentions.none()
                )
            await self._report(tenant_id, "reply", first)
            return scope_id

    async def _report(
        self,
        tenant_id: uuid.UUID | None,
        reason: DmStage | Literal["queue_full"],
        message: discord.Message | _DmRequest,
    ) -> None:
        """Record a DM failure as an issue, with its person and agent; the caller logs."""
        await report_dm_issue(
            self.bot.runtime.sessionmaker,
            tenant_id,
            reason,
            platform="discord",
            route_key=str(message.channel.id),
            user_id=str(message.author.id),
        )

    async def _tell_dropped(
        self,
        message: discord.Message | _DmRequest,
        *,
        reason: str,
        tenant_id: uuid.UUID | None,
        notice: str = _DROPPED_NOTICE,
    ) -> None:
        """Tell the person messages taken in for a turn that will not run were not sent.

        A deploy stopping the process is not an issue, and an interrupted burst only
        warns: the error that interrupted it is reported where it happened.
        A failed pick only needs a notice."""
        stopping = is_shutting_down()
        (log.info if stopping else log.warning)(
            "discord.dm.dropped_on_stop" if stopping else "discord.dm.dropped",
            tenant_id=str(tenant_id) if tenant_id is not None else None,
            reason="process_stopping" if stopping else reason,
        )
        with contextlib.suppress(discord.HTTPException):
            await message.channel.send(
                view=notice_card(notice),
                allowed_mentions=discord.AllowedMentions.none(),
            )
        if not stopping and reason not in ("burst_interrupted", "pick_failed", "switch_failed"):
            await self._report(tenant_id, "dropped", message)

    async def _explain_no_private_chat(
        self,
        message: discord.Message | _DmRequest,
        *,
        dms_on: bool | None,
        permission: bool = False,
    ) -> None:
        """Answer a DM that has no conversation to continue, once per person per process.

        `permission` is set when a server the person verifiably belongs to refused
        them for lack of access; they are told so instead of being sent to /dm-me.
        """
        person = str(message.author.id)
        if not self._cold_dm_notices.first_time(person):
            return
        text = (
            dm_permission_text("discord") if permission else cold_dm_text("discord", dms_on=dms_on)
        )
        try:
            await message.channel.send(view=notice_card(text))
        except discord.HTTPException as exc:
            self._cold_dm_notices.forget(person)
            log.warning("discord.dm.cold_notice_failed", error_type=type(exc).__name__)

    def _turn_card(
        self,
        message: discord.Message | _DmRequest,
        conversation: DirectMessageRow,
        cards: list[DiscordTurnLifecycle],
        feedback: list[DiscordTurnLifecycle],
    ) -> DmTurnCard:
        """Build the same progress card a thread gets, gated like a DM answer.

        Every write to the card first rechecks what delivering the answer checks:
        the recipient policy, then `require_dm_delivery` against the admitted
        grant. One proved refusal closes the card for the rest of the turn, so
        someone who loses access mid-turn sees no more of it. A failed membership
        lookup proves nothing: the write goes ahead if the previous check (or the
        admission) verified the person, and is refused otherwise, with the next
        write checking again. `conversation` is the claimed one, so a later claim
        closes the card too.
        """
        runtime = self.bot.runtime
        channel = message.channel
        person = str(message.author.id)
        key = (message.author.id, channel.id)

        def build(admission: Admission, cancel: asyncio.Event) -> DiscordTurnLifecycle:
            grant = admission.grant
            verified = True
            if (waiting := self._stops.get(key)) is not None and waiting.is_set():
                cancel.set()  # a pick came before there was a turn to stop
            self._stops[key] = cancel

            async def still_allowed() -> None:
                nonlocal verified
                policy = env_dm_policy(
                    runtime.settings.direct_message_policies, conversation.tenant_id
                )
                if grant is None or not policy.allows(person):
                    self._suppress(message, "delivery_recipient_revoked")
                    raise AdmissionDenied(reason="invoker_not_allowed")
                try:
                    await require_dm_delivery(
                        runtime.turn_deps,
                        DirectMessageReply(text="", conversation=conversation, grant=grant),
                    )
                except DirectMessageMembershipUnknown:
                    log.info(
                        "discord.dm.delivery_membership_unknown",
                        user_id=person,
                        route_key=str(channel.id),
                        allowed=verified,
                    )
                    if not verified:
                        raise
                    verified = False
                    return
                except DirectMessageAccessRevoked as exc:
                    await self._suppress_revoked(message, exc)
                    raise AdmissionDenied(reason="invoker_not_allowed") from exc
                verified = True

            async def edit(sent: discord.Message, **kwargs: Any) -> discord.Message | None:  # noqa: ANN401
                # A plain message edit has no replacement post to allow or refuse.
                kwargs.pop("_allow_replacement", None)
                return await sent.edit(**kwargs)

            async def delete(sent: discord.Message) -> None:
                # The answer is posted below its card, which then goes.
                await sent.delete()

            pings = admission.shown("dm_completion_pings") and admission.shown("completion_pings")
            trigger = message if isinstance(message, discord.Message) else None
            card = DiscordTurnLifecycle(
                send=channel.send,
                edit=edit,
                delete=delete,
                agent_name=admission.display_name(admission.agent.name),
                model_id=shown_model(admission).id,
                markup=runtime.turn_deps.markup,
                cancel_view=CancelView(allowed_user_id=message.author.id, cancel=cancel),
                requester_id=message.author.id,
                requester_is_admin=admission.is_admin,
                in_dm=True,
                # The same reactions as a thread turn: this turn's own working mark, ✅ and
                # the model and effort emoji on the message it answers.
                trigger_message=trigger,
                stopped_for_switch=partial(self._switching, key),
                acknowledgment_managed=True,
                model_marks_for=partial(
                    self.bot.turn_model_marks,
                    admission,
                    tenant_id=conversation.tenant_id,
                    thread_id=conversation.scope_id,
                ),
                conversation_id=conversation.scope_id,
                notify_on_completion=pings,
                render_tables=admission.shown("table_rendering"),
                status_reactions=admission.shown("status_reactions"),
                post_pre_tool_text=admission.shown("pre_tool_messages"),
                card_timer=admission.shown("card_timer"),
                answer_message_cap=admission.answer_message_cap,
                sessionmaker=runtime.sessionmaker,
                tenant_id=conversation.tenant_id,
                budget_channel_id=admission.budget_channel_id,
                alert_webhook_url=runtime.settings.ops.alert_webhook_url,
            )
            card.set_output_authorization(OutputAuthorization(still_allowed))
            cards.append(card)
            if admission.shown("message_feedback"):
                feedback.append(card)
            return card

        return build

    def _switching(self, key: tuple[int, int]) -> bool:
        """Whether a pick, not the person's Stop, is what stops the reply under way."""
        move = self._moves.get(key)
        return move is not None and move.ask_again

    async def _suppress_revoked(
        self, message: discord.Message | _DmRequest, exc: DirectMessageAccessRevoked
    ) -> None:
        self._suppress(message, exc.reason)
        if exc.reason == "source_sealed":
            with contextlib.suppress(discord.HTTPException):
                await message.channel.send(
                    view=notice_card(SEALED_SINCE_MESSAGE),
                    allowed_mentions=discord.AllowedMentions.none(),
                )

    def _deliver_files(
        self,
        message: discord.Message | _DmRequest,
        reply: DirectMessageReply,
        card: DiscordTurnLifecycle | None,
    ) -> None:
        """Send the turn's saved files to the DM, rechecking access before each one."""
        assert isinstance(message.channel, discord.DMChannel)
        outputs = reply.outputs
        if outputs is None:
            return
        runtime = self.bot.runtime
        person = str(message.author.id)

        async def may_post() -> bool:
            policy = env_dm_policy(
                runtime.settings.direct_message_policies, reply.conversation.tenant_id
            )
            if not policy.allows(person):
                self._suppress(message, "delivery_recipient_revoked")
                return False
            try:
                await require_dm_delivery(runtime.turn_deps, reply)
            except DirectMessageAccessRevoked as exc:
                await self._suppress_revoked(message, exc)
                return False
            return True

        self.bot.schedule_dm_output_sweep(
            message.channel,
            outputs,
            may_post=may_post,
            lifecycle=card,
            owner=SweepOwner(reply.conversation.tenant_id, reply.grant.human_invocation),
        )

    async def _reply(
        self,
        group: list[discord.Message],
        *,
        expected_scope_id: str | None,
        burst: DmBurst[discord.Message],
        follow: bool,
    ) -> str | None:
        """Answer the held `group` in one turn, in `expected_scope_id`.

        The conversation the next group goes to: the one that answered or, to `follow`, one
        that replaced `expected_scope_id` meanwhile.
        """
        message = group[0]
        conversation = await self._conversation(message)
        if conversation is None or conversation.scope_id != expected_scope_id:
            # Messages sent before /dm-me moved the conversation.
            self._suppress(message, "conversation_moved")
            await self._tell_dropped(
                message,
                reason="conversation_moved",
                tenant_id=conversation.tenant_id if conversation is not None else None,
            )
            if not follow:
                return expected_scope_id
            return None if conversation is None else conversation.scope_id
        return (await self._turns(message, conversation, group, burst=burst)).scope_id

    async def _turns(
        self,
        message: discord.Message | _DmRequest,
        conversation: DirectMessageRow,
        group: list[discord.Message],
        *,
        burst: DmBurst[discord.Message] | None = None,
    ) -> DirectMessageRow:
        """Answer `message`, the first of `group`: with the agent picked meanwhile, if any.

        A pick stops the reply under way (`_pick`), so this makes the switch and asks the new
        agent the same messages; a reply that finished first stands. The conversation that
        answered. Call with the conversation's lock held.
        """
        key = (message.author.id, message.channel.id)
        stopped = False
        while True:
            if (move := self._moves.pop(key, None)) is not None:
                moved = await self._make_move(message, move)
                if moved is None and stopped:
                    await self._tell_dropped(
                        message, reason="switch_failed", tenant_id=conversation.tenant_id
                    )
                    return conversation
                conversation = moved or conversation
            answered = await self._turn(
                message,
                conversation,
                tuple(group),
                on_interrupted=None if burst is None else partial(burst.discard_started, group),
                on_admitted=(
                    None
                    if burst is None
                    else lambda name, conversation=conversation: setattr(
                        burst,
                        "answer_identity",
                        (conversation.tenant_id, conversation.scope_id, name),
                    )
                ),
            )
            move = self._moves.get(key)
            if answered or move is None or not move.ask_again:
                return conversation
            if burst is not None:
                await burst.ask_again(group)
            stopped = True

    async def _turn(
        self,
        message: discord.Message | _DmRequest,
        conversation: DirectMessageRow,
        batch: tuple[discord.Message, ...],
        *,
        on_interrupted: Callable[[], None] | None = None,
        on_admitted: Callable[[str], None] | None = None,
    ) -> bool:
        """Run one turn; False when it ended without an answer."""
        assert isinstance(message.channel, discord.DMChannel), "a DM turn runs in a DM"
        runtime = self.bot.runtime
        cards: list[DiscordTurnLifecycle] = []
        feedback: list[DiscordTurnLifecycle] = []
        key = (message.author.id, message.channel.id)
        self._stops[key] = stop = asyncio.Event()  # the wait's; the card has the turn's own
        if key in self._moves:
            stop.set()
        try:
            subject = await self._subject(conversation.tenant_id, message.author.id)
            async with runtime.sessionmaker() as session:
                tenant = await get_tenant(session, conversation.tenant_id)
                policy = await load_dm_access_policy(session, tenant_id=conversation.tenant_id)
                enabled = await dm_enabled(session, tenant_id=conversation.tenant_id)
            recipient_policy = env_dm_policy(
                runtime.settings.direct_message_policies, conversation.tenant_id
            )
            if (
                not enabled
                or not tenant_ready(tenant)
                or not self.bot.allows_tenant(tenant)
                or not recipient_policy.allows(str(message.author.id))
            ):
                self._suppress(message, "active_access_revoked")
                return False
            refusal = membership_refusal(subject)
            if refusal == "membership_unavailable":
                raise AdmissionDenied(reason=refusal)
            if subject.verified_membership is not True or not authorize(
                policy, subject=subject, action=Action.START_TURN
            ):
                self._suppress(message, "active_access_revoked")
                return False
            role = Role.ADMIN if subject.is_admin else Role.USER
            # The stand-in after a server pick has no content, files or snapshots; a
            # Private answer's stand-in carries the question it asks again.
            messages = batch or (() if isinstance(message, _DmRequest) else (message,))
            text = compose_queued_content(list(messages)) if messages else message.content
            files = [a for held in messages for a in _attachments(held)]
            forwards = forwarded_names(messages)
            if not (text.strip() or files or forwarded_lines(messages)):
                await message.channel.send(view=notice_card(_EMPTY_NOTICE))
                return True
            if isinstance(message, discord.Message):
                await self._remind(message, conversation)
            # A DM has no card: over the cap it waits under the typing
            # indicator. Only the process-wide cap applies, as before; a
            # tenant's DMs share their own round-robin lane, apart from the
            # server's per-tenant cap.
            ticket = self.bot.turn_queue.admit(
                uuid.uuid5(conversation.tenant_id, "dm"),
                cap=_DM_LANE_CAP,
                tenant_id=str(conversation.tenant_id),
                lane="dm",
                channel_id=str(message.channel.id),
            )
            if ticket is None:
                log.warning(
                    "turn.shed",
                    tenant_id=str(conversation.tenant_id),
                    path="dm",
                    reason="queue_full",
                )
                try:
                    await message.channel.send(
                        view=notice_card(GLOBAL_CAP_NOTICE),
                        allowed_mentions=discord.AllowedMentions.none(),
                    )
                finally:
                    await self._report(conversation.tenant_id, "queue_full", message)
                return False
            working: str | None = None
            if isinstance(message, discord.Message):
                working = await self.bot.working_mark(message, conversation.tenant_id)
                if working == _SEEN_REACTION:
                    # A held message already shows 👀 while it is answered (DmBurst).
                    working = None
                else:
                    with contextlib.suppress(discord.HTTPException):
                        await message.add_reaction(working)
            try:
                async with message.channel.typing():
                    waited = await ticket.wait(stop)
                    if waited == "cancelled":
                        return False
                    if waited != "started":
                        await message.channel.send(
                            view=notice_card(QUEUE_TIMED_OUT_TEXT),
                            allowed_mentions=discord.AllowedMentions.none(),
                        )
                        return False
                    discord_settings = runtime.settings.discord
                    prefix, image_blocks = await prepare_attachments(files)
                    context = await input_context(
                        message.channel,
                        messages,
                        bot_user_id=self.bot.user.id if self.bot.user else None,
                        bot_display_name=(
                            discord_settings.bot_display_name if discord_settings else "daimon"
                        ),
                    )

                    async def reseed_prefix(
                        messages: Sequence[discord.Message] = messages,
                        channel: discord.abc.Messageable = message.channel,
                        prefix: str = prefix,
                    ) -> str:
                        # No link to an oversized image: it may be what ended the session.
                        again = await input_context(
                            channel,
                            messages,
                            bot_user_id=self.bot.user.id if self.bot.user else None,
                            bot_display_name=(
                                discord_settings.bot_display_name if discord_settings else "daimon"
                            ),
                            omit_oversized_image_urls=True,
                        )
                        return "\n".join(part for part in (again, prefix) if part)

                    async with runtime.sessionmaker() as session:
                        standing = await requester_standing(
                            session,
                            tenant_id=conversation.tenant_id,
                            user_id=str(message.author.id),
                            is_dm=True,
                            event_role_ids=subject.role_ids,
                            resolver=runtime.turn_deps.membership_resolver,
                        )

                    def card_for(claimed: DirectMessageRow) -> DmTurnCard:
                        return self._turn_card(message, claimed, cards, feedback)

                    async def admitted_agent(name: str) -> None:
                        if on_admitted is not None:
                            on_admitted(name)

                    reply = await reply_to_dm_result(
                        runtime.turn_deps,
                        requester_org=standing,
                        platform="discord",
                        route_key=str(message.channel.id),
                        external_user_id=str(message.author.id),
                        message_id=str(message.id),
                        merged_message_ids=tuple(str(held.id) for held in messages[1:]),
                        expected_scope_id=conversation.scope_id,
                        text=text,
                        prefix="\n".join(part for part in (context, prefix) if part),
                        reseed_prefix=reseed_prefix,
                        image_blocks=image_blocks,
                        video_attachments=video_attachments(files),
                        workspace_files=workspace_files(files),
                        history_notes=[
                            *(f"[attachment: {a.filename}]" for a in files),
                            *(f"[attachment: {name}]" for name in forwards),
                            *(["[forwarded message]"] if forwarded_lines(messages) else []),
                        ],
                        role=role,
                        role_ids=subject.role_ids,
                        verified_membership=subject.verified_membership,
                        on_agent=admitted_agent,
                        confirmation_for=lambda admission: discord_confirmation_hook(
                            message.channel,
                            runtime=runtime,
                            tenant_id=conversation.tenant_id,
                            account_id=admission.account_id,
                            admission=admission,
                        ),
                        approval_host_for=lambda _claimed, channel=message.channel: (
                            self.bot.write_host(channel)
                        ),
                        card_for=card_for,
                        platform_channel_id=str(message.channel.id),
                        continues=(message.continues if isinstance(message, _DmRequest) else None),
                    )
            finally:
                ticket.release()
                if working is not None and isinstance(message, discord.Message):
                    # With status reactions the card has put ✅ in its place.
                    await remove_own_reaction(message, working)
            if cards and cards[-1].model_marked:
                async with runtime.sessionmaker.begin() as session:
                    await record_model_marks(
                        session,
                        tenant_id=conversation.tenant_id,
                        platform="discord",
                        thread_id=conversation.scope_id,
                        marks=cards[-1].model_marks,
                    )
            last = cards[-1] if cards else None
            if last in feedback and last.was_answered and last.feedback_message_id is not None:
                await seed_feedback_reactions(
                    message.channel, message_id=last.feedback_message_id, escalate=False
                )
            posted = False
            if reply is not None and not (cards and (cards[-1].was_answered or cards[-1].ended)):
                # The card shows the outcome unless a recovery replaced it; then the text goes here.
                answer = reply.text
                for start in range(0, len(answer), 1900):
                    # Each transport await is another opportunity for revocation.
                    await require_dm_delivery(runtime.turn_deps, reply)
                    if not env_admits(
                        runtime.settings.direct_message_policies,
                        conversation.tenant_id,
                        str(message.author.id),
                    ):
                        self._suppress(message, "delivery_recipient_revoked")
                        return False
                    await message.channel.send(
                        answer[start : start + 1900],
                        allowed_mentions=discord.AllowedMentions.none(),
                    )
                    posted = True
            if reply is None:
                return True  # already answered
            self._deliver_files(message, reply, cards[-1] if cards else None)
            # Stopped, unless the answer came before the stop took effect.
            return not self._stops[key].is_set() or posted or bool(cards and cards[-1].was_answered)
        except asyncio.CancelledError:
            if runtime.turn_deps.running_turns.is_drain_cancel():
                card = cards[-1] if cards else None
                if card is not None and (card.message_ref is not None or card.ended):
                    if on_interrupted is not None:
                        on_interrupted()
                    card.close_after_restart()
                elif on_interrupted is None:
                    await self._tell_dropped(
                        message, reason="burst_interrupted", tenant_id=conversation.tenant_id
                    )
            raise
        except _DM_FAILURES as exc:
            if isinstance(exc, AdmissionDenied) and exc.reason == "membership_unavailable":
                current = cards[-1] if cards else None
                if current is not None and current.ended:
                    return False
                text = admission_refusal_message(exc.reason, runtime.settings, in_dm=True)
                with contextlib.suppress(discord.HTTPException):
                    if current is not None and current.message_ref is not None:
                        await current.end_card(text)
                    else:
                        await message.channel.send(
                            view=notice_card(text),
                            allowed_mentions=discord.AllowedMentions.none(),
                        )
                return False
            log_anthropic_overload(
                exc,
                tenant_id=conversation.tenant_id,
                path="dm",
                alert_webhook_url=self.bot.runtime.settings.ops.alert_webhook_url,
            )
            log.warning(
                "discord.dm.turn_failed",
                tenant_id=str(conversation.tenant_id),
                causes=backend_refusal_causes(exc),
                error_type=type(exc).__name__,
            )
            if isinstance(exc, DirectMessageAccessRevoked):
                await self._suppress_revoked(message, exc)
                return False
            if isinstance(exc, AdmissionDenied) and exc.reason in _ACCESS_DENIALS:
                self._suppress(message, exc.reason)
                return False
            if cards and cards[-1].ended:
                return False  # the card already shows how the turn ended
            error = _error_text(
                exc,
                "Couldn't verify or complete this private conversation. Please retry.",
                settings=self.bot.runtime.settings,
            )
            with contextlib.suppress(discord.HTTPException):
                await message.channel.send(
                    view=notice_card(error),
                    allowed_mentions=discord.AllowedMentions.none(),
                )
            await self._report(conversation.tenant_id, "reply", message)
            return False
        finally:
            del self._stops[key]
