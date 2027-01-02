"""Teams turn orchestration: queueing, the turn body, commands and Cancel.

Mirrors `SlackApp`. One turn per conversation thread at a time; messages that
arrive meanwhile queue, marked ⌛ (`reactions`), and run after it as one turn
per author. A per-tenant cap sheds load, and no turn starts until the
boot sweep has retired the previous process's turns. A wake poller opens chats
with due handoffs and timers. Unmentioned thread replies go to organic thread
participation (`participation.py`), whose turns run here, silently on failure.
In private and shared channels, where Teams delivers only @mentions, the
other messages arrive from Graph (`channel_subscriptions.py`) and are routed
the same way (`handle_graph_message`). After a boot, the messages posted while
the adapter was restarting are read back from Graph the same way
(`restart_catch_up.py`). Every message claims one admission row
(`admissions.py`), whichever source brings it first.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import functools
import time
import uuid
from collections import OrderedDict
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Collection,
    Coroutine,
    Mapping,
    Sequence,
)
from datetime import UTC, datetime
from typing import Any, Concatenate, Literal, NamedTuple, TypedDict
from weakref import WeakKeyDictionary, WeakValueDictionary

import anthropic
import structlog
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.teams import workflow_asks, workflow_cards
from daimon.adapters.teams.activity_feed import ActivityFeed
from daimon.adapters.teams.admissions import (
    HOLDING,
    NOT_HELD,
    RECLAIM_INTERVAL_S,
    TeamsAdmissions,
    body,
    sent_by,
    too_old_to_replay,
)
from daimon.adapters.teams.attachments import (
    BotToken,
    PreparedAttachments,
    prepare_attachments,
    readable_until,
)
from daimon.adapters.teams.boot_sweep import retire_orphaned_turns
from daimon.adapters.teams.budget_notice import teams_budget_alerter, with_budget_notifier
from daimon.adapters.teams.card import CANCELLED_NOTICE, notice_card
from daimon.adapters.teams.card_actions import replace_card, toast
from daimon.adapters.teams.channel_files import ChannelFiles
from daimon.adapters.teams.channel_listing import TeamListing, learn_channel, list_all_once
from daimon.adapters.teams.channel_subscriptions import ChannelSubscriptions, SeenChannel
from daimon.adapters.teams.commands import CommandHandler
from daimon.adapters.teams.context import (
    NOTHING_ATTACHED,
    HistoryBlock,
    newest_message_id,
    render_user_message,
)
from daimon.adapters.teams.credential_requests import TeamsCredentialRequests
from daimon.adapters.teams.deployment_admins import (
    admin_team_owners,
    boot_owner_ids,
    deployment_role,
    inbound_is_admin,
    inbound_role,
    with_admin_team_if_asked,
)
from daimon.adapters.teams.direct_chats import DirectChats
from daimon.adapters.teams.identity import (
    DENIED,
    GraphSource,
    Refusal,
    TeamsInbound,
    canonical_uuid,
    kind_of,
    live_tenant_id,
    parse_graph_message,
    parse_inbound,
    strip_typed_name,
)
from daimon.adapters.teams.installations import TeamInstalls
from daimon.adapters.teams.lifecycle import (
    SEND_TIMEOUT_S,
    TEAMS_SEND_ERRORS,
    HandlerRevoked,
    TeamsSender,
    TeamsTurnLifecycle,
    TimedSender,
    retry_hint,
    send_error_details,
    sending_while,
)
from daimon.adapters.teams.member_sync import TeamMembers
from daimon.adapters.teams.message_lifecycle import (
    CALL_S,
    MAY_POST_S,
    Arrival,
    FormRows,
    Grip,
    GripBatch,
    HandlerSender,
    HandOver,
    Place,
    StartRefused,
    TeamsMessages,
    entered,
    new_grip,
)
from daimon.adapters.teams.names import remember_inbound
from daimon.adapters.teams.output_delivery import TeamsOutputDelivery
from daimon.adapters.teams.participation import TeamsParticipation
from daimon.adapters.teams.personal_chat import chat_groups, route_personal_chat
from daimon.adapters.teams.private_replies import (
    SENDER_ONLY,
    PrivateReplies,
    SendGuard,
    reply_privately,
    tell_sender_only,
    unsupported,
)
from daimon.adapters.teams.provider_actions import TeamsProviderActions
from daimon.adapters.teams.provisioning import provision_configured_tenant
from daimon.adapters.teams.reactions import React, TeamsReactions
from daimon.adapters.teams.restart_catch_up import RestartCatchUp
from daimon.adapters.teams.runtime import TeamsRuntime
from daimon.adapters.teams.setup_conversation import route_to_setup
from daimon.adapters.teams.thread_handoff import hand_over_button
from daimon.adapters.teams.thread_reader import ThreadReader, root_id
from daimon.adapters.teams.tool_confirmation import TeamsConfirmationCards
from daimon.adapters.teams.turn_hooks import turn_hooks
from daimon.core.agent_identity import identity_enabled_for, is_builtin_agent
from daimon.core.anthropic_guard import guard_selfhosted_channel
from daimon.core.authz import Action, authorize, build_subject, build_turn_place
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.channel_budget_notice import run_budget_alert_poller
from daimon.core.channel_listing import run_channel_listing
from daimon.core.continuity.continuation import (
    WATCH_REASONS,
    HumanMessage,
    RecentMessages,
    check_wake_responder,
    continuation_attended,
    load_asking_agent_id,
)
from daimon.core.continuity.dispatch import dispatch_pending_continuations
from daimon.core.continuity.messages import (
    access_changed,
    render_access_changed_try_again,
    render_current_work_must_finish,
    render_preparation_failed,
    render_responder_changed_without_handoff,
)
from daimon.core.continuity.wakes import WakeThread, run_wake_poller
from daimon.core.continuity.watch_turn import pause_for_lost_access
from daimon.core.db_transient import is_database_io_failure
from daimon.core.delivery import WorkflowPoster
from daimon.core.direct_messages import DirectMessageAccessRevoked, require_dm_turn_grant
from daimon.core.dm_access import private_chat_over
from daimon.core.dm_debounce import DmBurst, DmBursts, debounce_seconds
from daimon.core.dm_debounce import React as BurstMark
from daimon.core.errors import DaimonError
from daimon.core.features.model_input import FULL_HISTORY, HistoryDepth
from daimon.core.features.snapshot import (
    FeaturePlace,
    may_turn_on,
    place_feature,
    place_feature_or_none,
)
from daimon.core.host_calls import wake_prefix
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.observability import capture_exception_with_scope
from daimon.core.owner_notices import OwnerDm
from daimon.core.participation_gates import ParticipationGates
from daimon.core.routine_delivery import RoutinePoster, run_delivery_poller
from daimon.core.stores.access_policy import AccessPolicyUnreadable, load_access_policy
from daimon.core.stores.agent_posts import list_recent_posts
from daimon.core.stores.answering import current_answer_name
from daimon.core.stores.domain import (
    Role,
    TaskContinuationRow,
    TeamsChannelSubscriptionRow,
    TurnCardIntentRow,
)
from daimon.core.stores.message_endings import Key, decide_at_card
from daimon.core.stores.teams_installations import list_teams_installations
from daimon.core.stores.teams_message_admissions import TEAMS_MESSAGES, Claim
from daimon.core.stores.tenants import get_tenant, get_turn_cap
from daimon.core.stores.thread_sessions import (
    get_live_thread_session,
    update_watermark,
)
from daimon.core.stores.turn_card_intents import (
    create_turn_card_intent,
    get_turn_card_intent,
    record_turn_card_message,
    retire_turn_card_intent,
)
from daimon.core.stores.worker_ownership import OWNER_REVIVAL_LIMIT_S
from daimon.core.teams_graph import GraphMessage
from daimon.core.teams_threads import conversation_of, is_personal_chat
from daimon.core.turn import turn_deadline
from daimon.core.turn.admission import (
    Admission,
    AdmissionDenied,
    MissingTurnConfigError,
    admit,
    backend_facts,
)
from daimon.core.turn.bookkeeping import TurnMarker, release_turn_marker, write_turn_marker
from daimon.core.turn.errors import (
    AdmissionDenialReason,
    SessionAgentMismatch,
    SessionBusyError,
    SessionPreparationFailed,
    TurnNotStarted,
)
from daimon.core.turn.finalizers import finalize
from daimon.core.turn.lifecycle import TurnLifecycle
from daimon.core.turn.message_endings import CloseAborted, MessagePass, end, start_live_failure
from daimon.core.turn.message_queue import Lease, MessageQueue
from daimon.core.turn.mutation_gate import send_prefix
from daimon.core.turn.notices import (
    FAILED_NOTICE,
    UNSURE_NOTICE,
    RefusalNouns,
    admission_refusal_text,
)
from daimon.core.turn.outcomes import finish_with_error, observe_turn, record_refusal
from daimon.core.turn.prepare import ContinuityOutcome, PreparedTurn, bind_session
from daimon.core.turn.protection import ProtectionState, protection_state
from daimon.core.turn.run import RunOutcome, run_prepared_turn
from daimon.core.turn.shown_model import shown_model
from daimon.core.turn.slots import (
    QUEUE_TIMED_OUT_TEXT,
    holding,
    release_turn_slot,
    wait_for_slot,
)
from daimon.core.turn.state import ToolUseBlock
from daimon.core.turn.steering import Attached, Load, Reply
from daimon.core.turn.thread_queue import (
    QUEUE_NOTICE,
    HeldThreads,
    ThreadQueue,
    claim_dispatch,
    dispatch_and_drain,
    group_by_author,
    release_thread,
)
from daimon.core.turn_hold import RequesterOrg
from daimon.core.turn_keys import (
    answering_env_sha256,
    list_mounted_key_names,
    render_keys_element,
)
from daimon.core.turn_origin import (
    HandoffNotice,
    build_handoff_notice,
    render_turn_origin,
    turn_origin,
)
from daimon.core.turn_queue import TurnQueue, TurnTicket
from daimon.core.workspace_admission import AllowedWorkspaces
from microsoft_teams.api import (
    Account,
    AdaptiveCardInvokeActivity,
    AdaptiveCardInvokeResponse,
    MessageActivity,
    MessageActivityInput,
)
from microsoft_teams.apps import ActivityContext
from microsoft_teams.cards import ExecuteAction
from mux.errors import MuxError, ProviderError, ScopeViolation
from sqlalchemy import false
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

_SEEN_ACTIVITY_CAP = 10_000
# The agent's own posts a 1:1 chat turn lists, so it can name them to tidy.
_OWN_POSTS_SHOWN = 10
_OWN_POSTS_TIMEOUT_S = 2.0
_RECOVERY_RETRY_DELAY_S = 1.0
# A turn's output sweep polls the listing for up to 14 s, then uploads: 15 s cut a
# sweep that began 14 s before a deploy's SIGTERM. Within the documented 90 s grace.
DRAIN_GRACE_S = 60.0
# The controls card waits this long at most for the output sweep it goes below.
CONTROLS_WAIT_S = 30.0
_RECOVERY_MAX_RETRY_DELAY_S = 30.0
# With `teams_message_lifecycle`. How often the pass looks for messages nobody finishes, and
# how long one row may take before the round goes on to the next.
PASS_INTERVAL_S = 30.0
_PASS_ROW_S = 10.0
# A live notice, with its fresh reads of the permission. A holding notice has less: several
# chats wait for theirs in the queue's 3 s.
_NOTICE_S = 10.0
_HOLD_NOTICE_S = 2.5
# All the files of a follow-up, found and read before it is offered to the running reply. Past
# it the message waits for its own turn.
OFFER_LOAD_S = 30.0
# How long a replay waits for those before it in its chat and for the boot sweep.
_REPLAY_WAIT_S = 60.0
# A writer's stop after its turns' minute, inside the container's 90 s (`docs/teams.md`).
CANCEL_JOIN_S = 2.0
QUEUE_CLOSE_S = 3.0
PASS_CLOSE_S = 6.0
REACTIONS_CLOSE_S = 1.0
_FAILED = "Sorry, something went wrong handling that. Please try again."
# Daimon's own short-lived contention (an admin's settings write held the policy fence
# past the wait): nothing is wrong, and the same message works in a moment.
_DAIMON_BUSY = "Daimon is busy right now. Try again in a moment."


def failure_notice(exc: BaseException) -> str:
    """The card's closing words for a turn that failed unexpectedly."""
    from daimon.core.errors import TurnError
    from daimon.core.session_fence_retry import FenceUnavailable
    from daimon.core.stores.access_policy import PolicyBusyError
    from daimon.core.turn.notices import PUBLISHING_HOLD_LINES, ai_service_copy

    if (service := ai_service_copy(exc)) is not None:
        return "\n\n".join(service)
    cause = exc.cause if isinstance(exc, TurnError) else exc
    if isinstance(cause, AdmissionDenied) and cause.cause == "publishing_hold_unavailable":
        return "\n\n".join(PUBLISHING_HOLD_LINES)
    return _DAIMON_BUSY if isinstance(cause, (PolicyBusyError, FenceUnavailable)) else _FAILED


_SHED = "Too many chats at once right now. Try again in a moment."
_CANCEL_NOT_AUTHOR = "Only the person who asked, or a Daimon admin, can stop this reply."
_CANCEL_ROLE_UNKNOWN = "I couldn't check your role just now. Try again in a moment."
_CANCEL_TURN_ENDED = "This reply has already finished — there is nothing left to cancel."


class _CancelEntry(NamedTuple):
    """What a Stop click needs of a running turn."""

    cancel: asyncio.Event
    author: str  # The asker's Entra id.
    lifecycle: TeamsTurnLifecycle  # The current attempt, which shows the stopping card.


# Everything a turn can raise that is not a bug in this adapter.
_TURN_ERRORS = (DaimonError, MuxError, anthropic.APIError, SQLAlchemyError, *TEAMS_SEND_ERRORS)
_DB_ERRORS = (SQLAlchemyError, OSError)
_BIND_REFUSALS = (SessionPreparationFailed, SessionBusyError, SessionAgentMismatch)
TEAMS_REFUSAL_NOUNS = RefusalNouns.for_platform("teams")
# A sender from another organisation has no 1:1 chat with Daimon to send `setup` or
# `billing` in, so their refusals name who to ask instead.
TEAMS_FOREIGN_REFUSAL_NOUNS = RefusalNouns.for_platform("teams", foreign=True)


def _not_set_up(nouns: RefusalNouns) -> str:
    """ "Daimon can't answer here": the same words as Discord and Slack, with Teams'
    `setup` command and where to send it."""
    return (
        "Daimon isn't set up in this channel yet.\n\n"
        f"Ask {nouns.who} to {nouns.verb} {nouns.setup}."
    )


def _resolver_miss(nouns: RefusalNouns) -> str:
    return f"This channel's setup is out of date.\n\nAsk {nouns.who} to check {nouns.setup}."


_NOT_SET_UP = _not_set_up(TEAMS_REFUSAL_NOUNS)
_RESOLVER_MISS = _resolver_miss(TEAMS_REFUSAL_NOUNS)
# The log event each refusal is recorded under.
_DENIALS: dict[AdmissionDenialReason, str] = {
    "balance_depleted": "turn.skipped.over_balance",
    "cap_exceeded": "turn.skipped.over_cap",
    "allowance_exhausted": "turn.skipped.allowance_exhausted",
    "invoker_not_allowed": "turn.skipped.invoker_not_allowed",
    "membership_unavailable": "turn.skipped.membership_unavailable",
    "several_agents": "turn.skipped.several_agents",
    "not_their_space": "turn.skipped.not_their_space",
    "no_private_agent": "turn.skipped.no_private_agent",
    "outside_private_place": "turn.skipped.outside_private_place",
    "runs_elsewhere": "turn.skipped.runs_elsewhere",
    "channel_budget_exceeded": "turn.skipped.channel_budget_exceeded",
    "writers_none": "turn.skipped.writers_none",
    "own_agents_only": "turn.skipped.own_agents_only",
    "client_requester": "turn.skipped.client_requester",
    "backend_unsupported": "turn.skipped.backend_unsupported",
    "provider_hold_cap_reached": "turn.skipped.provider_hold_cap_reached",
    "provider_setup_pending": "turn.skipped.provider_setup_pending",
    "provider_daily_cap_reached": "turn.skipped.provider_daily_cap_reached",
    "provider_daily_ceiling_reached": "turn.skipped.provider_daily_ceiling_reached",
    "provider_price_unavailable": "turn.skipped.provider_price_unavailable",
    "private_job_unconfirmed": "turn.skipped.private_job_unconfirmed",
}


def _requester_org(inbound: TeamsInbound) -> tuple[RequesterOrg, str | None]:
    """Which organisation admission is told the sender belongs to.

    Teams keeps its existing behaviour for now: every sender it admits is
    passed as a member, so no Teams turn is held. Fail-closed detection of a
    Teams sender's organisation is separate work. `is_foreign` still reaches
    the turn origin for the wording and the 1:1-only tools that read it.
    """
    del inbound
    return RequesterOrg.HOST, None


_NO_CONTEXT = (
    "I couldn't read this conversation, so there's nothing for me to go on. "
    "Write your question after the mention. If this keeps happening, ask a team owner "
    "to check the app's permission to read channel messages."
)


def _bare_mention(inbound: TeamsInbound) -> bool:
    """A channel or group chat mention with no words or files: it asks about the thread."""
    return inbound.kind != "dm" and not inbound.text.strip() and not inbound.files


LifecycleFactory = Callable[[asyncio.Event, str | None], TeamsTurnLifecycle]
# Builds a continuation turn's handoff notice from what the bind carried across.
HandoffFactory = Callable[[ContinuityOutcome], HandoffNotice]


def _as_mention(inbound: TeamsInbound) -> TeamsInbound:
    """A typed "@<bot name>" read as a mention: the tenant's switch is on."""
    text = strip_typed_name(inbound.text, inbound.bot_name)
    return dataclasses.replace(inbound, text=text, by_name=False, unprompted=False)


def _history_depth(inbound: TeamsInbound, admission: Admission) -> HistoryDepth:
    """How much earlier chat a turn reads; a personal chat carries what a DM does."""
    depth = admission.history_depth
    if inbound.kind != "dm":
        return depth
    return HistoryDepth(min(depth.replay, admission.dm_history.turns))


def _steerable(inbound: TeamsInbound) -> bool:
    """A message a running reply may take (`daimon.core.turn.steering`), files and all."""
    return not (inbound.from_form or inbound.handover_agent_id)


def _by_author(queued: list[TeamsInbound]) -> list[list[TeamsInbound]]:
    return group_by_author(
        queued, lambda item: item.user_id, separate=lambda item: item.handover_agent_id is not None
    )


def _compose(items: list[TeamsInbound]) -> TeamsInbound:
    """One author's messages as one turn, replying where the last came from.

    Its id is the latest message the person sent rather than a form submit,
    whose id names no message, so 👀 and ✅ land there; a form only when all are.
    """
    sent = [item for item in items if not item.from_form]
    named = sent[-1] if sent else items[-1]
    return dataclasses.replace(
        items[-1],
        activity_id=named.activity_id,
        from_form=not sent,
        text="\n\n".join(item.text for item in items),
        files=tuple(file for item in items for file in item.files),
        composed_ids=tuple(item.activity_id for item in items if item is not named),
    )


def _arrivals_by_author(queued: list[Arrival]) -> list[list[Arrival]]:
    return group_by_author(
        queued,
        lambda item: item.inbound.user_id,
        separate=lambda item: item.inbound.handover_agent_id is not None,
    )


def _asks(inbound: TeamsInbound) -> bool:
    """Whether a message's words are stored: it is addressed, or may be by a typed name."""
    return not inbound.unprompted or inbound.by_name


class _Grips(TypedDict, total=False):
    grip: Grip


def _kept(grip: Grip | None) -> _Grips:
    """A row's grip to pass on; nothing at all on the path without one."""
    return {} if grip is None else {"grip": grip}


class _LeftToTheSweep(Exception):
    """This process may not start the work of a card that is up: the next one closes it."""


class _LostAtCard(Exception):
    """Some of a composed turn's messages are no longer this process's: no card goes up."""

    def __init__(self, keys: Collection[Key]) -> None:
        self.keys = set(keys)


def _admission_refusal(
    err: MissingTurnConfigError | MAResolverMissError | AdmissionDenied,
    tenant_id: uuid.UUID,
    *,
    in_dm: bool = False,
    foreign: bool = False,
) -> str | None:
    """Log a refused admission; what to tell the person, if anything."""
    nouns = TEAMS_FOREIGN_REFUSAL_NOUNS if foreign else TEAMS_REFUSAL_NOUNS
    if isinstance(err, MissingTurnConfigError):
        log.info("teams.missing_config", missing=list(err.missing))
        return _not_set_up(nouns)
    if isinstance(err, MAResolverMissError):
        log.warning("teams.resolver.miss", kind=err.kind, daimon_tag=err.daimon_tag)
        return _resolver_miss(nouns)
    log.info(
        _DENIALS[err.reason],
        tenant_id=str(tenant_id),
        cause=err.cause,
        provider=err.provider,
        site=err.site,
    )
    # A protected channel hears nothing, a refusal included.
    if err.reason == "writers_none":
        return None
    return admission_refusal_text(
        err.reason, nouns, in_dm=in_dm, cause=err.cause, provider=err.provider
    )


async def _controls_after(sweep: asyncio.Task[None], lifecycle: TeamsTurnLifecycle) -> None:
    """The turn's controls below whatever its output sweep posts, or after CONTROLS_WAIT_S."""
    try:
        with contextlib.suppress(Exception):  # The sweep logs its own failure.
            await asyncio.wait_for(asyncio.shield(sweep), CONTROLS_WAIT_S)
    finally:  # A drain's cancel too: the answer landed, so do they.
        await lifecycle.release_controls()


def _agent_name_prefix(
    *, enabled: bool, name: str, metadata: Mapping[str, str] | None, default_name: str | None
) -> str | None:
    if not enabled or is_builtin_agent(
        name=name, metadata=metadata, default_agent_name=default_name
    ):
        return None
    return name


async def _retire_intent(
    sessionmaker: async_sessionmaker[AsyncSession], intent_id: uuid.UUID, message_id: str | None
) -> None:
    async with sessionmaker.begin() as session:
        await retire_turn_card_intent(session, id=intent_id, expected_message_id=message_id)


def _awaited_at_stop[**P](
    handler: Callable[Concatenate[TeamsApp, P], Coroutine[Any, Any, None]],
) -> Callable[Concatenate[TeamsApp, P], Coroutine[Any, Any, None]]:
    """A request's handler that a writer's stop waits for, from its first step."""

    @functools.wraps(handler)
    async def run(self: TeamsApp, *args: P.args, **kwargs: P.kwargs) -> None:
        with self.awaited_at_stop():
            await handler(self, *args, **kwargs)

    return run


class TeamsApp:
    """Handlers the SDK app routes to, plus the turn state they share.

    With `teams_message_lifecycle` on (`_writes`), a message of a channel or group chat is a
    *row*: its admission row records how it ended, and the shared queue and pass
    (`message_lifecycle`) own it between the steps here. A `Grip` marks that path. Personal
    chats, and every message with the setting off, take the other one.
    """

    def __init__(
        self,
        *,
        runtime: TeamsRuntime,
        sender: TeamsSender,
        commands: Mapping[str, CommandHandler],
        bot_token: BotToken,
        reader: ThreadReader | None = None,
        channel_files: ChannelFiles | None = None,
        installs: TeamInstalls | None = None,
        direct: DirectChats | None = None,
        routine_poster: RoutinePoster | None = None,
        workflow_poster: Callable[[TeamsOutputDelivery], WorkflowPoster] | None = None,
        run_cards: Callable[[], Awaitable[int]] | None = None,
        owner_dm: OwnerDm | None = None,
        ask_human: bool = False,
        subscriptions: ChannelSubscriptions | None = None,
        catch_up: RestartCatchUp | None = None,
        react: React | None = None,
        feed: ActivityFeed | None = None,
        team_listing: TeamListing | None = None,
        members: TeamMembers | None = None,
    ) -> None:
        teams = runtime.settings.teams
        if teams is None:
            raise ValueError("TeamsApp requires Teams settings")
        self.runtime = runtime = with_budget_notifier(runtime, direct)
        self._budget_alerter = None if direct is None else teams_budget_alerter(runtime, direct)
        self._teams = teams
        # Known before any read, so `_may_post` can gate every post.
        self._tenant_id = derive_tenant_uuid(platform="teams", workspace_id=teams.tenant_id)
        # With Graph subscriptions, a channel send refused as not in the roster drops the
        # channel: a lost removal event would otherwise keep its subscription alive.
        timed = TimedSender(subscriptions.watch(sender) if subscriptions else sender)
        # `teams_message_lifecycle`, read once at the start.
        self._writes = runtime.writes_messages
        self._messages = TeamsMessages(
            sessionmaker=runtime.sessionmaker,
            tenant_id=self._tenant_id,
            me=runtime.owner_key,
            heartbeat=runtime.heartbeat,
            stopping=lambda: self.taking_over_ended or self.draining,
            cut_off=lambda: self._pass.cut_off,
            post_state=self._post_state,
            typed_names_on=self._typed_names_on,
            send_notice=self._send_notice,
            refused_now=self._refused_now,
            start_replay=self._start_replay,
        )
        self._pass = MessagePass(self._messages, row_s=_PASS_ROW_S)
        self._pass_loop: asyncio.Task[None] | None = None
        # A notice about a row goes out also after its handlers were given up.
        self._notices: TeamsSender = timed
        self._sender: TeamsSender = (
            HandlerSender(timed, lambda: self._messages.handlers_kept) if self._writes else timed
        )
        guard = SendGuard(live=self._messages.handlers_live, allowed=self._may_notify)
        self._guard = guard if self._writes else None
        # Commands and refusals: a lost process sends none, not even the first answer.
        self._answers: TeamsSender = (
            HandlerSender(timed, self._messages.handlers_live) if self._writes else timed
        )
        self._bot_token = bot_token
        # Channel history and media through Graph; None replays nothing.
        self._reader = reader
        # Channel files through SharePoint; None leaves channels without files.
        self._channel_files = channel_files
        # Records each team for the MCP server's channel reads; None records nothing.
        self._installs = installs
        # Roster reads; a watch reports only while its owner is still in the conversation.
        self._direct = direct
        # Commands and sender-only notices; `direct` opens a channel command's 1:1 chat.
        self._private = PrivateReplies(
            runtime=self.runtime,
            sender=self._answers,
            commands=commands,
            direct=direct,
            is_admin=self._is_admin,
            guard=self._guard,
        )
        # Posts routine results to their channels; None leaves them pending.
        self._routine_poster = routine_poster
        # Posts workflow results and notices beside them; None leaves them pending.
        self._run_cards = run_cards
        self._owner_dm = owner_dm
        # Support is on: answers carry an Ask a human button.
        self._ask_human = ask_human
        # Graph subscriptions to private and shared channels; None leaves them mention-only.
        self._subscriptions = subscriptions
        # Reads back what a restart's gap lost; None leaves it lost.
        self._catch_up = catch_up
        self._renewals: asyncio.Task[None] | None = None
        # Lists each team's channels under it every few hours; None lists nothing.
        self._team_listing = team_listing
        self._asked_channels: set[str] = set()
        self._channel_listing: asyncio.Task[None] | None = None
        # Reads who is in each team, and who is a guest; None leaves it unrecorded.
        self._members = members
        self._member_rounds: asyncio.Task[None] | None = None
        self.outputs = TeamsOutputDelivery(
            runtime=runtime, sender=self._sender, spawn=self.spawn, files=channel_files
        )
        # Built over `outputs`: a workflow post's files go the way a session's output files do.
        self._workflow_poster = None if workflow_poster is None else workflow_poster(self.outputs)
        self.credentials = TeamsCredentialRequests(
            runtime=runtime,
            sender=self._sender,
            spawn=self.spawn,
            dispatch=self.dispatch_after_input,
        )
        # Tool-write confirmation cards awaiting a click.
        self.confirmations = TeamsConfirmationCards(self._sender, feed=feed, direct=direct)
        self.provider_actions = TeamsProviderActions(self._sender, feed=feed)
        self._processing: HeldThreads[str] = HeldThreads()
        self._pending: dict[str, list[TeamsInbound]] = {}
        # Each personal chat's open burst: the messages its next turns answer.
        self._dm_bursts: DmBursts[str, TeamsInbound] = DmBursts(
            lambda item: item.text, lambda item: item.activity_id
        )
        # Follow-ups of busy chats, for rows; None with the setting off.
        self._queue: MessageQueue[str, Arrival] | None = None
        if self._writes:
            self._queue = self._messages.queue = MessageQueue(
                self._messages,
                self._processing,
                joined_by=self._pass,
                key_of=lambda item: self._admissions.key_of(item.inbound),
                offer_key=lambda item: item.inbound.activity_id,
                accepts=lambda _, reply: self._recorded_cards.get(reply),
                may_act=self._messages.may_act,
                may_post=self._may_post_row,
                ended=lambda item, _: self._unmark(item.inbound),
                release=self._release,
                on_stop="leave",
                deadline_s=5.0,
                say_s=5.0,
                settle_s=8.0,
            )
        # Queued rows that may still be marked: a late reaction asks here first.
        self._queued_here: set[Key] = set()
        # The card intent of each running reply whose card is up and recorded.
        self._recorded_cards: WeakKeyDictionary[Reply, uuid.UUID] = WeakKeyDictionary()
        # The turns of rows that are on their way to a card.
        self._hand_overs: set[HandOver] = set()
        # One holding notice at a time in each chat, from its record to its send's result.
        self._hold_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        # Requests under way, which a writer's stop waits for.
        self.entries: set[asyncio.Task[Any]] = set()
        # When a writer's stop began, and that its time for running work is over.
        self._stopped_at: float | None = None
        self._cut_off = False
        #: When the time of running turns is over (`time.monotonic`); None before a drain.
        self._starts_end: float | None = None
        # Controls held for a turn's output sweep, by conversation: the next turn
        # there posts them before its own card.
        self._held_controls: dict[str, TeamsTurnLifecycle] = {}
        # Per-tenant turn slots, with the queue a turn waits in at the cap.
        self.turn_queue = TurnQueue.from_settings(runtime.settings.turn_queue, platform="teams")
        # cancel_key (the card intent id) -> the turn's cancel Event, author and current attempt.
        self._cancel_registry: dict[str, _CancelEntry] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        # Not `spawn`: a reaction never holds up a drain.
        self._reactions = TeamsReactions(react)
        # Bot Framework retries a slow delivery with the same activity id.
        # Not durable: a retry landing after a restart runs a second turn.
        self._seen: OrderedDict[tuple[str, str], None] = OrderedDict()
        self._recovery: asyncio.Task[None] | None = None
        # When the HTTP service began accepting activities: what a restart's catch-up stops at.
        self._serving_from: datetime | None = None
        self._serving = asyncio.Event()
        self._wake_poller: asyncio.Task[None] | None = None
        self._delivery_poller: asyncio.Task[None] | None = None
        self._budget_alert_poller: asyncio.Task[None] | None = None
        # Bot Framework cannot list a chat's history. Keep each person's last
        # message so only the requester's newer message can replace their work.
        self._last_message_at: dict[str, dict[str, datetime]] = {}
        # Dispatches that found their chat busy, by thread key: the service URL to
        # use and whether the cap holds them back (only wakes; a saved input wins).
        self._deferred_dispatch: dict[str, tuple[uuid.UUID, str | None, bool]] = {}
        # Built on first use: the classifier names the bot as the activity's recipient does.
        self._participation: TeamsParticipation | None = None
        self.draining = False
        # A stop signal ends only the taking over of a dead process's messages; `draining`
        # follows, once the open requests have ended.
        self.taking_over_ended = False
        # One admission for each message, across deliveries and restarts (`admissions`).
        lost = runtime.heartbeat.lost.is_set
        self._admissions = TeamsAdmissions(
            runtime.sessionmaker,
            self._tenant_id,
            runtime.owner_key,
            lost=lost,
            stopping=(
                (lambda: not self._messages.may_act())
                if self._writes
                else (lambda: self.taking_over_ended or self.draining or lost())
            ),
            mode="writer" if self._writes else "reader",
            **self._fences() if self._writes else {},
        )
        self._reclaimer: asyncio.Task[None] | None = None
        # A replayed message's (conversation, activity) -> set once it holds its
        # place in the thread queue, so the chat's next replay may follow.
        self._replay_queued: dict[tuple[str, str], asyncio.Event | Place] = {}
        # The last replayed row of each chat, which the next one goes behind.
        self._replays: dict[str, Place] = {}
        # Messages whose fence hit a database error: the reclaim loop runs them again.
        self._unfenced: list[TeamsInbound] = []

    def _fences(self) -> dict[str, Any]:
        """What `TeamsAdmissions` asks of a process that gives handlers up at a stop."""
        return {
            "require_handler": self._messages.require_handlers,
            "require_open": self._messages.require_open,
            "unanswerable": lambda: not self._messages.handlers_live(),
        }

    def lost(self) -> bool:
        """Whether others may soon count this process as dead. Reads the last confirmed beat
        too: a process that was paused has not set the flag yet."""
        return not self.runtime.heartbeat.fresh(within_s=OWNER_REVIVAL_LIMIT_S)

    def _may_offer(self) -> bool:
        return not self.lost()

    @property
    def in_flight(self) -> int:
        return len(self._tasks)

    def spawn(self, coro: Coroutine[Any, Any, None], *, name: str) -> asyncio.Task[None]:
        task = asyncio.create_task(coro, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._task_done)
        return task

    def _task_done(self, task: asyncio.Task[None]) -> None:
        self._tasks.discard(task)
        if task.cancelled() or (error := task.exception()) is None:
            return
        if isinstance(error, HandlerRevoked):  # a stop or a loss ended it, as it should
            log.info("teams.task_given_up", task_name=task.get_name())
            return
        log.error("teams.task_failed", task_name=task.get_name(), exc_info=error)

    def start(self) -> asyncio.Task[None]:
        """Start the boot sweep (turns wait for it), tenant provisioning and the wake poller."""
        if self._recovery is None:
            self._recovery = asyncio.create_task(self._recover(), name="teams.boot-sweep")
            self.spawn(self._provision(), name="teams.provision")
            if self._teams.enabled:  # a disabled deployment runs no timers either
                poller = run_wake_poller(
                    self.runtime.sessionmaker,
                    platform="teams",
                    open_thread=self._open_wake_thread,
                    should_stop=lambda: self.draining,
                )
                self._wake_poller = asyncio.create_task(poller, name="teams.wake-poller")
                self._reclaimer = asyncio.create_task(
                    self._reclaim_loop(), name="teams.admission-reclaim"
                )
                # A loop of its own: its notices do not wait for the boot sweep.
                self._pass_loop = asyncio.create_task(self._run_passes(), name="teams.message-pass")
                if self._routine_poster is not None:
                    deliveries = run_delivery_poller(
                        self.runtime.sessionmaker,
                        platform="teams",
                        post=self._routine_poster,
                        workflow=self._workflow_poster,
                        run_cards=self._run_cards,
                        should_stop=lambda: self.draining,
                        owner_dm=self._owner_dm,
                    )
                    self._delivery_poller = asyncio.create_task(
                        deliveries, name="teams.routine-delivery"
                    )
                if self._budget_alerter is not None:
                    alerts = run_budget_alert_poller(
                        self.runtime.sessionmaker,
                        platform="teams",
                        alerter=self._budget_alerter,
                        settings=self.runtime.settings,
                        should_stop=lambda: self.draining,
                    )
                    self._budget_alert_poller = asyncio.create_task(
                        alerts, name="teams.budget-alerts"
                    )
                if self._team_listing is not None:
                    listing = run_channel_listing(
                        functools.partial(
                            list_all_once, self.runtime.sessionmaker, self._team_listing
                        ),
                        platform="teams",
                        should_stop=lambda: self.draining,
                    )
                    self._channel_listing = asyncio.create_task(
                        listing, name="teams.channel-listing"
                    )
                if self._members is not None:
                    self._member_rounds = asyncio.create_task(
                        self._members.run(should_stop=lambda: self.draining), name="teams.members"
                    )
                if self._subscriptions is not None:
                    self._renewals = asyncio.create_task(
                        self._subscriptions.run(), name="teams.channel-subscriptions"
                    )
        return self._recovery

    def begin_serving(self) -> None:
        """The service is about to accept Bot Framework activities: what it posted before
        is Graph's to read back (`RestartCatchUp`), what comes after is its own."""
        if self._serving_from is None:
            self._serving_from = datetime.now(UTC)
            self._serving.set()

    async def serving_from(self) -> datetime:
        """When `begin_serving` was called, waiting for it."""
        await self._serving.wait()
        assert self._serving_from is not None
        return self._serving_from

    async def _open_wake_thread(self, wake: WakeThread) -> bool:
        """The wake poller's hook: run a chat's due wakes via `dispatch_after_input`.

        False (a missing or archived tenant) makes the poller push the rows back.
        A wake stores no service URL, so its sends use the SDK default.
        """
        if self.draining:
            return True
        async with self.runtime.sessionmaker() as session:
            tenant = await get_tenant(session, wake.tenant_id)
        # Another organisation's rows (a re-pointed or shared database) are not ours to run.
        if tenant is None or tenant.archived_at is not None or tenant.id != self._tenant_id:
            return False
        wake_dispatch = self.dispatch_after_input(wake.tenant_id, wake.thread_id, None, capped=True)
        self.spawn(wake_dispatch, name="teams.wake")
        return True

    async def _recover(self) -> None:
        delay = _RECOVERY_RETRY_DELAY_S
        while True:
            try:
                await retire_orphaned_turns(
                    anthropic=self.runtime.anthropic,
                    sessionmaker=self.runtime.sessionmaker,
                    sender=self._sender,
                    now=datetime.now(UTC),
                    find_card=self._find_card,
                )
                break
            except Exception:
                # Admission waits on this sweep: retry rather than wedge turns.
                log.exception("teams.turn.orphan_recovery_failed", retry_delay_s=delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, _RECOVERY_MAX_RETRY_DELAY_S)
        if self._teams.enabled:
            await self._reclaim()
            if self._catch_up is not None and not await self._refused_now():
                # After the reclaim, so a row a predecessor held is replayed, not claimed anew.
                self.spawn(self._catch_up.run(), name="teams.restart-catch-up")

    async def _refused_now(self) -> bool:
        """The one check for anything handled without an inbound activity of its own: a
        restart's replays, a reclaim, Graph's notices. See `TeamInstalls.refused_now`."""
        return self._installs is not None and await self._installs.refused_now()

    async def _standing(self) -> Literal["served", "unreadable", "withdrawn"]:
        return "served" if self._installs is None else await self._installs.standing()

    async def _run_passes(self) -> None:
        """Finish the channel messages that no task holds, now and every `PASS_INTERVAL_S`."""
        while not self.draining:
            await self._run_pass()
            await asyncio.sleep(PASS_INTERVAL_S)

    async def _run_pass(self) -> None:
        """One look at every owing message; nothing is told for a refused organisation."""
        try:
            await self._pass.run_once()
        except Exception as exc:
            log.error("teams.messages.pass_failed", error_type=type(exc).__name__)

    async def _reclaim(self) -> None:
        """Replay what an exited process admitted but never handled, oldest first per chat.

        At boot it runs inside the sweep, which turns wait for; a chat's replays
        keep their order, but a message sent since may still run before them.
        A failed pass leaves the rows for the next one, and a stopping process takes none.
        """
        if self.taking_over_ended or self.draining or await self._refused_now():
            return
        if self._writes:
            batch = GripBatch(self._messages.held)
            try:
                await self._reclaim_rows(batch)
            finally:
                batch.close()
            return
        try:
            reclaimed = await self._admissions.reclaim(now=datetime.now(UTC))
        except _DB_ERRORS as exc:
            log.error("teams.admission.reclaim_failed", exc_info=exc)
            return
        if not reclaimed.replay and not reclaimed.stale:
            return
        log.info(
            "teams.admission.reclaimed",
            replayed=len(reclaimed.replay),
            stale=len(reclaimed.stale),
        )
        if reclaimed.stale:
            self.spawn(self._tell_stale(reclaimed.stale), name="teams.admission-stale")
        for inbound in reclaimed.replay:
            self._know(inbound)
        self._replay(reclaimed.replay)

    def _know(self, inbound: TeamsInbound) -> None:
        """Teach the pre-filter a replayed message, so a redelivery here is dropped cheaply."""
        root = inbound.conversation_id.removesuffix(f";messageid={inbound.activity_id}")
        for conversation in {inbound.conversation_id, root}:
            self._first_delivery(conversation, inbound.activity_id)

    async def _reclaim_rows(self, batch: GripBatch) -> None:
        """A writer's `_reclaim`. `batch` holds every row before it is this process's, so the
        pass never runs one beside its replay; one that stays in it is the pass's."""
        try:
            # Not given up on a clock: what was committed is known only from its answer.
            reclaimed = await self._admissions.reclaim(now=datetime.now(UTC), take=batch.take)
        except _DB_ERRORS as exc:
            log.error("teams.admission.reclaim_failed", exc_info=exc)
            return
        if not reclaimed.replay and not reclaimed.stale:
            return
        log.info(
            "teams.admission.reclaimed",
            replayed=len(reclaimed.replay),
            stale=len(reclaimed.stale),
        )
        if reclaimed.stale:  # of 1:1 chats; the pass tells about the others
            self.spawn(self._tell_stale(reclaimed.stale), name="teams.admission-stale")
        personal: list[TeamsInbound] = []
        for inbound in reclaimed.replay:
            grip = batch.find(self._admissions.key_of(inbound))
            if grip is not None:
                self._start_replay(inbound, batch.move(grip))
            else:
                self._know(inbound)
                personal.append(inbound)
        self._replay(personal)

    def _start_replay(self, inbound: TeamsInbound, grip: Grip) -> bool:
        """Run a stored row again in a task that owns its grip, behind those before it in its
        chat. False when this process may start nothing; the grip is let go then."""
        if self._cut_off or not self._messages.may_act():
            grip.let_go()
            return False
        grip.replayed = True
        self._know(inbound)
        chat, slot = inbound.conversation_id, (inbound.conversation_id, inbound.activity_id)
        before = self._replays.get(chat)
        place = Place(asyncio.Event(), before, functools.partial(self._forget_place, chat))
        if before is not None:
            before.after = place
        self._replays[chat] = self._replay_queued[slot] = place

        def finished(_: object) -> None:
            # Here and not in the task: one that is cancelled before it starts runs nothing.
            grip.let_go()
            if self._replay_queued.get(slot) is place:
                del self._replay_queued[slot]
            place.set()

        try:
            task = self.spawn(self._replay_row(inbound, grip, before), name="teams.replay")
        except BaseException:
            finished(None)
            raise
        task.add_done_callback(finished)
        return True

    def _forget_place(self, chat: str, place: Place) -> None:
        if self._replays.get(chat) is place:
            del self._replays[chat]

    async def _replay_row(self, inbound: TeamsInbound, grip: Grip, before: Place | None) -> None:
        try:
            async with asyncio.timeout(_REPLAY_WAIT_S):
                if before is not None:
                    await before.over.wait()
                if self._recovery is not None:
                    await asyncio.shield(self._recovery)
        except TimeoutError:
            return  # the pass starts it again
        if not self._messages.may_act():
            return
        try:
            served = await self._messages.bounded(CALL_S, self._standing()) == "served"
        except Exception as exc:
            log.warning("teams.messages.standing_unread", error_type=type(exc).__name__)
            return
        if not served or not self._messages.may_act():
            return
        # A predecessor that queued it may have left ⌛ on it.
        self._reactions.clear_held([inbound])
        await self._intake(inbound, grip=grip)

    def _replay(self, items: list[TeamsInbound]) -> None:
        chats: dict[str, list[TeamsInbound]] = {}
        for inbound in items:
            chats.setdefault(inbound.conversation_id, []).append(inbound)
        for queue in chats.values():
            self.spawn(self._replay_chat(queue), name="teams.replay")

    async def _tell_stale(self, stale: list[TeamsInbound]) -> None:
        """Ask a too-old message's chat to resend it; a typed name only while it still asks.

        Only where Daimon may post: a protected or unreadable policy gets nothing.
        """
        if any(i.by_name for i in stale) and await self._plain_text_mentions_on():
            stale = [_as_mention(i) if i.by_name else i for i in stale]
        may_post: dict[str, bool] = {}
        for i in stale:
            if not i.by_name and i.conversation_id not in may_post:
                may_post[i.conversation_id] = await self._may_post(i.channel_id, i.thread_id)
        await self._tell([i for i in stale if may_post.get(i.conversation_id)], NOT_HELD)

    async def _reclaim_loop(self) -> None:
        """Catch rows of a predecessor still draining at boot, once it exits; retry
        messages whose fence failed; prune."""
        while not self.draining:
            await asyncio.sleep(RECLAIM_INTERVAL_S)
            await self._reclaim()
            await self._retry_unfenced()
            # What a withdrawn organisation is still owed is never told: its rows may go.
            withdrawn = await self._standing() == "withdrawn"
            try:
                await self._admissions.prune(
                    now=datetime.now(UTC), scope=false() if withdrawn else None
                )
            except _DB_ERRORS as exc:
                log.warning("teams.admission.prune_failed", error_type=type(exc).__name__)

    async def _retry_unfenced(self) -> None:
        """Run again what a failed fence or an unread policy left unhandled; its intake
        passes the fence first. One too old to replay is closed and told as a stale one.

        A message the fence did hold (its turn started) stays done, never rerun.
        """
        if await self._refused_now():
            return
        unfenced, self._unfenced = self._unfenced, []
        if not unfenced:
            return
        try:
            pending = await self._admissions.unhandled(unfenced)
        except _DB_ERRORS as exc:
            log.error("teams.admission.retry_failed", exc_info=exc)
            self._unfenced[:0] = unfenced
            return
        if dropped := len(unfenced) - len(pending):
            # Handled after all (an unacknowledged commit), rowless or another owner's.
            log.warning("teams.admission.retry_dropped", count=dropped)
        now = datetime.now(UTC)
        if stale := [i for i in pending if too_old_to_replay(i, now)]:
            self.spawn(self._close_stale(stale), name="teams.admission-stale")
        self._replay([i for i in pending if not too_old_to_replay(i, now)])

    async def _close_stale(self, stale: list[TeamsInbound]) -> None:
        """Fence each chat's too-old retries (a fence is one chat's), then tell them."""
        chats: dict[str, list[TeamsInbound]] = {}
        for inbound in stale:
            chats.setdefault(inbound.conversation_id, []).append(inbound)
        closed = [i for chat in chats.values() for i in await self._finish(chat)]
        self._reactions.clear_held(closed)
        await self._tell_stale(closed)

    async def _replay_chat(self, queue: list[TeamsInbound]) -> None:
        """Feed one chat's replays through the intake in order, each queued behind
        the last before the next starts."""
        for inbound in queue:
            # A predecessor that queued it may have left ⌛ on it; if it queues here
            # again, its new ⌛ follows this removal.
            self._reactions.clear_held([inbound])
            key = (inbound.conversation_id, inbound.activity_id)
            queued = self._replay_queued[key] = asyncio.Event()
            intake = self.spawn(self._intake(inbound), name="teams.turn")
            waiter = asyncio.ensure_future(queued.wait())
            try:
                await asyncio.wait({intake, waiter}, return_when=asyncio.FIRST_COMPLETED)
            finally:
                waiter.cancel()
                self._replay_queued.pop(key, None)

    async def _hold(self, items: list[TeamsInbound]) -> None:
        """Leave never-started messages for the next boot; tell each chat once.

        They are already stored (`_admit`); the notice is recorded before it is
        sent, so a second drain stays silent. An unrecorded notice is not sent.
        """
        chats: dict[str, list[TeamsInbound]] = {}
        for item in items:
            if not item.unprompted:
                chats.setdefault(item.conversation_id, []).append(item)
        for chat in chats.values():
            try:
                owed = await self._admissions.mark_notice(chat)
            except _DB_ERRORS as exc:
                log.error("teams.admission.notice_unrecorded", exc_info=exc)
                continue
            if owed:
                await self._tell(chat[-1:], HOLDING, error=False)

    async def _tell(self, items: list[TeamsInbound], notice: str, *, error: bool = True) -> None:
        """One `notice` per chat, best effort: a failed send is not retried."""
        told: set[str] = set()
        for item in items:
            if item.unprompted or item.conversation_id in told:
                continue
            told.add(item.conversation_id)
            with contextlib.suppress(*TEAMS_SEND_ERRORS):
                await self._say(item, notice, error=error)

    async def _hold_arrival(self, activity: MessageActivity, service_url: str | None) -> None:
        """A message landing while the process drains: admit and hold it if it would
        start a turn."""
        parsed = parse_inbound(
            activity, configured_tenant=self._teams.tenant_id, service_url=service_url
        )
        if not isinstance(parsed, Refusal):
            await self._hold_inbound(parsed)

    async def _hold_inbound(self, parsed: TeamsInbound) -> None:
        """Admit and hold a message parsed while draining, if it would start a turn."""
        if self._writes and self._is_row(parsed):
            await self._hold_arriving_row(parsed)
            return
        if parsed.by_name:
            if not await self._plain_text_mentions_on(parsed.channel_id):
                return
            parsed = _as_mention(parsed)
        # Unaddressed chatter is not held: the participation it could feed is cancelled.
        if parsed.unprompted:
            return
        state = await self._post_state(parsed.channel_id, parsed.thread_id)
        if state is ProtectionState.PROTECTED:
            return
        try:
            claimed = await self._admissions.claim(parsed, now=datetime.now(UTC))
        except _DB_ERRORS as exc:
            # Unrecorded, a redelivery could be answered too: stay silent.
            log.error("teams.admission.claim_failed", exc_info=exc)
            return
        if claimed and state.may_post:
            # An unread policy is still kept: its replay reads it again before any post.
            await self._hold([parsed])

    async def _admit(self, parsed: TeamsInbound) -> None:
        """Claim the message's admission, then run the intake; a duplicate stops here.

        Claimed first, so a drain during a slow boot sweep leaves it for the next boot.
        """
        if self._writes and self._is_row(parsed) and _asks(parsed):
            await self._admit_row(parsed)
            return
        if not await self._claim(parsed):
            return
        if self._recovery is not None:
            await asyncio.shield(self._recovery)  # a predecessor's replays go first
        await self._intake(parsed)

    async def _claim(self, parsed: TeamsInbound) -> bool:
        """Admit the message; False for a duplicate, or when the claim could not be recorded."""
        try:
            claimed = await self._admissions.claim(parsed, now=datetime.now(UTC))
        except _DB_ERRORS as exc:
            # Unrecorded, a redelivery could be answered too: stay silent.
            log.error("teams.admission.claim_failed", exc_info=exc)
            return False
        if not claimed:
            log.info("teams.message.duplicate", conversation_type=parsed.kind)
        return bool(claimed)

    async def _intake(self, parsed: TeamsInbound, *, grip: Grip | None = None) -> None:
        """Route an admitted message as a fresh one: a replay takes this path too."""
        kept = _kept(grip)
        if parsed.by_name:
            await self._route_by_name(parsed, **kept)
        elif parsed.unprompted:
            await self._observe(parsed)
        else:
            await self._handle(parsed, **kept)

    # --- rows: a writer's messages in channels and group chats ---

    def _is_row(self, inbound: TeamsInbound) -> bool:
        """Whether a writer records how this message ends. Ask `_writes` first."""
        return inbound.kind != "dm"

    async def _has_row(self, inbound: TeamsInbound) -> bool | None:
        """Whether the message was routed before; None when that cannot be read."""
        try:
            return await self._messages.bounded(CALL_S, self._admissions.exists(inbound))
        except Exception as exc:
            log.warning("teams.admission.read_failed", error_type=type(exc).__name__)
            return None

    async def _kept_from_workflows(self, inbound: TeamsInbound) -> bool:
        """Keep a message from the turns when a workflow would take it, or nobody can tell, and it
        cannot be offered to one: it ends as failed, and the pass asks its sender to send it
        again. Offered later, an answer could meet another question, and a run start twice."""
        if await self._wanted(inbound) is False:
            return False
        await self._claimed(inbound, ended=True)
        return True

    async def _offers(self, inbound: TeamsInbound) -> bool | None:
        """Whether to offer the workflows a message that a boot read back; None when that is all
        for it: it was routed before, or nobody can tell whether a workflow wants it or had it.
        Then its sender is asked to send it again, if it asks Daimon something."""
        if not (self._writes and self._is_row(inbound)):
            return True
        if seen := await self._has_row(inbound):
            return None
        wanted = await self._wanted(inbound, sent_at=sent_by(inbound))
        if wanted is None or (seen is None and (wanted or not _asks(inbound))):
            if _asks(inbound):
                await self._claimed(inbound, ended=True)
            return None
        return wanted

    async def _answer_given(
        self, inbound: TeamsInbound, claiming: Awaitable[bool], *, read_back: bool
    ) -> bool:
        """What `claim_inbound` says. An error there can lose a message that a boot read back, as
        no other may read it: its sender is asked to send it again, if it asks Daimon something."""
        try:
            return await claiming
        except Exception:
            if read_back and self._writes and self._is_row(inbound) and _asks(inbound):
                await self._claimed(inbound, ended=True)
            raise

    async def _wanted(
        self, inbound: TeamsInbound, *, sent_at: datetime | None = None
    ) -> bool | None:
        """Whether a workflow would take the message; None when nobody can tell. Asks only."""

        async def wanted() -> bool:
            asked = self.runtime, inbound, self._tenant_id
            awaited = await workflow_asks.awaits(*asked, sent_at=sent_at)
            return awaited or await workflow_cards.listens_for(*asked)

        try:
            return await self._messages.bounded(CALL_S, wanted())
        except Exception as exc:
            log.warning("teams.workflows.unread", error_type=type(exc).__name__)
            return None

    async def _admit_row(self, parsed: TeamsInbound) -> None:
        if self.draining:  # it passed the intake, workflows included, before the stop
            await self._hold_arriving_row(parsed, routed=True)
            return
        grip = await self._claim_row(parsed)
        if grip is None:
            return
        try:
            if self._recovery is not None:
                await asyncio.shield(self._recovery)
            await self._intake(parsed, grip=grip)
        finally:
            grip.let_go()

    async def _claim_row(
        self, inbound: TeamsInbound, batch: GripBatch | None = None
    ) -> Grip | None:
        """Claim a message whose words are stored; None when it is not for this task to handle.

        Held from before the claim, or the pass could run it again at once.
        """
        if self._cut_off:
            return None
        key, stored = self._admissions.key_of(inbound), body(inbound)
        if batch is None:
            grip = new_grip(self._messages.held, key, stored)
        else:
            grip = batch.take(key, stored)
        claimed = Claim.NO
        try:
            claimed = await self._claimed(inbound)
        finally:
            if claimed is Claim.NO:
                grip.let_go()
        if claimed is Claim.NO:
            return None
        grip.rowless = claimed is Claim.ROWLESS
        return grip

    async def _claimed(self, inbound: TeamsInbound, *, ended: bool = False) -> Claim:
        """The claim's answer, read back from the row when it was lost on its way.

        A row that is there counts as somebody else's even when it is this process's: another
        task may hold it for another delivery. If none does, the pass runs it. With no answer
        at all the sender is told, and may get an answer as well.
        """
        for _ in range(2):
            if not self._messages.handlers_kept:
                return Claim.NO
            try:
                claimed = await self._messages.bounded(
                    CALL_S, self._admissions.claim(inbound, now=datetime.now(UTC), ended=ended)
                )
            except (TimeoutError, *_DB_ERRORS) as exc:
                log.error("teams.admission.claim_failed", exc_info=exc)
            else:
                if claimed is Claim.NO:
                    log.info("teams.message.duplicate", conversation_type=inbound.kind)
                return claimed
            try:
                left = await self._messages.bounded(CALL_S, self._admissions.standing_of(inbound))
            except (TimeoutError, *_DB_ERRORS) as exc:
                log.error("teams.admission.read_failed", error_type=type(exc).__name__)
                break
            if left != "none":
                return Claim.NO
        if inbound.by_name:
            if not await self._typed_names_on(inbound.channel_id):
                return Claim.NO  # off, or unread: a typed name may have asked nothing
            inbound = _as_mention(inbound)
        await self._told(inbound, FAILED_NOTICE)
        return Claim.NO

    async def _parked(self, inbound: TeamsInbound, grip: Grip) -> bool:
        """Whether this process may start nothing more: the message then waits for the next
        one, and its chat is told so. Asked after every wait on the way to a turn."""
        if self._messages.may_act():
            return False
        if grip.rowless:  # no row that a next process could find
            await self._told(inbound, FAILED_NOTICE)
        else:
            await self._hold_row(inbound)
        return True

    async def _hold_row(
        self, inbound: TeamsInbound, *, live: Callable[[], bool] | None = None
    ) -> None:
        """Leave a waiting row for the next process and tell its chat, once.

        The chat's messages take turns, from the record to the result of the send: when one's
        notice does not go out, its record is taken back and the next one tries.
        """
        may = live or self._messages.handlers_live
        if inbound.unprompted:
            return
        chat = inbound.conversation_id
        lock = self._hold_locks.get(chat)
        if lock is None:
            lock = self._hold_locks[chat] = asyncio.Lock()
        async with lock:
            if not may():
                return
            told = False
            try:
                owed = await self._messages.bounded(
                    CALL_S, self._admissions.hold(inbound, proceed=may)
                )
                if not owed:
                    told = True  # by another message, or there is nothing to hold
                    return
                told = await self._send_notice(
                    inbound, HOLDING, live=may, error=False, limit_s=_HOLD_NOTICE_S
                )
            except (TimeoutError, *_DB_ERRORS) as exc:
                log.error("teams.admission.notice_unrecorded", error_type=type(exc).__name__)
            finally:
                if not told:
                    await self._unhold(inbound)

    async def _unhold(self, inbound: TeamsInbound) -> None:
        try:
            await self._messages.bounded(CALL_S, self._admissions.unhold(inbound))
        except (TimeoutError, HandlerRevoked, *_DB_ERRORS) as exc:
            log.error("teams.admission.notice_unrecorded", error_type=type(exc).__name__)

    async def _hold_arriving_row(self, parsed: TeamsInbound, *, routed: bool = False) -> None:
        """A row that arrives during a stop: stored as it came, so a typed name is still one
        for the next process, which reads the setting again. `routed`: no workflow took it."""
        if self._cut_off or not _asks(parsed):
            return
        on = not parsed.by_name or await self._typed_names_on(parsed.channel_id)
        if on is False:
            return
        state = await self._post_state(parsed.channel_id, parsed.thread_id)
        if state is ProtectionState.PROTECTED:
            return
        if not routed and await self._kept_from_workflows(parsed):
            return
        grip = await self._claim_row(parsed)
        if grip is None:
            return
        try:
            if on and state.may_post:
                await self._hold_row(_as_mention(parsed) if parsed.by_name else parsed)
        finally:
            grip.let_go()

    async def _typed_names_on(self, channel_id: str) -> bool | None:
        """`_plain_text_mentions_on`; None when the setting cannot be read."""
        place = FeaturePlace.of(self._tenant_id, "teams", channel_id)
        read = place_feature_or_none(
            self.runtime.sessionmaker, self.runtime.settings, place, "plain_text_mentions"
        )
        try:
            found = await self._messages.bounded(CALL_S, read)
        except TimeoutError:
            return None
        return None if found is None else found.on

    async def _may_notify(self, channel_id: str, thread_id: str, *, unserved: bool = False) -> bool:
        """Whether a notice about a row may be posted there, by fresh reads. `unserved`: also
        for an organisation this process does not serve."""
        state = await self._post_state(channel_id, thread_id)
        return state.may_post and (unserved or await self._standing() == "served")

    async def _may_post_row(self, item: Arrival) -> Literal["yes", "no", "unknown"]:
        if self._messages.lost():
            return "unknown"
        inbound = item.inbound
        state = await self._messages.bounded(
            MAY_POST_S, self._post_state(inbound.channel_id, inbound.thread_id)
        )
        if state is ProtectionState.UNKNOWN or self._messages.lost():
            return "unknown"
        return "yes" if state.may_post else "no"

    async def _send_notice(
        self,
        inbound: TeamsInbound,
        text: str,
        *,
        live: Callable[[], bool],
        sender_only: bool = False,
        error: bool = True,
        unserved: bool = False,
        limit_s: float = _NOTICE_S,
        throttled: Callable[[float], None] | None = None,
    ) -> bool:
        """The one way a row's notice goes out. True only once Teams accepted it; never raises.
        With `throttled` a throttled one is not tried again here: the caller is told the wait.

        The permission is read now, however lately it was read before, and `live` is asked in
        the step of each send. What only the bot could see is answered to its sender alone.
        """
        if inbound.unprompted:
            return False
        allowed = functools.partial(self._may_notify, unserved=unserved)

        async def work(wanted: Callable[[], bool]) -> bool:
            def may() -> bool:
                return wanted() and live()

            with sending_while(may, throttled=throttled):
                return await send(may)

        async def send(may: Callable[[], bool]) -> bool:
            if not await allowed(inbound.channel_id, inbound.thread_id):
                return False
            if inbound.is_targeted:
                return await tell_sender_only(self._notices, inbound, text, live=may, error=error)
            if sender_only:
                return await self._private.tell_sender(
                    inbound,
                    text,
                    error=error,
                    sender=self._notices,
                    guard=SendGuard(may, allowed),
                    live=may,
                )
            if not may():
                return False
            await self._notices.send(
                inbound.conversation_id,
                notice_card(text, error=error),
                service_url=inbound.service_url,
            )
            return True

        try:
            return await self._messages.attempt(limit_s, work)
        except Exception as exc:
            log.warning("teams.notice.failed", error_type=type(exc).__name__)
            return False

    async def _told(
        self,
        inbound: TeamsInbound,
        text: str,
        *,
        sender_only: bool = False,
        error: bool = True,
        unserved: bool = False,
        still: Callable[[], bool] = lambda: True,
    ) -> bool:
        """`_send_notice` of a task that handles the message, while `still`."""
        return await self._send_notice(
            inbound,
            text,
            live=lambda: self._messages.handlers_live() and still(),
            sender_only=sender_only,
            error=error,
            unserved=unserved,
        )

    async def _end_row(
        self,
        inbound: TeamsInbound,
        ending: Literal["failed", "refused"],
        text: str | None,
        *,
        sender_only: bool = False,
        unserved: bool = False,
    ) -> bool:
        """End a waiting row without a turn, and tell its sender `text`; whether this did it.

        On an error nothing is said, and the pass has the row once its grip is let go.
        """
        say = None
        if text is not None:
            say = functools.partial(
                self._told, inbound, text, sender_only=sender_only, unserved=unserved
            )
        return await self._end_rows([self._admissions.key_of(inbound)], ending, say)

    async def _end_rows(
        self,
        keys: Collection[Key],
        ending: Literal["failed", "refused"],
        say: Callable[[], Awaitable[bool]] | None,
        *,
        live: Callable[[], bool] | None = None,
    ) -> bool:
        may = live or self._messages.handlers_live
        if not may():
            return False
        try:
            decided = await end(
                self._messages, keys, ending, say=say, joined_by=self._pass, live=may
            )
        except Exception as exc:
            log.error("teams.admission.finish_failed", error_type=type(exc).__name__)
            return False
        return bool(decided)

    async def _route_row(
        self, inbound: TeamsInbound, tenant_id: uuid.UUID | None, grip: Grip
    ) -> None:
        """`_route` for a row, once its organisation was looked up."""
        if tenant_id is None:
            if grip.rowless:
                await self._told(inbound, DENIED, sender_only=True, unserved=True)
            elif not grip.replayed:  # a replay waits for the organisation
                await self._end_row(inbound, "refused", DENIED, sender_only=True, unserved=True)
            return
        if grip.rowless:  # recorded since: a row like any other, if this claim makes it one
            try:
                claimed = await self._messages.bounded(
                    CALL_S, self._admissions.claim(inbound, now=datetime.now(UTC))
                )
            except (TimeoutError, *_DB_ERRORS) as exc:
                # Silent: if it was recorded, the pass runs it.
                log.error("teams.admission.claim_failed", exc_info=exc)
                return
            if claimed is Claim.ROWLESS:
                await self._told(inbound, DENIED, sender_only=True, unserved=True)
            if claimed is not Claim.ROW:
                return
            grip.rowless = False
        if await self._parked(inbound, grip):
            return
        command = None if inbound.handover_agent_id is not None else self._private.command(inbound)
        if command is None:
            if inbound.is_targeted:
                await self._end_row(inbound, "refused", unsupported(inbound))
            else:
                await self._orchestrate(inbound, tenant_id, grip=grip)
            return
        # Decided and silent before it acts, by a write that sees a stop or a loss under its
        # lock: a command that changes something must not run twice.
        decided = await self._end_rows(
            [self._admissions.key_of(inbound)],
            "refused",
            None,
            live=lambda: self._messages.may_act() and self._messages.handlers_live(),
        )
        if not decided:
            await self._parked(inbound, grip)
            return
        try:
            await self._private.run(inbound, tenant_id, command)
        except _TURN_ERRORS as exc:
            self._log_failed(inbound, exc)
            await self._told(inbound, _FAILED, sender_only=True)

    def _log_failed(self, inbound: TeamsInbound, exc: BaseException) -> None:
        status, error_code = send_error_details(exc)
        log.error(
            "teams.message.failed",
            causes=backend_refusal_causes(exc),
            conversation_id=inbound.conversation_id,
            status=status,
            error_code=error_code,
            exc_info=exc,
        )
        capture_exception_with_scope(exc)

    def _unmark(self, inbound: TeamsInbound) -> None:
        """The queue let go of a message: no mark of waiting stays or comes late."""
        self._queued_here.discard(self._admissions.key_of(inbound))
        self._reactions.clear_queued([inbound])
        self._reactions.mark_waiting(inbound, on=False)

    async def _queue_row(self, inbound: TeamsInbound, tenant_id: uuid.UUID, grip: Grip) -> None:
        """`_orchestrate` for a row whose chat is busy. Called with no await since it looked."""
        assert self._queue is not None
        key, row = inbound.conversation_id, self._admissions.key_of(inbound)
        placed = self._queue.add(key, Arrival(inbound, grip.body))
        if placed == "stopping":
            await self._parked(inbound, grip)
            return
        grip.let_go()  # the queue has it, or, without a lease there, the pass
        if placed != "added":
            log.info("teams.message.not_queued", reason=placed)
            return
        self._queued_here.add(row)
        self._remember_message(inbound)
        allowed = functools.partial(self._may_start_turn, inbound, tenant_id)
        generation = self._processing.generation(key)
        notify = self._processing.should_notify(key)
        self._supersede_batch(inbound)

        async def answer_name() -> str | None:
            return await current_answer_name(
                self.runtime.sessionmaker,
                tenant_id=tenant_id,
                platform="teams",
                channel_id=inbound.channel_id,
                thread_id=inbound.thread_id,
                user_id=inbound.user_id,
                default=self.runtime.deployment_default,
            )

        def still_waits() -> bool:
            """Asked in the step of whatever says so; no more of it once a stop began."""
            here = row in self._queued_here and self._processing.is_current(key, generation)
            return here and self._messages.may_act()

        self._reactions.mark_queued(inbound, allowed=allowed, still=still_waits)
        if _steerable(inbound):
            offer = await self._queue.offer_for_answer(
                key,
                inbound.user_id,
                inbound.text,
                inbound.activity_id,
                answer=answer_name,
                load=self._load(inbound, limit_s=OFFER_LOAD_S),
            )
            if offer in ("taken", "offered"):
                if still_waits():  # 👀 for ⌛ says the running reply took it.
                    self._reactions.clear_queued([inbound])
                    self._reactions.mark_waiting(
                        inbound, on=True, allowed=allowed, still=still_waits
                    )
                return
        if notify and await allowed():
            await self._told(inbound, QUEUE_NOTICE, still=still_waits)

    async def _run_row(
        self, inbound: TeamsInbound, tenant_id: uuid.UUID, ticket: TurnTicket, grip: Grip
    ) -> None:
        """`_orchestrate` for a row whose chat is free: answer it, and what arrives meanwhile."""
        assert self._queue is not None
        key = inbound.conversation_id
        async with self._leased(key, ticket) as lease:
            if lease is not None and self._queue.add(key, Arrival(inbound, grip.body)) == "added":
                grip.let_go()
                await self._drain_rows(lease, tenant_id)
                return
        await self._parked(inbound, grip)

    @contextlib.asynccontextmanager
    async def _leased(
        self, key: str, ticket: TurnTicket
    ) -> AsyncIterator[Lease[str, Arrival] | None]:
        """`_holding` for a chat whose follow-ups the queue has. None when nothing may start."""
        assert self._queue is not None
        with holding(ticket):
            # Asked before the claim, which begins a reply.
            if key in self._processing or not self._messages.may_act():
                yield None
                return
            self._processing.add(key)
            lease = self._queue.own(key)
            if lease is None:
                self._release(key)
                yield None
                return

            def live() -> bool:
                return leaving.live and self._messages.may_send()

            async def say(item: Arrival) -> bool:
                return await self._send_notice(item.inbound, _FAILED, live=live, limit_s=5.0)

            async def hold(item: Arrival) -> None:
                await self._hold_row(item.inbound, live=live)

            try:
                yield lease
            finally:
                leaving = lease.release(say=say, hold=hold)

    async def _drain_rows(self, lease: Lease[str, Arrival], tenant_id: uuid.UUID) -> None:
        with contextlib.suppress(StartRefused):  # what waits is held as the lease is let go
            await lease.drain(
                compose=_arrivals_by_author,
                run=functools.partial(self._run_rows, lease, tenant_id),
            )

    async def _run_rows(
        self,
        lease: Lease[str, Arrival],
        tenant_id: uuid.UUID,
        batch: list[Arrival],
        handed: Callable[[Collection[Key]], None],
    ) -> Collection[Key]:
        """One author's turn. Returns the messages that are another's by now: then none ran."""
        arrivals = {self._admissions.key_of(item.inbound): item for item in batch}
        for item in batch:
            self._unmark(item.inbound)
        # Only a read: the words stay until the card is owed.
        try:
            mine = await self._messages.bounded(
                CALL_S, self._admissions.still_mine([item.inbound for item in batch])
            )
        except (TimeoutError, *_DB_ERRORS) as exc:
            log.error("teams.admission.read_failed", error_type=type(exc).__name__)
            handed(arrivals.keys())  # the pass runs them again
            return ()
        if gone := arrivals.keys() - mine:
            return gone
        if not self._messages.may_act():
            raise StartRefused
        turn = _compose([item.inbound for item in batch])
        hand_over = HandOver(turn, arrivals, handed)
        self._hand_overs.add(hand_over)
        try:
            await self._run_row_turn(turn, tenant_id, hand_over)
        finally:
            self._hand_overs.discard(hand_over)
        if hand_over.lost:
            return hand_over.lost
        if hand_over.stopped:
            raise StartRefused
        await self._dispatch_continuations(
            turn.thread_id, tenant_id, turn.service_url, start_turn=lease.start_turn
        )
        return ()

    async def _run_row_turn(
        self, turn: TeamsInbound, tenant_id: uuid.UUID, hand_over: HandOver
    ) -> None:
        """`_run_turn_guarded` for rows: an error before the card is owed ends them, a later
        one is told by `_card_failed`. Any other error before it is the queue's to end."""
        try:
            await self._run_turn(turn, tenant_id, hand_over=hand_over)
        except Exception as exc:
            self._card_failed(turn, hand_over, exc)  # unless the turn did that, or has a card
            known = isinstance(exc, _TURN_ERRORS)
            if known:
                log.error(
                    "teams.turn.failed",
                    causes=backend_refusal_causes(exc),
                    conversation_id=turn.conversation_id,
                    exc_info=exc,
                )
                capture_exception_with_scope(exc)
            if hand_over.failure is not None:
                await asyncio.shield(hand_over.failure)
            elif hand_over.phase == "waiting" and known:
                hand_over.phase = "over"
                say = functools.partial(self._told, turn, failure_notice(exc))
                await self._end_rows(hand_over.arrivals.keys(), "failed", say)
                hand_over.handed()
            elif hand_over.phase == "recorded" and known:
                await self._told(turn, failure_notice(exc))
            if not known:
                raise

    async def _hand_to_card(
        self, inbound: TeamsInbound, tenant_id: uuid.UUID, hand_over: HandOver
    ) -> uuid.UUID | None:
        """Decide a turn's messages for its card, in the transaction that records the card's
        intent. None when it has none to answer, or may not start any more."""
        try:
            async with self.runtime.sessionmaker.begin() as session:
                intent = await self._create_intent(session, inbound, tenant_id)
                lost = await decide_at_card(
                    session,
                    TEAMS_MESSAGES,
                    hand_over.arrivals.keys(),
                    me=self.runtime.owner_key,
                    intent_id=intent.id,
                    proceed=self._messages.may_act,
                )
                # Before `lost` is read: a stop under the lock leaves them all undecided, and
                # one that came after it must still roll both writes back.
                self._messages.require_handlers()
                if not self._messages.may_act():
                    raise StartRefused
                if lost:
                    raise _LostAtCard(lost)
                hand_over.phase = "attempted"  # from here only the commit's answer is missing
        except _LostAtCard as error:
            hand_over.lost, hand_over.phase = error.keys, "over"
            return None
        except StartRefused:
            hand_over.stopped = True
            return None
        except BaseException as exc:
            self._card_failed(inbound, hand_over, exc)
            raise
        hand_over.phase, hand_over.intent_id = "committed", intent.id
        hand_over.handed()
        return intent.id

    def _card_failed(
        self,
        turn: TeamsInbound,
        hand_over: HandOver,
        exc: BaseException,
        lifecycle: TeamsTurnLifecycle | None = None,
    ) -> None:
        """A turn ended after it was handed to its card and before the card was recorded:
        tell the sender and record it, in a task that outlives this one. No await, so that
        nothing comes before it. Once for a turn: whoever asks later finds it `over`.

        A lost process records it too, as not told: nobody else knows that the card never went
        up. It says nothing itself, and a card that is up is left to the next process's sweep,
        which needs the card's id (`_keep_card`)."""
        if not hand_over.in_doubt:
            return
        raised = hand_over.phase == "attempted"
        hand_over.phase = "over"  # first: nobody starts a second one
        card = lifecycle if lifecycle is not None and lifecycle.posted_id else None
        cancelled = isinstance(exc, asyncio.CancelledError)
        if not self._messages.handlers_kept:  # given up: this task may write nothing
            hand_over.handed()
            return
        if card is not None and (cancelled or self._messages.lost()):
            hand_over.failure = self._keep_card(hand_over, card)
            hand_over.handed()
            return

        async def say(wording: Literal["failed", "uncertain"]) -> bool:
            if cancelled:  # recorded as not told: the pass tells it
                return False
            text = UNSURE_NOTICE if wording == "uncertain" else failure_notice(exc)
            if card is not None:
                return await self._close_card(card, text)
            return await self._send_notice(
                turn, text, live=lambda: self._messages.may_send() and not self._pass.cut_off
            )

        hand_over.failure = start_live_failure(
            self._messages,
            self._pass,
            hand_over.arrivals.keys(),
            say=say,
            commit_raised=raised,
            bodies={key: item.body for key, item in hand_over.arrivals.items()},
            say_s=_NOTICE_S,
        )
        hand_over.handed()

    def _keep_card(self, hand_over: HandOver, card: TeamsTurnLifecycle) -> asyncio.Future[None]:
        """Store the id of a card that is up, in a task that outlives the turn's. When it cannot
        be stored, the next process's sweep looks for the card in a channel's thread. It finds
        none in a group chat: there the turn is recorded as failed and not told, and the pass
        tells it."""
        intent_id, message_id = hand_over.intent_id, card.posted_id
        assert intent_id is not None and message_id is not None
        findable = self._reader is not None and root_id(hand_over.turn.conversation_id) is not None

        async def write() -> bool:
            async with self._messages.transaction() as session:
                if await record_turn_card_message(session, id=intent_id, message_id=message_id):
                    return True
                known = await get_turn_card_intent(session, id=intent_id)
            # With its id, whoever retired the intent has closed the card.
            return known is not None and known.message_id == message_id

        async def not_told(_: object) -> bool:
            return False

        async def keep() -> None:
            kept = False
            try:
                kept = await self._messages.bounded(CALL_S, write())
            except Exception as exc:
                log.error("teams.turn_card_intent.id_not_kept", error_type=type(exc).__name__)
            finally:  # also when the end of the stop cuts it
                if not (kept or findable):
                    start_live_failure(
                        self._messages,
                        self._pass,
                        hand_over.arrivals.keys(),
                        say=not_told,
                        commit_raised=False,
                        bodies={key: item.body for key, item in hand_over.arrivals.items()},
                    )

        keeping = asyncio.create_task(keep(), name="teams.card-id")
        self._pass.join_at_close(keeping)
        return keeping

    async def _close_card(self, card: TeamsTurnLifecycle, text: str) -> bool:
        """Put `text` into a card that is up; True as soon as Teams took it, whether or not
        the bookkeeping of that edit ends."""
        now, given_up = asyncio.get_running_loop().time, False
        by = now() + _NOTICE_S

        def live() -> bool:
            wanted = not given_up and now() < by
            return wanted and self._messages.may_send() and not self._pass.cut_off

        if not live():
            return False
        with sending_while(live):  # the task keeps it, for an edit that waits
            closing = self.spawn(card.close_with_notice(text), name="teams.card-notice")
        landed = asyncio.ensure_future(card.notice_landed.wait())
        try:
            await asyncio.wait({closing, landed}, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            given_up = True
            closing.cancel()
            raise
        finally:
            landed.cancel()
        return card.notice_landed.is_set()

    async def _refuse_row_turn(
        self, inbound: TeamsInbound, hand_over: HandOver, text: str | None, *, sender_only: bool
    ) -> None:
        """Admission refused a turn: end its messages, and say why if there is a reason to."""
        say = None
        if text is not None:
            say = functools.partial(self._told, inbound, text, sender_only=sender_only)
        hand_over.phase = "over"
        await self._end_rows(hand_over.arrivals.keys(), "refused", say)
        hand_over.handed()

    def awaited_at_stop(self) -> contextlib.AbstractContextManager[None]:
        """Have a writer's stop wait for the current task until the block ends."""
        return entered(self.entries) if self._writes else contextlib.nullcontext()

    @property
    def form_rows(self) -> FormRows | None:
        """How the wizard keeps a submitted form; None with the setting off."""
        return _Forms(self) if self._writes else None

    def hold_form(self, inbound: TeamsInbound) -> Grip | None:
        """A form is this process's from before the transaction that submits it."""
        if not self._is_row(inbound):
            return None
        return new_grip(self._messages.held, self._admissions.key_of(inbound), body(inbound))

    async def admit_form(self, session: AsyncSession, inbound: TeamsInbound) -> Claim:
        if not self._messages.may_act():
            return Claim.NO  # the form stays open, for the next process
        return await self._admissions.claim_in(session, inbound, now=datetime.now(UTC))

    async def form_standing(self, inbound: TeamsInbound) -> Literal["mine", "other", "none"]:
        return await self._messages.bounded(CALL_S, self._admissions.standing_of(inbound))

    def start_form_turn(self, inbound: TeamsInbound, grip: Grip) -> None:
        """Run a stored form's turn in a task that owns its grip; past a stop it waits."""
        if self._cut_off or not self._messages.may_act():
            grip.let_go()
            return
        task = self.spawn(self._handle(inbound, grip=grip), name="teams.wizard-turn")
        task.add_done_callback(lambda _: grip.let_go())

    async def _finish(
        self, items: list[TeamsInbound], *, answered: bool = False
    ) -> list[TeamsInbound]:
        """The admission fence before a turn or an answer: the items this process may act on.
        `answered`: a running reply has them already, or a notice spoke for them.

        On a database error none: they stay unhandled and silent, kept for the reclaim
        loop to run again.
        """
        try:
            return await self._admissions.finish(items, answered=answered)
        except _DB_ERRORS as exc:
            log.error("teams.admission.finish_failed", exc_info=exc)
            self._unfenced.extend(items)
            return []

    def reprovision(self) -> None:
        """Provision the tenant again in the background, as after an install clears its archive."""
        self.spawn(self._provision(), name="teams.provision")

    async def _provision(self) -> None:
        settings = self.runtime.settings
        public_url = str(settings.mcp.public_url) if settings.mcp.public_url else None
        await provision_configured_tenant(
            anthropic=self.runtime.anthropic,
            sessionmaker=self.runtime.sessionmaker,
            defaults_root=settings.defaults_root,
            deployment_default=self.runtime.deployment_default,
            public_url=public_url,
            entra_tenant_id=self._teams.tenant_id,
            signup_credit=settings.billing.signup_credit,
            settings=settings,
            admin_ids=await boot_owner_ids(self.runtime, self._teams),
            allowed=AllowedWorkspaces.of(settings),
        )

    def begin_stop(self, at: float) -> None:
        """A stop was asked for at `at` (`time.monotonic`), or the process ends without one.
        From this step on no round looks for messages, and a writer starts no turn but those
        whose card is already recorded, sends no offer and runs nothing again; what arrives is
        held for the next process. Never call it from a signal handler, which can interrupt
        the queue."""
        self.taking_over_ended = True
        self.runtime.turn_deps.running_turns.begin_shutdown()
        self._pass.freeze()
        if self._queue is None:
            return
        if self._stopped_at is None:
            self._stopped_at = at
        self.draining = True
        self._queue.stop()

    async def _drain_writer(self, timeout: float) -> None:
        """A writer's `drain`. `timeout` counts from the stop signal, and every step after it
        has a share of a budget that leaves room before its container is killed."""
        assert self._queue is not None
        self.begin_stop(time.monotonic())
        self._dm_bursts.stop()
        if self._participation is not None:
            self._participation.cancel_all()
        pollers = {poller for poller in self._pollers() if poller is not None}
        for poller in pollers:
            poller.cancel()

        def working() -> set[asyncio.Task[Any]]:
            tasks = {*pollers, *self._tasks, *self.entries}
            if self._recovery is not None:
                tasks.add(self._recovery)
            return {task for task in tasks if not task.done()}

        now = time.monotonic
        deadline = (now() if self._stopped_at is None else self._stopped_at) + timeout
        self._starts_end = deadline
        cancelled: set[asyncio.Task[Any]] = set()
        try:
            while (tasks := working()) and (left := deadline - now()) > 0:
                await asyncio.wait(tasks, timeout=left)
            self._cut_off = True
            await self._cancel_all(working, cancelled)
        finally:
            self._cut_off = True
            self.runtime.turn_deps.running_turns.begin_shutdown()  # a turn keeps its marker
            for task in working() - cancelled:  # if this was cancelled: a card could still go up
                task.cancel()
            # A turn that is not over by now could not record this itself any more.
            for hand_over in list(self._hand_overs):
                self._card_failed(
                    hand_over.turn, hand_over, asyncio.CancelledError(), hand_over.card
                )
            self._messages.revoke_handlers()
            try:
                await self._queue.close(within_s=QUEUE_CLOSE_S)
            finally:
                await self._close_pass()
        rest = (self._reactions.close(), self._messages.calls_ended())
        ending = [asyncio.ensure_future(step) for step in rest]
        await asyncio.wait(ending, timeout=REACTIONS_CLOSE_S)
        for step in ending:
            step.cancel()
        self.outputs.close()

    async def end_without_drain(self) -> None:
        """End what needs the clients and the owner key, which are given up next, if nothing
        drained it, as after an error or a second Ctrl+C. Call `begin_stop` first."""
        if self._writes:
            if not self._cut_off:
                await self.drain(timeout=0)
            return
        if self._pass_loop is not None:
            self._pass_loop.cancel()
            await asyncio.gather(self._pass_loop, return_exceptions=True)
        await self._close_pass()

    async def _cancel_all(
        self, working: Callable[[], set[asyncio.Task[Any]]], cancelled: set[asyncio.Task[Any]]
    ) -> None:
        """Cancel what still runs, what that starts included, and wait `CANCEL_JOIN_S` for it.
        `cancelled` gets every task this has cancelled."""
        self.runtime.turn_deps.running_turns.begin_shutdown()  # a turn keeps its marker
        now = asyncio.get_running_loop().time
        deadline = now() + CANCEL_JOIN_S
        while tasks := working():
            for task in tasks - cancelled:
                task.cancel()
            cancelled |= tasks
            if (left := deadline - now()) <= 0:
                log.warning("teams.drain.stuck", tasks=len(tasks))
                return
            await asyncio.wait(tasks, timeout=left, return_when=asyncio.FIRST_COMPLETED)

    async def _close_pass(self) -> None:
        """Close the pass and wait until it is closed, also when this is cancelled meanwhile:
        its last tries need the database. Afterwards nothing of it writes or sends."""
        cancelled = False
        try:
            while True:
                try:
                    left = await self._pass.close(within_s=PASS_CLOSE_S)
                except CloseAborted as aborted:
                    left = aborted.left
                except asyncio.CancelledError:
                    cancelled = True
                    continue
                break
            if left.unrecorded or left.rows:
                log.warning(
                    "teams.messages.close_abandoned", unrecorded=left.unrecorded, rows=left.rows
                )
        finally:
            self._messages.shut()
        if cancelled:
            raise asyncio.CancelledError

    def _pollers(self) -> tuple[asyncio.Task[None] | None, ...]:
        return (
            self._wake_poller,
            self._delivery_poller,
            self._budget_alert_poller,
            self._reclaimer,
            self._pass_loop,
            self._renewals,
            self._channel_listing,
            self._member_rounds,
        )

    async def drain(self, timeout: float) -> None:
        """Stop admitting, give turns, output sweeps and the boot sweep `timeout`, then
        cancel the rest.

        Work spawned meanwhile, such as the output sweep of a turn that ends
        during the drain, gets the same deadline. A cancelled turn keeps its
        marker and card intent, so the next boot's sweep edits its card to
        interrupted; a cancelled output sweep leaves its files listed for the
        session's next sweep.
        """
        self.runtime.turn_deps.running_turns.begin_shutdown()
        self._pass.freeze()
        if self._writes:
            await self._drain_writer(timeout)
            return
        self.draining = True
        self._dm_bursts.stop()
        if self._participation is not None:
            self._participation.cancel_all()
        for poller in self._pollers():
            if poller is not None:
                # Wake dispatches drain with the turns; due rows wait for the next boot, and
                # a delivery cut short settles as interrupted, never posted twice.
                poller.cancel()
                await asyncio.gather(poller, return_exceptions=True)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            tasks = set(self._tasks)
            if self._recovery is not None and not self._recovery.done():
                tasks.add(self._recovery)
            if not tasks:
                break
            if (left := deadline - loop.time()) > 0:
                await asyncio.wait(tasks, timeout=left)
                continue
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            break
        await self._close_pass()
        # A held message keeps its ⌛ until the next boot replays it (`_replay_chat`).
        await self._reactions.close()
        self.outputs.close()

    async def _is_admin(self, inbound: TeamsInbound) -> bool:
        return await inbound_is_admin(self.runtime, self._teams, inbound)

    async def _role(self, inbound: TeamsInbound) -> Role | None:  # None: owners unknown
        return await inbound_role(self.runtime, self._teams, inbound)

    def _first_delivery(self, conversation_id: str, activity_id: str) -> bool:
        key = (conversation_id, activity_id)
        if key in self._seen:
            return False
        self._seen[key] = None
        while len(self._seen) > _SEEN_ACTIVITY_CAP:
            self._seen.popitem(last=False)
        return True

    @_awaited_at_stop
    async def handle_message(self, ctx: ActivityContext[MessageActivity]) -> None:
        """SDK message handler: verify, then hand off. Returns before any turn work."""
        activity = ctx.activity
        if not self._first_delivery(activity.conversation.id, activity.id):
            return
        if self.draining:
            await self._hold_arrival(activity, ctx.conversation_ref.service_url)
            return
        if self._installs is not None:
            # Inline: a no-op once the team is recorded in this process.
            await self._installs.observe(activity)
        parsed = parse_inbound(
            activity,
            configured_tenant=self._teams.tenant_id,
            service_url=ctx.conversation_ref.service_url,
        )
        if isinstance(parsed, Refusal):
            await self._refuse(
                parsed,
                activity.conversation.id,
                activity.id,
                activity.conversation.conversation_type,
                reply_privately(ctx, guard=self._guard),
            )
            return
        if parsed.kind == "channel" and parsed.team_id and self._subscriptions is not None:
            self._subscriptions.notice(
                SeenChannel(
                    team_id=parsed.team_id,
                    team_group_id=parsed.team_group_id,
                    channel_id=parsed.channel_id,
                    channel_type=parsed.channel_type,
                    channel_name=parsed.channel_name,
                    team_name=parsed.team_name,
                    bot_name=parsed.bot_name,
                    service_url=parsed.service_url,
                )
            )
        self._dispatch_inbound(parsed)

    @_awaited_at_stop
    async def handle_graph_message(
        self,
        message: GraphMessage,
        channel: TeamsChannelSubscriptionRow,
        *,
        mentions: bool = False,
    ) -> None:
        """A message Graph reported from a subscribed channel, admitted as a Bot Framework one.

        Its admission row is keyed like the activity's (`admission_channel`), so a
        message seen both ways runs once, across restarts too. The parse drops
        @mentions first, as Bot Framework delivers those, unless `mentions`: a
        boot's catch-up makes up for a restart's gap, when it could not. While
        draining it is held as an activity would be: Graph never resends a
        notice answered 202, and the caller moves its watermark past it, so the
        next boot's reclaim runs it.
        """
        if await self._refused_now():
            return  # the list refuses this organisation: Graph's notices are not handled either
        source = GraphSource.of_subscription(channel)
        parsed = self._parse_graph(message, source, mentions=mentions)
        if self.draining:
            if not isinstance(parsed, Refusal):
                await self._hold_inbound(parsed)
        elif not isinstance(parsed, Refusal):
            self._dispatch_inbound(parsed, read_back=mentions)
        else:
            await self._refuse_graph(parsed, message, source)

    @_awaited_at_stop
    async def catch_up_graph_messages(
        self, source: GraphSource, messages: list[GraphMessage]
    ) -> None:
        """Admit and run what a restart's gap lost, read back from one conversation.

        `messages` are oldest first and include @mentions, which Bot Framework did
        not deliver. Each claims the admission row an activity would: one that
        Bot Framework or an earlier boot already admitted is skipped. The rest
        run in order, as a predecessor's reclaimed ones do. Nothing is read once
        draining; the next boot reads again.
        """
        if await self._refused_now():
            return  # the list refuses this organisation: a restart replays nothing for it
        fresh: list[TeamsInbound] = []
        rows: list[tuple[TeamsInbound, Grip]] = []
        batch = GripBatch(self._messages.held)
        try:
            for message in messages:
                if self.draining:
                    break
                try:
                    parsed = self._parse_graph(message, source, mentions=True)
                    if isinstance(parsed, Refusal):
                        await self._refuse_graph(parsed, message, source)
                        continue
                    if (wanted := await self._offers(parsed)) is None:
                        continue
                    if wanted and await self._answer_given(
                        parsed,
                        workflow_asks.claim_inbound(
                            self.runtime,
                            parsed,
                            self._tenant_id,
                            self._sender,
                            self._reader,
                            sent_at=sent_by(parsed),
                        ),
                        read_back=True,
                    ):
                        await self._handled(parsed)
                        continue  # a workflow ask's answer, not a turn
                    if self._ignored_unprompted(parsed):
                        continue
                    if wanted and await workflow_cards.claim_mention(
                        self.runtime, parsed, self._tenant_id, self._sender
                    ):
                        await self._handled(parsed)
                        continue  # a workflow's mention trigger started a run, not a turn
                    if self._writes and self._is_row(parsed) and _asks(parsed):
                        if (grip := await self._claim_row(parsed, batch)) is not None:
                            rows.append((parsed, grip))
                    elif await self._claim(parsed):
                        fresh.append(parsed)
                except Exception:
                    # One message must not strand the rows already claimed for replay.
                    log.exception("teams.restart_catch_up.message_failed")
        finally:
            try:
                for parsed, grip in rows:
                    self._start_replay(parsed, batch.move(grip))
                self._replay(fresh)
            finally:
                batch.close()

    def _parse_graph(
        self, message: GraphMessage, source: GraphSource, *, mentions: bool
    ) -> TeamsInbound | Refusal:
        return parse_graph_message(
            message,
            source,
            configured_tenant=self._teams.tenant_id,
            bot_app_id=self._teams.client_id,
            mentions=mentions,
        )

    async def _refuse_graph(
        self, parsed: Refusal, message: GraphMessage, source: GraphSource
    ) -> None:
        """Answer a refused Graph message in its thread, if it is owed an answer."""
        if parsed.text is None:
            return
        conversation = source.channel_id
        if source.kind == "channel":
            conversation += f";messageid={message.reply_to_id or message.id}"

        async def reply(text: str) -> object:
            return await self._answers.send(
                conversation, notice_card(text), service_url=source.service_url
            )

        await self._refuse(parsed, conversation, message.id, source.kind, reply)

    async def _refuse(
        self,
        refusal: Refusal,
        conversation_id: str,
        message_id: str,
        conversation_type: str | None,
        reply: Callable[[str], Awaitable[object]],
    ) -> None:
        """Answer a refused message where it was posted, once, or drop it silently."""
        # Type and reason only, never the text: these drops are otherwise invisible.
        if refusal.text is None:
            # Debug: with channel-message consent Teams delivers every channel post.
            log.debug(
                "teams.message.ignored",
                conversation_type=conversation_type,
                reason="not_mentioned",
            )
            return
        if refusal.by_name and not await self._plain_text_mentions_on():
            return  # a typed name with the switch off asked nothing
        if not await self._may_post(conversation_id.split(";", 1)[0], conversation_id):
            return
        if self._writes and not self._messages.handlers_live():
            return  # a receipt without its refusal would hide the message from the next process
        try:
            fresh = await self._admissions.claim_receipt(
                conversation_id, message_id, now=datetime.now(UTC)
            )
        except (HandlerRevoked, *_DB_ERRORS) as exc:
            # Unrecorded, another process could send it too: stay silent.
            log.warning("teams.admission.claim_failed", error_type=type(exc).__name__)
            return
        if fresh:
            try:
                await asyncio.wait_for(reply(refusal.text), SEND_TIMEOUT_S)
            except (HandlerRevoked, *TEAMS_SEND_ERRORS) as exc:
                log.warning(
                    "teams.refusal.send_failed",
                    conversation_type=conversation_type,
                    reason=type(exc).__name__,
                )

    def _dispatch_inbound(self, parsed: TeamsInbound, *, read_back: bool = False) -> None:
        """Answer a workflow ask with a verified message, or admit it for the mention,
        typed-name or participation path."""
        self.spawn(self._answer_or_admit(parsed, read_back=read_back), name="teams.turn")

    async def _answer_or_admit(self, parsed: TeamsInbound, *, read_back: bool = False) -> None:
        """`read_back`: a boot found it in the channel, so an ask may have refused it before. It
        is no answer to one that was opened after it was sent."""
        offer = True
        if read_back:
            if (offer := await self._offers(parsed)) is None:
                return
        elif self._writes and self._is_row(parsed) and await self._has_row(parsed):
            return  # routed before: whoever has it finishes it
        if offer and await self._answer_given(
            parsed,
            workflow_asks.claim_inbound(
                self.runtime,
                parsed,
                self._tenant_id,
                self._sender,
                self._reader,
                sent_at=sent_by(parsed) if read_back else None,
            ),
            read_back=read_back,
        ):
            await self._handled(parsed)
            return  # a workflow ask's answer, not a turn
        if self._ignored_unprompted(parsed):
            return
        if offer and await workflow_cards.claim_mention(
            self.runtime, parsed, self._tenant_id, self._sender
        ):
            await self._handled(parsed)
            return  # a workflow's mention trigger started a run, not a turn
        await self._admit(parsed)

    async def _handled(self, parsed: TeamsInbound) -> None:
        """Record an ask's answer as handled, so a restart's catch-up never runs it as a turn."""
        try:
            await self._admissions.record_settled(
                parsed.conversation_id, parsed.activity_id, now=datetime.now(UTC)
            )
        except _DB_ERRORS as exc:
            log.warning("teams.admission.receipt_unrecorded", error_type=type(exc).__name__)

    def _ignored_unprompted(self, parsed: TeamsInbound) -> bool:
        """An unaddressed thread reply with participation off asks nothing: drop it."""
        unwanted = (
            parsed.unprompted
            and not parsed.by_name
            and not may_turn_on(self.runtime.settings, "participation", "teams")
        )
        if unwanted:
            log.debug("teams.message.ignored", conversation_type="channel", reason="disabled")
        return unwanted

    async def _plain_text_mentions_on(self, channel_id: str | None = None) -> bool:
        """Read the typed-mention setting for a message that already names the bot as text.
        A failed read leaves the message unaddressed, as with the setting off."""
        place = FeaturePlace.of(self._tenant_id, "teams", channel_id)
        found = await place_feature(
            self.runtime.sessionmaker, self.runtime.settings, place, "plain_text_mentions"
        )
        return found.on

    async def _route_by_name(self, inbound: TeamsInbound, *, grip: Grip | None = None) -> None:
        """A typed "@<bot name>": a mention with the tenant's switch on, else as before."""
        if grip is not None:
            on = await self._typed_names_on(inbound.channel_id)
            if on is None:
                return  # unread: the row waits, and the pass runs it again
            if on:
                log.info("plain_text_mention.accepted", conversation_type="channel")
                await self._handle(_as_mention(inbound), grip=grip)
                return
            asked_nothing = grip.rowless or await self._end_row(inbound, "refused", None)
            may_judge = may_turn_on(self.runtime.settings, "participation", "teams")
            if asked_nothing and inbound.unprompted and may_judge:
                await self._observe(dataclasses.replace(inbound, by_name=False))
            return
        if await self._plain_text_mentions_on(inbound.channel_id):
            log.info("plain_text_mention.accepted", conversation_type="channel")
            await self._handle(_as_mention(inbound))
            return
        # Off: a root post stays unanswered and a thread reply is screened as before.
        if not await self._finish([inbound]):
            return
        if inbound.unprompted and may_turn_on(self.runtime.settings, "participation", "teams"):
            await self._observe(dataclasses.replace(inbound, by_name=False))

    def start_wizard_turn(self, inbound: TeamsInbound) -> None:
        """Run a submitted form's turn on the ordinary path, as a message would."""
        self.spawn(self._handle(inbound), name="teams.wizard-turn")

    def _participation_for(self, inbound: TeamsInbound) -> TeamsParticipation:
        if self._participation is None:
            settings = self.runtime.settings
            gates = ParticipationGates(
                platform="teams",
                settings=settings.thread_participation,
                sessionmaker=self.runtime.sessionmaker,
                anthropic=self.runtime.anthropic,
                bot_display_name=inbound.bot_name or "daimon",
                markup=settings.billing.markup,
                deployment=settings,
            )
            self._participation = TeamsParticipation(
                gates=gates,
                settings=settings.thread_participation,
                reader=self._reader,
                spawn=self.spawn,
                fire=self._participate,
                is_busy=lambda key: self.draining or key in self._processing,
            )
        return self._participation

    async def _observe(self, inbound: TeamsInbound) -> None:
        """An unmentioned thread reply: one cascade read, then maybe a batch."""

        async def admitted() -> TeamsInbound | None:
            # Only a followed thread pays these reads; a protected one is never judged.
            if not await self._may_post(inbound.channel_id, inbound.thread_id):
                return None
            live = await live_tenant_id(self.runtime.sessionmaker, inbound.entra_tenant_id)
            if live is None:
                return None
            return inbound

        await self._participation_for(inbound).observe(inbound, self._tenant_id, admitted=admitted)

    async def _participate(self, trigger: TeamsInbound, tenant_id: uuid.UUID) -> None:
        """The classifier said reply: run one turn as the burst's author, silently shed.

        Admission, billing and the turn itself are a mention's; only every
        notice is withheld (`_say`, the unprompted lifecycle).
        """
        if self._recovery is not None:
            await asyncio.shield(self._recovery)
        key = trigger.conversation_id
        cap = await self._turn_cap(tenant_id)
        if self.draining or key in self._processing:
            return  # a mention landed while the classifier was deciding
        # Nobody asked for this turn, so nobody waits on it: a free slot or
        # a silent refusal, never the queue.
        ticket = self.turn_queue.try_claim(tenant_id, cap=cap)
        if ticket is None:
            record_refusal(
                self.runtime.sessionmaker,
                tenant_id=tenant_id,
                platform="teams",
                channel_id=trigger.channel_id,
                thread_id=trigger.thread_id,
                alertable=False,
            )
            log.info(
                "turn.skipped.concurrency_shed",
                tenant_id=str(tenant_id),
                in_flight=self.turn_queue.in_flight(tenant_id),
                cap=cap,
                reason="unprompted_at_cap",
            )
            return
        self._remember_message(trigger)
        if self._writes and self._is_row(trigger):
            async with self._leased(key, ticket) as lease:
                if lease is None:
                    return
                if self._participation is not None:
                    await self._participation.record(trigger, tenant_id)
                if not lease.start_turn():
                    return
                await self._run_turn_guarded(trigger, tenant_id)
                await self._dispatch_continuations(
                    trigger.thread_id, tenant_id, trigger.service_url, start_turn=lease.start_turn
                )
                await self._drain_rows(lease, tenant_id)
            return
        async with self._holding(key, ticket):
            # Written on admission, not on answer: a turn that ends silent still spent.
            if self._participation is not None:
                await self._participation.record(trigger, tenant_id)
            await self._run_turns(key, tenant_id, [trigger])

    async def _say(
        self, inbound: TeamsInbound, text: str, *, sender_only: bool = False, error: bool = True
    ) -> None:
        """Post `text` in reply; `sender_only`, or to a targeted message, for its sender alone.

        A red card unless `error=False`, for information.
        """
        if inbound.unprompted:
            # Nobody asked: a refusal or notice per quiet burst would spam the thread.
            log.info("teams.notice.withheld", reason="unprompted")
            return
        if sender_only or inbound.is_targeted:
            await self._private.tell_sender(inbound, text, error=error)
            return
        await self._sender.send(
            inbound.conversation_id, notice_card(text, error=error), service_url=inbound.service_url
        )

    def _post_to(self, inbound: TeamsInbound) -> Callable[[MessageActivityInput], Awaitable[None]]:
        async def post(card: MessageActivityInput) -> None:
            await self._sender.send(inbound.conversation_id, card, service_url=inbound.service_url)

        return post

    async def _personal_grant(
        self, inbound: TeamsInbound, tenant_id: uuid.UUID, admission: Admission
    ) -> bool:
        """Whether the admitted agent still admits this person in their personal chat."""
        groups = await chat_groups(
            self.runtime, tenant_id=tenant_id, user_id=inbound.user_id, fresh=False
        )
        try:
            await require_dm_turn_grant(
                self.runtime.turn_deps,
                admission,
                tenant_id=tenant_id,
                platform="teams",
                user_id=inbound.user_id.lower(),
                groups=groups,
            )
        except DirectMessageAccessRevoked as err:
            await self._post_to(inbound)(notice_card(str(err)))
            return False
        return True

    async def _may_post(self, channel_id: str, thread_id: str) -> bool:
        """True only for an unprotected target; a protected or unreadable one gets nothing."""
        return (await self._post_state(channel_id, thread_id)).may_post

    async def _post_state(self, channel_id: str, thread_id: str) -> ProtectionState:
        state = await protection_state(
            self.runtime.sessionmaker,
            tenant_id=self._tenant_id,
            channel_id=channel_id,
            thread_id=thread_id,
        )
        if not state.may_post:
            log.info(
                "turn.skipped.writers_none",
                channel_id=channel_id,
                thread_id=thread_id,
                state=state.value,
            )
        return state

    async def _handle(self, inbound: TeamsInbound, *, grip: Grip | None = None) -> None:
        """Error boundary around tenant lookup, routing, commands and the turn loop.

        May-post is decided first, so no post below (denial, pointer, shed, error) skips it.
        """
        state = await self._post_state(inbound.channel_id, inbound.thread_id)
        if state is ProtectionState.UNKNOWN:
            if grip is None:
                self._unfenced.append(inbound)  # the policy went unread: retried, not dropped
            return  # a row waits, and the pass runs it again
        if not state.may_post:
            # Nothing to answer, so nothing to replay.
            if grip is None:
                await self._finish([inbound])
            elif not grip.rowless:
                await self._end_row(inbound, "refused", None)
            return
        # For the billing card's names; in the background, never failing the turn.
        remember_inbound(self.runtime.sessionmaker, self._tenant_id, inbound)
        if self._team_listing is not None:
            self.spawn(
                learn_channel(
                    self.runtime.sessionmaker,
                    self._team_listing,
                    inbound,
                    tenant_id=self._tenant_id,
                    asked=self._asked_channels,
                ),
                name="teams.learn-channel",
            )
        try:
            await self._route(inbound, **_kept(grip))
        except _TURN_ERRORS as exc:
            self._log_failed(inbound, exc)
            if grip is None and not await self._finish([inbound]):
                return  # unfinished, it replays: say nothing
            command = (
                inbound.handover_agent_id is None and self._private.command(inbound) is not None
            )
            if grip is None:
                with contextlib.suppress(*TEAMS_SEND_ERRORS):
                    await self._say(inbound, _FAILED, sender_only=command)
            elif grip.rowless:
                await self._told(inbound, _FAILED, sender_only=command)
            elif grip.is_open:  # else the queue has it, or its turn told the person
                await self._end_row(inbound, "failed", _FAILED, sender_only=command)

    async def _route(self, inbound: TeamsInbound, *, grip: Grip | None = None) -> None:
        if self._recovery is not None:
            await asyncio.shield(self._recovery)
        if grip is not None and await self._parked(inbound, grip):
            return
        tenant_id = await live_tenant_id(self.runtime.sessionmaker, inbound.entra_tenant_id)
        if grip is not None:
            await self._route_row(inbound, tenant_id, grip)
            return
        if tenant_id is None:
            if await self._finish([inbound]):
                await self._say(inbound, DENIED, sender_only=True)
            return
        command = None if inbound.handover_agent_id is not None else self._private.command(inbound)
        if command is None and not inbound.is_targeted:
            await self._orchestrate(inbound, tenant_id)
        elif await self._finish([inbound]):
            await self._private.run(inbound, tenant_id, command)

    async def _find_card(self, intent: TurnCardIntentRow) -> str | None:
        """A channel card whose post returned no id, found by its Cancel key."""
        if self._reader is None:
            return None
        async with self.runtime.sessionmaker() as session:
            teams = await list_teams_installations(session, tenant_id=intent.tenant_id)
        return await self._reader.find_card(
            intent.channel_id or intent.thread_id,
            intent.id.hex,
            group_ids=[team.group_id for team in teams],
        )

    async def _turn_cap(self, tenant_id: uuid.UUID) -> int:
        default = self._teams.max_concurrent_turns_per_tenant
        return await get_turn_cap(self.runtime.sessionmaker, tenant_id=tenant_id, default=default)

    async def _attachments(
        self, inbound: TeamsInbound, history_images: Sequence[str] = ()
    ) -> PreparedAttachments:
        """A message's files as a turn takes them."""
        reader = self._reader
        # A channel activity carries only the text: its media are on Graph's copy.
        media = await reader.read_media(inbound) if reader else None
        return await prepare_attachments(
            self.runtime.http_client,
            inbound.files,
            bot_token=self._bot_token,
            service_url=inbound.service_url,
            channel=inbound.kind != "dm",
            channel_media=media,
            graph_token=reader.token if reader else None,
            history_images=history_images,
        )

    def _load(self, inbound: TeamsInbound, *, limit_s: float | None = None) -> Load | None:
        """Read a steered message's files as a new reply's are, all of them in `limit_s`; a
        channel's are on Graph. A message with none has nothing to read, so a steered text
        never waits on Graph."""
        if not inbound.files:
            return None

        async def load() -> Attached:
            reading = self._attachments(inbound)
            if limit_s is None:
                found = await reading
            else:
                # The offer reads the rest after this returns, in what is left of the time.
                by = asyncio.get_running_loop().time() + limit_s
                found = readable_until(by, await self._messages.bounded(limit_s, reading))
            return Attached(
                found.prefix + inbound.text, found.image_blocks, found.videos, found.files
            )

        return load

    async def _orchestrate(
        self, inbound: TeamsInbound, tenant_id: uuid.UUID, *, grip: Grip | None = None
    ) -> None:
        key = inbound.conversation_id
        # Read first: no await may split the queue check from the claim below.
        cap = await self._turn_cap(tenant_id)
        if grip is not None and await self._parked(inbound, grip):
            return
        if replayed := self._replay_queued.get((key, inbound.activity_id)):
            replayed.set()  # wakes only at the next await, after the claim, join or enqueue
        personal = inbound.kind == "dm" and not inbound.setup_thread_id
        if personal and (burst := self._dm_bursts.join(key, inbound)) is not None:
            # The turn waiting or running here answers this message too; a running one
            # may take it at once.
            self._remember_message(inbound)

            async def answer_name() -> str | None:
                return await current_answer_name(
                    self.runtime.sessionmaker,
                    tenant_id=tenant_id,
                    platform="teams",
                    channel_id=inbound.channel_id,
                    thread_id=inbound.thread_id,
                    user_id=inbound.user_id,
                    default=self.runtime.deployment_default,
                )

            if _steerable(inbound):
                await self._processing.offer_for_answer(
                    key,
                    inbound.user_id,
                    inbound.text,
                    inbound.activity_id,
                    answer=answer_name,
                    load=self._load(inbound),
                    may_send=self._may_offer,
                )
            await burst.mark(inbound, self._burst_mark(tenant_id))
            return
        if key in self._processing and grip is not None:
            await self._queue_row(inbound, tenant_id, grip)
            return
        if key in self._processing:
            self._remember_message(inbound)
            self._thread_queue.enqueue(key, inbound)
            allowed = functools.partial(self._may_start_turn, inbound, tenant_id)
            self._reactions.mark_queued(inbound, allowed=allowed)
            generation = self._processing.generation(key)
            notify = self._processing.should_notify(key)
            self._supersede_batch(inbound)

            async def answer_name() -> str | None:
                return await current_answer_name(
                    self.runtime.sessionmaker,
                    tenant_id=tenant_id,
                    platform="teams",
                    channel_id=inbound.channel_id,
                    thread_id=inbound.thread_id,
                    user_id=inbound.user_id,
                    default=self.runtime.deployment_default,
                )

            if _steerable(inbound) and await self._processing.offer_for_answer(
                key,
                inbound.user_id,
                inbound.text,
                inbound.activity_id,
                answer=answer_name,
                load=self._load(inbound),
                may_send=self._may_offer,
            ):
                # 👀 for ⌛ says the running reply took it.
                self._reactions.clear_queued([inbound])
                self._reactions.mark_waiting(inbound, on=True, allowed=allowed)
                return
            if notify and await allowed() and self._processing.is_current(key, generation):
                try:
                    await self._say(inbound, QUEUE_NOTICE)
                except Exception:
                    log.warning("mention_queue.notice_failed", conversation_id=key, exc_info=True)
            return
        # Over the cap the turn queues: it posts the ordinary card and waits
        # after it (`wait_for_slot` in _run_turn). Only a full queue refuses.
        ticket = self.turn_queue.admit(tenant_id, cap=cap, conversation_id=key)
        if ticket is None:
            record_refusal(
                self.runtime.sessionmaker,
                tenant_id=tenant_id,
                platform="teams",
                channel_id=inbound.channel_id,
                thread_id=inbound.thread_id,
            )
            log.info(
                "turn.skipped.concurrency_shed",
                tenant_id=str(tenant_id),
                in_flight=self.turn_queue.in_flight(tenant_id),
                cap=cap,
                reason="queue_full",
            )
            if grip is not None:
                await self._end_row(inbound, "refused", _SHED)
            elif await self._finish([inbound]):
                await self._say(inbound, _SHED)
            return
        self._remember_message(inbound)
        self._supersede_batch(inbound)
        if grip is not None:
            await self._run_row(inbound, tenant_id, ticket, grip)
            return
        async with self._holding(key, ticket):
            if personal:
                await self._answer_burst(key, tenant_id, [inbound])
            else:
                await self._run_turns(key, tenant_id, [inbound])

    async def _answer_burst(self, key: str, tenant_id: uuid.UUID, held: list[TeamsInbound]) -> None:
        """A personal chat's burst, as on Discord and Slack (`DmBurst`): its first message
        waits for the rest (`dm_debounce_seconds`), and what arrives while it waits or a
        turn runs joins it with 👀 (`_orchestrate`), so one turn answers each group. A chat
        with no agent is routed first (`route_personal_chat`), held while the person picks;
        a refusal or an expired pick settles the burst. Messages that queued behind other
        work in the chat (`_run_turns`) open one too.

        Opened before any await, so no message slips past it into the chat's queue. As
        that queue's drain does, an error or cancellation leaves only the messages no turn
        took yet, and they go back to it, which `_holding` answers or holds.
        """
        burst = self._dm_bursts.open(key, held[0])
        for item in held[1:]:
            burst.add(item)
        taken: set[int] = set()
        mark = self._burst_mark(tenant_id)

        async def answer(group: list[TeamsInbound]) -> None:
            taken.update(map(id, group))
            await self._run_turns(key, tenant_id, group, burst=True)

        async def steered(items: list[TeamsInbound]) -> None:
            taken.update(map(id, items))
            await self._finish(items, answered=True)

        try:
            routed = await route_personal_chat(
                self.runtime,
                held[0],
                tenant_id=tenant_id,
                post=self._post_to(held[0]),
                burst=burst,
                bursts=self._dm_bursts,
                mark=mark,
            )
            if not routed:
                if not burst.stopped:  # one notice speaks for the whole burst
                    await self._finish(await self._dm_bursts.end(burst), answered=True)
                return
            seconds = await debounce_seconds(
                self.runtime.sessionmaker, self.runtime.settings, tenant_id, "teams"
            )
            await burst.answer(seconds, mark, answer, steered)
        finally:
            left = await self._dm_bursts.end(burst)
            if left := [item for item in left if id(item) not in taken]:
                self._pending.setdefault(key, []).extend(left)

    def held_dm_pick(self, chat: str, pick_id: str) -> DmBurst[TeamsInbound] | None:
        """Return only the burst that posted this pick card on this process."""
        return self._dm_bursts.card_burst((chat, pick_id))

    def refuse_dm_pick(self, chat: str, pick_id: str, burst: DmBurst[TeamsInbound]) -> bool:
        """Refuse the card's burst only while it is still waiting for that card."""
        return self._dm_bursts.refuse_card((chat, pick_id), burst)

    def _burst_mark(self, tenant_id: uuid.UUID) -> BurstMark[TeamsInbound]:
        """A burst's 👀, only where admission would let the message start a turn."""

        async def mark(item: TeamsInbound, on: bool) -> None:
            allowed = functools.partial(self._may_start_turn, item, tenant_id)
            self._reactions.mark_waiting(item, on=on, allowed=allowed if on else None)

        return mark

    async def _may_start_turn(self, inbound: TeamsInbound, tenant_id: uuid.UUID) -> bool:
        """Whether admission's people-and-place gates let `inbound` start a turn there.

        ⌛ and a burst's 👀 say an answer is coming, so a protected place or someone off the
        invoker allowlist gets none; nor does anyone while the policy cannot be read.
        """
        try:
            async with self.runtime.sessionmaker() as session:
                policy = await load_access_policy(session, tenant_id=tenant_id)
        except (AccessPolicyUnreadable, *_DB_ERRORS):
            return False
        subject = build_subject(
            is_admin=await self._is_admin(inbound), platform_user_id=inbound.user_id
        )
        place = build_turn_place(channel_id=inbound.channel_id, thread_id=inbound.thread_id)
        return bool(authorize(policy, subject=subject, action=Action.START_TURN, place=place))

    def _supersede_batch(self, inbound: TeamsInbound) -> None:
        """A mention's turn owns the thread now: drop its waiting batch, whose replies it replays.

        Not on arrival: a mention refused before here (protected, command, shed) drops nothing.
        """
        if inbound.kind == "channel" and self._participation is not None:
            self._participation.cancel(inbound.conversation_id)

    def _remember_message(self, inbound: TeamsInbound) -> None:
        self._last_message_at.setdefault(inbound.conversation_id, {})[inbound.user_id] = (
            datetime.now(UTC)
        )

    @contextlib.asynccontextmanager
    async def _holding(self, key: str, ticket: TurnTicket) -> AsyncIterator[None]:
        """Hold a chat and a turn slot (or a place in the queue); on exit, answer
        what could not run."""
        self._thread_queue.claim(key)
        try:
            with holding(ticket):
                yield
        finally:
            self._release(key)
            unstarted = self._pending.pop(key, [])
            self._reactions.clear_queued(unstarted)
            if self.draining:
                if unstarted:
                    await self._hold(unstarted)
            elif unstarted:
                for item in await self._finish(unstarted):
                    with contextlib.suppress(*TEAMS_SEND_ERRORS):
                        await self._say(item, _FAILED)

    @property
    def _thread_queue(self) -> ThreadQueue[str, TeamsInbound]:
        return ThreadQueue(self._processing, self._pending, start_turn=self._processing.start_turn)

    async def _run_turns(
        self, key: str, tenant_id: uuid.UUID, queued: list[TeamsInbound], *, burst: bool = False
    ) -> None:
        """One turn per author, composed of the messages its fence still held. Outside a
        `burst`, a personal chat's queued messages open one, which routes them first."""

        async def run(batch: list[TeamsInbound]) -> None:
            self._reactions.clear_queued(batch)
            for item in batch if not burst else ():
                self._reactions.mark_waiting(item, on=False)  # a steered message's 👀
            if self.draining:
                # A turn started now would be cut off: `_holding` holds these instead.
                self._pending.setdefault(key, []).extend(batch)
                return
            if not burst and batch[0].kind == "dm" and not batch[0].setup_thread_id:
                await self._answer_burst(key, tenant_id, batch)
                return
            kept = await self._finish(batch)  # one another process has drops alone
            if not kept:
                return
            turn = await route_to_setup(self.runtime.sessionmaker, _compose(kept), tenant_id)
            await self._run_turn_guarded(turn, tenant_id)
            await self._dispatch_continuations(turn.thread_id, tenant_id, turn.service_url)

        def compose(queued: list[TeamsInbound]) -> list[list[TeamsInbound]]:
            if self.draining and queued:
                self._pending.setdefault(key, []).extend(queued)
                return []
            return _by_author(queued)

        async def steered(items: list[TeamsInbound]) -> None:
            for item in items:
                self._reactions.mark_waiting(item, on=False)
            await self._finish(items, answered=True)

        await self._thread_queue.drain(
            key,
            initial=_by_author(queued),
            compose=compose,
            run=run,
            steered=(lambda item: item.activity_id, steered),
        )

    async def _run_turn_guarded(self, inbound: TeamsInbound, tenant_id: uuid.UUID) -> None:
        """Error boundary for failures before the status card exists."""
        try:
            await self._run_turn(inbound, tenant_id)
        except _TURN_ERRORS as exc:
            log.error(
                "teams.turn.failed",
                causes=backend_refusal_causes(exc),
                conversation_id=inbound.conversation_id,
                exc_info=exc,
            )
            capture_exception_with_scope(exc)
            with contextlib.suppress(*TEAMS_SEND_ERRORS):
                await self._say(inbound, failure_notice(exc))

    async def _run_turn(
        self,
        inbound: TeamsInbound,
        tenant_id: uuid.UUID,
        *,
        handoff: HandoffFactory | None = None,
        reraise: bool = False,
        continuation: TaskContinuationRow | None = None,
        hand_over: HandOver | None = None,
    ) -> None:
        """The turn inside one outcome observation, so a failure before bind still records.

        One slot per turn: when it ends, the next turn in the chat (a drained
        follow-up or a continuation) re-enters admission (`wait_for_slot`).
        """
        if (held := self._held_controls.pop(inbound.conversation_id, None)) is not None:
            await held.release_controls()  # The last turn's, its sweep still going.
        try:
            with observe_turn(
                self.runtime.sessionmaker,
                tenant_id=tenant_id,
                platform="teams",
                channel_id=inbound.channel_id,
                thread_id=inbound.thread_id,
                origin="chat" if continuation is None else "handoff",
                alertable=not inbound.unprompted,
            ):
                await self._run_turn_observed(
                    inbound,
                    tenant_id,
                    handoff=handoff,
                    reraise=reraise,
                    continuation=continuation,
                    **({} if hand_over is None else {"hand_over": hand_over}),
                )
        finally:
            release_turn_slot()

    async def _run_turn_observed(
        self,
        inbound: TeamsInbound,
        tenant_id: uuid.UUID,
        *,
        handoff: HandoffFactory | None,
        reraise: bool,
        continuation: TaskContinuationRow | None,
        hand_over: HandOver | None = None,
    ) -> None:
        async with guard_selfhosted_channel(
            self.runtime.sessionmaker,
            tenant_id=tenant_id,
            platform="teams",
            channel_id=inbound.channel_id,
            thread_id=inbound.thread_id if inbound.kind != "dm" else None,
            caller_id=inbound.user_id,
            default=self.runtime.deployment_default,
            force=False,
        ):
            return await self._run_turn_observed_guarded(
                inbound,
                tenant_id,
                handoff=handoff,
                reraise=reraise,
                continuation=continuation,
                **({} if hand_over is None else {"hand_over": hand_over}),
            )

    async def _run_turn_observed_guarded(
        self,
        inbound: TeamsInbound,
        tenant_id: uuid.UUID,
        *,
        handoff: HandoffFactory | None,
        reraise: bool,
        continuation: TaskContinuationRow | None,
        hand_over: HandOver | None = None,
    ) -> None:
        """Turn body: admit → card → bind → marker → run → watermark. Mirrors Slack's.

        `reraise` (continuations) re-raises a refusal or failure after telling
        the person (nothing, in a protected channel), so the dispatcher can
        settle or re-queue the work. `hand_over` has the rows this turn answers:
        they are decided for its card before that is posted.
        """
        deps, role = self.runtime.turn_deps, await self._role(inbound)
        org, home_id = _requester_org(inbound)
        # Routed by its burst (`_answer_burst`); the pinned agent's grant is rechecked below.
        # An answered request card goes on as the person's own next message would.
        own = continuation is None or continuation.reason == "private_input_applied"
        personal = inbound.kind == "dm" and own and not inbound.setup_thread_id
        try:
            admission = await admit(
                deps,
                event_role_ids=None,
                tenant_id=tenant_id,
                platform="teams",
                external_user_id=inbound.user_id,
                origin="chat" if continuation is None else continuation.reason,
                attended=None if continuation is None else continuation_attended(continuation),
                channel_id=inbound.channel_id,
                thread_id=inbound.thread_id,
                role=role,
                now=datetime.now(UTC),
                is_dm=inbound.kind == "dm",
                requester_org=org,
                requester_home_id=home_id,
            )
        except (MissingTurnConfigError, MAResolverMissError, AdmissionDenied) as err:
            refusal = _admission_refusal(
                err, tenant_id, in_dm=inbound.kind == "dm", foreign=inbound.is_foreign
            )
            if refusal is not None and continuation is None:  # queued work settles silently
                private = isinstance(err, AdmissionDenied) and err.reason in SENDER_ONLY
                refusal = await with_admin_team_if_asked(self.runtime, refusal)
                if hand_over is None:
                    await self._say(inbound, refusal, sender_only=private)
                else:
                    await self._refuse_row_turn(inbound, hand_over, refusal, sender_only=private)
            elif hand_over is not None:
                await self._refuse_row_turn(inbound, hand_over, None, sender_only=False)
            if reraise:
                raise
            return
        if personal and not await self._personal_grant(inbound, tenant_id, admission):
            if reraise:
                raise AdmissionDenied(reason="invoker_not_allowed")
            return
        if admission.config.agent_name is not None:
            self._processing.set_responder(inbound.conversation_id, admission.config.agent_name)
        if continuation is not None:
            # A wake runs only as the agent it was queued for: refused before any card.
            check_wake_responder(
                reason=continuation.reason,
                target_ma_agent_id=continuation.target_ma_agent_id,
                target_name=continuation.target_name,
                admitted_ma_agent_id=admission.agent.id,
                admitted_name=admission.agent.name,
                asking_ma_agent_id=await self._asking_agent_id(continuation, tenant_id),
            )

        # Committed before the post so a lost response still leaves a record. An
        # unprompted turn posts no card up front, so there is none to sweep.
        intent_id: uuid.UUID | None = None
        rows = self._writes and self._is_row(inbound)
        # This turn's own reply: a slow post must not name a later one's card.
        reply = self._processing.reply(inbound.conversation_id) if rows else None
        if hand_over is not None:
            intent_id = await self._hand_to_card(inbound, tenant_id, hand_over)
            if intent_id is None:
                return
        elif not inbound.unprompted:
            async with self.runtime.sessionmaker.begin() as session:
                intent = await self._create_intent(session, inbound, tenant_id)
            intent_id = intent.id
        cancel_key = (intent_id or uuid.uuid4()).hex
        # Every attempt's lifecycle; dead-session recovery adds one, the last is current.
        holder: list[TeamsTurnLifecycle] = []
        # A ping mentions the asker in a channel or group chat; a 1:1 chat notifies anyway.
        requester = None
        if inbound.kind != "dm":
            requester = Account(id=inbound.user_id, name=inbound.user_name or "you")

        def new_lifecycle(cancel: asyncio.Event, adopt: str | None) -> TeamsTurnLifecycle:
            attempt = TeamsTurnLifecycle(
                sender=self._sender,
                conversation_id=inbound.conversation_id,
                service_url=inbound.service_url,
                cancel_key=cancel_key,
                adopt_message_id=adopt,
                tenant_id=tenant_id,
                alert_webhook_url=self.runtime.settings.ops.alert_webhook_url,
                unprompted=inbound.unprompted,
                completion_ping=admission.shown("completion_pings", "teams"),
                requester=requester,
                requester_user_id=inbound.user_id,
                agent_name_prefix=_agent_name_prefix(
                    enabled=identity_enabled_for(
                        self.runtime.settings, "teams", inbound.entra_tenant_id
                    ),
                    name=admission.agent.name,
                    metadata=admission.agent.metadata,
                    default_name=self.runtime.deployment_default.agent_name,
                ),
                ask_human=self._ask_human and admission.feature_on("support_escalation"),
                vote_buttons=admission.shown("message_feedback", "teams"),
                card_timer=admission.shown("card_timer", "teams"),
                direct_chat=inbound.kind == "dm",
                foreign=inbound.is_foreign,
                agent_name=admission.display_name(admission.agent.name),
                model_id=shown_model(admission).id,
                markup=self.runtime.turn_deps.markup,
                sessionmaker=self.runtime.sessionmaker,
                budget_channel_id=admission.budget_channel_id,
                acknowledge=None if continuation else self._reactions.acknowledger(inbound),
                hold_controls=True,
                ma_agent_id=admission.agent.id,
                turn_card_intent_id=intent_id,
                close_posted=rows,
            )
            holder.append(attempt)
            self._cancel_registry[cancel_key] = _CancelEntry(cancel, inbound.user_id, attempt)
            return attempt

        cancel = asyncio.Event()
        lifecycle = new_lifecycle(cancel, None)
        if hand_over is not None:
            hand_over.card = lifecycle
        marker: TurnMarker | None = None
        try:
            # Posted before bind: session creation can take minutes.
            await lifecycle.post_initial()
            if lifecycle.message_id is not None:
                marker = TurnMarker(lifecycle.message_id)
            try:
                # A gate: no untracked turn runs behind a visible card.
                if intent_id is not None:
                    async with self.runtime.sessionmaker.begin() as session:
                        recorded = await record_turn_card_message(
                            session, id=intent_id, message_id=lifecycle.message_id or ""
                        )
                    if not recorded:
                        raise DaimonError("Teams card intent could not record its message id")
                    if hand_over is not None:
                        hand_over.phase = "recorded"
                    if reply is not None:
                        self._recorded_cards[reply] = intent_id
                # Over the cap the turn waits here, behind its ordinary card:
                # the queue is never shown.
                slot = await wait_for_slot(
                    cancel,
                    sessionmaker=self.runtime.sessionmaker,
                    tenant_id=tenant_id,
                    default_cap=self._teams.max_concurrent_turns_per_tenant,
                )
                self._require_start(inbound)
                if slot != "started":
                    notice = {
                        "cancelled": CANCELLED_NOTICE,
                        "timed_out": retry_hint(
                            QUEUE_TIMED_OUT_TEXT, direct_chat=inbound.kind == "dm"
                        ),
                        "balance_depleted": admission_refusal_text(
                            "balance_depleted",
                            TEAMS_FOREIGN_REFUSAL_NOUNS
                            if inbound.is_foreign
                            else TEAMS_REFUSAL_NOUNS,
                        ),
                        "cap_exceeded": admission_refusal_text(
                            "cap_exceeded",
                            TEAMS_FOREIGN_REFUSAL_NOUNS
                            if inbound.is_foreign
                            else TEAMS_REFUSAL_NOUNS,
                        ),
                        "allowance_exhausted": admission_refusal_text(
                            "allowance_exhausted",
                            TEAMS_FOREIGN_REFUSAL_NOUNS
                            if inbound.is_foreign
                            else TEAMS_REFUSAL_NOUNS,
                        ),
                        "queue_full": _SHED,
                    }[slot]
                    await lifecycle.close_with_notice(
                        await with_admin_team_if_asked(self.runtime, notice)
                    )
                    if reraise:
                        # A continuation that never ran must not settle as
                        # delivered: tell its dispatcher.
                        if slot in ("balance_depleted", "cap_exceeded", "allowance_exhausted"):
                            raise AdmissionDenied(reason=slot)
                        raise TurnNotStarted(slot)
                    return
                prefix = (
                    wake_prefix(
                        self.runtime.sessionmaker,
                        self.runtime.settings.mcp,
                        tenant_id=tenant_id,
                        platform="teams",
                        thread_id=continuation.thread_id,
                        target_ma_agent_id=continuation.target_ma_agent_id,
                    )
                    if continuation is not None and continuation.reason == "confirmed_call"
                    else None
                )
                async with send_prefix(prefix):
                    await self._bind_and_run(
                        inbound,
                        tenant_id,
                        admission,
                        cancel,
                        holder,
                        marker,
                        new_lifecycle,
                        watch_row=continuation
                        if continuation and continuation.reason == "watch_fired"
                        else None,
                        role=role or Role.USER,  # admission's: one read per turn
                        handoff=handoff,
                        reraise=reraise,
                        attended=continuation is None or continuation_attended(continuation),
                        continuation=continuation,
                    )
            except (asyncio.CancelledError, _LeftToTheSweep):
                raise
            except Exception as exc:
                # A refusal the dispatcher settles is no failure of ours.
                if not reraise or not isinstance(
                    exc,
                    (
                        SessionPreparationFailed,
                        SessionBusyError,
                        SessionAgentMismatch,
                        TurnNotStarted,
                        AdmissionDenied,
                    ),
                ):
                    log.error(
                        "teams.turn.failed", conversation_id=inbound.conversation_id, exc_info=exc
                    )
                    capture_exception_with_scope(exc)
                    finish_with_error(exc)
                # The card exists: collapse it rather than post a second message. A no-op on
                # one that already told the person.
                if hand_over is not None and hand_over.in_doubt:
                    self._card_failed(inbound, hand_over, exc, holder[-1])
                    if hand_over.failure is not None:
                        await asyncio.shield(hand_over.failure)
                else:
                    await holder[-1].close_with_notice(failure_notice(exc))
                await holder[-1].release_controls()  # An answer that landed keeps its own.
                if reraise:
                    raise
        except _LeftToTheSweep:
            if reraise:
                raise TurnNotStarted("timed_out") from None
        except BaseException as exc:
            # Before the bookkeeping below, which waits for the database.
            if hand_over is not None:
                self._card_failed(inbound, hand_over, exc, holder[-1])
            raise
        finally:
            self._cancel_registry.pop(cancel_key, None)
            closed = any(each.card_closed for each in holder)
            turn_finished = any(each.turn_finished for each in holder)
            await self._settle(intent_id, lifecycle.message_id, closed, turn_finished, marker)

    def _require_start(self, inbound: TeamsInbound) -> None:
        """Before a turn that waited behind its card starts its work: whether this process still
        may. Its message is decided, so nobody else can run it: an ordinary stop lets it start
        in the time that running turns have, a loss or the end of that time does not. The next
        process closes the card, as it does for a turn that was cut."""
        over = self._cut_off or (
            self._starts_end is not None and time.monotonic() >= self._starts_end
        )
        live = self._messages.handlers_live() and not over
        if self._writes and self._is_row(inbound) and not live:
            log.info("teams.turn.not_started", conversation_id=inbound.conversation_id)
            raise _LeftToTheSweep

    async def _create_intent(
        self, session: AsyncSession, inbound: TeamsInbound, tenant_id: uuid.UUID
    ) -> TurnCardIntentRow:
        return await create_turn_card_intent(
            session,
            tenant_id=tenant_id,
            platform="teams",
            thread_id=inbound.conversation_id,
            turn_token=uuid.uuid4(),
            channel_id=inbound.conversation_id,
        )

    async def _refusal(
        self,
        error: SessionPreparationFailed | SessionBusyError | SessionAgentMismatch,
        agent: BetaManagedAgentsAgent,
        *,
        direct_chat: bool,
        tenant_id: uuid.UUID,
        queued: bool = False,
    ) -> tuple[str, tuple[ExecuteAction, ...]]:
        """The notice for a refused bind, and the Hand over button when the agent changed.

        `queued` work is tried again by its dispatcher, so it is never told to send again."""
        name = agent.name
        if isinstance(error, SessionPreparationFailed):
            return render_preparation_failed(name), ()
        if isinstance(error, SessionBusyError):
            if access_changed(error.pending_reasons) and not queued:
                return render_access_changed_try_again(), ()
            return render_current_work_must_finish(name, handoff=True), ()
        owner = "the previous agent"
        with contextlib.suppress(
            anthropic.APIStatusError, ScopeViolation, ProviderError, DaimonError
        ):
            owner = (
                await retrieve_agent(
                    self.runtime.anthropic,
                    error.source_agent_id,
                    scope=resource_scope(tenant_id=str(tenant_id)),
                    records=self.runtime.sessionmaker,
                )
            ).name
        text = render_responder_changed_without_handoff(
            new_responder=name,
            owner=owner,
            channel="this chat",
            offer_button=True,
            new_thread_hint=not direct_chat,
        )
        return text, (hand_over_button(agent_id=agent.id, agent_name=name, offer=text),)

    async def _bind_and_run(
        self,
        inbound: TeamsInbound,
        tenant_id: uuid.UUID,
        admission: Admission,
        cancel: asyncio.Event,
        holder: list[TeamsTurnLifecycle],
        marker: TurnMarker | None,
        new_lifecycle: LifecycleFactory,
        *,
        role: Role,
        watch_row: TaskContinuationRow | None = None,
        handoff: HandoffFactory | None,
        reraise: bool,
        attended: bool,
        continuation: TaskContinuationRow | None = None,
    ) -> None:
        deps = self.runtime.turn_deps
        lifecycle = holder[-1]
        bare = _bare_mention(inbound)
        if bare and self._reader is None:
            await lifecycle.close_with_notice(_NO_CONTEXT)
            return
        deadline = turn_deadline(now=datetime.now(UTC), ceiling_s=admission.turn_ceiling_s)
        try:
            prepared = await bind_session(
                deps,
                admission,
                tenant_id=tenant_id,
                platform="teams",
                external_user_id=inbound.user_id,
                thread_id=inbound.thread_id,
                session_account_id=admission.account_id,
                reuse_existing=True,
                deadline=deadline,
            )
        except _BIND_REFUSALS as error:
            text, actions = await self._refusal(
                error,
                admission.agent,
                direct_chat=inbound.kind == "dm",
                tenant_id=tenant_id,
                queued=continuation is not None,
            )
            await lifecycle.close_with_notice(
                text, actions=actions, error=isinstance(error, SessionPreparationFailed)
            )
            if reraise:
                raise
            return

        # The messages this turn answers and its status card are not history.
        skip = frozenset(filter(None, (*inbound.message_ids, lifecycle.message_id)))
        watermark = prepared.watermark if prepared.reused else None
        depth = _history_depth(inbound, admission)
        history = await self._history(inbound, watermark=watermark, skip_ids=skip, depth=depth)
        read = [history]
        # An unprompted turn without its thread has nothing to answer: it stays silent.
        if (bare or inbound.unprompted) and (history is None or history.unavailable):
            await lifecycle.close_with_notice(_NO_CONTEXT)
            return

        if prepared.mapping_id is not None and marker is not None:
            await write_turn_marker(
                self.runtime.sessionmaker,
                marker,
                prepared.mapping_id,
                channel_id=inbound.conversation_id,
                now=datetime.now(UTC),
                deadline=deadline,
            )

        def recovery_lifecycle(fresh_cancel: asyncio.Event) -> TurnLifecycle:
            # Keep rendering into the card the person is already watching.
            previous = holder[-1]
            adopted = new_lifecycle(fresh_cancel, lifecycle.message_id)
            adopted.inherit_stop(previous)
            return adopted

        attachments = await self._attachments(inbound, history.image_urls if history else ())
        config = admission.config
        # A queued turn's id names its row, not a message the person sent.
        message_ref = None if inbound.from_form or continuation is not None else inbound.activity_id
        async with turn_origin(
            self.runtime.sessionmaker,
            attended=attended,
            tenant_id=tenant_id,
            account_id=admission.account_id,
            platform="teams",
            parent_channel_id=inbound.channel_id,
            thread_id=inbound.thread_id,
            responder_ma_agent_id=str(admission.agent.id),
            responder_name=config.agent_name or admission.agent.name,
            role=Role.ADMIN if admission.is_platform_admin else Role.USER,
            configuration_target_ma_agent_id=config.configuration_target_ma_agent_id,
            configuration_target_name=config.configuration_target_name,
            is_setup=config.thread_binding_kind == "setup",
            sender_foreign=inbound.is_foreign,
            shared_channel=admission.shared_channel,
            platform_channel_id=inbound.conversation_id,
            platform_message_id=message_ref,
        ) as origin:
            notice = handoff(prepared.continuity) if handoff is not None else None
            quiet = notice is not None or prepared.continuity.state == "continued"
            controls = render_turn_origin(
                origin,
                **backend_facts(admission),
                responder_handle=f"@{inbound.bot_name}" if inbound.bot_name else None,
                session_state=None if quiet else prepared.continuity.session_state(),
                handoff=notice,
                effective_is_admin=admission.is_admin,
            )
            render = functools.partial(
                render_user_message,
                controls,
                inbound,
                is_admin=admission.is_admin,
                keys=render_keys_element(
                    await self._key_names(tenant_id, inbound, admission, prepared)
                ),
                prefix=attachments.prefix,
                channel_files=await self._files_reachable(inbound),
                own_posts=await self._own_posts(
                    inbound, tenant_id, admission.agent.id, skip=lifecycle.message_id
                ),
            )
            message = render(history=history)

            async def reseed() -> str:
                # A recreated session has seen nothing: replay the whole thread.
                images = (history.attached if history else NOTHING_ATTACHED).images
                read.append(
                    await self._history(
                        inbound, watermark=None, skip_ids=skip, images=images, depth=depth
                    )
                )
                return render(history=read[-1])

            try:
                self._require_start(inbound)
            except _LeftToTheSweep:  # what `run_prepared_turn` ends with, had it run
                await finalize(prepared._finalize)  # pyright: ignore[reportPrivateUsage]
                raise
            outcome = await run_prepared_turn(
                deps,
                prepared,
                tenant_id=tenant_id,
                platform="teams",
                thread_id=inbound.thread_id,
                external_user_id=inbound.user_id,
                attended=attended,
                watch_row=watch_row,
                origin="handoff" if notice is not None else "chat",
                user_message=message,
                # Queued work carries on a question kept when it was asked, if any.
                request_text=(
                    None if inbound.unprompted or continuation is not None else inbound.text
                ),
                request_ref=message_ref,
                continues=continuation,
                lifecycle=lifecycle,
                cancel=cancel,
                reseed_user_message=reseed,
                recovery_lifecycle=recovery_lifecycle,
                image_blocks=attachments.image_blocks or None,
                video_attachments=attachments.videos,
                workspace_files=attachments.files,
                deadline=deadline,
                # A dead-session recovery moves this turn's marker to the replacement.
                marker=marker,
                **turn_hooks(
                    self.confirmations,
                    self.provider_actions,
                    runtime=self.runtime,
                    inbound=inbound,
                    prepared=prepared,
                    admission=admission,
                    tenant_id=tenant_id,
                ),
            )
        final = holder[-1]
        if final.output_authorization is None:
            await self._finish_outputs(inbound, outcome, final)
        if outcome.mapping_id is not None and final.final_message_id is not None:
            mark = final.final_message_id
            if inbound.kind != "dm":
                # The newest message read, not the answer: replies posted while the
                # turn ran are older than the answer, and the next delta needs them.
                newest = (h.newest_id for h in read if h is not None)
                mark = newest_message_id([*inbound.message_ids, *newest]) or mark
            async with self.runtime.sessionmaker.begin() as session:
                await update_watermark(session, id=outcome.mapping_id, watermark_message_id=mark)
        if prepared.continuity.pending:
            # The change was saved where it was made; the next turn applies it.
            log.info("teams.turn.change_pending", reasons=prepared.continuity.pending)

    async def _finish_outputs(
        self,
        inbound: TeamsInbound,
        outcome: RunOutcome,
        final: TeamsTurnLifecycle,
    ) -> None:
        """Release controls immediately when no file sweep applies."""
        if outcome.outputs is not None and any(
            isinstance(block, ToolUseBlock) for block in outcome.state.content
        ):
            sweep = self.outputs.sweep(
                inbound,
                outcome.outputs,
                append=final.append_to_answer,
                quiet_s=final.outputs_quiet_s(),
            )
            swept = self.spawn(sweep, name="teams.output-sweep")
            self._held_controls[inbound.conversation_id] = final
            controls = self.spawn(_controls_after(swept, final), name="teams.turn-controls")
            controls.add_done_callback(
                functools.partial(self._forget_controls, inbound.conversation_id, final)
            )
        else:
            await final.release_controls()

    def _forget_controls(
        self, conversation_id: str, lifecycle: TeamsTurnLifecycle, _: asyncio.Task[None]
    ) -> None:
        if self._held_controls.get(conversation_id) is lifecycle:
            del self._held_controls[conversation_id]

    async def _own_posts(
        self, inbound: TeamsInbound, tenant_id: uuid.UUID, ma_agent_id: str, *, skip: str | None
    ) -> list[list[tuple[str, str | None, str]]]:
        """The agent's latest posts in a 1:1 chat but this turn's card, by reply.

        Newest reply first, each reply's messages oldest first.
        """
        if inbound.kind != "dm":
            return []
        try:
            async with (
                asyncio.timeout(_OWN_POSTS_TIMEOUT_S),
                self.runtime.sessionmaker() as session,
            ):
                rows = await list_recent_posts(
                    session,
                    tenant_id=tenant_id,
                    platform="teams",
                    channel_id=conversation_of(inbound.conversation_id),
                    agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=ma_agent_id),
                    limit=_OWN_POSTS_SHOWN,
                )
        except (*_DB_ERRORS, TimeoutError) as exc:  # a convenience; never stall the turn
            log.warning("teams.own_posts_failed", error_type=type(exc).__name__)
            return []
        replies: dict[uuid.UUID | str, list[tuple[str, str | None, str]]] = {}
        for r in rows:
            if r.message_id != skip:
                key = r.turn_card_intent_id or r.delivery_id or r.message_id
                replies.setdefault(key, []).insert(
                    0, (r.message_id, r.role, r.posted_at.isoformat())
                )
        return list(replies.values())

    async def _files_reachable(self, inbound: TeamsInbound) -> bool | None:
        if inbound.kind != "channel":
            return None
        return self._channel_files is not None and await self._channel_files.is_available(inbound)

    async def _history(
        self,
        inbound: TeamsInbound,
        *,
        watermark: str | None,
        skip_ids: frozenset[str],
        images: Mapping[str, int] | None = None,
        depth: HistoryDepth = FULL_HISTORY,
    ) -> HistoryBlock | None:
        if self._reader is None:
            return None
        return await self._reader.read(
            inbound, watermark=watermark, skip_ids=skip_ids, images=images, depth=depth
        )

    async def _key_names(
        self,
        tenant_id: uuid.UUID,
        inbound: TeamsInbound,
        admission: Admission,
        prepared: PreparedTurn,
    ) -> tuple[str, ...]:
        """This agent's stored key names while the mounted `.env` still matches them."""
        async with self.runtime.sessionmaker() as session:
            live = await get_live_thread_session(
                session,
                tenant_id=tenant_id,
                platform="teams",
                thread_id=inbound.thread_id,
                account_id=admission.account_id,
            )
            return await list_mounted_key_names(
                session,
                tenant_id=tenant_id,
                agent_id=derive_agent_uuid(
                    tenant_id=tenant_id, ma_agent_id=str(admission.agent.id)
                ),
                env_sha256=answering_env_sha256(prepared, live),
            )

    def _release(self, key: str) -> None:
        def resume(thread_id: str, request: tuple[uuid.UUID, str | None, bool]) -> None:
            tenant_id, service_url, capped = request
            self.spawn(
                self.dispatch_after_input(tenant_id, thread_id, service_url, capped=capped),
                name="teams.resume",
            )

        release_thread(
            self._processing,
            key,
            self._deferred_dispatch,
            dispatch_keys=lambda: [t for t in self._deferred_dispatch if conversation_of(t) == key],
            draining=self.draining,
            resume=resume,
            on_release=lambda: self._last_message_at.pop(key, None),
        )

    async def dispatch_after_input(
        self, tenant_id: uuid.UUID, thread_id: str, service_url: str | None, *, capped: bool = False
    ) -> None:
        with self.awaited_at_stop():
            await self._dispatch_input(tenant_id, thread_id, service_url, capped=capped)

    async def _dispatch_input(
        self, tenant_id: uuid.UUID, thread_id: str, service_url: str | None, *, capped: bool
    ) -> None:
        if self.draining:
            return
        if self._recovery is not None:
            await asyncio.shield(self._recovery)
        conversation_id = conversation_of(thread_id)
        cap = await self._turn_cap(tenant_id) if capped else 0
        if self._writes and not self._messages.may_act():
            return  # its stored work waits for the next process

        def merge(
            previous: tuple[uuid.UUID, str | None, bool] | None,
            request: tuple[uuid.UUID, str | None, bool],
        ) -> tuple[uuid.UUID, str | None, bool]:
            _, previous_url, previous_capped = previous or (tenant_id, None, True)
            return tenant_id, request[1] or previous_url, request[2] and previous_capped

        ticket: TurnTicket | None = None

        def admit_slot() -> bool:
            # A capped wake takes a free slot or waits for the next release;
            # an uncapped one always runs but still counts.
            nonlocal ticket
            ticket = (
                self.turn_queue.try_claim(tenant_id, cap=cap)
                if capped
                else self.turn_queue.claim(tenant_id)
            )
            return ticket is not None

        if (
            not claim_dispatch(
                self._processing,
                conversation_id,
                self._deferred_dispatch,
                thread_id,
                (tenant_id, service_url, capped),
                merge=merge,
                claim_slot=False,
                admit=admit_slot,
            )
            or ticket is None
        ):
            return
        if self._writes and not is_personal_chat(conversation_id):
            async with self._leased(conversation_id, ticket) as lease:
                if lease is not None:
                    await dispatch_and_drain(
                        lambda: self._dispatch_continuations(
                            thread_id, tenant_id, service_url, start_turn=lease.start_turn
                        ),
                        lambda: self._drain_rows(lease, tenant_id),
                    )
            return
        async with self._holding(conversation_id, ticket):

            async def drain() -> None:
                if self.draining:
                    return  # `_holding` holds what is queued
                queued = self._pending.pop(conversation_id, [])
                await self._run_turns(conversation_id, tenant_id, queued)

            await dispatch_and_drain(
                lambda: self._dispatch_continuations(thread_id, tenant_id, service_url),
                drain,
            )

    async def _dispatch_continuations(
        self,
        thread_id: str,
        tenant_id: uuid.UUID,
        service_url: str | None,
        *,
        start_turn: Callable[[], bool] | None = None,
    ) -> None:
        """Run what a handoff, saved input or wake queued in a thread. The caller holds its chat.

        `start_turn` begins the reply of each of them, which can then take follow-ups. Where it
        says that nothing may start any more, the stored work goes back for the next process.
        """
        key = conversation_of(thread_id)

        async def notify(text: str) -> None:
            with contextlib.suppress(*TEAMS_SEND_ERRORS):
                await self._sender.send(key, notice_card(text), service_url=service_url)

        async def latest_message_at(_row: TaskContinuationRow) -> RecentMessages:
            return RecentMessages(
                tuple(
                    HumanMessage(user_id, sent_at)
                    for user_id, sent_at in self._last_message_at.get(key, {}).items()
                )
            )

        async def run(row: TaskContinuationRow, seed: str) -> None:
            if start_turn is not None and not start_turn():
                raise TurnNotStarted("timed_out")
            await self._run_continuation(row, seed, tenant_id, service_url)

        try:
            await dispatch_pending_continuations(
                self.runtime.sessionmaker,
                self.runtime.anthropic,
                tenant_id=tenant_id,
                platform="teams",
                thread_id=thread_id,
                run_follow_up=run,
                post_notice=notify,
                latest_user_message_at=latest_message_at,
                # Any failure was already shown to the person; the row must still settle.
                dispatch_errors=(Exception,),
            )
        except _TURN_ERRORS as exc:
            log.error(
                "teams.continuation.dispatch_failed",
                causes=backend_refusal_causes(exc),
                conversation_id=key,
                exc_info=exc,
            )

    async def _asking_agent_id(self, row: TaskContinuationRow, tenant_id: uuid.UUID) -> str | None:
        """The agent that asked for a private input, while the requester's live session is
        still with it (`load_asking_agent_id`)."""
        if row.reason != "private_input_applied":
            return None
        async with self.runtime.sessionmaker() as session:
            live = await get_live_thread_session(
                session,
                tenant_id=tenant_id,
                platform="teams",
                thread_id=row.thread_id,
                account_id=row.requester_account_id,
            )
            return await load_asking_agent_id(
                session, row, live_ma_agent_id=live.ma_agent_id if live is not None else None
            )

    async def _run_continuation(
        self,
        row: TaskContinuationRow,
        seed: str,
        tenant_id: uuid.UUID,
        service_url: str | None,
    ) -> None:
        """The receiving agent's first turn, run as the requester on the ordinary path."""
        if row.reason == "job_finished":
            # Native current owner membership has no complete proof on this path.
            # Cancel before preparation or output; never redirect to another destination.
            raise AdmissionDenied(reason="invoker_not_allowed")

        if row.reason == "private_input_applied":
            async with self.runtime.sessionmaker() as session:
                over = await private_chat_over(
                    session,
                    tenant_id=tenant_id,
                    account_id=row.requester_account_id,
                    platform="teams",
                    scope_id=row.thread_id,
                )
            if over is not None:
                raise AdmissionDenied(reason="invoker_not_allowed")

        handoff: HandoffFactory | None = None
        if row.reason == "task_handoff":
            # Read before the bind, which supersedes the outgoing agent's session.
            async with self.runtime.sessionmaker() as session:
                live = await get_live_thread_session(
                    session,
                    tenant_id=tenant_id,
                    platform="teams",
                    thread_id=row.thread_id,
                    account_id=row.requester_account_id,
                )
            config = live.effective_config if live is not None else None
            from_name = config.agent_name if config is not None else None
            from_id = live.ma_agent_id if live is not None else None
            handoff = lambda continuity: build_handoff_notice(  # noqa: E731
                from_name=from_name,
                from_ma_agent_id=from_id,
                requested_by="the requester",
                requested_work=seed,
                transfer_kind=continuity.transfer_kind,
            )

        conversation = conversation_of(row.thread_id)
        if row.reason in WATCH_REASONS:
            await self._require_watch_owner(row, conversation)
        inbound = TeamsInbound(
            kind=kind_of(conversation, row.parent_channel_id),
            entra_tenant_id=self._teams.tenant_id,
            user_id=row.requester_external_user_id,
            conversation_id=conversation,
            setup_thread_id=row.thread_id if row.thread_id != conversation else None,
            channel_id=row.parent_channel_id,
            activity_id=str(row.id),
            text=seed,
            service_url=service_url,
        )
        await self._run_turn(inbound, tenant_id, handoff=handoff, reraise=True, continuation=row)

    async def _require_watch_owner(self, row: TaskContinuationRow, conversation: str) -> None:
        """Every report rechecks the owner is still in the conversation's roster; proved
        absence pauses the watch, and with no roster reader nothing can be proved."""
        if self._direct is None:
            raise AdmissionDenied(reason="invoker_not_allowed")
        if await self._direct.member(conversation, row.requester_external_user_id) is None:
            raise await pause_for_lost_access(self.runtime.sessionmaker, row)

    async def _settle(
        self,
        intent_id: uuid.UUID | None,
        message_id: str | None,
        closed: bool,
        turn_finished: bool,
        marker: TurnMarker | None,
    ) -> None:
        """Retire the intent of a closed card and release the turn's marker.

        Runs in the turn's own task, whose cancel `release_turn_marker` reads. A card
        still showing a live turn keeps its intent so the next boot's sweep marks it
        interrupted. Database failures are logged, never raised: the next boot's sweep
        is the backstop.
        """
        try:
            try:
                if closed and intent_id is not None:
                    # Shielded: a second cancel must not leave a closed card listed.
                    await asyncio.shield(
                        _retire_intent(self.runtime.sessionmaker, intent_id, message_id)
                    )
            finally:
                await release_turn_marker(
                    self.runtime.sessionmaker,
                    self.runtime.turn_deps.running_turns,
                    marker,
                    turn_finished=turn_finished,
                )
        except Exception as error:
            if not is_database_io_failure(error):
                raise
            log.exception("teams.turn.settle_failed", intent_id=str(intent_id))

    async def handle_cancel(
        self, ctx: ActivityContext[AdaptiveCardInvokeActivity]
    ) -> AdaptiveCardInvokeResponse:
        """Stop button: the turn's author or a current deployment admin may stop it.

        The answer is the stopping card.
        """
        action = ctx.activity.value.action
        turn = str(action.data.get("turn") or "")
        entry = self._cancel_registry.get(turn)
        if entry is None:
            return toast(_CANCEL_TURN_ENDED)
        clicker = canonical_uuid(ctx.activity.from_.aad_object_id)
        if clicker != entry.author:
            if clicker is None:
                return toast(_CANCEL_NOT_AUTHOR)
            # Live: an owner of the admin team now; None when the owners can't be read.
            role = await deployment_role(
                self._teams, admin_team_owners(self.runtime), user_id=clicker
            )
            if role is None:
                return toast(_CANCEL_ROLE_UNKNOWN)
            if role is not Role.ADMIN:
                return toast(_CANCEL_NOT_AUTHOR)
        stopping = entry.lifecycle.request_stop()
        if stopping is None:  # The closing notice is already on its way.
            return toast(_CANCEL_TURN_ENDED)
        log.info(
            "turn.stop_pressed",
            platform="teams",
            turn=turn,
            requester_id=entry.author,
            pressed_by=clicker,
            by_admin=clicker != entry.author,
        )
        entry.cancel.set()
        # The clicker sees the card stopping at once; the card in the chat is
        # only ever edited by the turn's own lifecycle.
        return replace_card(stopping)


class _Forms:
    """`wizard.FormRows` over a writer's rows."""

    def __init__(self, app: TeamsApp) -> None:
        self._app = app

    def entered(self) -> contextlib.AbstractContextManager[None]:
        return self._app.awaited_at_stop()

    def hold(self, inbound: TeamsInbound) -> Grip | None:
        return self._app.hold_form(inbound)

    async def admit(self, session: AsyncSession, inbound: TeamsInbound) -> Claim:
        return await self._app.admit_form(session, inbound)

    async def standing(self, inbound: TeamsInbound) -> Literal["mine", "other", "none"]:
        return await self._app.form_standing(inbound)

    def start(self, inbound: TeamsInbound, grip: Grip) -> None:
        self._app.start_form_turn(inbound, grip)
