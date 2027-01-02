"""DaimonBot -- Discord adapter event-driven controller."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import uuid
from collections import OrderedDict
from collections.abc import (
    Awaitable,
    Callable,
    Collection,
    Coroutine,
    Iterator,
    Mapping,
    Sequence,
)
from contextvars import ContextVar
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from time import monotonic
from typing import TYPE_CHECKING, Any, Final, Literal, NoReturn, TypedDict, cast

import aiohttp
import anthropic as _anthropic
import sentry_sdk
import structlog
import structlog.contextvars
from daimon.adapters.discord import connection_cards, workflow_asks, workflow_cards
from daimon.adapters.discord.admission_events import AdmissionEvents, AdmissionInvalidations
from daimon.adapters.discord.agent_setup.stale_picture import StalePictureChangeButton
from daimon.adapters.discord.attachments import (
    attached,
    prepare_attachments,
    video_attachments,
    workspace_files,
)
from daimon.adapters.discord.audience_sync import AudienceSync, watch_gateway
from daimon.adapters.discord.budget_notice import discord_budget_alerter, with_budget_notifier
from daimon.adapters.discord.button_message import ButtonMessage
from daimon.adapters.discord.card import TURN_RESTARTED_TITLE, card_edit, card_view, notice_card
from daimon.adapters.discord.channel_agent import channel_agent_id
from daimon.adapters.discord.checks import (
    NOT_REGISTERED_NOTICE,
    admin_caller,
    event_roles,
    is_member_guild_admin,
    member_role_ids,
    newest_message,
)
from daimon.adapters.discord.context import (
    build_channel_context_xml,
    build_context_xml,
    build_delta_xml,
    compose_queued_content,
    forwarded_lines,
)
from daimon.adapters.discord.continuation_dispatch import dispatch_pending_continuations
from daimon.adapters.discord.dm_github_requests import (
    show_connected,
    show_expired,
    show_ready,
)
from daimon.adapters.discord.document_versions import (
    DocumentVersions,
    SweepOwner,
    VersionButton,
    started_by_person,
)
from daimon.adapters.discord.errors import (
    NOT_SET_UP_NOTICE,
    SETUP_OUT_OF_DATE_NOTICE,
    bound_request_id,
    generate_request_id,
    log_bg_task_exception,
    render_error,
)
from daimon.adapters.discord.feedback_seed import seed_feedback_reactions
from daimon.adapters.discord.file_edit_card import FileEditCards
from daimon.adapters.discord.gating import (
    HintCooldown,
    bot_message_answerable,
    has_explicit_mention,
    is_participation_candidate,
    is_plain_text_mention_candidate,
    should_process_message,
)
from daimon.adapters.discord.global_pause import end_pauses_on_time
from daimon.adapters.discord.lead_notice import discord_lead_notifier, discord_named_hold_notifier
from daimon.adapters.discord.lifecycle import (
    DiscordTurnLifecycle,
    drain_retained_card_tasks,
    edit_recovered_card,
)
from daimon.adapters.discord.member_sync import MemberSync
from daimon.adapters.discord.membership import GatewayMembershipResolver, member_facts
from daimon.adapters.discord.message_lifecycle import (
    HOLD_BACK_S,
    DiscordMessages,
    Fetched,
    HandOver,
    MessagesLost,
    NotStarted,
    key_of,
)
from daimon.adapters.discord.names import (
    bot_channel_lookup,
    list_guilds_once,
    remember_guild_channels,
    remember_guild_user,
    server_name,
)
from daimon.adapters.discord.output_delivery import Conversation, deliver_session_outputs
from daimon.adapters.discord.outsiders import is_public_thread
from daimon.adapters.discord.permissions import check_missing_permissions
from daimon.adapters.discord.post_agent_names import PostAgentNames
from daimon.adapters.discord.post_transport import (
    DiscordPostTransport,
    clear_webhook_backoff,
    known_webhook_ids,
)
from daimon.adapters.discord.posted_controls import edit_posted_card
from daimon.adapters.discord.provider_actions import (
    discord_provider_action_hook,
    provider_action_options,
)
from daimon.adapters.discord.reactions import QUEUED, WORKING
from daimon.adapters.discord.request_guard import (
    NoLongerWanted,
    request_trace,
    while_wanted,
)
from daimon.adapters.discord.room_write_approval import RoomWriteApprovals
from daimon.adapters.discord.routine_delivery import make_discord_poster
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.adapters.discord.thread_gone import ThreadStops, TurnThreadWatch, stop_reason_of
from daimon.adapters.discord.thread_naming import generate_thread_name
from daimon.adapters.discord.thread_participation import ThreadParticipant
from daimon.adapters.discord.thread_send import safe_thread_send
from daimon.adapters.discord.tool_confirmation import discord_confirmation_hook
from daimon.adapters.discord.turn_card_recovery import (
    UnrecoverableTurnCardError,
    expire_unrecoverable_turn_card,
    is_definite_recovery_failure,
    is_working_card,
    post_initial_turn_card,
    reconcile_turn_card_intent,
    recovered_reply_edit,
    retire_terminal_turn_card,
)
from daimon.adapters.discord.turn_posts import TurnPostRecorder, archive_thread_quietly
from daimon.adapters.discord.typed_stop import (
    ALREADY_STOPPING,
    STOPPED,
    TypedStops,
    is_stop_request,
)
from daimon.adapters.discord.views import STOP_NOT_ALLOWED, CancelView
from daimon.adapters.discord.watch_access import require_watch_thread_access
from daimon.adapters.discord.workflow_asks import AskButton
from daimon.adapters.discord.workflow_cards import card_editor, card_sender, web_at
from daimon.adapters.discord.workflow_delivery import make_discord_workflow_poster
from daimon.core.access_policy import DM_SCOPE_PREFIX, real_channel_id
from daimon.core.agent_identity import (
    AgentIdentity,
    identity_enabled_for,
    is_builtin_agent,
    resolve_agent_identity,
)
from daimon.core.agent_pins import agent_pin_names
from daimon.core.anthropic_guard import AnthropicDisabled, guard_selfhosted_channel
from daimon.core.anthropic_spend import spend_limit_error
from daimon.core.audience_refusal import (
    AUDIENCE_CONTAINED,
    AUDIENCE_UNCONFIRMED,
    ROOM_ACCESS_CHANGED,
)
from daimon.core.authz import build_agent_ref
from daimon.core.billing_panel import fmt_usd
from daimon.core.bot_access import BotAccessUnavailable, bot_access_wait_on, is_missing_access
from daimon.core.card_step import as_notice
from daimon.core.channel_audience import requester_standing
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.channel_budget_notice import drain_budget_notices, run_budget_alert_poller
from daimon.core.channel_listing import run_channel_listing
from daimon.core.config import Settings, env_dm_policy, serves_discord_guild
from daimon.core.connections import chat_cards as connection_chat_cards
from daimon.core.continuity.continuation import (
    HANDOFF_WORK_LEFT_OUT,
    HANDOFF_WORK_LOSS,
    ContinuationDecision,
    check_wake_responder,
    continuation_attended,
    handoff_work_may_cross,
    load_asking_agent_id,
)
from daimon.core.continuity.messages import (
    access_changed,
    render_access_changed_try_again,
    render_current_work_must_finish,
    render_preparation_failed,
)
from daimon.core.continuity.private_chats import (
    PRIVATE_REASONS,
    dispatch_private_continuations,
)
from daimon.core.continuity.scope_timers import DeliveryRetry, RunScopeTimer
from daimon.core.continuity.wakes import WakeThread, run_wake_poller, skip_thread_wakes
from daimon.core.continuity.watch_notices import poll_watch_notices
from daimon.core.continuity.watch_reports import run_watch_report_poller
from daimon.core.continuity.watch_turn import pause_for_lost_access
from daimon.core.credential_form_expiry import run_credential_form_expiry_poller
from daimon.core.db import read_only_snapshot
from daimon.core.defaults.builtin_agent import find_agent_or_builtin
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag, list_agents_by_tenant
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.defaults.provisioning import provision_tenant, reconcile_tenant_defaults
from daimon.core.defaults.report import compose_failure_reason
from daimon.core.direct_messages import sealed_among
from daimon.core.discord_admission import DiscordAdmission
from daimon.core.discord_card import card_message_body
from daimon.core.discord_rest import classify_discord_member_404, reader_from_settings
from daimon.core.door_selection import eligible_agent_doors
from daimon.core.errors import DaimonError, TurnError, UserFacingError
from daimon.core.evals.eval_tenant import is_eval_tenant
from daimon.core.features.snapshot import FeaturePlace, may_turn_on, place_feature
from daimon.core.fire.delivery import routine_poster
from daimon.core.fire.subject import RoutineFacts
from daimon.core.github_connect_delivery import run_connect_notice_poller
from daimon.core.github_credentials import build_multifernet, decrypt_token
from daimon.core.github_request_expiry import run_request_expiry_poller
from daimon.core.lead_intake_notices import run_lead_notice_poller
from daimon.core.lead_named_hold_notices import poll_interval, run_named_hold_poller
from daimon.core.ma import ORPHAN_INTERRUPT_TIMEOUT_S, interrupt_orphaned_session
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.membership import Membership
from daimon.core.model_reactions import model_marks
from daimon.core.notice_facts import fact_lines, thing_in, with_server
from daimon.core.ops_alerts import alert_ops
from daimon.core.ops_events import OpsEvent, report_ops_event
from daimon.core.outbound.opt_out import untag_opted_out
from daimon.core.output_delivery import NoticedFiles
from daimon.core.output_runtime import OutputRuntime
from daimon.core.participation_gates import BATCH_MAX_MESSAGES, BATCH_MAX_QUIET_PERIODS
from daimon.core.platform_words import words_for
from daimon.core.posted_controls.lifecycle import drain_card_edits
from daimon.core.routine_delivery import resolve_routine_identity, run_delivery_poller
from daimon.core.selfhosted_models import open_side_calls
from daimon.core.stores import write_proofs
from daimon.core.stores.agent_posts import get_post
from daimon.core.stores.audience_facts import FACTS_WAIT_S, list_channel_facts
from daimon.core.stores.direct_messages import DirectMessageRow
from daimon.core.stores.discord_admission_kv import mark_material_change
from daimon.core.stores.discord_message_admissions import (
    DISCORD_ROWS,
    MessageClaim,
    claim_message,
    fail_unfound_card,
    finish_messages,
    has_released_messages,
    prune_old_messages,
    replay_channels,
    routed_as_chat,
    unposted_thread_for_message,
)
from daimon.core.stores.domain import (
    CredentialRequestRow,
    Role,
    TaskContinuationRow,
    TenantRow,
    ThreadSessionRow,
    TurnCardIntentRow,
    WatchRow,
)
from daimon.core.stores.github_access_requests import AccessRequest
from daimon.core.stores.github_connect_notices import ConnectNotice
from daimon.core.stores.message_endings import Key
from daimon.core.stores.message_workers import prune_workers
from daimon.core.stores.pending_skill_adds import is_affirmative
from daimon.core.stores.promo_codes import has_redeemable_promo_code
from daimon.core.stores.selfhosted_resources import OWNED_PROVIDERS
from daimon.core.stores.tenant_ledger import get_prepaid_balance
from daimon.core.stores.tenants import (
    get_tenant_liveness,
    get_turn_cap,
    list_tenants_by_platform,
    set_provision_status,
)
from daimon.core.stores.thread_agent_bindings import update_lifecycle
from daimon.core.stores.thread_sessions import (
    clear_active_turn,
    clear_active_turn_if_message_id,
    get_live_thread_session,
    last_model_marks,
    list_live_thread_sessions,
    list_orphaned_turns,
    lock_orphaned_turn,
    mark_dead,
    record_model_marks,
    update_watermark,
)
from daimon.core.stores.turn_card_intents import (
    get_turn_card_intent,
    list_recoverable_turn_card_intents,
    record_turn_card_recovery_failure,
)
from daimon.core.stores.turn_origins import get_active_origin, thread_archive_requested
from daimon.core.stores.watches import NoticeAttempt, Refused, SentNotice, Unclear
from daimon.core.thread_models import agent_effort
from daimon.core.thread_naming import (
    TITLE_MAX_CHARS,
    TitleStyle,
    fallback_thread_name,
    naming_text,
    strip_mentions,
)
from daimon.core.turn import steering
from daimon.core.turn.admission import (
    Admission,
    AdmissionDenied,
    MissingTurnConfigError,
    StandingRequest,
    admit,
    backend_facts,
    complete_opened_thread_admission,
    is_direct_mention_admission,
)
from daimon.core.turn.approvals import RoomWriteHost
from daimon.core.turn.bookkeeping import (
    TurnMarker,
    orphan_scope,
    release_turn_marker,
    write_turn_marker,
)
from daimon.core.turn.ceiling import turn_deadline
from daimon.core.turn.driver import cancel_and_drain
from daimon.core.turn.errors import (
    AdmissionDenialReason,
    BackendRefusalCause,
    SessionAgentMismatch,
    SessionBusyError,
    SessionPreparationFailed,
)
from daimon.core.turn.lifecycle import TurnLifecycle
from daimon.core.turn.message_endings import within
from daimon.core.turn.message_queue import Ended, Lease, Leaving, Permission
from daimon.core.turn.mutation_gate import initial_send_prefix, send_prefix
from daimon.core.turn.notices import (
    UNSURE_NOTICE,
    RefusalNouns,
    admission_refusal_text,
    short_ref,
)
from daimon.core.turn.orphan_card import decide_orphan_card, read_orphan_turn
from daimon.core.turn.outcomes import observe_turn, record_refusal
from daimon.core.turn.output import OutputAuthorization, output_authorization
from daimon.core.turn.prepare import (
    PreparedTurn,
    admitted_session_scope,
    bind_session,
)
from daimon.core.turn.protection import (
    ConfirmedProtection,
    ProtectionState,
    confirmed_protection,
    protection_state,
)
from daimon.core.turn.run import RunOutcome, run_prepared_turn
from daimon.core.turn.shown_model import shown_model
from daimon.core.turn.slots import QUEUE_TIMED_OUT_TEXT, holding, release_turn_slot, wait_for_slot
from daimon.core.turn.state import ToolUseBlock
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
from daimon.core.turn_keys import answering_env_sha256, list_mounted_key_names
from daimon.core.turn_origin import HandoffNotice, render_turn_origin, turn_origin
from daimon.core.turn_queue import TurnQueue
from daimon.core.workflows import chat_cards
from daimon.core.workspace_admission import AllowedWorkspaces, WorkspaceNotAllowed
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.ids import Scope
from mux.errors import ProviderError, ScopeViolation, UnsupportedCapability
from mux.profiles import get_profile
from pydantic import SecretStr
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

import discord
from discord import app_commands
from discord.ext import commands
from discord.http import HTTPClient

if TYPE_CHECKING:
    from daimon.adapters.discord.private_answer import PrivateOffer

log = structlog.get_logger()


def log_anthropic_overload(
    exc: object, *, tenant_id: uuid.UUID, path: str, alert_webhook_url: SecretStr | None = None
) -> None:
    """Surface provider throttling that the SDK eventually gives up retrying."""
    if spend_limit_error(exc) is not None:
        return
    if isinstance(exc, TurnError):
        exc = exc.cause
    if isinstance(exc, _anthropic.APIStatusError) and exc.status_code in (429, 529):
        log.warning(
            "turn.anthropic_overloaded",
            tenant_id=str(tenant_id),
            path=path,
            status_code=exc.status_code,
        )
        alert_ops(
            alert_webhook_url,
            key="overloaded",
            message=f"Anthropic overloaded: HTTP {exc.status_code} (tenant {tenant_id})",
        )


GLOBAL_CAP_NOTICE = "Daimon is at capacity right now — try again in a minute."
TENANT_CAP_NOTICE = (
    f"This {words_for('discord').space} has too many chats at once right now"
    " — try again in a moment."
)
THREAD_OPEN_FAILED_NOTICE = "Couldn't open a thread. @mention Daimon again."

# Grace window for active turns. The documented worker stop grace is 90s,
# leaving time for bounded cleanup and card edits after this 60s window.
_DRAIN_GRACE_S: float = 60.0
_DRAIN_CLEANUP_S: float = 5.0
_DRAIN_CARD_EDITS_S: float = 5.0
#: Budget-limit DMs and the named-hold poller share this wait. The maximum
#: drain is 60 + 10 + 5 + 5 = 80 s, and 83 s where messages are recorded: their record
#: closes in 8 s beside the last step. The runtime may then wait 5 s more for turns the
#: drain did not cancel. These limits add up to 88 s. Closing the gateway and giving back its
#: lease come on top. Docker ends the process after 90 s (`stop_grace_period` in the compose
#: file); the documented deploy command allows 95 s.
_DRAIN_NOTICES_S: float = 10.0
#: One more try of a claim whose answer was lost.
_CLAIM_AGAIN_S: float = 5.0
#: Each of the two reads before a notice nobody will try again. Together well under the
#: notice's own limit: what is left of that is Discord's.
_MAY_SEND_ONCE_S: float = 1.5
#: Loading the files of a message that is offered to the running reply, all of them together.
_OFFER_FILES_S: float = 60.0

# Bounded concurrency for the on_ready re-seed sweep. Each tenant reconcile
# issues roughly two dozen Skills API calls (a read per seeded skill, plus an
# upload per skill that changed), and that API is rate limited per ORG at 100
# requests/minute -- shared across every deployment on the operator's key. At 4
# a cold sweep of 16 tenants exceeded it and the promote of 2026-08-20 landed
# only 5 of 16 tenants' skills before 429ing; the agent reconcile then failed
# attaching skills the sweep had never created.
#: Gateway events that are not a server's to refuse.
_SERVERLESS_EVENTS = frozenset({"ready", "connect", "disconnect"})
#: A server being joined or left: setting one up is refused inside provisioning itself.
_SETTING_UP_EVENTS = frozenset(
    {"guild_join", "guild_remove", "guild_available", "guild_unavailable"}
)
_SWEEP_CONCURRENCY = 2
MESSAGE_LEDGER_HORIZON = timedelta(minutes=60)
"""How long the message admission ledger remembers a message before it is pruned."""
# What a tenant reconcile returns: True on success, False on failure, or the
# task already reconciling that tenant when the in-flight guard skipped this
# call (None only if that task could not be identified).
type _ReconcileOutcome = bool | asyncio.Task[Any] | None
_TURN_CARD_RECOVERY_CONCURRENCY = 4


THREAD_OPENING_REACTION = "⌛"


def opening_thread_matches(
    destination: discord.Thread, *, message_id: int, channel_id: int, guild_id: str
) -> bool:
    """Whether the answer thread was started from this channel message."""
    return (
        destination.id == message_id
        and destination.parent_id == channel_id
        and str(destination.guild.id) == guild_id
    )


async def _open_thread_with_notice(
    message: discord.Message,
    opening: Coroutine[Any, Any, discord.Thread],
    *,
    after_s: float,
    acknowledged: bool = False,
) -> discord.Thread:
    """Keep an opening mention visibly acknowledged while naming or Discord creation waits.

    The acknowledgment is a reaction on the mention, never a channel message: a
    channel-level "your chat is ready" post outlives the wait and reads as a stray
    reply. A failed creation is answered with one plain reply before it propagates
    here, so the mention is never left without an answer."""
    task = asyncio.create_task(opening)
    reacted = False
    try:
        try:
            if after_s > 0:
                return await asyncio.wait_for(asyncio.shield(task), timeout=after_s)
        except TimeoutError:
            pass
        if not acknowledged:
            try:
                await message.add_reaction(THREAD_OPENING_REACTION)
                reacted = True
            except discord.HTTPException as exc:
                log.warning("discord.thread_open_notice_failed", error=str(exc))
        return await task
    finally:
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        if reacted and message.guild is not None:
            try:
                await message.remove_reaction(THREAD_OPENING_REACTION, message.guild.me)
            except Exception as exc:  # best effort: a stuck ⌛ never fails an opened thread
                log.warning("discord.thread_open_notice_clear_failed", error=str(exc))


def _capture_turn_error(
    exc: BaseException, *, rid: str, tenant_id: uuid.UUID, guild_id: str
) -> None:
    """Report a failed mention turn to Sentry with the tags that find it again."""
    with sentry_sdk.new_scope() as scope:
        scope.set_tag("rid", rid)
        scope.set_tag("tenant_id", str(tenant_id))
        scope.set_tag("guild_id", guild_id)
        sentry_sdk.capture_exception(exc)


def turn_model(admission: Admission) -> tuple[str | None, str | None]:
    """The model and effort a turn runs on: a non-default backend's own, else the agent's.

    An agent copied onto another backend keeps its original agent's model id, so labelling
    the card from the agent showed a Gemini turn as the Claude model it was copied from.
    """
    backend = admission.backend_revision
    if backend is not None and backend.backend not in (None, DEFAULT_BACKEND):
        return backend.model, backend.effort
    return admission.agent.model.id, agent_effort(admission.agent)


class _ThreadOpenFailed(Exception):
    """The opening mention's thread could not be created; the person was told.

    Raised from the creation error, so the turn boundary logs it without
    posting a second error message.
    """


class _RecordedTurn(TypedDict, total=False):
    """What only a recorded turn is given (`DaimonBot._handle_mention`)."""

    hand: HandOver | None
    in_thread: discord.Thread | None


async def _in_time(load: steering.Load) -> steering.Attached:
    """Load a message's files for a running reply, all of them within one limit.

    Over it while they are prepared, the next reply has the message. The bytes of clips and
    workspace files are read later, one by one (`turn_media`): one that comes too late is a
    link only, like any file that could not be read.
    """
    until = asyncio.get_running_loop().time() + _OFFER_FILES_S

    async def timed(read: Callable[[], Awaitable[bytes | None]]) -> bytes | None:
        async with asyncio.timeout_at(until):
            return await read()

    async with asyncio.timeout_at(until):
        files = await load()
    return replace(
        files,
        videos=[replace(v, read=functools.partial(timed, v.read)) for v in files.videos],
        files=[replace(f, read=functools.partial(timed, f.read)) for f in files.files],
    )


class _Marker:
    """The reaction on a message for as long as one placement of it waits."""

    #: Set once the reaction is up: only then is there something to take off.
    shown: str | None = None


class _RecordedCard(TypedDict, total=False):
    """What `post_initial_turn_card` is told about the messages a turn answers."""

    message_ids: tuple[str, ...]
    hand: HandOver | None
    may_act: Callable[[], bool]
    on_card: Callable[[uuid.UUID], None] | None


async def _explain_thread_open_failure(message: discord.Message) -> None:
    """The one reply a mention gets when its thread could not be created."""
    try:
        await message.reply(view=notice_card(THREAD_OPEN_FAILED_NOTICE), mention_author=False)
    except discord.HTTPException as exc:
        log.warning("discord.thread_open_failed_notice_failed", error=str(exc))


def _resolve_bot_display_name(settings: Settings) -> str:
    """Read the operator-configured bot presented name.

    Defaults to "daimon" when Discord settings are unset — the same default
    ``DiscordSettings.bot_display_name`` carries, kept here too so callers
    that only have a bare ``Settings`` (discord block optional) never crash.
    """
    return settings.discord.bot_display_name if settings.discord is not None else "daimon"


def _responder_handle(settings: Settings) -> str:
    """The handle the turn's own history shows people mentioning.

    `context.py` rewrites `<@bot_id>` to `@{bot_display_name}`, so this is the
    exact string the model reads in the message that summoned it. The turn
    controls carry it beside the MA agent name so a deployment whose bot is
    named `daimon-staging` is not read as a second agent.
    """
    return f"@{_resolve_bot_display_name(settings)}"


def _setting_up_message(bot_display_name: str) -> str:
    """Distinct from the MAResolverMissError "out of date" message so a
    still-provisioning state is never confused with a genuine misconfiguration."""
    return f"{bot_display_name.capitalize()} is setting up this server — try again in a moment."


async def _resolve_category(channel: object, *, fetch: bool = True) -> tuple[str | None, bool]:
    """``(category id, unresolved)`` for a channel, or for a thread's parent --
    what the access policy's protected categories are matched against.

    An uncached thread parent is fetched (``fetch=True``) and added to the
    guild cache, so the admission that follows reads it without a second REST
    call; with ``fetch=False``, or if the fetch fails, the category is
    unresolved, which fails closed when any category is protected."""
    if isinstance(channel, discord.Thread):
        parent: object = channel.parent
        if parent is None:
            if not fetch:
                return None, True
            try:
                fetched = await channel.guild.fetch_channel(channel.parent_id)
            except discord.HTTPException:
                return None, True
            if isinstance(fetched, discord.abc.GuildChannel):
                channel.guild._add_channel(fetched)  # pyright: ignore[reportPrivateUsage]  # cache it for the admission that follows
            parent = fetched
        channel = parent
    category_id = getattr(channel, "category_id", None)
    return (str(category_id) if category_id is not None else None), False


async def _channel_protection_state(
    sessionmaker: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, channel: object
) -> ProtectionState:
    """May the agent post for a turn in this channel or thread? Never raises.
    The category (possibly a REST fetch) is looked up only when it matters."""
    if isinstance(channel, discord.Thread):
        channel_id, thread_id = str(channel.parent_id), str(channel.id)
    else:
        channel_id, thread_id = str(getattr(channel, "id", "")), None

    async def _category() -> tuple[str | None, bool]:
        return await _resolve_category(channel)

    return await protection_state(
        sessionmaker,
        tenant_id=tenant_id,
        channel_id=channel_id,
        thread_id=thread_id,
        resolve_category=_category,
    )


DISCORD_REFUSAL_NOUNS = RefusalNouns.for_platform("discord")


def admission_refusal_message(
    reason: AdmissionDenialReason,
    settings: Settings,
    *,
    in_dm: bool = False,
    cause: BackendRefusalCause | None = None,
    provider: str | None = None,
    request_id: str | None = None,
) -> str:
    """The shared admission refusal in Discord's nouns, naming this deployment's bot.

    `request_id` adds the `Ref` line a person quotes to an admin."""
    return admission_refusal_text(
        reason,
        RefusalNouns.for_platform("discord", place="dm") if in_dm else DISCORD_REFUSAL_NOUNS,
        bot_name=_resolve_bot_display_name(settings),
        in_dm=in_dm,
        cause=cause,
        provider=provider,
        request_id=request_id,
    )


async def _resolve_agent_display_name(
    anthropic: _anthropic.AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    ma_agent_id: str,
    records: async_sessionmaker[AsyncSession],
) -> str:
    """Best-effort display name for a concrete MA agent id, tenant-scoped.

    Used only for copy -- a lookup miss (agent gone since, API hiccup) falls
    back to a generic phrase rather than failing the render.
    """
    try:
        agents = await list_agents_by_tenant(anthropic, tenant_id=tenant_id, records=records)
    except (_anthropic.APIError, AnthropicDisabled):
        return "the previous agent"
    for candidate in agents:
        if candidate.id == ma_agent_id:
            name = candidate.metadata.get(MA_METADATA_KEY_NAME)
            if name:
                return str(name)
    return "the previous agent"


def _build_welcome_card() -> discord.ui.LayoutView:
    """The first message of an install, edited into the ready state. Pure, no I/O."""
    return card_view("Getting ready. This takes a moment.", title="⏳ Setting up…")


def _build_ready_card(
    bot_display_name: str = "daimon",
    *,
    promo_codes: bool = False,
    credit: Decimal | None = None,
) -> discord.ui.LayoutView:
    """What Daimon does, one thing to try and the setup phrase. Pure, no I/O.

    ``promo_codes``: some code is redeemable now, so point admins at /billing.
    ``credit``: the tenant's balance when it is above zero, named so the first
    footer showing what is left is no surprise.
    """
    lines = [
        "I answer questions about data and write code, charts and notebooks.",
        f"Try it: mention `@{bot_display_name}` with a question, "
        "or attach a CSV and ask me to summarise it.",
        'To set things up, mention me and say "help me set up".',
    ]
    if credit is not None:
        lines.append(f"You have {fmt_usd(credit)} of credit. Each answer shows what's left.")
    if promo_codes:
        lines.append("Have a promo code? Redeem it in `/billing`.")
    return card_view("\n".join(lines), title="👋 Daimon is ready")


def _build_snag_card() -> discord.ui.LayoutView:
    """Terminal non-success follow-up. NEVER the word "failed". Pure — no I/O."""
    return card_view(
        "Setup hit a snag — still working on it. Mention me to nudge it along.",
        title="⚠️ Setup hit a snag",
    )


def _naming(card: discord.ui.LayoutView, guild: discord.Guild) -> discord.ui.LayoutView:
    """`card` with its server named at the end, for a card the owner reads in a direct message."""
    container = next(c for c in card.children if isinstance(c, discord.ui.Container))
    container.add_item(discord.ui.TextDisplay(fact_lines(("Server", guild.name))))
    return card


def _pick_post_channel(guild: discord.Guild) -> discord.abc.Messageable | None:
    """Channel fallback: system_channel (writable) → first sendable text channel.

    guild.me is None-guarded FIRST (pyright-strict completeness gate). Returns None when
    no in-guild channel is writable; the DM-owner step is handled by the async caller.
    """
    # guild.me is typed Member by discord.py's stub, but the gateway can transiently
    # return None before the member cache is populated — guard it at runtime.
    me = guild.me
    if me is None:  # pyright: ignore[reportUnnecessaryComparison]  # stub claims non-Optional; runtime disagrees
        return None
    ch = guild.system_channel
    if ch is not None and ch.permissions_for(me).send_messages:
        return ch
    return next((c for c in guild.text_channels if c.permissions_for(me).send_messages), None)


@dataclass
class _ParticipationBatch:
    """Unmentioned messages piling up in one followed thread, and the timer watching them.

    The timer restarts on every new message, so the batch is only judged once
    the thread has gone quiet: a rapid human back-and-forth costs one
    classifier call at the end, not one per message.
    """

    messages: list[discord.Message]
    first_at: float
    timer: asyncio.Task[None] | None = None


@dataclass(frozen=True)
class _MessageRequest:
    text: str
    edited: bool
    author_id: int
    channel_id: int
    message_id: int
    mention_ids: tuple[str, ...]
    attachments: tuple[discord.Attachment, ...]


@dataclass
class _TurnFailureSurface:
    """Where a turn that raises shows its error, filled in as the turn opens them.

    ``thread`` is the turn's thread once it exists, so the error lands there and
    not in the parent channel. ``end_card`` turns the turn's status card into
    the error while it is still a card, so no Stop button is left spinning; it
    is cleared once the run returns and the card has become the answer.
    """

    thread: discord.Thread | None = None
    end_card: Callable[[str], Awaitable[None]] | None = None
    discard_card_for_retry: Callable[[], Awaitable[None]] | None = None
    #: The Private answer this turn may offer (`audience_hold` `on` or `shadow` only).
    private_offer: PrivateOffer | None = None
    #: Whether gate A stopped this turn's answer for outside readers.
    audience_refused: Callable[[], bool] | None = None


def stopped_for_outsiders(current: DiscordTurnLifecycle) -> bool:
    """Whether gate A stopped this answer because people outside the team can read the room.

    Only that stop offers the Private answer, which says so. A changed Space or facts that
    could not be checked say nothing about outsiders."""
    latch = current.audience_latch
    refusal = latch.refusal if latch is not None and latch.failed else None
    return refusal is not None and refusal.detail == AUDIENCE_CONTAINED


async def end_card_refused_by_the_room(
    current: DiscordTurnLifecycle, end_card: Callable[[str], Awaitable[None]] | None
) -> None:
    """End the card of a run that returned with its answer refused by the room gate.

    At the turn's ceiling the run swallows the refusal of its last write, so the card would
    stay as if still working while its record is retired. It ends here with the refusal's own
    fixed text (outside readers, changed data access, or facts it could not check),
    through the end card's exemption. The refusal is the latch's: nothing is checked or
    waited for again. Best effort: the record is retired after it either way."""
    latch = current.audience_latch
    refusal = latch.refusal if latch is not None and latch.failed else None
    if (
        end_card is None
        or current.ended
        or refusal is None
        or refusal.detail not in (AUDIENCE_CONTAINED, AUDIENCE_UNCONFIRMED, ROOM_ACCESS_CHANGED)
    ):
        return
    try:
        await end_card(render_error(refusal, request_id=bound_request_id()))
    except Exception as exc:
        log.warning("turn.refused_card_end_failed", error_type=type(exc).__name__)


def _private_offer_for(
    message: discord.Message,
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    channel_id: str,
    question: str,
    unprompted: bool,
) -> PrivateOffer | None:
    """The Private answer this turn may offer its asker (`audience_hold` `on` or `shadow`).

    A person's message earns one: a mention, or a follow-up in a thread the bot follows
    (`unprompted`; participation takes people's messages only). An unprompted message
    by a bot never does. Timers, watches and routines do not start turns here.
    """
    if admission.audience_mode not in ("on", "shadow"):
        return None
    if unprompted and message.author.bot:
        return None
    from daimon.adapters.discord.private_answer import PrivateOffer

    agent = admission.agent
    author = message.author
    return PrivateOffer(
        tenant_id=tenant_id,
        asker_id=author.id,
        channel_id=channel_id,
        agent=admission.config.agent_name or agent.name,
        agent_ref=build_agent_ref(agent.name, agent.metadata or {}, admission.config.agent_name),
        question=question,
        role_ids=tuple(member_role_ids(author)) if isinstance(author, discord.Member) else None,
    )


# Shared with every adapter that follows threads (see `daimon.core.participation_gates`).
_PARTICIPATION_BATCH_MAX_MESSAGES: Final[int] = BATCH_MAX_MESSAGES
_PARTICIPATION_BATCH_MAX_QUIET_PERIODS: Final[int] = BATCH_MAX_QUIET_PERIODS

PROTECTED_CHANNEL_REACTION: Final[str] = "🔒"


def protected_channel_notice(
    protection: ConfirmedProtection, *, channel_id: str, server: str | None = None
) -> str:
    """The DM telling a mentioner why a Who-can-post-Nobody place stayed quiet.

    Names the rule that actually matched: a channel rule is changed from the
    Permissions screen by a server admin; a category rule only from the CLI. A DM is
    outside the server, so it names the server when it is known.
    """
    if protection.scope == "category":
        return (
            f"Daimon can't reply in {thing_in(f'<#{channel_id}>', server)}: the **Who can post** "
            "rule on its category is **Nobody**. Whoever runs Daimon for "
            f"{server or 'this server'} can change it."
        )
    return (
        f"Daimon can't reply in {thing_in(f'<#{protection.rule_id}>', server)}: its "
        "**Who can post** rule is **Nobody**. A server admin can change it in `/agent-setup` → "
        "**Who answers where** → **Permissions**."
    )


async def requester_role(guild: discord.Guild, external_user_id: str) -> tuple[Role, list[str]]:
    """The requester's live guild role and role ids, for a turn with no message to read.

    Same test a mention applies (`is_member_guild_admin`), against the member
    fetched from Discord now. Never the member cache: a cached member can
    still carry a role the requester has since lost, and a continuation can
    run long after the form was submitted. Anything short of a fetched member
    -- left the guild, a Discord error, a malformed id -- is USER with no
    roles: a continuation never runs with more than its requester provably holds.
    """
    facts = await requester_membership(guild, external_user_id)
    return (Role.ADMIN if facts.is_admin else Role.USER), list(facts.role_ids)


async def requester_membership(guild: discord.Guild, external_user_id: str) -> Membership:
    """Preserve the distinction between an ordinary member and no live evidence."""
    try:
        member = await guild.fetch_member(int(external_user_id))
    except (discord.HTTPException, ValueError) as exc:
        if (
            isinstance(exc, discord.NotFound)
            and classify_discord_member_404(exc.status, {"code": exc.code}) == "not_member"
        ):
            return Membership(is_member=False)
        log.warning("continuation.requester_role_lookup_failed", exc_info=exc)
        return Membership()
    if str(member.id) != external_user_id:
        return Membership()
    return Membership(
        is_member=True,
        is_admin=is_member_guild_admin(member, guild_owner_id=guild.owner_id),
        is_bot=member.bot is True,
        role_ids=tuple(member_role_ids(member)),
    )


class DaimonBot(commands.Bot):
    """Discord bot process. Slash commands + turn pipeline."""

    def __init__(
        self,
        *,
        runtime: DiscordRuntime,
        intents: discord.Intents,
        http_client: HTTPClient | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        # Member lists load in the background (MemberSync), so ready is never held for them.
        super().__init__(
            command_prefix=[],  # type: ignore[arg-type]  # discord.py expects Iterable but [] is valid
            intents=intents,
            chunk_guilds_at_startup=False,
            http_trace=request_trace(),
        )
        # Explicit in-process ingress only; normal gateway/HTTP and time remain
        # untouched when neither dependency is supplied.
        if http_client is not None:
            self.http = http_client
            self._connection.http = http_client
        else:
            end_pauses_on_time(self.http)
        self._ingress_clock = clock
        self._gateway_live = False
        # From a disconnect until Discord has sent what was missed, or starts afresh.
        self._catching_up = False
        self._admission_events = AdmissionEvents()
        self._write_cards_closed = False
        self._room_write_cards = RoomWriteApprovals(may_edit=self._may_edit_write_cards)
        self._room_write_recovery_started = False
        self._room_write_recovery_task: asyncio.Task[None] | None = None
        self._room_write_admission = DiscordAdmission(runtime.settings, runtime.sessionmaker)
        workspace_ids = None
        if runtime.settings.environment.name:
            discord_settings = runtime.settings.discord
            workspace_ids = (
                tuple(str(guild) for guild in discord_settings.command_guild_ids)
                if discord_settings is not None
                else ()
            )
        self._file_edit_cards = FileEditCards(
            self,
            runtime.sessionmaker,
            process=str(runtime.owner_key),
            servers=lambda: runtime.settings.mcp_identity.doors,
            may_draw=self._may_edit_write_cards,
            workspace_ids=workspace_ids,
        )
        self._admission_invalidations = AdmissionInvalidations()
        # The way-in gate: events of a server the allowed list may refuse wait here for one
        # read of that server's row. Per guild, in the order they came.
        self._gate_tasks: set[asyncio.Task[None]] = set()
        self._gate_tail: dict[int, asyncio.Task[None]] = {}
        self._gate_passed = ContextVar[bool]("gate_passed", default=False)
        self._unedited: OrderedDict[int, discord.Message] = OrderedDict()
        self._live_gateway_message = ContextVar[discord.Message | None](
            "live_gateway_message", default=None
        )
        self.membership_resolver = GatewayMembershipResolver(self)
        self.runtime = replace(
            runtime,
            turn_deps=replace(runtime.turn_deps, membership_resolver=self.membership_resolver),
        )
        # After the resolver: a notice's grant check reads the recipient's current roles.
        self.runtime = with_budget_notifier(
            self.runtime, self.open_member_dm, self.is_closed, client=self
        )
        # The SDK routes slash commands, buttons, and modals before dispatching
        # on_interaction, so filter their gateway payload before those callbacks.
        parse_interaction = self._connection.parsers["INTERACTION_CREATE"]

        def parse_allowed_interaction(data: dict[str, Any]) -> None:
            raw_guild = data.get("guild_id")
            guild_id = int(raw_guild) if raw_guild is not None else None
            if not self._allows_guild(guild_id):
                return
            if (
                guild_id is None
                or self._gate_passed.get()
                or not self._needs_gate(guild_id)
                or self._answers_when_refused(data)
            ):
                parse_interaction(data)
                return
            # A server the list may refuse: a button on an old card, a command and /new
            # included. Discord shows an error to anyone who gets no answer, so the one
            # card goes out; nothing else runs.
            self._after_gate(
                guild_id,
                lambda: parse_interaction(data),
                refused=lambda: self._tell_not_registered(data),
                ordered=False,
            )

        self._connection.parsers["INTERACTION_CREATE"] = parse_allowed_interaction

        # discord.py's on_member_update only fires for SDK-cached members.
        # Invalidate raw updates too: REST-fetched DM members need not be cached.
        parse_member_update = self._connection.parsers["GUILD_MEMBER_UPDATE"]

        def invalidate_member_update(data: dict[str, Any]) -> None:
            guild_id = str(data["guild_id"])
            tenant_id = derive_tenant_uuid(platform="discord", workspace_id=guild_id)
            self.membership_resolver.invalidate(tenant_id, guild_id, str(data["user"]["id"]))
            parse_member_update(data)

        self._connection.parsers["GUILD_MEMBER_UPDATE"] = invalidate_member_update
        # Per-thread concurrency state. _processing: thread IDs with an active turn.
        # _pending: mentions queued behind an in-flight turn for that thread.
        # Drained after the current turn finishes into a single composite follow-up
        # turn so the user doesn't lose messages they fired while the bot was busy.
        self._processing: HeldThreads[int] = HeldThreads()
        self._processing_tasks: dict[int, asyncio.Task[object]] = {}
        # The running turn of each thread, for a typed "stop" (`_typed_stop`).
        self._typed_stops = TypedStops()
        self._pending: dict[int, list[discord.Message]] = {}
        # The queue marker on each queued message: ⌛, or 📨 with status reactions.
        self._queued_reactions: dict[int, str] = {}
        # Where messages are recorded: the marker of each message's placement in a queue.
        self._markers: dict[int, _Marker] = {}
        # Threads whose running turn lost its thread (deleted) or its right to write
        # to it (archived), so the card lifecycle and the bot agree on one answer.
        self._thread_stops = ThreadStops()
        # Continuation dispatches skipped because the thread was processing,
        # keyed by thread id: re-run when the thread is released (see
        # `_release_thread`). Last writer wins; a dispatch reads every pending
        # row for the thread, so one entry is enough.
        self._deferred_dispatch: dict[int, tuple[uuid.UUID, discord.Thread, str]] = {}
        # Turn slots under the per-tenant cap (SCALE-01) and the optional global
        # cap, with the queue a turn waits in when either is full. A ticket is
        # claimed at admission and released in a `holding` block that brackets
        # the whole drain loop, so the slot is always returned.
        global_cap = (
            runtime.settings.discord.max_concurrent_turns
            if runtime.settings.discord is not None
            else None
        )
        self.turn_queue = TurnQueue.from_settings(
            runtime.settings.turn_queue,
            platform="discord",
            global_cap=global_cap if isinstance(global_cap, int) else None,
        )
        # Organic thread participation: per-thread quiet-period batches, keyed
        # by thread id. Populated only for threads that resolved to `on`.
        self._participation_pending: dict[int, _ParticipationBatch] = {}
        # Built on first use, not here: it needs `self.user`, which the gateway
        # only supplies once the bot is ready.
        self._participant: ThreadParticipant | None = None
        # Mentions replayed at startup: never told about a protected channel.
        self._replayed_message_ids: set[int] = set()
        # Messages already given the 🔒: never a second one (bounded, oldest out).
        self._protected_reacted_ids: OrderedDict[int, None] = OrderedDict()
        # Protected-channel notice: (user id, channel id) -> when last shown.
        self._protected_notice_cooldown = HintCooldown(
            runtime.settings.discord.protected_channel_notice_cooldown_min * 60
            if runtime.settings.discord is not None
            else 600.0
        )
        # In-flight seed guard: tenant_ids with a reconcile in progress, mapped
        # to the task running it so the boot reconcile watcher can wait on it.
        self._seeding: dict[uuid.UUID, asyncio.Task[Any] | None] = {}
        # The "setting up" message of each fresh install, by guild id, until the seed ends.
        self._welcome_messages: dict[int, discord.Message] = {}
        # Separate guard for unjoined-guild refreshes, so a rejoin during one
        # still runs its own seed and flips the tenant back to ready. The
        # reconcile's per-tenant advisory lock serializes the two.
        self._unjoined_reconciling: dict[uuid.UUID, asyncio.Task[Any] | None] = {}
        self._seed_sem = asyncio.Semaphore(_SWEEP_CONCURRENCY)
        # Gateway lifecycle callbacks run as separate tasks. Serialize only the
        # tenant provision/archive transitions so an earlier remove cannot
        # overwrite a later join's archive clear.
        self._guild_lifecycle_locks: dict[int, asyncio.Lock] = {}
        # Servers already logged as not allowed, so a busy one logs once, not per mention.
        self._refused_guild_ids: set[int] = set()
        # Track spawned background tasks so they aren't GC'd; discard on done.
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self._named_hold_poller_task: asyncio.Task[None] | None = None
        self._named_hold_stop = asyncio.Event()
        self._output_sweeps: dict[str, asyncio.Task[None]] = {}
        self._delivery_notice_thread_ids: set[int] = set()
        # Oversize outputs stay listed; each is announced once, not every sweep.
        self._noticed_output_files = NoticedFiles()
        # Drain flag — set by _drain_and_close on SIGTERM/SIGINT.
        # While True, on_message rejects new mentions; existing turns finish.
        self.draining: bool = False
        # One-shot guard for the orphaned-turn sweep. on_ready re-fires on every
        # full gateway reconnect, and a second run would reap the turns THIS
        # process is currently rendering.
        self._startup_replay_started = False
        # The same re-fire must not redo the all-tenant defaults reconcile and
        # command syncs: a later on_ready covers only what earlier ones did not
        # (a guild joined, rejoined or unavailable at the last ready, a
        # reconcile that has not succeeded yet, a sync that failed). Tenants
        # are added on success only.
        self._ready_reconciled_tenant_ids: set[uuid.UUID] = set()
        self._ready_reconciled_unjoined_tenant_ids: set[uuid.UUID] = set()
        self._ready_synced_guild_ids: set[int] = set()
        self._global_tree_synced = False
        # One-shot guard for the boot reconcile watcher: only the first
        # on_ready's reconcile tasks are watched, so the process logs exactly
        # one `discord.boot_reconcile_complete`/`_failed` event.
        self._boot_reconcile_watched = False
        # Inputs already finished by their card-intent transaction need no
        # cleanup DB await while the completed turn still owns its thread.
        self._committed_message_ids: set[str] = set()
        self._orphans_retired: bool = False
        self._audience_sync = AudienceSync(
            self.runtime.sessionmaker, reader=reader_from_settings(self.runtime.settings)
        )
        # Room-fact withdrawals come from the raw gateway events, before discord.py's
        # cache and before any handler (see `watch_gateway`).
        watch_gateway(self._connection.parsers, self._audience_event)  # pyright: ignore[reportPrivateUsage]
        self._audience_renewal: asyncio.Task[None] | None = None
        self._member_sync = MemberSync(self.runtime.sessionmaker, audience=self._audience_sync)
        self._member_reload: asyncio.Task[None] | None = None
        self._orphan_sweep_lock = asyncio.Lock()
        self._orphan_retry_rows: list[ThreadSessionRow] = []
        self._boot_turn_card_intents: list[TurnCardIntentRow] | None = None
        self._turn_card_recovery_started: bool = False
        self._turn_card_periodic_started: bool = False
        self._turn_card_recovery_lock = asyncio.Lock()
        self._boot_card_recovery_task: asyncio.Task[None] | None = None
        self._live_turn_card_intent_ids: set[uuid.UUID] = set()
        # The rest of this block is used while messages are recorded (`_messages.queue`).
        # The running reply of each thread whose card is up, with that card's intent: only
        # it is offered follow-ups.
        self._accepting: dict[int, tuple[steering.Reply, uuid.UUID]] = {}
        # An opening mention waiting in a thread that another turn has: where it runs.
        self._sent_on: dict[int, discord.Thread] = {}
        # Messages admitted again after their thread was let go: done once one was placed,
        # True when it waits in a lease again.
        self._placing: dict[int, asyncio.Future[bool]] = {}
        # The handlers of messages that arrived; a shutdown waits for them like for turns.
        self._intake: set[asyncio.Task[Any]] = set()
        self._drain_task: asyncio.Task[None] | None = None
        self._messages = DiscordMessages(
            runtime,
            threads=self._processing,
            served=self._served,
            channel_of=self._channel_by_id,
            permission=self._may_send,
            thread_stops=self._thread_stops,
            accepts=self._accepts,
            place_of=lambda message: self._sent_on.get(message.id) or message.channel,
            ended=self._queue_ended,
            release=self._release_leased,
        )
        # What a dead process left waits for the start's scan, which may answer it.
        self._start_hold = self._messages.hold_back_for_replay(limit_s=None)
        #: The `on_ready` calls that can still start that scan. Two can overlap.
        self._readies_before_scan = 0
        # Set by setup_hook, which runs after login and before the gateway
        # connects, so it is set before any message or interaction can arrive.
        # From then on every turn entry passes the sweep barrier. Left unset
        # only by unit tests that build a bot without logging it in.
        self._orphan_recovery_armed: bool = False
        # Set by the process entrypoint, so the wake poller runs in the
        # deployed bot (started from setup_hook, once login has completed)
        # and never in a test that drives setup_hook directly.
        self.wake_poller_enabled: bool = False

    def _spawn[T](self, coro: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
        """Fire-and-forget a background task, tracked so it isn't GC'd."""
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        task.add_done_callback(log_bg_task_exception)
        return task

    def _report_shed(self, tenant_id: uuid.UUID, thread_id: int, reason: str) -> None:
        """Record a turn turned away at the process-wide cap; the caller logs its own line."""
        report_ops_event(
            self.runtime.sessionmaker,
            OpsEvent(
                "turn.shed",
                tenant_id,
                reason=reason,
                platform="discord",
                channel_id=str(thread_id),
                thread_id=str(thread_id),
            ),
            logged=False,
        )

    def _track_processing_task(self, thread_id: int) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._processing_tasks[thread_id] = task

    def _track_live_turn_card(self, intent_id: uuid.UUID) -> None:
        """Exclude this process's turn from periodic recovery until its task ends."""
        task = asyncio.current_task()
        if task is None:  # pragma: no cover - turns always run in tasks
            return
        self._live_turn_card_intent_ids.add(intent_id)
        task.add_done_callback(lambda _done: self._live_turn_card_intent_ids.discard(intent_id))

    def _forget_output_sweep(self, session_id: str, task: asyncio.Task[None]) -> None:
        if self._output_sweeps.get(session_id) is task:
            del self._output_sweeps[session_id]

    async def _routine_agent_names(self, row: RoutineFacts) -> tuple[str | None, ...]:
        agent = await find_agent_by_daimon_tag(
            self.runtime.anthropic,
            tenant_id=row.tenant_id,
            name=row.agent_name,
            records=self.runtime.sessionmaker,
        )
        if agent is None or agent.id != row.agent_id:
            return ()
        return (row.agent_name, *agent_pin_names(agent.name, agent.metadata))

    async def _sweep_session_outputs(
        self,
        previous: asyncio.Task[None] | None,
        thread: Conversation,
        outputs: OutputRuntime,
        may_post: Callable[[], Awaitable[bool]],
        lifecycle: DiscordTurnLifecycle | None = None,
        owner: SweepOwner | None = None,
    ) -> None:
        session_id = outputs.session_id
        # A previous sweep owns post-then-delete for this MA session until it finishes.
        if previous is not None:
            with contextlib.suppress(Exception):
                await previous
        # A DM has one reader, so a file posted apart from the answer needs no attribution.
        attributed = lifecycle if isinstance(thread, discord.Thread) else None
        versions = (
            DocumentVersions(
                sessions=self.runtime.sessionmaker,
                settings=self.runtime.settings,
                client=self,
                tenant_id=owner.tenant_id,
                conversation=thread,
                session_id=session_id,
                requester_id=lifecycle.requester_id if lifecycle is not None else None,
                person_started=owner.person_started,
            )
            if owner is not None
            else None
        )
        try:
            requester_label = await self._sweep_requester_label(thread, attributed)
            await deliver_session_outputs(
                outputs,
                thread,
                may_post=may_post,
                notice_thread_ids=self._delivery_notice_thread_ids,
                noticed_files=self._noticed_output_files,
                turn_window=lifecycle.turn_window if lifecycle is not None else None,
                answer=lifecycle.answer_message if lifecycle is not None else None,
                requester_id=attributed.requester_id if attributed is not None else None,
                requester_label=requester_label,
                reply_to=attributed.files_reply_to(thread.id) if attributed is not None else None,
                sessions=self.runtime.sessionmaker,
                versions=versions,
            )
        except Exception as exc:  # detached sweep must not fail the completed turn
            log.warning(
                "discord.output_delivery.unhandled_error",
                session_id=session_id,
                thread_id=thread.id,
                error=str(exc)[:300],
            )
            guild = thread.guild
            report_ops_event(
                self.runtime.sessionmaker,
                OpsEvent(
                    "delivery.output_failed",
                    derive_tenant_uuid(platform="discord", workspace_id=str(guild.id))
                    if guild is not None
                    else None,
                    reason=type(exc).__name__,
                    platform="discord",
                    thread_id=str(thread.id),
                    session_id=session_id,
                ),
                logged=False,
            )

    def _confirmed_call_prefix(
        self, tenant_id: uuid.UUID, row: TaskContinuationRow
    ) -> Callable[[], Awaitable[str]] | None:
        """Runs the thread's press-approved calls inside this wake's lease (`host_calls`)."""
        from daimon.core.host_calls import wake_prefix

        return wake_prefix(
            self.runtime.sessionmaker,
            self.runtime.settings.mcp,
            tenant_id=tenant_id,
            platform="discord",
            thread_id=row.thread_id,
            target_ma_agent_id=row.target_ma_agent_id,
        )

    async def _archive_requested(self, origin_id: uuid.UUID) -> bool:
        """Whether the agent asked, during this turn, to archive its own thread.

        Read when the run has ended; a failed read leaves the thread open
        rather than failing a turn that already answered.
        """
        try:
            async with self.runtime.sessionmaker() as session:
                return await thread_archive_requested(session, origin_id=origin_id)
        except Exception as exc:
            log.warning("turn.archive_request_read_failed", error_type=type(exc).__name__)
            return False

    async def _archive_after_outputs(self, outcome: RunOutcome, thread: discord.Thread) -> None:
        """Archive the turn's thread once nothing more will be posted for the turn.

        Runs after the turn's last edit and reaction. A session-output sweep may
        still post files (a post reopens a thread), so the archive waits for it,
        and by then a newer turn may own the thread: `_archive_when_idle`.
        """
        sweep = self._output_sweeps.get(outcome.ma_session_id)
        if sweep is None:
            await archive_thread_quietly(thread)
            return

        async def after_sweep() -> None:
            with contextlib.suppress(Exception):
                await sweep
            await self._archive_when_idle(thread)

        self._spawn(after_sweep())

    async def _archive_when_idle(self, thread: discord.Thread) -> None:
        """Archive unless a newer turn has the thread; hold the thread meanwhile.

        A newer turn in flight or queued wins: archiving under it would fail its
        card edits, the bug the deferral exists to avoid, and the agent can be
        asked again. The check and the claim have no await between them, so a
        mention arriving during the archive queues; it is handed back to
        `on_message` afterwards, which gates and counts it like any mention. A
        recorded one keeps its row and its place, and runs in this thread.
        """
        if self._messages.queue is not None:
            if thread.id in self._processing or thread.id in self._deferred_dispatch:
                log.info("turn.thread_archive_skipped_busy", thread_id=thread.id)
                return
            if (lease := self._claim_thread(thread, new_turn=False)) is None:
                return
            try:
                await archive_thread_quietly(thread)
            finally:
                self._let_go(lease, thread, resume=True)
            return
        if (
            thread.id in self._processing
            or self._pending.get(thread.id)
            or thread.id in self._deferred_dispatch
        ):
            log.info("turn.thread_archive_skipped_busy", thread_id=thread.id)
            return
        self._processing.add(thread.id)
        self._track_processing_task(thread.id)
        try:
            await archive_thread_quietly(thread)
        finally:
            # Resumes a continuation deferred behind the claim, like any release.
            self._release_thread(thread.id)
            for queued in self._pending.pop(thread.id, []):
                self._spawn(self.on_message(queued, resume_admitted=True))

    async def _sweep_requester_label(
        self, thread: discord.abc.Messageable, lifecycle: DiscordTurnLifecycle | None
    ) -> str | None:
        """How the sweep names the turn's person when they asked never to be tagged.

        ``None`` leaves the usual mention. A lookup that fails names no one by tag.
        """
        guild = getattr(thread, "guild", None)
        if lifecycle is None or lifecycle.requester_id is None or guild is None:
            return None
        mention = f"<@{lifecycle.requester_id}>"
        try:
            text = await untag_opted_out(
                self.runtime.sessionmaker,
                tenant_id=derive_tenant_uuid(platform="discord", workspace_id=str(guild.id)),
                platform="discord",
                text=mention,
            )
        except Exception as exc:  # no tag is safer than a ping the person declined
            log.warning("discord.sweep_opt_out_lookup_failed", error=str(exc))
            return "@someone"
        return text if text != mention else None

    def _schedule_output_sweep(
        self,
        outcome: RunOutcome,
        *,
        thread: discord.Thread,
        tenant_id: uuid.UUID,
        lifecycle: DiscordTurnLifecycle | None = None,
        person_started: bool = False,
    ) -> None:
        """Sweep the session's files onto the turn's answer, detached from the turn.

        The sweep takes whatever the session's listing holds once it settles.
        Accepted trade-off: a file the next turn writes while this sweep is
        still settling can land on this turn's answer. It is still delivered
        once and never stranded, which a per-turn cutoff could not promise.
        Sweeps stay serialized per session. Only a turn a person started
        (`person_started`) may replace an older copy of a document it sends again.
        """
        if lifecycle is not None and lifecycle.output_authorization is not None:
            # A watch's execution grant ends with the turn, before detached sweeps.
            return
        if outcome.outputs is None or not any(
            isinstance(block, ToolUseBlock) for block in outcome.state.content
        ):
            return
        # The room's audience (`audience_hold`) is checked before each file, as it is before
        # each post of the turn: the same latch, so a refusal in the turn stays one here.
        found = getattr(lifecycle, "audience_latch", None)
        audience = found if isinstance(found, OutputAuthorization) else None

        async def may_post() -> bool:
            if audience is not None:
                try:
                    await audience.check()
                except Exception:  # a refusal or an unreadable audience: no file goes out
                    return False
            return await self._may_post_in(tenant_id=tenant_id, channel=thread)

        self._queue_output_sweep(
            thread,
            outcome.outputs,
            may_post=may_post,
            lifecycle=lifecycle,
            owner=SweepOwner(tenant_id, person_started),
        )

    def schedule_dm_output_sweep(
        self,
        channel: discord.DMChannel,
        outputs: OutputRuntime,
        *,
        may_post: Callable[[], Awaitable[bool]],
        lifecycle: DiscordTurnLifecycle | None,
        owner: SweepOwner | None = None,
    ) -> None:
        """Sweep a DM turn's files onto its answer, detached like a thread's sweep.

        ``may_post`` is the DM's own delivery check, asked again before each
        file: the thread gate's channel permissions mean nothing in a DM.
        """
        self._queue_output_sweep(
            channel, outputs, may_post=may_post, lifecycle=lifecycle, owner=owner
        )

    def _queue_output_sweep(
        self,
        thread: Conversation,
        outputs: OutputRuntime,
        *,
        may_post: Callable[[], Awaitable[bool]],
        lifecycle: DiscordTurnLifecycle | None,
        owner: SweepOwner | None = None,
    ) -> None:
        session_id = outputs.session_id
        previous = self._output_sweeps.get(session_id)
        task = self._spawn(
            self._sweep_session_outputs(previous, thread, outputs, may_post, lifecycle, owner)
        )
        self._output_sweeps[session_id] = task
        task.add_done_callback(functools.partial(self._forget_output_sweep, session_id))

    def _running_turn_tasks(self) -> set[asyncio.Task[object]]:
        """Every task running a turn: per-thread claims plus `run_prepared_turn`'s registry.

        The registry covers turns inside `run_prepared_turn` and the whole
        accepted operation of entry points that never claim a thread here (a
        wizard submit or a direct message, from its slot wait to its cleanup);
        the claims cover mention-path turns before `run_prepared_turn`
        (queued, preparing). The calling task is excluded,
        so the drain never counts or cancels itself.
        """
        tasks = set(self.runtime.turn_deps.running_turns.tasks())
        tasks.update(
            task
            for thread_id in self._processing
            if (task := self._processing_tasks.get(thread_id)) is not None and not task.done()
        )
        if (current := asyncio.current_task()) is not None:
            tasks.discard(current)
        return tasks

    def _stop_write_card_refreshes(self) -> None:
        self._room_write_cards.stop_refreshes()
        if self._room_write_recovery_task is not None:
            self._room_write_recovery_task.cancel()

    async def close(self) -> None:
        await self.close_record()
        await super().close()

    async def close_record(self) -> None:
        """End the intake and the message record while Discord and the database still work.

        A drain has done it already. Without one, as when the gateway gives up, nothing else
        would. Repeating it is safe.
        """
        self.stop_intake()
        self._named_hold_stop.set()
        self._write_cards_closed = True
        self._stop_write_card_refreshes()
        await self._messages.close()

    def stop_intake(self) -> None:
        """Take no new work from this step on: for a signal, before any task runs again. First,
        a turn cut short from here on keeps its marker for the next process."""
        self.runtime.turn_deps.running_turns.begin_shutdown()
        self.draining = True
        self._messages.stop()

    async def _drain_and_close(self) -> None:
        """Graceful shutdown drain.

        Flips draining=True so on_message starts nothing new, then waits
        until no turn is running -- no claimed thread, no held turn slot and no
        turn inside `run_prepared_turn`, whichever entry point started it -- or
        the grace window elapses. Then it stops granting turn slots, cancels
        what is left, waits for their cleanup and retained card writes, and
        closes the client. A cancelled turn's provider session is left for
        recovery, not abandoned: see `docs/architecture.md`.

        A signal and a lost owner can both ask for it: there is one drain, every caller
        waits for it, and a caller that is cancelled does not stop it.
        """
        self.runtime.turn_deps.running_turns.begin_shutdown()
        self.stop_intake()
        if self._drain_task is None:
            self._drain_task = asyncio.create_task(self._drain())
        await asyncio.shield(self._drain_task)

    async def _drain(self) -> None:
        self._named_hold_stop.set()
        self._stop_write_card_refreshes()
        # Held direct messages are answered now, inside the grace window.
        self.dispatch("drain")
        await asyncio.sleep(0)  # its listeners start, so what they do is waited for below
        # Pending auto batches are unasked-for turns that have not started;
        # dropping them is free, whereas letting a timer fire mid-drain would
        # admit a new turn the drain is trying to stop.
        for thread_id in list(self._participation_pending):
            self._cancel_participation_batch(thread_id)
        log.info(
            "discord.draining",
            inflight_threads=len(self._processing),
            running_turns=len(self._running_turn_tasks()),
            turn_slots=self.turn_queue.in_flight(),
        )
        deadline = asyncio.get_running_loop().time() + _DRAIN_GRACE_S
        while (
            self._processing or self.turn_queue.in_flight() or self._running_turn_tasks()
        ) and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.5)
        log.info(
            "discord.drain_complete",
            remaining=len(self._processing),
            running_turns=len(self._running_turn_tasks()),
            turn_slots=self.turn_queue.in_flight(),
        )
        # Before close(): it closes the HTTP session a notice still DMs through.
        notices = asyncio.ensure_future(drain_budget_notices())
        notice_tasks = {notices}
        if self._named_hold_poller_task is not None:
            notice_tasks.add(self._named_hold_poller_task)
        _, late = await asyncio.wait(notice_tasks, timeout=_DRAIN_NOTICES_S)
        if notices in late:
            log.warning("discord.drain_notices_timed_out", budget_s=_DRAIN_NOTICES_S)
        if self._named_hold_poller_task in late:
            log.warning("discord.drain_named_holds_pending", budget_s=_DRAIN_NOTICES_S)
        # Cancellation phase. Grant no further slot first, so releasing a
        # cancelled turn's slot cannot start a queued one this snapshot missed.
        # Cancelled turns leave their provider sessions recoverable: the thread
        # marker stays for the next process's orphan sweep, and a DM interrupts
        # its own session (`RunningTurns.is_drain_cancel`).
        self.turn_queue.stop_dispatch()
        # A message that arrives from here on would have nobody left to finish storing it.
        self._messages.admitting = False
        cancelled, pending = await self.runtime.turn_deps.running_turns.cancel_for_shutdown(
            self._running_turn_tasks() | self._intake | self._messages.loops(),
            timeout=_DRAIN_CLEANUP_S,
        )
        if cancelled:
            log.info("discord.drain_cancelling", turns=cancelled)
        if pending:
            log.warning("discord.drain_turn_cleanup_pending", remaining=pending)

        # The message record closes beside the card edits, with limits of its own: one after
        # the other they would outlast the stop grace.
        try:
            ends = await asyncio.gather(
                self._drain_cards(), self._messages.close(), return_exceptions=True
            )
            for error in ends:
                if error is not None:
                    log.warning("discord.drain_step_failed", error_type=type(error).__name__)
        finally:
            await self.close()

    async def _drain_cards(self) -> None:
        # Both retained lifecycle writes and confirmation edits need the HTTP
        # client. Share one deadline so either kind cannot extend shutdown.
        deadline = asyncio.get_running_loop().time() + _DRAIN_CARD_EDITS_S
        remaining = await drain_card_edits(_DRAIN_CARD_EDITS_S)
        if remaining:
            log.warning("discord.drain_card_edits_pending", remaining=remaining)
        remaining_s = max(0.0, deadline - asyncio.get_running_loop().time())
        retained = await drain_retained_card_tasks(remaining_s)
        if retained:
            log.warning("discord.drain_retained_card_tasks_pending", remaining=retained)

    async def _edit_expired_credential_card(self, row: CredentialRequestRow) -> bool:
        from daimon.adapters.discord.posted_controls import edit_expired_posted_card

        return await edit_expired_posted_card(self, row=row)

    async def setup_hook(self) -> None:
        """Arm orphan recovery and load command Cogs before on_ready syncs the tree."""
        self.start_orphan_recovery()
        await self._start_room_write_card_recovery()
        self._spawn(
            self._file_edit_cards.watch(should_stop=lambda: self.draining or self.is_closed())
        )
        if self.wake_poller_enabled:
            self._spawn(
                run_channel_listing(
                    self._list_served_guilds,
                    platform="discord",
                    should_stop=lambda: self.draining or self.is_closed(),
                )
            )
            self._spawn(
                run_wake_poller(
                    self.runtime.sessionmaker,
                    platform="discord",
                    open_thread=self._open_wake_thread,
                    should_stop=lambda: self.draining or self.is_closed(),
                )
            )
            self._spawn(
                run_watch_report_poller(
                    self.runtime.sessionmaker,
                    platform="discord",
                    open_report=self._open_watch_report,
                    should_stop=lambda: self.draining or self.is_closed(),
                )
            )
            self._spawn(
                run_request_expiry_poller(
                    self.runtime.sessionmaker,
                    platform="discord",
                    post=self._post_github_request_expiry,
                    should_stop=lambda: self.draining or self.is_closed(),
                    retire_form=lambda row: edit_posted_card(self, row=row, state="expired"),
                    retire_sign_ins=lambda: connection_cards.retire_lapsed_sign_ins(
                        self, self.runtime
                    ),
                )
            )
            self._spawn(
                run_connect_notice_poller(
                    self.runtime.sessionmaker,
                    platform="discord",
                    deliver=self._send_connect_notice,
                    after_poll=self._poll_watch_import_notices,
                    should_stop=lambda: self.draining or self.is_closed(),
                )
            )
            # Post routine results to their destinations. Same
            # switch as the wake poller: one process per platform posts.
            results = make_discord_poster(
                self.runtime.sessionmaker,
                fetch_channel=self._channel_by_id,
                open_dm=self.open_member_dm,
                dm_policy=lambda row: env_dm_policy(
                    self.runtime.settings.direct_message_policies, row.tenant_id
                ),
                client=self,
                output_client=self.runtime.anthropic,
                membership_resolver=self.membership_resolver,
                resolve_agent_names=self._routine_agent_names,
                resolve_identity=lambda row, guild_id: resolve_routine_identity(
                    self.runtime.sessionmaker,
                    self.runtime.anthropic,
                    self.runtime.settings,
                    row=row,
                    platform="discord",
                    workspace_id=guild_id,
                    default_agent_name=self.runtime.deployment_default.agent_name,
                ),
            )
            self._spawn(
                run_delivery_poller(
                    self.runtime.sessionmaker,
                    platform="discord",
                    post=routine_poster(self.runtime.sessionmaker, results, platform="discord"),
                    workflow=make_discord_workflow_poster(
                        self.runtime.sessionmaker,
                        settings=self.runtime.settings,
                        links=web_at(self.runtime, self._channel_by_id),
                        fetch_channel=self._channel_by_id,
                        open_dm=self.open_member_dm,
                        membership_resolver=self.membership_resolver,
                        output_client=self.runtime.anthropic,
                        client=self,
                        default_agent_name=self.runtime.deployment_default.agent_name,
                    ),
                    run_cards=self._card_rounds(),
                    should_stop=lambda: self.draining or self.is_closed(),
                )
            )
            self._spawn(
                run_budget_alert_poller(
                    self.runtime.sessionmaker,
                    platform="discord",
                    alerter=discord_budget_alerter(self, self.runtime.sessionmaker),
                    settings=self.runtime.settings,
                    should_stop=lambda: self.draining or self.is_closed(),
                )
            )
            if self.runtime.turn_deps.fernet is not None:
                self._spawn(
                    run_lead_notice_poller(
                        self.runtime.sessionmaker,
                        self.runtime.turn_deps.fernet,
                        discord_lead_notifier(
                            self.open_member_dm,
                            self.member_reads_channel,
                            self.is_closed,
                            self.runtime.settings.direct_message_policies,
                            lambda guild_id: server_name(self, guild_id),
                        ),
                        should_stop=lambda: self.draining or self.is_closed(),
                    )
                )
                self._named_hold_poller_task = self._spawn(
                    run_named_hold_poller(
                        self.runtime.sessionmaker,
                        self.runtime.turn_deps.fernet,
                        discord_named_hold_notifier(
                            self.open_member_dm,
                            self.is_closed,
                            self.runtime.settings.direct_message_policies,
                            lambda guild_id: server_name(self, guild_id),
                        ),
                        should_stop=lambda: self.draining or self.is_closed(),
                        stop_event=self._named_hold_stop,
                        interval_s=poll_interval(self.runtime.settings.named_hold_retry_seconds),
                        retry_after=timedelta(
                            seconds=self.runtime.settings.named_hold_retry_seconds
                        ),
                    )
                )
            if (
                self.runtime.settings.discord is not None
                and self.runtime.settings.discord.credential_form_expiry is True
            ):
                self._spawn(
                    run_credential_form_expiry_poller(
                        self.runtime.sessionmaker,
                        edit=self._edit_expired_credential_card,
                        should_stop=lambda: self.draining or self.is_closed(),
                    )
                )
        from daimon.adapters.discord.away_reaction import AwayReactionCog
        from daimon.adapters.discord.commands.agent_setup import AgentSetupCog
        from daimon.adapters.discord.commands.away import AwayCog
        from daimon.adapters.discord.commands.billing import BillingCog
        from daimon.adapters.discord.commands.cold_dm_views import ChangeButton, LeftPicker
        from daimon.adapters.discord.commands.direct_messages import DirectMessageCog
        from daimon.adapters.discord.commands.github import GitHubCog
        from daimon.adapters.discord.commands.help import HelpCog
        from daimon.adapters.discord.commands.here import HereCog
        from daimon.adapters.discord.commands.leads import LeadsCog
        from daimon.adapters.discord.commands.memory import MemoryCog
        from daimon.adapters.discord.commands.model import ModelCog
        from daimon.adapters.discord.commands.privacy import PrivacyCog
        from daimon.adapters.discord.commands.routines import RoutinesCog
        from daimon.adapters.discord.commands.settings import SettingsCog
        from daimon.adapters.discord.commands.share_secret import (
            SecretShareConfirmButton,
            SecretShareRevealButton,
            ShareSecretCog,
        )
        from daimon.adapters.discord.commands.workflows import WorkflowsCog
        from daimon.adapters.discord.feedback_reactions import FeedbackReactionCog
        from daimon.adapters.discord.message_triggers import MessageTriggerCog

        await self.add_cog(HelpCog(self))
        await self.add_cog(HereCog(self))
        await self.add_cog(DirectMessageCog(self))
        await self.add_cog(AgentSetupCog(self))
        await self.add_cog(GitHubCog(self))
        await self.add_cog(RoutinesCog(self))
        await self.add_cog(WorkflowsCog(self))
        await self.add_cog(LeadsCog(self))
        await self.add_cog(BillingCog(self))
        await self.add_cog(SettingsCog(self))
        await self.add_cog(PrivacyCog(self))
        await self.add_cog(AwayCog(self))
        await self.add_cog(MemoryCog(self))
        await self.add_cog(ModelCog(self))
        await self.add_cog(ShareSecretCog(self))
        self.add_dynamic_items(SecretShareRevealButton, SecretShareConfirmButton)
        # "Get version N" sits on an older answer long after the process that folded it.
        self.add_dynamic_items(VersionButton)
        await self.add_cog(FeedbackReactionCog(self))
        await self.add_cog(AwayReactionCog(self))
        await self.add_cog(MessageTriggerCog(self))

        # One-time CLASS registration (not per-button) for the chat-initiated
        # credential-request button. Imported here, not at module level, since
        # credential_button.py imports DaimonBot at module level -- importing
        # it up top here would be a cycle. Needed because a button posted by
        # the separate MCP process still has to dispatch in THIS process:
        # Discord routes interactions by bot application id, not by which
        # process sent the message that carried the button.
        from daimon.adapters.discord.credential_button import CredentialRequestButton

        self.add_dynamic_items(CredentialRequestButton)
        from daimon.adapters.discord.posted_controls.switch_card import SwitchCardControl

        self.add_dynamic_items(SwitchCardControl)
        from daimon.adapters.discord.posted_controls.host_call import HostCallControl

        self.add_dynamic_items(HostCallControl)
        from daimon.adapters.discord.workflow_cards import WorkflowCardControl

        self.add_dynamic_items(WorkflowCardControl)
        if self.runtime.connections is not None:
            self.add_dynamic_items(connection_cards.ConnectionCardControl)

        # Same rationale as CredentialRequestButton above: the wizard's
        # first screen is posted by the MCP process, and every tap on it
        # lands here. wizard.py imports DaimonBot at module level -- local
        # import avoids the same cycle credential_button.py would hit.
        from daimon.adapters.discord.wizard import WizardNavButton, WizardSelect

        self.add_dynamic_items(WizardNavButton, WizardSelect)

        # The Submit button gets its own dispatch class (claiming the
        # submission and starting a billed turn) rather than sharing
        # WizardNavButton/WizardSelect's registration -- see
        # wizard_submit.py's module docstring. Same local-import rationale.
        from daimon.adapters.discord.wizard_submit import WizardSubmitButton

        self.add_dynamic_items(WizardSubmitButton)

        # A feedback button is delivered into a direct message and must
        # still dispatch after this process restarts, so it needs the same
        # class-level registration rather than a live view. Local import for
        # the same cycle reason as above.
        from daimon.adapters.discord.feedback_button import FeedbackButton
        from daimon.adapters.discord.support_escalation import (
            SupportEscalateButton,
            SupportMenuSelect,
        )
        from daimon.adapters.discord.support_settle import SupportSettleButton

        self.add_dynamic_items(FeedbackButton)
        self.add_dynamic_items(SupportEscalateButton, SupportMenuSelect)
        # Set charge and Decline sit on support posts that outlive the process.
        self.add_dynamic_items(SupportSettleButton)

        # The Hand over button rides a notice posted by an earlier process
        # too, so it is a class-level registration as well.
        from daimon.adapters.discord.thread_handoff import HandOverButton

        self.add_dynamic_items(HandOverButton)
        # A Private answer offer outlives no restart, but its press must still be told
        # it expired, so it is a class-level registration too.
        from daimon.adapters.discord.private_answer import PrivateAnswerButton

        self.add_dynamic_items(PrivateAnswerButton)
        # Change on the card naming who answers a DM: works on every such card there is.
        self.add_dynamic_items(ChangeButton)
        # The form it opens, left open by a crash: a press opens it afresh.
        self.add_view(LeftPicker())
        # Switch on a conversation model card from before picks applied at once.
        from daimon.adapters.discord.stale_thread_switch import StaleThreadSwitchButton

        self.add_dynamic_items(StaleThreadSwitchButton)

        from daimon.adapters.discord.github_connect_button import GitHubConnectButton

        self.add_dynamic_items(GitHubConnectButton)

        # A setup panel from before picture uploads were turned off can still
        # show Change; the click gets the refusal instead of "interaction failed".
        self.add_dynamic_items(StalePictureChangeButton)
        # A workflow ask's buttons outlive the process that posted them.
        self.add_dynamic_items(AskButton)

    async def _post_to_guild(
        self, guild: discord.Guild, card: discord.ui.LayoutView
    ) -> discord.Message | None:
        """Post a card via the fallback chain: text channel → DM owner → skip.

        Returns the posted message, or None when nowhere took it."""
        channel = _pick_post_channel(guild)
        if channel is not None:
            try:
                return await channel.send(view=card)
            except discord.HTTPException as exc:
                log.warning("guild_post_channel_failed", guild_id=str(guild.id), error=str(exc))
        # DM-owner fallback.
        owner = guild.owner
        if owner is None and guild.owner_id is not None:
            try:
                owner = await guild.fetch_member(guild.owner_id)
            except discord.HTTPException:
                owner = None
        if owner is not None:
            try:
                return await owner.send(view=_naming(card, guild))
            except discord.HTTPException as exc:
                log.warning("guild_post_dm_failed", guild_id=str(guild.id), error=str(exc))
        log.warning("guild_post_skipped", guild_id=str(guild.id))
        return None

    async def _post_welcome(self, guild: discord.Guild) -> None:
        """Post the "setting up" message and keep it so the seed can finish it in place."""
        welcome = await self._post_to_guild(guild, _build_welcome_card())
        if welcome is not None:
            self._welcome_messages[guild.id] = welcome

    async def _finish_welcome(self, guild: discord.Guild, card: discord.ui.LayoutView) -> None:
        """Turn the "setting up" message into `card`; post it fresh when there is
        no such message (a returning install) or it can no longer be edited."""
        welcome = self._welcome_messages.pop(guild.id, None)
        if welcome is not None:
            try:
                await welcome.edit(
                    **card_edit(card if welcome.guild is not None else _naming(card, guild))
                )
                return
            except discord.HTTPException as exc:
                log.warning("guild_welcome_edit_failed", guild_id=str(guild.id), error=str(exc))
        await self._post_to_guild(guild, card)

    async def _flip_failed_best_effort(
        self, tenant_id: uuid.UUID, *, reason: str | None, was_ready: bool
    ) -> None:
        """Best-effort pending/failed→failed flip. A DB hiccup can make the flip
        itself raise; swallowing it here keeps the snag card posting and the
        seed handler alive. The on_ready sweep is the designed backstop if the
        flip is lost.

        A tenant that was already `ready` keeps that status -- an exception
        raised out of the reconcile is the same "transient failure" case
        `_seed_tenant_defaults`'s FAILED-outcome branch guards, just reached via
        the exception path instead. Only the failure reason is recorded."""
        try:
            if was_ready:
                await set_provision_status(
                    self.runtime.sessionmaker, tenant_id=tenant_id, reason=reason
                )
            else:
                await set_provision_status(
                    self.runtime.sessionmaker, tenant_id=tenant_id, status="failed", reason=reason
                )
        except SQLAlchemyError:
            log.exception("guild_seed_status_flip_failed", tenant_id=str(tenant_id))

    async def _ready_card(self, tenant_id: uuid.UUID) -> discord.ui.LayoutView:
        """The ready message with the promo and credit lines that apply right now."""
        promo_codes = False
        credit: Decimal | None = None
        try:
            async with self.runtime.sessionmaker() as session:
                promo_codes = await has_redeemable_promo_code(session, now=datetime.now(UTC))
                # Prepaid only, as the turn footer: an operator-funded tenant has no balance.
                balance = await get_prepaid_balance(session, tenant_id=tenant_id)
            credit = balance if balance is not None and balance > 0 else None
        except SQLAlchemyError as exc:
            # The guild is ready; a failed lookup only drops those lines.
            log.warning("guild_seed_ready_lookup_failed", tenant_id=str(tenant_id), error=str(exc))
        return _build_ready_card(
            _resolve_bot_display_name(self.runtime.settings),
            promo_codes=promo_codes,
            credit=credit,
        )

    async def _seed_tenant_defaults(
        self, *, tenant_id: uuid.UUID, guild: discord.Guild, was_ready: bool
    ) -> _ReconcileOutcome:
        """Background MA seed. Owns the pending/failed→ready/failed status flip.
        Posts the ✅/⚠️ follow-up on terminal state ONLY when the tenant was not
        already ready -- a fresh install or one recovering from `failed`. An
        already-ready tenant gets neither card, no matter what the reconcile
        changed or how it failed: every deploy that edits `defaults/`
        reconciles every guild, and announcing that in each guild's channel is
        noise nobody asked for. The cards answer "am I installed?", which only
        changes on install. That gate covers the raising paths too -- a single
        provider error during a boot sweep would otherwise put a snag card in
        every channel at once. In-flight guard prevents duplicate seeds.

        `was_ready`: the tenant's provision_status immediately before this call,
        passed explicitly by the caller (which already has the row) rather than
        re-read here -- a first-run or recovering install (was_ready=False)
        always gets its confirmation regardless of what the reconcile reports.
        A tenant that WAS ready is never demoted by a failed reconcile here: a
        transient provider failure during the boot sweep must not take a
        working guild's turns offline, so only the failure reason is recorded
        and the tenant stays `ready`.

        Returns True when the reconcile succeeded, False when it failed (a
        failing report, a missing default agent or a caught exception) and the
        task already seeding the tenant when the in-flight guard skipped this
        call. Only the boot reconcile watcher reads it.
        """
        if tenant_id in self._seeding:
            return self._seeding[tenant_id]
        self._seeding[tenant_id] = asyncio.current_task()
        # Without public_url, reconcile's daimon-mcp merge is a no-op and the
        # seeded agent gets none of the MCP tools its system prompt advertises.
        public_url = (
            str(self.runtime.settings.mcp.public_url)
            if self.runtime.settings.mcp.public_url is not None
            else None
        )
        try:
            async with self._seed_sem:
                report = await reconcile_tenant_defaults(
                    self.runtime.anthropic,
                    self.runtime.sessionmaker,
                    self.runtime.settings.defaults_root,
                    tenant_id=tenant_id,
                    public_url=public_url,
                    settings=self.runtime.settings,
                )
            seed_ok = not report.is_failure()
            roster_failure_reason: str | None = None
            if seed_ok:
                agent_name = self.runtime.deployment_default.agent_name
                if agent_name is None:
                    log.info("guild_seed_roster_check_skipped", tenant_id=str(tenant_id))
                else:
                    default_agent = await find_agent_or_builtin(
                        self.runtime.anthropic,
                        tenant_id=tenant_id,
                        name=agent_name,
                        records=self.runtime.sessionmaker,
                        surface="discord_roster",
                    )
                    if default_agent is None:
                        seed_ok = False
                        roster_failure_reason = (
                            f"agent {agent_name!r}: default agent missing from roster "
                            "after reconcile"
                        )
                        log.warning(
                            "guild_seed_default_agent_missing",
                            tenant_id=str(tenant_id),
                            agent_name=agent_name,
                        )
            if seed_ok:
                await set_provision_status(
                    self.runtime.sessionmaker,
                    tenant_id=tenant_id,
                    status="ready",
                    clear_reason=True,
                )
                self._ready_reconciled_tenant_ids.add(tenant_id)
                if not was_ready:
                    await self._finish_welcome(guild, await self._ready_card(tenant_id))
                return True
            else:
                reason = roster_failure_reason or compose_failure_reason(report)
                if was_ready:
                    # A previously-ready install stays ready: a transient reconcile
                    # failure must not take a working guild's turns offline. Record
                    # the reason so it's visible to an operator, but don't flip the
                    # gate `on_message` checks.
                    await set_provision_status(
                        self.runtime.sessionmaker, tenant_id=tenant_id, reason=reason
                    )
                    log.warning(
                        "guild_reconcile_failed_ready_tenant",
                        tenant_id=str(tenant_id),
                        reason=reason,
                    )
                else:
                    await set_provision_status(
                        self.runtime.sessionmaker,
                        tenant_id=tenant_id,
                        status="failed",
                        reason=reason,
                    )
                    await self._finish_welcome(guild, _build_snag_card())
                return False
        except (DaimonError, _anthropic.APIError, discord.HTTPException) as exc:
            log.warning(
                "guild_seed_failed",
                tenant_id=str(tenant_id),
                error=str(exc),
                causes=backend_refusal_causes(exc),
            )
            # Best-effort flip before posting so the tenant is never left wedged in
            # 'pending' — a raise inside this handler would NOT be caught by the
            # sibling except clause below and would skip the snag card entirely.
            await self._flip_failed_best_effort(
                tenant_id, reason=f"{type(exc).__name__}: {exc}", was_ready=was_ready
            )
            if not was_ready:
                await self._finish_welcome(guild, _build_snag_card())
            return False
        except Exception as exc:  # background-task supervisor boundary
            log.exception("guild_seed_unexpected", tenant_id=str(tenant_id))
            # This branch's message body may carry anything (an unclassified bug,
            # not a known API/Daimon error), and the reason column is read by an
            # operator and an alerting pass -- record only the type name, never
            # the message, so an unexpected exception can't smuggle request/response
            # content into the persisted reason.
            await self._flip_failed_best_effort(
                tenant_id, reason=f"unexpected error: {type(exc).__name__}", was_ready=was_ready
            )
            if not was_ready:
                await self._finish_welcome(guild, _build_snag_card())
            return False
        finally:
            self._seeding.pop(tenant_id, None)

    async def _reconcile_unjoined_tenant_defaults(self, tenant_id: uuid.UUID) -> _ReconcileOutcome:
        """Refresh defaults for a registered tenant without changing its install state.

        Returns True on success, False on failure and the task already
        refreshing the tenant when the in-flight guard skipped this call, as
        `_seed_tenant_defaults` does."""
        if tenant_id in self._unjoined_reconciling:
            return self._unjoined_reconciling[tenant_id]
        self._unjoined_reconciling[tenant_id] = asyncio.current_task()
        public_url = (
            str(self.runtime.settings.mcp.public_url)
            if self.runtime.settings.mcp.public_url is not None
            else None
        )
        try:
            async with self._seed_sem:
                report = await reconcile_tenant_defaults(
                    self.runtime.anthropic,
                    self.runtime.sessionmaker,
                    self.runtime.settings.defaults_root,
                    tenant_id=tenant_id,
                    public_url=public_url,
                    settings=self.runtime.settings,
                )
            if report.is_failure():
                log.warning(
                    "unjoined_guild_reconcile_failed",
                    tenant_id=str(tenant_id),
                    reason=compose_failure_reason(report),
                )
                return False
            self._ready_reconciled_unjoined_tenant_ids.add(tenant_id)
            return True
        except Exception:
            log.exception("unjoined_guild_reconcile_failed", tenant_id=str(tenant_id))
            return False
        finally:
            self._unjoined_reconciling.pop(tenant_id, None)

    def _guild_lifecycle_lock_for(self, guild_id: int) -> asyncio.Lock:
        """Return the process-local lifecycle lock for one Discord guild."""
        lock = self._guild_lifecycle_locks.get(guild_id)
        if lock is None:
            lock = asyncio.Lock()
            self._guild_lifecycle_locks[guild_id] = lock
        return lock

    async def _provision_joined_guild(self, guild: discord.Guild) -> uuid.UUID | None:
        """Provision and unarchive a guild that is still present in the cache."""
        guild_id = str(guild.id)
        async with self._guild_lifecycle_lock_for(guild.id):
            # Boot sweeps and hot-path recovery may carry a snapshot from before
            # a remove callback updated the gateway cache. Do not revive it.
            if self.get_guild(guild.id) is None:
                return None
            allowed = AllowedWorkspaces.of(self.runtime.settings)
            try:
                result = await provision_tenant(
                    self.runtime.sessionmaker,
                    platform="discord",
                    workspace_id=guild_id,
                    signup_credit=self.runtime.settings.billing.signup_credit,
                    identity=self.runtime.settings.mcp_identity,
                    allowed=allowed,
                )
                await set_provision_status(
                    self.runtime.sessionmaker,
                    tenant_id=result.tenant_id,
                    status="pending",
                    clear_archive=True,
                    allowed=allowed,
                )
            except WorkspaceNotAllowed:
                # Silent in the server: no welcome, no credit, no alert per mention.
                if guild.id not in self._refused_guild_ids:
                    self._refused_guild_ids.add(guild.id)
                    log.warning("guild_not_allowed", guild_id=guild_id, guild_name=guild.name)
                return None
        return result.tenant_id

    async def _ensure_provisioning(self, guild: discord.Guild) -> None:
        """Self-heal an unprovisioned/archived guild: provision + un-archive + bg seed."""
        tenant_id = await self._provision_joined_guild(guild)
        if tenant_id is None:
            return
        self._spawn(self._seed_tenant_defaults(tenant_id=tenant_id, guild=guild, was_ready=False))

    def write_host(self, place: discord.Thread | discord.DMChannel) -> RoomWriteHost:
        """Ask about a data-server write in the place the requester wrote in."""
        from daimon.core.config import DoorServer
        from daimon.core.door_issue import IssuedApproval
        from daimon.core.turn.posture import ToolConfirmationResult

        async def wait(
            issued: IssuedApproval, server: DoorServer, stopped: asyncio.Event
        ) -> ToolConfirmationResult:
            assert issued.apply_live is not None
            return await self._room_write_cards.wait_for_answer(
                issued,
                server=server,
                thread=place,
                sessions=self.runtime.sessionmaker,
                apply_live=issued.apply_live,
                stopped=stopped,
            )

        return RoomWriteHost(
            self._room_write_admission,
            wait,
            file_edits=self._file_edit_cards if isinstance(place, discord.DMChannel) else None,
        )

    def _may_edit_write_cards(self) -> bool:
        lease = self.runtime.gateway_lease
        return (
            lease is not None
            and lease.held
            and not self.runtime.ownership_lost.is_set()
            and not self._write_cards_closed
            and not self.is_closed()
        )

    async def _start_room_write_card_recovery(self) -> None:
        if self.draining or self._room_write_recovery_started or not self._may_edit_write_cards():
            return
        discord_settings = self.runtime.settings.discord
        guild_ids = None
        if self._non_production:
            guild_ids = (
                tuple(str(guild) for guild in discord_settings.command_guild_ids)
                if discord_settings
                else ()
            )
        # Finish the bounded startup read before editing any cards.
        try:
            async with asyncio.timeout(2), read_only_snapshot(self.runtime.sessionmaker) as session:
                rows = await write_proofs.recent_posted_cards(session, guild_ids=guild_ids)
        except Exception as error:
            log.warning("door.approval_startup_read_failed", error_type=type(error).__name__)
            return
        if self.draining or self._room_write_recovery_started or not self._may_edit_write_cards():
            return
        self._room_write_recovery_started = True
        if rows:
            self._room_write_recovery_task = self._spawn(
                self._room_write_cards.reconcile_startup(
                    [
                        row
                        for row in rows
                        if row.evidence.source.guild_id.isdecimal()
                        and self._allows_guild(int(row.evidence.source.guild_id))
                    ],
                    client=self,
                    servers=self.runtime.settings.mcp_identity.doors,
                    sessions=self.runtime.sessionmaker,
                )
            )

    def start_orphan_recovery(self) -> None:
        """Start the boot sweep before the gateway can deliver a turn.

        Mirrors Slack's `start_orphan_recovery`, which runs before Socket Mode
        connects. discord.py dispatches messages before `on_ready` (which
        waits for every guild to stream in), so a barrier gated on
        `is_ready()` let a turn start and write its marker before the first
        sweep, and that sweep then retired -- and interrupted on MA -- the
        live turn. Arming here makes every turn entry wait for the sweep from
        the first event on. The sweep needs only REST calls (`fetch_channel`),
        which work once login has completed.
        """
        self._orphan_recovery_armed = True
        self._spawn(self._retire_orphaned_turns())

    async def _wait_for_orphan_recovery(self) -> None:
        """The turn-admission barrier: returns once the boot sweep has run.

        A sweep that failed is retried here, so a transient failure delays
        turns rather than letting a later sweep mistake their markers for
        orphans.
        """
        if self._orphan_recovery_armed:
            await self._retire_orphaned_turns()

    async def _retire_orphaned_turns(self, *, retry: bool = False) -> None:
        async with self._orphan_sweep_lock:
            await self._retire_orphaned_turns_once(retry=retry)

    async def _retire_orphaned_turns_once(self, *, retry: bool = False) -> None:
        """Recover dead workers' cards before admitting new turns.

        The boot snapshot runs once behind the admission barrier. Completed
        cards keep their formatting and controls; still-working cards receive
        recovered provider text or a visible restart notice. Permanent missing
        identity/permissions clear the marker, while transient failures retain
        it and enter the periodic retry list. Retries only revisit that original
        list, check owner liveness and compare the original marker, so neither
        gateway reconnects nor periodic recovery can interrupt a new live turn.
        """
        if self._orphans_retired and not retry:
            return
        if retry:
            orphans, self._orphan_retry_rows = self._orphan_retry_rows, []
        else:
            async with self.runtime.sessionmaker() as session:
                if self._boot_turn_card_intents is None:
                    self._boot_turn_card_intents = await list_recoverable_turn_card_intents(
                        session, platform="discord", exclude_live_owners=True
                    )
                orphans = await list_orphaned_turns(session, platform="discord")
        if not orphans:
            self._orphans_retired = True
            self._start_turn_card_recovery()
            return
        log.info("turn.orphans_found", count=len(orphans))

        async def retire(row: ThreadSessionRow) -> None:
            async with self.runtime.sessionmaker() as session:
                locked = await lock_orphaned_turn(session, row=row)
                if locked is None:
                    # A disconnected owner may still be draining. Revisit the
                    # snapshot after its heartbeat grace instead of losing it.
                    self._orphan_retry_rows.append(row)
                    return
                marked_message_id = locked.active_turn_message_id
                if marked_message_id is None:
                    return

                async def release(*, interrupt: bool) -> None:
                    """Clear the marker if it is still this turn's, and stop its session."""
                    cleared = await clear_active_turn_if_message_id(
                        session, id=locked.id, expected_message_id=marked_message_id
                    )
                    if cleared and interrupt:
                        interrupted = await interrupt_orphaned_session(
                            self.runtime.anthropic,
                            session_id=locked.ma_session_id,
                            scope=orphan_scope(locked, platform="discord"),
                        )
                        if not interrupted:
                            await mark_dead(session, id=locked.id)
                    await session.commit()

                delivered = False
                orphan_turn_id = next(
                    (
                        intent.id
                        for intent in self._boot_turn_card_intents or ()
                        if intent.message_id == locked.active_turn_message_id
                    ),
                    None,
                )
                try:
                    async with asyncio.timeout(30):
                        channel = self.get_channel(
                            int(locked.thread_id)
                        ) or await self.fetch_channel(int(locked.thread_id))
                        if isinstance(channel, discord.abc.Messageable):
                            message = await channel.fetch_message(int(marked_message_id))
                            decision = await decide_orphan_card(
                                session,
                                locked,
                                card_is_working=is_working_card(message),
                                read=functools.partial(
                                    read_orphan_turn, self.runtime.anthropic, locked
                                ),
                            )
                            if decision.action == "leave":
                                # Delivery can precede marker cleanup. Preserve
                                # the final answer, attachments and feedback UI.
                                # Behind a failure notice, as at the time limit,
                                # the session may still run: it is stopped.
                                turn = await read_orphan_turn(self.runtime.anthropic, locked)
                                await release(interrupt=turn.known and not turn.finished)
                                return
                            result = decision.text
                            transport = DiscordPostTransport(
                                self, channel, name="Daimon", avatar_url=None, builtin=False
                            )
                            restarted = notice_card(
                                "This request was interrupted by a restart; reply to retry "
                                "or @mention Daimon to try again.",
                                title=TURN_RESTARTED_TITLE,
                            )
                            # A single idempotent edit also covers a crash after
                            # Discord accepted it but before the DB commit.
                            kwargs: dict[str, Any] = card_edit(restarted)
                            if result:
                                kwargs = recovered_reply_edit(message, result)
                            if transport._destination() is not None:  # pyright: ignore[reportPrivateUsage]

                                async def edit_card(
                                    card: discord.Message,
                                    **edit_kwargs: Any,  # noqa: ANN401
                                ) -> discord.Message | None:
                                    return await transport.edit(
                                        card, **edit_kwargs, _allow_replacement=False
                                    )
                            elif not isinstance(message.webhook_id, int):

                                async def edit_card(
                                    card: discord.Message,
                                    **edit_kwargs: Any,  # noqa: ANN401
                                ) -> discord.Message | None:
                                    return await card.edit(**edit_kwargs)
                            else:
                                raise discord.ClientException("webhook channel unavailable")
                            log.info(
                                "turn.card_orphan_retirement_issued",
                                turn_id=str(orphan_turn_id) if orphan_turn_id else None,
                                session_id=str(locked.id),
                                message_id=locked.active_turn_message_id,
                            )
                            edited = await edit_recovered_card(
                                message,
                                turn_id=orphan_turn_id or locked.id,
                                edit=edit_card,
                                **kwargs,
                            )
                            if not edited:
                                raise discord.ClientException("recovery card edit was not applied")
                            log.info(
                                "turn.card_orphan_retirement_completed",
                                turn_id=str(orphan_turn_id) if orphan_turn_id else None,
                                session_id=str(locked.id),
                                message_id=locked.active_turn_message_id,
                                recovered_answer=bool(result),
                            )
                            delivered = bool(result)
                            log.info(
                                "turn.orphan_resumed" if delivered else "turn.orphan_retired",
                                thread_id=locked.thread_id,
                                message_id=locked.active_turn_message_id,
                                frozen_for_s=(
                                    datetime.now(UTC) - locked.active_turn_started_at
                                ).total_seconds()
                                if locked.active_turn_started_at
                                else None,
                            )
                except (
                    discord.HTTPException,
                    discord.ClientException,
                    TimeoutError,
                    ValueError,
                ) as err:
                    log.warning(
                        "turn.orphan_retire_failed", thread_id=locked.thread_id, error=str(err)
                    )
                    reason = (
                        "message_missing"
                        if isinstance(err, discord.HTTPException) and err.code == 10008
                        else "webhook_path_unavailable"
                        if isinstance(err, discord.ClientException)
                        and str(err) == "webhook channel unavailable"
                        else "edit_failed"
                    )
                    log.warning(
                        "turn.card_orphan_retirement_dropped",
                        turn_id=str(orphan_turn_id) if orphan_turn_id else None,
                        session_id=str(locked.id),
                        message_id=locked.active_turn_message_id,
                        reason=reason,
                    )
                    if not (
                        isinstance(err, (discord.NotFound, discord.Forbidden, ValueError))
                        or is_definite_recovery_failure(err)
                    ):
                        self._orphan_retry_rows.append(row)
                        return
                await release(interrupt=not delivered)

        # Four rows progress independently; a slow provider or unreachable
        # thread cannot hold every restart notice behind it.
        queue: asyncio.Queue[ThreadSessionRow] = asyncio.Queue()
        for row in orphans:
            queue.put_nowait(row)

        async def worker() -> None:
            while not queue.empty():
                await retire(queue.get_nowait())

        await asyncio.gather(*(worker() for _ in range(min(4, len(orphans)))))
        self._orphans_retired = True
        self._start_turn_card_recovery()

    def _start_turn_card_recovery(self) -> None:
        """Reconcile the pre-admission intent snapshot after gateway readiness."""
        if (
            not self._orphan_recovery_armed
            or self._turn_card_recovery_started
            or self._boot_turn_card_intents is None
        ):
            return
        self._turn_card_recovery_started = True
        # A card whose marker the sweep deferred (a live or not-yet-expired
        # owner, or a retryable failure) belongs to marker recovery, which
        # reads the provider result and interrupts the session. Retiring it
        # here first would make that retry see a terminal card and skip both.
        # Periodic recovery picks the intent up once its marker is gone.
        deferred = {row.active_turn_message_id for row in self._orphan_retry_rows}
        self._boot_card_recovery_task = self._spawn(
            self._reconcile_boot_turn_cards(
                [
                    intent
                    for intent in self._boot_turn_card_intents
                    if intent.message_id is None or intent.message_id not in deferred
                ]
            )
        )
        if not self._turn_card_periodic_started:
            self._turn_card_periodic_started = True
            self._spawn(self._periodic_turn_card_recovery())

    async def _periodic_turn_card_recovery(self) -> None:
        """Revisit aged active intents without requiring another process restart."""
        next_aged_sweep = asyncio.get_running_loop().time()
        while not self.is_closed():
            await asyncio.sleep(30)
            try:
                await self._retire_orphaned_turns(retry=True)
                await self._recover_stopped_worker_cards()
                if asyncio.get_running_loop().time() >= next_aged_sweep:
                    await self._sweep_aged_turn_cards()
                    await self._prune_message_admissions()
                    next_aged_sweep = asyncio.get_running_loop().time() + 3600
            except Exception:
                log.warning("turn.card_intent_periodic_sweep_failed", exc_info=True)

    async def _recover_stopped_worker_cards(self) -> None:
        """Pick up intents omitted from the boot snapshot during owner grace."""
        async with self.runtime.sessionmaker() as session:
            intents = await list_recoverable_turn_card_intents(
                session, platform="discord", exclude_live_owners=True
            )
            active_card_ids = {
                row.active_turn_message_id
                for row in await list_orphaned_turns(session, platform="discord")
            }
        await self._reconcile_boot_turn_cards(
            [
                intent
                for intent in intents
                if intent.message_id not in active_card_ids
                and intent.id not in self._live_turn_card_intent_ids
            ]
        )

    async def _sealed_forward_sources(
        self,
        forward_messages: Sequence[discord.Message],
        room: discord.abc.MessageableChannel,
        tenant_id: uuid.UUID,
    ) -> frozenset[str]:
        """The source rooms of forwards that stay out of this turn: every sealed one but the
        room the turn runs in. Each source and its parent is asked about, so a room with no
        fact (narrow) counts."""
        if not any(getattr(m, "message_snapshots", None) for m in forward_messages):
            return frozenset()
        here = {str(room.id), str(getattr(room, "parent_id", None))}
        raw = [getattr(getattr(m, "reference", None), "channel_id", None) for m in forward_messages]
        sources = {str(source) for source in raw if source is not None}
        sources |= {
            str(parent)
            for source in raw
            if isinstance(source, int)
            and (parent := getattr(self.get_channel(source), "parent_id", None)) is not None
        }
        return await sealed_among(self.runtime.turn_deps, tenant_id=tenant_id, ids=sources) - here

    async def _prune_message_admissions(self) -> None:
        tenants = await list_tenants_by_platform(self.runtime.sessionmaker, platform="discord")
        debts = reopened = 0
        async with self.runtime.sessionmaker() as session:
            for tenant in tenants:
                pruned = await prune_old_messages(
                    session,
                    tenant_id=tenant.id,
                    cutoff=datetime.now(UTC) - MESSAGE_LEDGER_HORIZON,
                    departed=self._departed(tenant),
                )
                debts += pruned.debts
                reopened += pruned.reopened
            await session.commit()
        if debts:
            log.warning("discord.admissions.debts_expired", messages=debts)
        if reopened:
            log.warning("discord.admissions.reopened_after_notice", messages=reopened)
        # Apart from the prune: its locks make every process's heartbeat wait.
        async with self.runtime.sessionmaker.begin() as session:
            await prune_workers(session, platform="discord", rows=DISCORD_ROWS)

    def _departed(self, tenant: TenantRow) -> bool:
        """Whether the bot is certainly no member of a server it would serve. A server of
        another deployment, or a connection that is not ready, proves nothing."""
        guild_id = int(tenant.external_id)
        return self._allows_guild(guild_id) and self.is_ready() and self.get_guild(guild_id) is None

    async def _sweep_aged_turn_cards(self) -> None:
        if self._turn_card_recovery_lock.locked() or (
            self._boot_card_recovery_task is not None and not self._boot_card_recovery_task.done()
        ):
            log.info("turn.card_intent_periodic_sweep_skipped", reason="recovery_in_progress")
            return
        discord_settings = self.runtime.settings.discord
        assert discord_settings is not None
        cutoff = datetime.now(UTC).timestamp() - discord_settings.turn_card_unrecoverable_after_s
        async with self.runtime.sessionmaker() as session:
            intents = await list_recoverable_turn_card_intents(
                session, platform="discord", exclude_live_owners=True
            )
            live_card_ids = {
                row.active_turn_message_id
                for row in await list_orphaned_turns(session, platform="discord")
            }
        aged = [
            intent
            for intent in intents
            if intent.created_at.timestamp() <= cutoff
            and intent.message_id not in live_card_ids
            and intent.id not in self._live_turn_card_intent_ids
        ]
        await self._reconcile_boot_turn_cards(aged, restarted=False)

    async def _reconcile_boot_turn_cards(
        self, intents: list[TurnCardIntentRow], *, restarted: bool = True
    ) -> None:
        """Run bounded recovery workers for boot or periodic intents."""
        if not intents:
            return
        async with self._turn_card_recovery_lock:
            # Recovery reopens the messages of a card that never went up, for a scan to
            # answer: until then the pass must not tell their senders that they failed.
            hold = self._messages.hold_back_for_replay(
                intent.id for intent in intents if intent.message_id is None
            )
            try:
                scan = await self._reconcile_then_replay(intents, restarted=restarted)
                if scan is not None and hold is not None:
                    scan.add_done_callback(hold.open)
                    hold = None
            finally:
                if hold is not None:
                    hold.open()

    async def _reconcile_then_replay(
        self, intents: list[TurnCardIntentRow], *, restarted: bool
    ) -> asyncio.Task[None] | None:
        """Recover the cards; the scan it started for messages that came free again, if any."""
        await self.wait_until_ready()
        intent_iter = iter(intents)

        async def worker() -> None:
            for intent in intent_iter:
                try:
                    await self._reconcile_turn_card_intent(intent, restarted=restarted)
                except Exception:
                    log.warning(
                        "turn.card_intent_recovery_failed",
                        intent_id=str(intent.id),
                        exc_info=True,
                    )
                if intent.message_id is None:
                    await self._end_at_unfound_card(intent)

        await asyncio.gather(
            *(worker() for _ in range(min(_TURN_CARD_RECOVERY_CONCURRENCY, len(intents))))
        )
        async with self.runtime.sessionmaker() as session:
            released = await has_released_messages(
                session, intent_ids=(intent.id for intent in intents)
            )
        if released:
            return self._spawn(self._replay_missed_messages())
        return None

    async def _end_at_unfound_card(self, intent: TurnCardIntentRow) -> None:
        """The pass tells the senders whose card may be up, but could not be closed."""
        try:
            async with self.runtime.sessionmaker.begin() as session:
                ended = await fail_unfound_card(session, intent_id=intent.id)
        except Exception:
            log.warning("turn.card_intent_unfound_failed", intent_id=str(intent.id), exc_info=True)
            return
        if ended:
            log.warning("turn.card_intent_unfound", intent_id=str(intent.id), messages=len(ended))

    async def _reconcile_turn_card_intent(
        self,
        intent: TurnCardIntentRow,
        *,
        restarted: bool = True,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        """Recover one intent independently so a delayed search cannot block others."""
        await self.wait_until_ready()
        thread: discord.Thread | discord.DMChannel | None = None
        candidate_message_ids: set[int] = set()
        for attempt in range(3):
            try:
                room = int(real_channel_id(intent.thread_id, intent.channel_id or intent.thread_id))
                channel = self.get_channel(room) or await self.fetch_channel(room)
                if not isinstance(channel, discord.Thread | discord.DMChannel):
                    log.warning(
                        "turn.card_intent_thread_unavailable",
                        intent_id=str(intent.id),
                        thread_id=intent.thread_id,
                        channel_type=type(channel).__name__,
                    )
                    await self._record_failed_card_recovery(
                        intent, thread=None, candidate_message_ids=candidate_message_ids
                    )
                    return
                thread = channel
                await reconcile_turn_card_intent(
                    self.runtime.sessionmaker,
                    intent=intent,
                    thread=channel,
                    client=self,
                    restarted=restarted,
                    candidate_message_ids=candidate_message_ids,
                )
                await self._record_failed_card_recovery(
                    intent, thread=thread, candidate_message_ids=candidate_message_ids
                )
                return
            except UnrecoverableTurnCardError as err:
                discord_settings = self.runtime.settings.discord
                assert discord_settings is not None
                await expire_unrecoverable_turn_card(
                    self.runtime.sessionmaker,
                    intent=intent,
                    thread=thread,
                    max_age_s=discord_settings.turn_card_unrecoverable_after_s,
                    reason=str(err),
                    candidate_message_ids=candidate_message_ids | err.message_ids,
                )
                return
            except (
                discord.HTTPException,
                discord.ClientException,
                SQLAlchemyError,
                TimeoutError,
                ValueError,
            ) as err:
                if is_definite_recovery_failure(err):
                    discord_settings = self.runtime.settings.discord
                    assert discord_settings is not None
                    await expire_unrecoverable_turn_card(
                        self.runtime.sessionmaker,
                        intent=intent,
                        thread=thread,
                        max_age_s=discord_settings.turn_card_unrecoverable_after_s,
                        reason=str(err),
                        candidate_message_ids=candidate_message_ids,
                    )
                    return
                if attempt < 2:
                    await sleep(5.0)
                    continue
                log.warning(
                    "turn.card_intent_thread_fetch_failed",
                    intent_id=str(intent.id),
                    thread_id=intent.thread_id,
                    error=str(err),
                )
                await self._record_failed_card_recovery(
                    intent, thread=thread, candidate_message_ids=candidate_message_ids
                )

    async def _record_failed_card_recovery(
        self,
        intent: TurnCardIntentRow,
        *,
        thread: discord.Thread | discord.DMChannel | None,
        candidate_message_ids: set[int] | None = None,
    ) -> None:
        """Count unresolved passes, then retire an aged intent at the configured limit."""
        async with self.runtime.sessionmaker() as session:
            failures = await record_turn_card_recovery_failure(session, id=intent.id)
            refreshed = (
                await get_turn_card_intent(session, id=intent.id) if failures is not None else None
            )
            await session.commit()
        discord_settings = self.runtime.settings.discord
        assert discord_settings is not None
        if (
            failures is None
            or refreshed is None
            or failures < discord_settings.turn_card_unrecoverable_after_attempts
        ):
            return
        await expire_unrecoverable_turn_card(
            self.runtime.sessionmaker,
            intent=refreshed,
            thread=thread,
            max_age_s=discord_settings.turn_card_unrecoverable_after_s,
            reason="recovery attempts exhausted",
            candidate_message_ids=candidate_message_ids,
            allow_missing_member=True,
        )

    @property
    def _non_production(self) -> bool:
        name = self.runtime.settings.environment.name
        return isinstance(name, str) and bool(name)  # pyright: ignore[reportUnnecessaryIsInstance]

    def _allows_guild(self, guild_id: int | None) -> bool:
        """Non-production accepts only configured guilds.

        DMs and their buttons carry no guild and pass as in production; the
        direct-message cog then answers only through a tenant `allows_tenant`
        accepts, so a lane bot still serves no one outside its guilds.
        """
        return guild_id is None or serves_discord_guild(self.runtime.settings, guild_id)

    def allows_tenant(self, tenant: TenantRow | None) -> bool:
        """Whether a DM may be answered through `tenant`, whose external id is its guild."""
        return tenant is not None and self._allows_guild(int(tenant.external_id))

    def _needs_gate(self, guild_id: int | None) -> bool:
        """Whether the allowed list is set for Discord and this server is not on it.

        A deployment with no list never reads for this; a listed server never waits on a read.
        """
        if guild_id is None:
            return False
        allowed = AllowedWorkspaces.of(self.runtime.settings)
        return allowed.restricts("discord") and not allowed.allows("discord", str(guild_id))

    async def serves_now(self, guild_id: int) -> bool:
        """The one check for anything the bot is about to handle for a server without an
        inbound event (a start-up replay, a sweep, a timer): False when the allowed list
        refuses it. No list, or a listed server: True with no read."""
        return not self._needs_gate(guild_id) or await self._guild_is_served(guild_id)

    def _has_listener(self, event: str) -> bool:
        name = f"on_{event}"
        waiting = cast("dict[str, list[object]]", self._listeners)  # pyright: ignore[reportUnknownMemberType]
        return hasattr(self, name) or name in self.extra_events or bool(waiting.get(event))

    async def _list_served_guilds(self) -> int:
        served = [
            g for g in self.guilds if self._allows_guild(g.id) and await self.serves_now(g.id)
        ]
        return await list_guilds_once(
            self.runtime.sessionmaker, served, lookup=bot_channel_lookup(self)
        )

    async def _remember_served_channels(self) -> None:
        for guild in self.guilds:
            if self._allows_guild(guild.id) and await self.serves_now(guild.id):
                remember_guild_channels(
                    self.runtime.sessionmaker, guild_id=guild.id, channels=guild.channels
                )

    async def _guild_is_served(self, guild_id: int) -> bool:
        """The gate: a server whose row cannot be read is not served either."""
        return await self._read_guild_served(guild_id) is True

    async def _read_guild_served(self, guild_id: int) -> bool | None:
        """Read this server's row now (never kept between events, so a retire takes effect).

        A server that is archived, retired or unknown to the list is not served. None when
        its row cannot be read.
        """
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(guild_id))
        try:
            row = await get_tenant_liveness(self.runtime.sessionmaker, tenant_id)
        except Exception:  # an unreadable row is not a reason to answer an unlisted server
            log.warning("workspace_gate_unread", guild_id=str(guild_id))
            return None
        return not AllowedWorkspaces.of(self.runtime.settings).refuses_row(
            "discord", str(guild_id), row
        )

    def _after_gate(
        self,
        guild_id: int,
        proceed: Callable[[], None],
        *,
        refused: Callable[[], Coroutine[Any, Any, None]] | None = None,
        ordered: bool = True,
    ) -> None:
        """Run `proceed` once this server is read as served; otherwise `refused`, if given.

        Events of one server keep their order (`ordered`). An interaction is not one of
        them: it does its own read and never waits behind a message, because Discord
        wants its answer within seconds.
        """
        previous = self._gate_tail.get(guild_id) if ordered else None

        async def gate() -> None:
            if previous is not None:
                await asyncio.wait([previous])
            if await self._guild_is_served(guild_id):
                token = self._gate_passed.set(True)
                try:
                    proceed()
                finally:
                    self._gate_passed.reset(token)
            elif refused is not None:
                try:
                    await refused()
                except Exception as err:  # a card Discord will not take is not worth more
                    log.warning("workspace_gate_notice_failed", err_type=type(err).__name__)

        task = asyncio.create_task(gate())
        self._gate_tasks.add(task)
        if ordered:
            self._gate_tail[guild_id] = task

        def done(finished: asyncio.Task[None]) -> None:
            self._gate_tasks.discard(finished)
            if ordered and self._gate_tail.get(guild_id) is finished:
                del self._gate_tail[guild_id]
            log_bg_task_exception(finished)

        task.add_done_callback(done)

    def _answers_when_refused(self, data: dict[str, Any]) -> bool:
        """/privacy, and the panel it opens, stay available to a person in any server."""
        kind = data.get("type")
        inner = cast("dict[str, Any]", data.get("data") or {})
        if kind == 2:
            return inner.get("name") == "privacy"
        custom_id = cast("str", inner.get("custom_id", ""))
        store = self._connection._view_store  # pyright: ignore[reportPrivateUsage]
        if kind == 3:
            message = cast("dict[str, Any]", data.get("message") or {})
            key = (cast("int", inner.get("component_type", 0)), custom_id)
            views = store._views  # pyright: ignore[reportPrivateUsage]
            item = views.get(int(message["id"]), {}).get(key) if "id" in message else None
            item = item or views.get(None, {}).get(key)
            return bool(getattr(getattr(item, "view", None), "answers_when_refused", False))
        if kind == 5:
            modal = store._modals.get(custom_id)  # pyright: ignore[reportPrivateUsage]
            return bool(getattr(modal, "answers_when_refused", False))
        return False

    async def _tell_not_registered(self, data: dict[str, Any]) -> None:
        interaction = discord.Interaction(data=data, state=self._connection)  # pyright: ignore[reportArgumentType]
        if data.get("type") == 4:
            await interaction.response.autocomplete([])
        else:
            await interaction.response.send_message(
                view=notice_card(NOT_REGISTERED_NOTICE), ephemeral=True
            )

    @staticmethod
    def _event_guild_id(event: str, subject: object) -> int | None:
        guild_id = getattr(subject, "guild_id", None)
        if guild_id is None and isinstance(subject, discord.Guild):
            guild_id = subject.id
        if guild_id is None:
            guild = getattr(subject, "guild", None)
            if guild is None:  # a reaction carries its message
                guild = getattr(getattr(subject, "message", None), "guild", None)
            guild_id = getattr(guild, "id", None)
        return guild_id

    def dispatch(self, event: str, /, *args: Any, **kwargs: Any) -> None:  # noqa: ANN401
        """The one gate at the way in: guild events are stopped before any listener sees them.

        A server outside this bot's lane is dropped. When the allowed list is set and the
        server is not on it, the event waits for one read of its row and goes on only if
        the server is live (archived, retired and unknown servers are not served). The
        listeners, cogs and views added later are covered without a check of their own.
        """
        if args and event not in _SERVERLESS_EVENTS:
            guild_id = self._event_guild_id(event, args[0])
            guild_event = event in {"message", "interaction"} or guild_id is not None
            if guild_event and not self._allows_guild(guild_id):
                return
            self._take_membership(event, *args)
            if (
                guild_event
                and event not in _SETTING_UP_EVENTS
                and guild_id is not None
                and not self._gate_passed.get()
                and self._has_listener(event)
                and self._needs_gate(guild_id)
            ):
                self._after_gate(guild_id, lambda: self._dispatch_served(event, *args, **kwargs))
                return
        self._dispatch_served(event, *args, **kwargs)

    def _take_membership(self, event: str, *args: Any) -> None:  # noqa: ANN401
        """Keep what an event says of who is a member, in the step in which it arrives.

        The gate can hold the event back or drop it, and its handler runs in a task of its own.
        By then a later event may have said otherwise, or this one is never heard at all: an
        older message must not bring back a role, and a member who left must not stay. Whoever's
        message is replayed, resumed, edited or stands for a button is looked up instead. So is
        whoever an event tells of that Discord sends late, after a broken connection: a lookup
        made meanwhile is newer. Never raises: the event goes on.
        """
        try:
            match event:
                case "message" | "member_update" if self._catching_up:
                    pass
                case "message":
                    message: discord.Message = args[0]
                    author = message.author
                    if (
                        message.guild is not None
                        and isinstance(author, discord.Member)
                        and not author.bot
                    ):
                        self._observe_member(message.guild, author)
                case "member_update":
                    member: discord.Member = args[1]
                    self._observe_member(member.guild, member)
                case "raw_member_remove":
                    # Comes for everyone who leaves, also for members discord.py has not cached.
                    left: discord.RawMemberRemoveEvent = args[0]
                    guild_id = str(left.guild_id)
                    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=guild_id)
                    self.membership_resolver.invalidate(tenant_id, guild_id, str(left.user.id))
                case "guild_role_update" | "guild_role_delete":
                    role: discord.Role = args[0]
                    self.membership_resolver.invalidate_guild(str(role.guild.id))
                case "guild_remove" | "guild_unavailable":
                    guild: discord.Guild = args[0]
                    self.membership_resolver.invalidate_guild(str(guild.id))
                case "guild_update" if args[0].owner_id != args[1].owner_id:
                    self.membership_resolver.invalidate_guild(str(args[1].id))
                case _:
                    pass
        except Exception:
            log.warning("discord.membership_event_failed", gateway_event=event, exc_info=True)

    def _observe_member(self, guild: discord.Guild, member: discord.Member) -> None:
        guild_id = str(guild.id)
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=guild_id)
        self.membership_resolver.observe(tenant_id, guild_id, str(member.id), member_facts(member))

    def _dispatch_served(self, event: str, /, *args: Any, **kwargs: Any) -> None:  # noqa: ANN401
        # On resume, missed events arrive before RESUMED. discord.py dispatches
        # connect from parse_ready. The SDK schedules message callbacks in this context.
        if event == "disconnect":
            self._unedited.clear()
            self._gateway_live = False
            self._catching_up = True
            self.membership_resolver.clear()  # who left or lost a role is not heard meanwhile
        elif event == "raw_message_edit" and args:
            self._forget_if_edited(args[0])
        elif event in {"connect", "resumed"}:
            self._gateway_live = True
            self._catching_up = False
            if event == "connect":
                self.membership_resolver.clear()  # a new session: nothing missed is sent later
        if event == "message" and args and isinstance(args[0], discord.Message):
            message = args[0]
            if self._gateway_live and message.edited_at is None:
                if message.id not in self._unedited and len(self._unedited) >= 1024:
                    self._unedited.popitem(last=False)
                self._unedited[message.id] = message
            token = self._live_gateway_message.set(message if self._gateway_live else None)
            try:
                super().dispatch(event, *args, **kwargs)
            finally:
                self._live_gateway_message.reset(token)
        else:
            super().dispatch(event, *args, **kwargs)

    async def on_ready(self) -> None:
        """Forward-only reconcile sweep: provision-if-missing, re-seed pending/failed,
        sync the command tree. NO archive-on-absence."""
        # First: nothing below that fails may leave what a dead process owes unattended.
        self._messages.start_pass()
        if self._start_hold is not None:
            self._start_hold.limit(HOLD_BACK_S)
        self._readies_before_scan += 1
        try:
            log.info("bot_ready", user=str(self.user))
            environment_name = self.runtime.settings.environment.name
            command_guild_ids = (
                set(self.runtime.settings.discord.command_guild_ids)
                if self.runtime.settings.discord is not None
                else set[int]()
            )
            non_production = self._non_production
            log.info(
                "discord_command_environment",
                environment=environment_name if non_production else "production",
                allowlist_size=len(command_guild_ids),
            )
            if non_production and not command_guild_ids:
                log.warning("discord_command_allowlist_empty", environment=environment_name)
            await self._remember_served_channels()
            # First, so no slower step of the ready holds up the room facts.
            self._audience_sync.connected()
            self._start_audience_renewal()
            await self._start_room_write_card_recovery()
            await self._retire_orphaned_turns()
            # Every ready: events missed while disconnected are not replayed. Without the
            # members intent there is no list to load.
            if self.intents.members and (self._member_reload is None or self._member_reload.done()):
                self._member_reload = self._spawn(
                    self._member_sync.reload_all(
                        [g for g in self.guilds if self._allows_guild(g.id)]
                    )
                )
            if not self._startup_replay_started:
                self._startup_replay_started = True
                scan = self._spawn(self._replay_missed_messages())
                # The scan's alone from here on: no ready may open it while the scan reads.
                hold, self._start_hold = self._start_hold, None
                if hold is not None:
                    scan.add_done_callback(hold.open)
        finally:
            self._readies_before_scan -= 1
            if self._start_hold is not None and not self._readies_before_scan:
                self._start_hold.open()  # No scan was started, and no other ready will.
                self._start_hold = None
        # The first on_ready's reconcile tasks are watched so the process logs one
        # aggregate event when they have all finished. The watcher only awaits; it
        # never holds on_ready or changes what is reconciled.
        watch_boot_reconcile = not self._boot_reconcile_watched
        self._boot_reconcile_watched = True
        boot_tasks: list[asyncio.Task[_ReconcileOutcome]] = []
        try:
            tenants = await list_tenants_by_platform(self.runtime.sessionmaker, platform="discord")
            known_tenants = {tr.external_id: tr for tr in tenants}
            recovered_tenant_ids: set[uuid.UUID] = set()
            # Provision guilds joined while the bot was down. A known archived tenant
            # means the bot left and rejoined while this process was stopped: revive
            # it and reseed without sending a second welcome or signup credit.
            for guild in self.guilds:
                if not self._allows_guild(guild.id):
                    continue
                ws_id = str(guild.id)
                known_tenant = known_tenants.get(ws_id)
                if known_tenant is not None and known_tenant.archived_at is None:
                    continue
                tenant_id = await self._provision_joined_guild(guild)
                if tenant_id is None:
                    continue
                if known_tenant is not None:
                    recovered_tenant_ids.add(tenant_id)
                    boot_tasks.append(
                        self._spawn(
                            self._seed_tenant_defaults(
                                tenant_id=tenant_id, guild=guild, was_ready=False
                            )
                        )
                    )
                    continue
                await self._post_welcome(guild)
                boot_tasks.append(
                    self._spawn(
                        self._seed_tenant_defaults(
                            tenant_id=tenant_id, guild=guild, was_ready=False
                        )
                    )
                )

            # Reconcile every registered, unarchived tenant against the shipped defaults on
            # every boot, not just the ones stuck in pending/failed. Because every
            # deploy restarts this process, this loop is how a defaults edit (a prompt
            # rewrite, a new skill) reaches an already-provisioned install without any
            # hand-run command. An in-sync tenant costs roughly 13-15 provider read
            # calls here and zero writes -- the reconcile's own per-resource fingerprint
            # gate turns a hash match into a skip -- bounded by the sweep's concurrency
            # cap above. Per-guild permission check + tree sync for joined guilds.
            for tr in tenants:
                if non_production and int(tr.external_id) not in command_guild_ids:
                    continue
                guild = self.get_guild(int(tr.external_id))
                # Tracked per path: the joined path adds the roster check and the
                # ready flip, so a guild back since the last ready still gets them.
                reconciled_ids = (
                    self._ready_reconciled_unjoined_tenant_ids
                    if guild is None
                    else self._ready_reconciled_tenant_ids
                )
                reconciled = tr.provision_status == "ready" and tr.id in reconciled_ids
                if guild is None:
                    log.warning("registered_guild_not_joined", external_id=tr.external_id)
                    if tr.archived_at is None and not reconciled:
                        boot_tasks.append(
                            self._spawn(self._reconcile_unjoined_tenant_defaults(tr.id))
                        )
                    continue
                if tr.archived_at is not None and tr.id not in recovered_tenant_ids:
                    continue  # still archived: the list refused it, so nothing is seeded
                if tr.id not in recovered_tenant_ids and not reconciled:
                    boot_tasks.append(
                        self._spawn(
                            self._seed_tenant_defaults(
                                tenant_id=tr.id,
                                guild=guild,
                                was_ready=tr.provision_status == "ready",
                            )
                        )
                    )
                if guild.unavailable:
                    # Listed unavailable in READY (a Discord outage): it has no `me` to
                    # check and is not synced, so a later ready syncs it.
                    log.warning("registered_guild_unavailable", external_id=tr.external_id)
                    continue
                missing = check_missing_permissions(guild.me.guild_permissions)
                if missing:
                    log.warning(
                        "missing_permissions",
                        guild_id=tr.external_id,
                        guild_name=guild.name,
                        missing=missing,
                    )
                else:
                    log.info("permissions_ok", guild_id=tr.external_id, guild_name=guild.name)
                if non_production or guild.id in self._ready_synced_guild_ids:
                    continue
                try:
                    guild_obj = discord.Object(id=int(tr.external_id))
                    # Clear any guild-scoped command copies so commands live ONLY at
                    # global scope (synced below). A command registered both globally
                    # and per-guild renders twice in the guild; this also self-heals
                    # guilds that accumulated copies from the old copy_global_to path.
                    self.tree.clear_commands(guild=guild_obj)
                    await self.tree.sync(guild=guild_obj)
                    self._ready_synced_guild_ids.add(guild.id)
                    log.info("tree_synced", guild_id=tr.external_id)
                except discord.HTTPException as exc:
                    log.warning("tree_sync_failed", guild_id=tr.external_id, error=str(exc))
        except Exception:
            if watch_boot_reconcile:
                self._spawn(
                    self._watch_boot_reconcile(
                        boot_tasks, self._running_reconcile_tasks(), aborted=True
                    )
                )
            raise
        if watch_boot_reconcile:
            self._spawn(
                self._watch_boot_reconcile(
                    boot_tasks, self._running_reconcile_tasks(), aborted=False
                )
            )
        if non_production:
            # Replace commands left by a production deployment with the DM-capable ones:
            # only the global scope reaches DMs. A DM-capable command is left out of the
            # per-guild copy, so it shows once in a guild; a DM-only one never shows in
            # a guild, so registering it globally widens nothing.
            dm_capable = self._dm_capable_commands()
            if not self._global_tree_synced:
                if self.application_id is None:
                    log.warning("tree_sync_global_clear_failed", reason="missing_application_id")
                    return
                try:
                    await self.http.bulk_upsert_global_commands(
                        self.application_id,
                        payload=[command.to_dict(self.tree) for command in dm_capable],
                    )
                    self._global_tree_synced = True
                    log.info("tree_cleared_global", dm_capable=[c.name for c in dm_capable])
                except discord.HTTPException as exc:
                    log.warning("tree_sync_global_clear_failed", error=str(exc))
                    return
            for guild in self.guilds:
                if guild.id in self._ready_synced_guild_ids:
                    continue
                guild_obj = discord.Object(id=guild.id)
                try:
                    self.tree.clear_commands(guild=guild_obj)
                    if guild.id in command_guild_ids:
                        self.tree.copy_global_to(guild=guild_obj)
                        for command in dm_capable:
                            self.tree.remove_command(command.name, guild=guild_obj)
                    await self.tree.sync(guild=guild_obj)
                    self._ready_synced_guild_ids.add(guild.id)
                    log.info("tree_synced", guild_id=str(guild.id))
                except discord.HTTPException as exc:
                    log.warning("tree_sync_failed", guild_id=str(guild.id), error=str(exc))
            return
        # Global sync so dm_permission=True commands (e.g. /privacy) appear in DMs.
        # DM-capable commands must be registered at the global scope. Note: global
        # sync has propagation latency (up to ~1h); operators triggering UAT in
        # the test guild should wait or use a guild copy if iterating rapidly.
        if self._global_tree_synced:
            return
        try:
            await self.tree.sync()
            self._global_tree_synced = True
            log.info("tree_synced_global")
        except discord.HTTPException as exc:
            log.warning("tree_sync_global_failed", error=str(exc))

    def _dm_capable_commands(self) -> list[app_commands.Command[Any, ..., Any]]:
        """The global commands that also work in DMs; a guild copy leaves them out."""
        return [
            command
            for command in self.tree.get_commands()
            if isinstance(command, app_commands.Command)
            and command.allowed_contexts is not None
            and command.allowed_contexts.dm_channel
        ]

    def _running_reconcile_tasks(self) -> set[asyncio.Task[Any]]:
        """Every task holding either in-flight reconcile guard right now.

        The joined and unjoined guards are separate, so a boot reconcile on one
        path does not see a reconcile for the same tenant running on the other,
        and a tenant skipped as already reconciled spawns no boot task at all.
        The boot watcher waits on this snapshot as well as its own tasks."""
        current = asyncio.current_task()
        return {
            task
            for task in (*self._seeding.values(), *self._unjoined_reconciling.values())
            if task is not None and task is not current
        }

    async def _watch_boot_reconcile(
        self,
        tasks: list[asyncio.Task[_ReconcileOutcome]],
        running: set[asyncio.Task[Any]],
        *,
        aborted: bool,
    ) -> None:
        """Log one aggregate event once every boot reconcile task has finished.

        `running` is the snapshot of reconciles already holding an in-flight
        guard when on_ready's sweep ended (see `_running_reconcile_tasks`). A
        boot reconcile the guard skipped returns the task already reconciling
        that tenant. The watcher waits for all of them, deduplicated by task,
        and counts each result, so `complete` never fires while a reconcile it
        could see can still write. `asyncio.wait` does not cancel anything if
        this watcher is cancelled at shutdown, so every task keeps its own
        lifetime. A task that raised, was cancelled or returned False counts as
        failed, as does a skip whose running task is unknown. `aborted` is set
        when on_ready raised before it had started every tenant's reconcile.
        """
        started = monotonic()
        if tasks:
            await asyncio.wait(tasks)
        succeeded = failed = 0
        followed: list[asyncio.Task[Any]] = [*running]
        for task in tasks:
            result = None if task.cancelled() or task.exception() is not None else task.result()
            if isinstance(result, asyncio.Task):
                followed.append(result)
            elif result is False or result is None:
                failed += 1
            else:
                succeeded += 1
        # Dedupe by task: a skip's answer can also be in the snapshot. The boot
        # tasks are counted above and the watcher never waits on itself.
        own: set[asyncio.Task[Any] | None] = {*tasks, asyncio.current_task()}
        in_flight = [task for task in dict.fromkeys(followed) if task not in own]
        if in_flight:
            await asyncio.wait(in_flight)
        for task in in_flight:
            if task.cancelled() or task.exception() is not None or task.result() is False:
                failed += 1
            else:
                succeeded += 1
        fields: dict[str, object] = {
            "tenants": len(tasks),
            "succeeded": succeeded,
            "failed": failed,
            "in_flight": len(in_flight),
            "duration_s": round(monotonic() - started, 3),
        }
        if failed or aborted:
            log.warning("discord.boot_reconcile_failed", aborted=aborted, **fields)
        else:
            log.info("discord.boot_reconcile_complete", **fields)

    async def _replay_missed_messages(self) -> None:
        """Bound history reads, then send missed inputs through normal message gates."""
        settings = self.runtime.settings.discord
        if settings is None or settings.startup_replay_minutes == 0:
            return
        cutoff = datetime.now(UTC) - timedelta(minutes=settings.startup_replay_minutes)
        for guild in self.guilds:
            if self._messages.may_not_start():
                return
            if not self._allows_guild(guild.id) or not await self.serves_now(guild.id):
                continue
            tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(guild.id))
            async with self.runtime.sessionmaker() as session:
                candidates = await replay_channels(
                    session,
                    tenant_id=tenant_id,
                    cutoff=cutoff,
                    limit=settings.startup_replay_channels_per_guild,
                )
            for channel_id, watermark in candidates:
                if self._messages.may_not_start():
                    return
                try:
                    async with asyncio.timeout(30):
                        channel = self.get_channel(int(channel_id)) or await self.fetch_channel(
                            int(channel_id)
                        )
                        if self._messages.may_not_start():
                            return
                        if (
                            not isinstance(channel, (discord.TextChannel, discord.Thread))
                            or channel.guild.id != guild.id
                        ):
                            continue
                        after = max(
                            discord.utils.time_snowflake(cutoff), int(watermark) if watermark else 0
                        )
                        messages = [
                            message
                            async for message in channel.history(
                                after=discord.Object(id=after),
                                oldest_first=True,
                                limit=settings.startup_replay_messages_per_channel,
                            )
                        ]

                    async def dispatch(
                        messages: list[discord.Message], fetched: Fetched | None
                    ) -> None:
                        for message in messages:
                            # A long turn before it can outlast the row that proves it was
                            # answered.
                            if self._too_old(message):
                                continue
                            # Preserve each channel's order; other channels do
                            # not wait for a long turn to finish here.
                            if fetched is None:
                                await self.on_message(message, startup_replay=True)
                            elif fetched.begin(message):
                                try:
                                    await self.on_message(message, startup_replay=True)
                                except Exception as exc:  # the next one is somebody else's
                                    log.exception(
                                        "startup_replay.message_failed",
                                        message_id=str(message.id),
                                        error_type=type(exc).__name__,
                                    )
                                finally:
                                    fetched.done(message)

                    # In the step that ended the read: the scan's hold can open at any time.
                    fetched = (
                        None
                        if self._messages.queue is None
                        else Fetched(
                            self._messages.held,
                            messages,
                            too_old_s=MESSAGE_LEDGER_HORIZON.total_seconds(),
                        )
                    )
                    handing_on = self._spawn(dispatch(messages, fetched))
                    if fetched is not None:
                        handing_on.add_done_callback(fetched.clear)
                    log.info(
                        "startup_replay.channel_scanned",
                        guild_id=str(guild.id),
                        channel_id=channel_id,
                        messages=len(messages),
                    )
                except (
                    discord.HTTPException,
                    discord.ClientException,
                    TimeoutError,
                    ValueError,
                    SQLAlchemyError,
                ) as err:
                    log.warning(
                        "startup_replay.channel_failed",
                        channel_id=channel_id,
                        error_type=type(err).__name__,
                    )

    async def on_guild_join(self, guild: discord.Guild) -> None:
        """Async two-phase provisioning: provision (pending) → immediate welcome →
        per-guild tree sync → background seed that flips ready/failed + posts the follow-up."""
        if not self._allows_guild(guild.id):
            return
        self._admission_events.forget(guild.id)
        await self._admission_invalidations.invalidate(guild.id, self._invalidate_admission)
        guild_id = str(guild.id)
        try:
            tenant_id = await self._provision_joined_guild(guild)
            if tenant_id is None:
                return
            alert_ops(
                self.runtime.settings.ops.alert_webhook_url,
                key=f"install:discord:{guild_id}",
                message=f"New install: Discord {guild.name} ({guild_id})",
            )
            await self._post_welcome(guild)
            try:
                guild_obj = discord.Object(id=guild.id)
                self.tree.clear_commands(guild=guild_obj)
                if self._non_production:
                    self.tree.copy_global_to(guild=guild_obj)
                    for command in self._dm_capable_commands():
                        self.tree.remove_command(command.name, guild=guild_obj)
                await self.tree.sync(guild=guild_obj)
                log.info("synced_commands_on_join", guild_id=guild_id, guild_name=guild.name)
            except discord.HTTPException as exc:
                log.warning("tree_sync_failed_on_join", guild_id=guild_id, error=str(exc))
        except (DaimonError, _anthropic.APIError, discord.HTTPException) as exc:
            log.warning(
                "guild_join_failed",
                guild_id=guild_id,
                error=str(exc),
                causes=backend_refusal_causes(exc),
            )
            return
        # Background seed → flips status + posts the ✅/⚠️ follow-up.
        self._spawn(self._seed_tenant_defaults(tenant_id=tenant_id, guild=guild, was_ready=False))
        if self.intents.members:
            self._spawn(self._member_sync.reload_all([guild]))

    async def on_guild_remove(self, guild: discord.Guild) -> None:
        """Soft-archive: stamp archived_at=now(). NO row delete."""
        if not self._allows_guild(guild.id):
            return
        self._admission_events.forget(guild.id)
        await self._admission_invalidations.invalidate(guild.id, self._invalidate_admission)
        guild_id = str(guild.id)
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=guild_id)
        async with self._guild_lifecycle_lock_for(guild.id):
            # discord.py updates its guild cache before dispatching gateway
            # callbacks. A delayed removal therefore sees a later rejoin here.
            if self.get_guild(guild.id) is not None:
                log.info("stale_guild_remove_skipped", guild_id=guild_id, guild_name=guild.name)
                return
            await set_provision_status(
                self.runtime.sessionmaker,
                tenant_id=tenant_id,
                archive=True,
                allowed=AllowedWorkspaces.of(self.runtime.settings),
            )
            await self._member_sync.removed(guild.id)
        log.warning("guild_removed", guild_id=guild_id, guild_name=guild.name)

    def _cancel_participation_batch(self, thread_id: int) -> None:
        """Drop a thread's pending auto batch and its timer, if any."""
        batch = self._participation_pending.pop(thread_id, None)
        if batch is not None and batch.timer is not None:
            batch.timer.cancel()

    def _thread_participant(self, *, bot_user_id: int, bot_display_name: str) -> ThreadParticipant:
        """The bot's one participant, built on first use and reused after that."""
        if self._participant is None:
            self._participant = ThreadParticipant(
                settings=self.runtime.settings.thread_participation,
                deployment=self.runtime.settings,
                sessionmaker=self.runtime.sessionmaker,
                anthropic=self.runtime.anthropic,
                bot_user_id=bot_user_id,
                application_id=self.application_id,
                bot_display_name=bot_display_name,
                markup=self.runtime.settings.billing.markup,
                deployment_default=self.runtime.deployment_default,
            )
        return self._participant

    async def _maybe_participate(self, message: discord.Message) -> None:
        """Organic thread participation: an unmentioned human message in a guild thread.

        Reached only after the mention gate said no. Where the mention path
        posts a notice (tenant still provisioning, decision failure), this
        path stays silent: nobody asked, so nothing is owed, and a chatty
        failure mode would be worse than the missing reply.

        Nothing is decided here: the message joins the thread's batch and the
        quiet timer restarts. A thread the cascade resolves to anything but
        `on` costs exactly one indexed read and returns -- no liveness read,
        no classifier, no timer, no turn.
        """
        if self.draining or self.user is None:
            return
        if message.guild is None or not isinstance(message.channel, discord.Thread):
            return
        thread = message.channel
        thread_id = thread.id
        if await self._typed_stop(message, thread, mentioned=False):
            return
        if thread_id in self._processing:
            # The in-flight turn's delta context already carries this message.
            return
        guild_id = str(message.guild.id)
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=guild_id)
        discord_settings = self.runtime.settings.discord
        if discord_settings is None:
            return
        responder = self._thread_participant(
            bot_user_id=self.user.id, bot_display_name=discord_settings.bot_display_name
        )
        try:
            # Cascade first: it says `off` for almost every message, so the
            # tenant liveness read is only paid by threads actually followed.
            resolved = await responder.resolve(tenant_id=tenant_id, thread=thread)
            if not resolved.on:
                log.debug(
                    "thread_participation.not_following",
                    thread_id=str(thread_id),
                    value=resolved.value,
                    tier=resolved.tier,
                )
                return
            tr = await get_tenant_liveness(self.runtime.sessionmaker, tenant_id)
            if tr is None or tr.archived_at is not None or tr.provision_status != "ready":
                return
        except Exception as exc:  # unasked-for turn: log, stay silent
            log.exception("thread_participation.decision_failed", thread_id=str(thread_id))
            sentry_sdk.capture_exception(exc)
            return

        now = asyncio.get_running_loop().time()
        quiet_seconds = self.runtime.settings.thread_participation.quiet_seconds
        batch = self._participation_pending.setdefault(
            thread_id, _ParticipationBatch(messages=[], first_at=now)
        )
        batch.messages.append(message)
        # The reads above can finish out of order, so arrival is not the order they were sent.
        batch.messages.sort(key=lambda queued: queued.id)
        del batch.messages[:-_PARTICIPATION_BATCH_MAX_MESSAGES]
        if batch.timer is not None:
            if now - batch.first_at >= quiet_seconds * _PARTICIPATION_BATCH_MAX_QUIET_PERIODS:
                return  # waited long enough: let the running timer fire as scheduled
            batch.timer.cancel()
        batch.timer = self._spawn(
            self._participation_quiet_timer(
                quiet_seconds, thread, guild_id=guild_id, tenant_id=tenant_id, responder=responder
            )
        )

    async def _participation_quiet_timer(
        self,
        quiet_seconds: float,
        thread: discord.Thread,
        *,
        guild_id: str,
        tenant_id: uuid.UUID,
        responder: ThreadParticipant,
    ) -> None:
        """Wait out the quiet period, then judge the batch. Cancelled = a newer message won."""
        await asyncio.sleep(quiet_seconds)
        await self._participation_fire(
            thread, guild_id=guild_id, tenant_id=tenant_id, responder=responder
        )

    async def _participation_fire(
        self,
        thread: discord.Thread,
        *,
        guild_id: str,
        tenant_id: uuid.UUID,
        responder: ThreadParticipant,
    ) -> None:
        """The thread went quiet: judge the whole batch once, then run at most one turn."""
        thread_id = thread.id
        batch = self._participation_pending.pop(thread_id, None)
        if batch is None or not batch.messages:
            return
        if self.draining or thread_id in self._processing:
            return
        discord_settings = self.runtime.settings.discord
        if discord_settings is None:
            return
        # One turn = one caller (see _drain_pending_mentions): the newest
        # message's author is the caller, and only their messages are judged.
        # Coalescing other authors' text onto this caller's session would
        # reopen the confused-deputy hole the mention path closed.
        trigger = newest_message(batch.messages)
        candidates = [m for m in batch.messages if m.author.id == trigger.author.id]
        try:
            # Re-resolved rather than carried from the batch: the quiet window
            # is long enough for someone to turn the thread off mid-burst.
            resolved = await responder.resolve(tenant_id=tenant_id, thread=thread)
            if not await responder.should_respond(
                thread, candidates, trigger=trigger, tenant_id=tenant_id, resolved=resolved
            ):
                return
        except Exception as exc:  # unasked-for turn: log, stay silent
            log.exception("thread_participation.decision_failed", thread_id=str(thread_id))
            sentry_sdk.capture_exception(exc)
            return
        if self.draining or thread_id in self._processing:
            return  # a drain or a mention landed while the classifier was deciding
        post_state = await _channel_protection_state(
            self.runtime.sessionmaker, tenant_id=tenant_id, channel=thread
        )
        if not post_state.may_post:
            log.info(
                "thread_participation.skipped",
                reason="writers_none",
                state=post_state.value,
                thread_id=str(thread_id),
            )
            return
        cap = await get_turn_cap(
            self.runtime.sessionmaker,
            tenant_id=tenant_id,
            default=discord_settings.max_concurrent_turns_per_tenant,
        )
        if self.draining or thread_id in self._processing or self._messages.may_not_start():
            return  # protection and cap reads both awaited
        # Nobody asked for this turn, so nobody waits on it: it takes a free
        # slot or is silently refused, and never queues.
        count = self.turn_queue.in_flight(tenant_id)
        ticket = self.turn_queue.try_claim(tenant_id, cap=cap)
        if ticket is None:
            if count >= cap or self.turn_queue.depth(tenant_id):
                record_refusal(
                    self.runtime.sessionmaker,
                    tenant_id=tenant_id,
                    platform="discord",
                    channel_id=str(thread_id),
                    thread_id=str(thread_id),
                    alertable=False,
                )
                log.info(
                    "turn.skipped.concurrency_shed",
                    tenant_id=str(tenant_id),
                    guild_id=guild_id,
                    channel_id=str(thread_id),
                    in_flight=count,
                    cap=cap,
                    reason="unprompted_at_cap",
                )
            else:
                log.warning(
                    "turn.shed",
                    tenant_id=str(tenant_id),
                    guild_id=guild_id,
                    channel_id=str(thread_id),
                    reason="unprompted_at_cap",
                )
                self._report_shed(tenant_id, thread_id, "unprompted_at_cap")
            return
        lease: Lease[int, discord.Message] | None = None
        if self._messages.queue is None:
            self._processing.add(thread_id)
            self._thread_stops.claim(thread_id)
            self._track_processing_task(thread_id)
        else:
            lease = self._claim_thread(thread)
        with holding(ticket):
            if lease is None and self._messages.queue is not None:
                return
            try:
                # The ledger row is written when the turn is admitted, not when it
                # answers: spend starts here, and a turn the agent ends in silence
                # (or one that fails) must still count against the hourly cap.
                try:
                    await responder.record(
                        tenant_id=tenant_id, thread_id=thread_id, message_id=str(trigger.id)
                    )
                except Exception:  # best-effort ledger: a miss loosens the cap by one
                    log.exception("thread_participation.record_failed", thread_id=str(thread_id))
                # The newest message is the trigger; the delta context carries the
                # rest of the batch, since they all landed after the watermark.
                await self._handle_mention(trigger, guild_id, tenant_id, unprompted=True)
                if lease is None:
                    await self._drain_pending_mentions(thread_id, guild_id, tenant_id)
                else:
                    await self._drain_lease(lease, thread, guild_id, tenant_id)
            finally:
                if lease is not None:
                    self._let_go(lease, thread)
                else:
                    await self._release_and_clear(thread_id, tenant_id, clear_reactions=False)
                    self._pending.pop(thread_id, None)

    def _plain_text_names(self, guild: discord.Guild | None) -> tuple[str, ...]:
        """The names a typed "@<name>" may use: configured, account and server nickname."""
        me = guild.me if guild is not None else None
        candidates: tuple[object, ...] = (
            _resolve_bot_display_name(self.runtime.settings),
            self.user.name if self.user is not None else None,
            me.display_name if me is not None else None,
        )
        # Every message with an "@" reaches this; anything that is not a real
        # name string (a member missing from the cache, a test double) is
        # skipped rather than failing on_message.
        return tuple(name for name in candidates if isinstance(name, str))

    async def _feature_on(
        self, key: str, tenant_id: uuid.UUID, channel_id: str | None = None
    ) -> bool:
        """A chat-behaviour feature here; a failed read keeps the registry default."""
        place = FeaturePlace.of(tenant_id, "discord", channel_id)
        return (
            await place_feature(self.runtime.sessionmaker, self.runtime.settings, place, key)
        ).on

    async def _message_feature_on(
        self, message: discord.Message, tenant_id: uuid.UUID, key: str, *, per_agent: bool = False
    ) -> bool:
        """A chat-behaviour feature where `message` was posted; a failed read keeps the default.
        `per_agent` reads it for the agent a thread is bound to, where one is."""
        # A thread's setting lives under its parent channel; its own id is no channel.
        channel = message.channel
        agent_id = await self._message_agent(message, tenant_id) if per_agent else None
        if isinstance(channel, discord.Thread):
            place = FeaturePlace.of(
                tenant_id, "discord", str(channel.parent_id), str(channel.id), agent_id=agent_id
            )
        else:
            place = FeaturePlace.of(tenant_id, "discord", str(channel.id), agent_id=agent_id)
        return (
            await place_feature(self.runtime.sessionmaker, self.runtime.settings, place, key)
        ).on

    async def _message_agent(self, message: discord.Message, tenant_id: uuid.UUID) -> str | None:
        """The agent this message's author will ask, before admission."""
        channel = message.channel
        channel_id = channel.parent_id if isinstance(channel, discord.Thread) else channel.id
        roles = event_roles(message.author)
        return await channel_agent_id(
            self.runtime,
            tenant_id,
            str(channel_id),
            thread_id=str(channel.id) if isinstance(channel, discord.Thread) else None,
            requester_id=str(message.author.id),
            role_ids=roles,
        )

    async def _answers_bot(self, message: discord.Message, guild_id: str) -> bool:
        """Whether a bot's mention is answered: a QA driver's always (with its auto-approve),
        any other bot's only with `answer_bots` on for the agent here, then as a person's."""
        discord_settings = self.runtime.settings.discord
        if (
            discord_settings is not None
            and str(message.author.id) in discord_settings.qa_bot_user_ids
        ):
            return True
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=guild_id)
        return await self._message_feature_on(message, tenant_id, "answer_bots", per_agent=True)

    async def working_mark(self, message: discord.Message, tenant_id: uuid.UUID) -> str:
        """The reaction a message shows while its turn runs: ⏳ with status reactions, else 👀."""
        if await self._message_feature_on(message, tenant_id, "status_reactions", per_agent=True):
            return WORKING
        return "👀"

    async def _place_value(self, place: FeaturePlace, key: str) -> str:
        """A choice feature's value at `place`; a failed read keeps the registry default."""
        return (
            await place_feature(self.runtime.sessionmaker, self.runtime.settings, place, key)
        ).value

    async def _plain_text_mentions_on(self, message: discord.Message) -> bool:
        """Read the tenant's switch for a message that already names the bot as text."""
        assert message.guild is not None
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(message.guild.id))
        # A failed read leaves the message unaddressed, as with the switch off.
        enabled = await self._message_feature_on(message, tenant_id, "plain_text_mentions")
        if enabled:
            log.info(
                "plain_text_mention.accepted",
                guild_id=str(message.guild.id),
                channel_id=str(message.channel.id),
            )
        return enabled

    async def _signal_protected_channel(self, message: discord.Message) -> None:
        """Tell a mentioner, quietly, why a Who-can-post-Nobody place stays silent.

        Called where the turn was already refused as protected. The protection
        still holds: no turn runs and no message goes into the channel. The
        one exception is a 🔒 reaction on the mention itself (unless
        `protected_notice_reaction` is off), so "not allowed here" doesn't look
        like "Daimon is down"; the reason and who can change it go to the
        author by direct message.

        Only a rule that positively matches is told. A refusal that came from
        failing closed (an unresolved category while some category is
        protected) or an unreadable policy stays silent, as does a mention
        replayed at startup. At most once per person per channel per
        ``protected_channel_notice_cooldown_min``. Best effort: a closed DM or
        a missing reaction permission is logged.
        """
        # Policy (root, 10-12): a direct @mention only -- never a plain message
        # or a reply without one; one reaction per message at most.
        if self.user is None or not any(u.id == self.user.id for u in message.mentions):
            return
        if message.id in self._replayed_message_ids or message.id in self._protected_reacted_ids:
            return
        channel = message.channel
        if isinstance(channel, discord.Thread):
            channel_id, thread_id = str(channel.parent_id), str(channel.id)
        else:
            channel_id, thread_id = str(channel.id), None
        key = (message.author.id, channel_id)
        # Claimed before any await, so racing mentions cannot both notify.
        if not self._protected_notice_cooldown.claim(key, now=asyncio.get_running_loop().time()):
            return
        # Cached only: a category that needs a fetch is unresolved, and an
        # unresolved category confirms nothing.
        category_id, _ = await _resolve_category(channel, fetch=False)
        guild_id = message.guild.id if message.guild is not None else None
        protection = (
            await confirmed_protection(
                self.runtime.sessionmaker,
                tenant_id=derive_tenant_uuid(platform="discord", workspace_id=str(guild_id)),
                channel_id=channel_id,
                thread_id=thread_id,
                category_id=category_id,
            )
            if guild_id is not None
            else None
        )
        if protection is None:
            self._protected_notice_cooldown.release(key)
            log.info("protected_channel_notice.unconfirmed", channel_id=channel_id)
            return
        self._protected_reacted_ids[message.id] = None
        if len(self._protected_reacted_ids) > 4096:
            self._protected_reacted_ids.popitem(last=False)
        reacted = False
        try:
            # Off, the notice is the direct message alone: nothing shows in the channel.
            if await self._message_feature_on(
                message,
                derive_tenant_uuid(platform="discord", workspace_id=str(guild_id)),
                "protected_notice_reaction",
                per_agent=True,
            ):
                if not self._messages.may_say():
                    return
                with while_wanted(self._messages.may_say):
                    await message.add_reaction(PROTECTED_CHANNEL_REACTION)
                reacted = True
        except Exception as exc:  # cosmetic: never fails the (already dropped) turn
            log.warning(
                "protected_channel_notice.reaction_failed",
                channel_id=channel_id,
                err_type=type(exc).__name__,
            )
        dm_sent = False
        try:
            if not self._messages.may_say():
                return
            with while_wanted(self._messages.may_say):
                await message.author.send(
                    view=notice_card(
                        protected_channel_notice(
                            protection,
                            channel_id=channel_id,
                            server=message.guild.name if message.guild is not None else None,
                        )
                    )
                )
            dm_sent = True
        except Exception as exc:  # DMs closed, or the author is a bot
            log.info(
                "protected_channel_notice.dm_failed",
                channel_id=channel_id,
                user_id=str(message.author.id),
                err_type=type(exc).__name__,
            )
        log.info(
            "protected_channel_notice.shown",
            channel_id=channel_id,
            user_id=str(message.author.id),
            scope=protection.scope,
            reacted=reacted,
            dm_sent=dm_sent,
        )

    async def on_interaction(self, interaction: discord.Interaction) -> None:
        """Remember the clicker's name for /billing and take a press on a data change's card.

        The command tree handles the rest.
        """
        if not self._allows_guild(interaction.guild_id):
            return
        remember_guild_user(
            self.runtime.sessionmaker, guild_id=interaction.guild_id, user=interaction.user
        )
        remember_guild_channels(
            self.runtime.sessionmaker, guild_id=interaction.guild_id, channels=[interaction.channel]
        )
        if not await self._file_edit_cards.handle_press(interaction):
            await self._room_write_cards.handle_press(interaction)

    def _forget_if_edited(self, payload: discord.RawMessageUpdateEvent) -> None:
        """Stop treating a message as original, unless this update proves nobody edited it.

        Discord also sends a full update when a thread opens on the message or a link
        preview arrives. It repeats the text and the files and has a null edit time.
        """
        message = self._unedited.get(payload.message_id)
        data = payload.data
        files = cast("list[dict[str, object]] | None", data.get("attachments"))
        if (
            message is not None
            and data.get("edited_timestamp", "") is None
            and data.get("content") == message.content
            and files is not None
            and [str(file.get("id")) for file in files]
            == [str(file.id) for file in message.attachments]
        ):
            return
        self._unedited.pop(payload.message_id, None)

    async def on_raw_message_edit(self, payload: discord.RawMessageUpdateEvent) -> None:
        """An edit that adds a mention of the bot answers like a fresh mention.

        Only a real content edit counts (pins, flags and embed updates carry no
        edit time). A message older than the admission ledger's horizon is left
        alone, since the ledger can no longer tell whether it was answered. One
        that already has a thread is answered in that thread.
        """
        self._forget_if_edited(payload)
        if self.user is None or payload.guild_id is None:
            return
        data = payload.data
        if not data.get("edited_timestamp"):
            return
        # "author" is absent on partial updates such as link previews, though typed as required.
        if "author" not in data or data["author"].get("bot"):
            return
        if not any(user["id"] == str(self.user.id) for user in data.get("mentions", [])):
            return
        before = payload.cached_message
        if before is not None and (
            before.content == data.get("content")
            or any(user.id == self.user.id for user in before.mentions)
        ):
            return
        sent_at = discord.utils.snowflake_time(payload.message_id)
        if datetime.now(UTC) - sent_at > MESSAGE_LEDGER_HORIZON:
            return
        try:
            channel = await self._channel_by_id(payload.channel_id)
            if not isinstance(channel, discord.abc.Messageable):
                return
            message = await channel.fetch_message(payload.message_id)
        except discord.NotFound:
            return  # deleted since the edit
        except discord.HTTPException as exc:
            log.warning(
                "discord.edit_fetch_failed", message_id=payload.message_id, status=exc.status
            )
            return
        if message.author.bot:
            return
        await self.on_message(message, edited=True)

    async def on_message(
        self,
        message: discord.Message,
        *,
        startup_replay: bool = False,
        resume_admitted: bool = False,
        edited: bool = False,
        in_thread: discord.Thread | None = None,
    ) -> None:
        """`edited`: an edit made an older message a mention. `in_thread`: a message admitted
        again runs in this thread, which is not its own channel for an opening mention."""
        if not self._allows_guild(message.guild.id if message.guild else None):
            return
        task = asyncio.current_task()
        if task is not None and self._messages.queue is not None:
            self._intake.add(task)
        try:
            with self._messages.handling(message):
                await self._receive_message(
                    message,
                    startup_replay=startup_replay,
                    resume_admitted=resume_admitted,
                    edited=edited,
                    in_thread=in_thread,
                )
        finally:
            if task is not None:
                self._intake.discard(task)
            if self._unedited.get(message.id) is message:
                del self._unedited[message.id]

    def _too_old(self, message: discord.Message) -> bool:
        """Whether the ledger may have forgotten that this message was answered."""
        sent_at = discord.utils.snowflake_time(message.id)
        return datetime.now(UTC) - sent_at > MESSAGE_LEDGER_HORIZON

    async def _routed_as_chat(self, message: discord.Message, guild_id: int) -> bool:
        """Whether an earlier delivery of the message went on as chat: then no workflow may
        take this one. Only a message no workflow took ever gets a row."""
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(guild_id))
        async with self.runtime.sessionmaker() as session:
            return await routed_as_chat(session, tenant_id=tenant_id, message_id=str(message.id))

    async def _workflow_would_take(self, message: discord.Message, *, mentioned: bool) -> bool:
        """For a process that is stopping: whether the message is a workflow's. It starts none,
        and must not store such a message as chat. What cannot be read counts as Yes."""
        guild, reference = message.guild, message.reference
        if guild is None or isinstance(message, ButtonMessage) or message.author.bot:
            return False
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(guild.id))
        try:
            if await workflow_asks.awaits(self.runtime, message, tenant_id):
                return True
            if reference is not None and reference.message_id is not None:
                async with self.runtime.sessionmaker() as session:
                    post = await get_post(
                        session,
                        tenant_id=tenant_id,
                        platform="discord",
                        channel_id=str(message.channel.id),
                        message_id=str(reference.message_id),
                    )
                if post is not None and post.source == "workflow":
                    return True
            return mentioned and await workflow_cards.listens_for(self.runtime, message)
        except Exception as exc:
            log.warning("discord.drain_workflow_check_failed", error_type=type(exc).__name__)
            return True

    async def _receive_message(
        self,
        message: discord.Message,
        *,
        startup_replay: bool,
        resume_admitted: bool,
        edited: bool = False,
        in_thread: discord.Thread | None = None,
    ) -> None:
        """Gate on mention, resolve TenantContext once + run the non-ready self-heal gate,
        then orchestrate a turn in a thread."""
        if startup_replay:
            # Its admission may run later (queued); it must stay as quiet as here.
            self._replayed_message_ids.add(message.id)
        discord_settings = self.runtime.settings.discord
        # Explicit @-mention only. `mentioned_in` returns True for @everyone/@here
        # (it short-circuits on message.mention_everyone), which would make the bot
        # reply to every mass ping. message.mentions excludes @everyone/@here and
        # role mentions, so this triggers only on a direct user mention of the bot.
        button_message = isinstance(message, ButtonMessage)
        listed_mention = (
            not button_message
            and self.user is not None
            and any(user.id == self.user.id for user in message.mentions)
        )
        bot_mentioned = button_message or listed_mention
        recorded = self._messages.queue is not None
        place = in_thread or message.channel
        # A mention that arrives while a recording process stops is stored for the next one.
        storing = False

        def only_drops() -> bool:
            """Asked after every wait before the claim. A process that may start nothing any
            more runs no workflow and no turn for the message; what may not be stored for the
            next process is dropped."""
            nonlocal storing
            storing = storing or self.draining or self._messages.may_not_start()
            return storing and (
                not recorded
                or not self._messages.admitting
                or startup_replay
                or resume_admitted
                # A command is about now, never about later.
                or is_stop_request(message.content, bot_id=self.user.id if self.user else None)
            )

        if only_drops():
            return

        def too_old() -> bool:
            """Asked after every wait before the claim: the row that would prove an answer is
            only kept for so long. A message that just arrived is never too old."""
            return (startup_replay or edited) and self._too_old(message)

        routed = False
        unread: Exception | None = None
        if (
            recorded
            and not storing
            and not resume_admitted
            and not button_message
            and message.guild is not None
            and (
                listed_mention
                or message.reference is not None
                or is_plain_text_mention_candidate(
                    author_is_bot=message.author.bot,
                    author_is_webhook=isinstance(message.webhook_id, int),
                    bot_mentioned=bot_mentioned,
                    guild_id=str(message.guild.id),
                    content=message.content,
                    bot_names=self._plain_text_names(message.guild),
                )
            )
        ):
            try:
                routed = await self._routed_as_chat(message, message.guild.id)
            except Exception as exc:
                log.warning(
                    "discord.admission.look_failed", message_id=str(message.id), exc_info=True
                )
                if startup_replay:
                    # It may have run before, as chat or as a workflow's. A row it has is
                    # finished by the pass or the next scan.
                    return
                if edited:
                    # It may have run before too, and an edit comes only once: it starts
                    # nothing, and its sender is told further down.
                    unread = exc
                # A live mention is most likely new, and goes on: its claim decides.
        if too_old() or (recorded and only_drops()):
            return
        if (
            not startup_replay
            and not resume_admitted
            and not routed
            and unread is None
            and not storing
            and not isinstance(message, ButtonMessage)
            and message.guild is not None
            and await workflow_asks.claim_message(
                self.runtime,
                message,
                (derive_tenant_uuid(platform="discord", workspace_id=str(message.guild.id)),),
            )
        ):
            return  # a workflow ask's answer, not a turn
        if (
            startup_replay
            and not button_message
            and message.guild is not None
            and await workflow_asks.answered_before(
                self.runtime,
                message,
                derive_tenant_uuid(platform="discord", workspace_id=str(message.guild.id)),
            )
        ):
            return  # it answered a workflow's ask before the restart
        is_webhook_post = isinstance(message.webhook_id, int)
        live_typed_mention = (
            not startup_replay
            and not resume_admitted
            and self._live_gateway_message.get() is message
            and listed_mention
            and isinstance(message.author, discord.Member)
            and not message.author.bot
            and not is_webhook_post
        )
        if not bot_mentioned and is_plain_text_mention_candidate(
            author_is_bot=message.author.bot,
            author_is_webhook=is_webhook_post,
            bot_mentioned=bot_mentioned,
            guild_id=str(message.guild.id) if message.guild else None,
            content=message.content,
            bot_names=self._plain_text_names(message.guild),
        ):
            # From here on it is a mention: the same gates, the same turn, and
            # no participation screening or unmentioned-reply hint for it.
            bot_mentioned = await self._plain_text_mentions_on(message)
        if too_old() or (recorded and only_drops()):
            return
        if (
            bot_mentioned
            and not resume_admitted
            and not routed
            and unread is None
            and not storing
            and not isinstance(message, ButtonMessage)
            and await workflow_cards.claim_mention(
                self.runtime,
                message,
                self._channel_by_id,
                may_start=lambda: not self._messages.may_not_start(),
            )
        ):
            return  # a workflow's mention trigger started a run, not a turn
        reply_to_recorded_post = False
        reference = message.reference
        resolved = reference.resolved if isinstance(reference, discord.MessageReference) else None
        resolved_is_ours = isinstance(resolved, discord.Message) and (
            (self.user is not None and resolved.author.id == self.user.id)
            or (
                isinstance(resolved.webhook_id, int)
                and (
                    (
                        self.application_id is not None
                        and resolved.application_id == self.application_id
                    )
                    or resolved.webhook_id in known_webhook_ids()
                )
            )
        )
        identity_on = identity_enabled_for(
            self.runtime.settings, "discord", str(message.guild.id) if message.guild else None
        )
        # Without identity every agent post is the bot's own, so a reply to any of
        # them (a later answer chunk, unpinged) counts, not only a pinged reply.
        resolved_is_bot = (
            isinstance(resolved, discord.Message)
            and self.user is not None
            and resolved.author.id == self.user.id
        )
        if (
            not bot_mentioned
            and (identity_on or resolved_is_bot)
            and isinstance(reference, discord.MessageReference)
            and reference.type is discord.MessageReferenceType.reply
            and reference.message_id is not None
            and resolved_is_ours
            and message.guild is not None
            and (
                not message.author.bot
                or (
                    discord_settings is not None
                    and str(message.author.id) in discord_settings.qa_bot_user_ids
                )
            )
            and not is_webhook_post
        ):
            reply_tenant = derive_tenant_uuid(
                platform="discord", workspace_id=str(message.guild.id)
            )
            try:
                async with self.runtime.sessionmaker() as session:
                    post = await get_post(
                        session,
                        tenant_id=reply_tenant,
                        platform="discord",
                        channel_id=str(message.channel.id),
                        message_id=str(reference.message_id),
                    )
                # Without identity only the bot's answers and routine results
                # count; a tool post still needs the ping.
                reply_to_recorded_post = post is not None and (
                    post.source != "auto_thread"
                    if identity_on
                    else post.source in ("turn", "routine", "workflow")
                )
            except Exception as exc:
                log.warning("reply_gate.lookup_failed", error_type=type(exc).__name__)
        if not should_process_message(
            author_is_bot=message.author.bot,
            author_id=str(message.author.id),
            bot_mentioned=bot_mentioned,
            reply_to_recorded_post=reply_to_recorded_post,
            author_is_webhook=is_webhook_post,
            guild_id=str(message.guild.id) if message.guild else None,
            self_user_id=str(self.user.id) if self.user is not None else None,
            qa_bot_user_ids=discord_settings.qa_bot_user_ids if discord_settings else (),
            answer_bots=message.author.bot
            and bot_message_answerable(
                typed_mention=self.user is not None and self.user.id in message.raw_mentions,
                is_reply=isinstance(reference, discord.MessageReference)
                and reference.type is discord.MessageReferenceType.reply,
                reply_to_other=isinstance(resolved, discord.Message) and not resolved_is_ours,
            )
            and may_turn_on(self.runtime.settings, "answer_bots", "discord"),
        ):
            # Not a mention. The only other way a message starts a turn is
            # organic thread participation, which has its own gates.
            if not (startup_replay or storing or unread is not None) and is_participation_candidate(
                # No Discord settings block means no bot to follow anything.
                may_turn_on=may_turn_on(self.runtime.settings, "participation", "discord"),
                author_is_bot=message.author.bot,
                bot_mentioned=bot_mentioned,
                in_thread=isinstance(message.channel, discord.Thread),
                guild_id=str(message.guild.id) if message.guild else None,
            ):
                await self._maybe_participate(message)
            return
        # Before it is stored as chat; what is no mention and no reply was dropped above.
        if storing and await self._workflow_would_take(message, mentioned=bot_mentioned):
            return
        assert message.guild is not None
        guild = message.guild
        guild_id = str(guild.id)
        if message.author.bot and not await self._answers_bot(message, guild_id):
            return
        bot_display_name = _resolve_bot_display_name(self.runtime.settings)
        # For /billing's top spenders; in the background, never failing the turn.
        remember_guild_user(self.runtime.sessionmaker, guild_id=guild.id, user=message.author)
        remember_guild_channels(
            self.runtime.sessionmaker, guild_id=guild.id, channels=[message.channel]
        )

        # --- Unified non-ready self-heal gate through turn completion,
        # guarded end-to-end. A DB hiccup or an unclassified bug
        # anywhere in this block must never leave the mention silently dropped —
        # it always produces a best-effort error message and never re-raises out
        # of the event handler. In practice this backstop only fires for
        # liveness-read/mutex-bookkeeping failures, since the turn-execution path
        # already has its own boundary in _handle_mention.
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=guild_id)
        # May the agent post here at all? Decided FIRST -- before the liveness
        # read, provisioning or any notice -- and never raises: a protected
        # channel, or one whose protection can't be established, hears nothing
        # from this turn, not even the prologue's error reply.
        post_state = await _channel_protection_state(
            self.runtime.sessionmaker, tenant_id=tenant_id, channel=place
        )
        if not post_state.may_post:
            log.info(
                "turn.skipped.writers_none",
                guild_id=guild_id,
                channel_id=str(place.id),
                user_id=str(message.author.id),
                state=post_state.value,
            )
            # Only a rule we could read says "not allowed here"; an unknown
            # state stays fully silent, and a replayed backlog is not re-told.
            if post_state is ProtectionState.PROTECTED and not startup_replay:
                # A server the list refuses (archived, retired or never set up) hears nothing.
                refused = self._needs_gate(int(guild_id)) and not await self._guild_is_served(
                    int(guild_id)
                )
                if not refused and self._messages.may_say():
                    await self._signal_protected_channel(message)
            return
        claimed_message = False
        queued_message = False
        # The message is a turn's or the queue's: they end it, whatever happens here.
        handed_on = False

        async def failed(exc: Exception) -> None:
            if not recorded:
                await self._handle_prologue_failure(message, exc, guild_id, post_state=post_state)
                return
            await self._end_prologue_failure(
                message,
                place,
                exc,
                claimed=claimed_message,
                # Without a claim this delivery may not know that the message was handled.
                silent=handed_on
                or (not claimed_message and (routed or storing or resume_admitted)),
            )

        try:
            if unread is not None:
                raise unread  # reported and told like every other failure before a claim
            tr: TenantRow | None = await get_tenant_liveness(self.runtime.sessionmaker, tenant_id)
            if recorded and AllowedWorkspaces.of(self.runtime.settings).refuses_row(
                "discord", guild_id, tr
            ):
                return  # read as a no: nothing that fails later may turn it into an answer
            needs_provisioning = tr is None or tr.archived_at is not None
            if recorded and (only_drops() or (needs_provisioning and storing)):
                return
            if needs_provisioning:
                # Unprovisioned OR archived → provision + un-archive + seed in background.
                await self._ensure_provisioning(guild)
                tr = await get_tenant_liveness(self.runtime.sessionmaker, tenant_id)
            if tr is None or tr.archived_at is not None:
                return  # not provisioned, or refused: this server is not one we serve

            if too_old() or (recorded and only_drops()):
                return
            try:
                async with self.runtime.sessionmaker() as session:
                    claimed = await claim_message(
                        session,
                        tenant_id=tenant_id,
                        channel_id=str(message.channel.id),
                        message_id=str(message.id),
                        owner_key=self.runtime.owner_key,
                        resume_owned=resume_admitted,
                        mode=self._messages.mode,
                        may_act=self._messages.may_act,
                    )
                    if too_old():
                        # The claim waited, and the row of an answer can be gone by now. Also
                        # without a claim: a stop stores the message for the next process.
                        await session.rollback()
                        return
                    await session.commit()
            except Exception as exc:
                if not recorded:
                    raise
                await self._claim_in_doubt(
                    message,
                    place,
                    exc,
                    tenant_id=tenant_id,
                    quiet=routed or resume_admitted,
                    storing=storing,
                    too_old=too_old,
                )
                return
            if claimed is None or self._messages.may_not_start():
                return  # a stored message waits for the next process
            claimed_message = True

            if needs_provisioning:
                await self._refuse_message(message, place, _setting_up_message(bot_display_name))
                return
            if tr.provision_status == "failed":
                # Self-heal: re-seed if idle (in-flight guard). NEVER show "failed" to the user.
                self._spawn(
                    self._seed_tenant_defaults(tenant_id=tr.id, guild=guild, was_ready=False)
                )
                await self._refuse_message(message, place, _setting_up_message(bot_display_name))
                return
            if tr.provision_status == "pending":
                await self._refuse_message(message, place, _setting_up_message(bot_display_name))
                return
            # Only 'ready' proceeds.

            log.info(
                "mention_received",
                guild_id=guild_id,
                channel_id=str(message.channel.id),
                author_id=str(message.author.id),
            )

            assert self.runtime.settings.discord is not None, (
                "DaimonBot requires discord settings; "
                "the __main__.py entrypoint validates this at boot time"
            )

            # An explicit mention supersedes any batch waiting out its quiet
            # period in this thread: this turn's context carries those messages
            # anyway, so judging them separately would only duplicate the reply.
            if isinstance(place, discord.Thread):
                self._cancel_participation_batch(place.id)

            # Per-thread mention queueing. Check before claiming an in-flight slot
            # so that queued mentions never consume a slot they won't use.
            thread_id = place.id
            if recorded:
                # A stop from history is about a reply that is over: an ordinary message now.
                if (
                    isinstance(place, discord.Thread)
                    and not (startup_replay or resume_admitted)
                    and await self._recorded_stop(message, place)
                ):
                    return
                if self._messages.may_not_start():
                    return
            elif isinstance(message.channel, discord.Thread) and await self._typed_stop(
                message, message.channel, mentioned=True
            ):
                return
            if thread_id in self._processing:
                queued_message = handed_on = True
                try:
                    if isinstance(place, discord.Thread) and place is not message.channel:
                        await self._queue_opening(place, message)
                    else:
                        await self._queue_behind_inflight_turn(thread_id, message)
                except Exception as exc:
                    if not recorded:
                        raise
                    # The queue has the message and ends it; only what it shows is missing.
                    log.warning(
                        "discord.queue.after_add_failed",
                        thread_id=str(thread_id),
                        err_type=type(exc).__name__,
                    )
                return

            # --- Turn slots (SCALE-01 per tenant, optional process-wide cap) ---
            # Admission is synchronous (no await between the per-thread check
            # above and the claim). Over either cap the turn queues: it posts
            # the ordinary card and waits for a slot after it (`wait_for_slot`
            # in _orchestrate). Only a full queue refuses, with the plain notice.
            # `holding` returns the slot, or leaves the queue, on every exit.
            cap = (
                tr.turn_cap
                if tr.turn_cap is not None
                else self.runtime.settings.discord.max_concurrent_turns_per_tenant
            )
            ticket = self.turn_queue.admit(
                tenant_id, cap=cap, guild_id=guild_id, channel_id=str(thread_id)
            )
            if ticket is None:
                count = self.turn_queue.in_flight(tenant_id)
                if count >= cap:
                    # Mirror of the Slack shed log — here the notice is a visible
                    # channel message, but the log keeps shed counts greppable
                    # across both adapters.
                    record_refusal(
                        self.runtime.sessionmaker,
                        tenant_id=tenant_id,
                        platform="discord",
                        channel_id=str(thread_id),
                        thread_id=str(thread_id),
                    )
                    log.info(
                        "turn.skipped.concurrency_shed",
                        tenant_id=str(tenant_id),
                        guild_id=str(message.guild.id) if message.guild else None,
                        channel_id=str(message.channel.id),
                        in_flight=count,
                        cap=cap,
                        reason="queue_full",
                    )
                    await self._refuse_message(message, place, TENANT_CAP_NOTICE)
                    return
                log.warning(
                    "turn.shed",
                    tenant_id=str(tenant_id),
                    guild_id=guild_id,
                    channel_id=str(thread_id),
                    reason="queue_full",
                )
                self._report_shed(tenant_id, thread_id, "queue_full")
                await self._refuse_message(message, place, GLOBAL_CAP_NOTICE)
                return

            with holding(ticket):
                # Channel-level mentions each open their own thread + MA session, so
                # they run in parallel — no serialization (bounded by the
                # per-tenant and optional process-wide slots claimed above).
                # Serializing them by channel id wedged the whole channel whenever
                # a single turn stalled (e.g. an
                # upstream overload backoff with no SSE events for minutes).
                #
                # Channel mentions still parallelize per-mention (each opens its own
                # thread + MA session up front). But the bot-created thread is
                # registered in self._processing at creation time (inside
                # _orchestrate, immediately after create_thread), so an in-thread
                # follow-up mention that arrives during the *same* originating turn
                # queues instead of racing a second turn onto that thread's session.
                #
                # Only follow-up mentions *within an existing thread* are queued and
                # coalesced: a thread is one conversation on one MA session, and
                # overlapping turns on the same session must not interleave. After the
                # in-flight thread turn completes, the queue drains once into a single
                # composite follow-up turn.
                direct = claimed is MessageClaim.NEW and live_typed_mention and not ticket.waited
                if recorded:
                    handed_on = True
                    await self._run_recorded(message, place, guild_id, tenant_id, live=direct)
                    return
                if not isinstance(message.channel, discord.Thread):
                    created_thread_ids: list[int] = []
                    try:
                        if direct and self.runtime.settings.mcp_identity.doors:
                            await self._handle_mention(
                                message,
                                guild_id,
                                tenant_id,
                                created_thread_ids=created_thread_ids,
                                live_typed_mention=True,
                            )
                        else:
                            await self._handle_mention(
                                message, guild_id, tenant_id, created_thread_ids=created_thread_ids
                            )
                        # Drain-always: _handle_mention never raises after its own
                        # boundary, so this runs on both success and turn failure —
                        # a follow-up queued behind a failing originating turn still
                        # gets its drain turn instead of being silently discarded.
                        if created_thread_ids:
                            try:
                                await self._drain_pending_mentions(
                                    created_thread_ids[0], guild_id, tenant_id
                                )
                            except Exception:
                                # Once the thread exists nothing for it is posted in the
                                # parent channel, so a drain failing on a lost thread ends
                                # here instead of reaching the prologue error post.
                                if self._thread_stops.get(created_thread_ids[0]) is None:
                                    raise
                                log.warning("thread_gone.drain_failed", exc_info=True)
                    finally:
                        # No-op in the normal case (the drain above already emptied
                        # the queue) — this only catches messages that arrive after
                        # the final drain iteration, the same residual window the
                        # thread branch below has.
                        for created_id in created_thread_ids:
                            await self._release_and_clear(
                                created_id, tenant_id, clear_reactions=True
                            )
                    return

                thread_id = message.channel.id
                self._processing.add(thread_id)
                self._thread_stops.claim(thread_id)
                self._track_processing_task(thread_id)
                try:
                    if direct:
                        await self._handle_mention(
                            message, guild_id, tenant_id, live_typed_mention=True
                        )
                    else:
                        await self._handle_mention(message, guild_id, tenant_id)
                    await self._drain_pending_mentions(thread_id, guild_id, tenant_id)
                finally:
                    await self._release_and_clear(thread_id, tenant_id, clear_reactions=True)
        except (DaimonError, _anthropic.APIError, discord.HTTPException, SQLAlchemyError) as exc:
            await failed(exc)
        except Exception as exc:  # on_message event-handler boundary
            await failed(exc)
        finally:
            if claimed_message and not queued_message:
                await self._finish_admitted_messages(tenant_id, (str(message.id),))

    async def _finish_admitted_messages(
        self, tenant_id: uuid.UUID, message_ids: tuple[str, ...], *, discard_committed: bool = True
    ) -> None:
        if self._messages.queue is not None:
            return  # every ending is recorded where it happens
        committed = self._committed_message_ids.intersection(message_ids)
        if discard_committed:
            self._committed_message_ids.difference_update(message_ids)
        pending = tuple(message_id for message_id in message_ids if message_id not in committed)
        if not pending:
            return
        # Cancellation before the durable card intent must leave the input
        # pending for the next process. Posted intents already mark it handled.
        task = asyncio.current_task()
        if task is not None and task.cancelling():
            return
        async with self.runtime.sessionmaker() as session:
            await finish_messages(
                session,
                tenant_id=tenant_id,
                message_ids=pending,
                owner_key=self.runtime.owner_key,
            )
            await session.commit()

    async def _refuse_message(
        self, message: discord.Message, place: discord.abc.Messageable, text: str
    ) -> None:
        """Answer a message no turn is started for, where it would have run."""
        view = notice_card(text)
        if self._messages.queue is None:
            await place.send(view=view)
            return
        say = functools.partial(self._messages.say, place, message, view)
        await self._messages.end([key_of(message)], "refused", say)

    async def _end_prologue_failure(
        self,
        message: discord.Message,
        place: discord.abc.Messageable,
        exc: Exception,
        *,
        claimed: bool,
        silent: bool,
    ) -> None:
        """`_handle_prologue_failure` for a recorded message. Only a delivery that claimed the
        message ends it; one that did not get that far tells its sender, and records nothing."""
        log.exception("mention_prologue_failed", channel_id=str(message.channel.id))
        sentry_sdk.capture_exception(exc)
        if silent:
            return
        view = notice_card(render_error(exc, request_id=generate_request_id()))
        if claimed:
            say = functools.partial(self._messages.say, place, message, view)
            await self._messages.end([key_of(message)], "failed", say)
        else:
            await self._say_without_a_row(place, message, view)

    async def _say_without_a_row(
        self, place: discord.abc.Messageable, message: discord.Message, view: discord.ui.LayoutView
    ) -> None:
        """Nobody tries this notice again, and it is not begun once the record closes."""
        await self._messages.say(
            place,
            message,
            view,
            live=lambda: not self._messages.closing,
            permission=self._may_send_once,
        )

    async def _claim_in_doubt(
        self,
        message: discord.Message,
        place: discord.abc.Messageable,
        exc: Exception,
        *,
        tenant_id: uuid.UUID,
        quiet: bool,
        storing: bool,
        too_old: Callable[[], bool],
    ) -> None:
        """The claim or its commit failed, so nobody knows whether the message has a row.

        Ask once more, as a stranger: a row that waits under this process's own key proves
        nothing about who has the message. Then either the message is this delivery's to end,
        or another has it, or the database is away and only telling is left.
        """
        log.exception("discord.admission.in_doubt", message_id=str(message.id))
        sentry_sdk.capture_exception(exc)
        if storing:
            return  # if it was stored the next process has it

        async def again() -> MessageClaim | None:
            async with self.runtime.sessionmaker() as session:
                claim = await claim_message(
                    session,
                    tenant_id=tenant_id,
                    channel_id=str(message.channel.id),
                    message_id=str(message.id),
                    owner_key=self.runtime.owner_key,
                    mode=self._messages.mode,
                    may_act=self._messages.may_act,
                )
                if too_old():
                    return None  # without a commit, as in the first try
                await session.commit()
                return claim

        view = notice_card(render_error(exc, request_id=generate_request_id()))
        try:
            claimed = await within(_CLAIM_AGAIN_S, again())
        except Exception as error:
            log.warning("discord.admission.still_in_doubt", error_type=type(error).__name__)
            if not quiet:
                await self._say_without_a_row(place, message, view)
            return
        if claimed is not None:
            say = functools.partial(self._messages.say, place, message, view)
            await self._messages.end([key_of(message)], "failed", say)

    async def _run_recorded(
        self,
        message: discord.Message,
        place: object,
        guild_id: str,
        tenant_id: uuid.UUID,
        *,
        live: bool,
    ) -> None:
        """Run a claimed message in its free thread, or open one for it, and then what came
        in meanwhile. No await may come before the thread is claimed."""
        if isinstance(place, discord.Thread):
            if (lease := self._claim_thread(place)) is None:
                return
            try:
                if self._enqueue(place, message, waits=False) == "added":
                    await self._drain_lease(
                        lease, place, guild_id, tenant_id, first=message, live=live
                    )
            finally:
                self._let_go(lease, place)
            return
        hand = HandOver((key_of(message),), lambda _keys: None)
        try:
            await self._handle_mention(
                message,
                guild_id,
                tenant_id,
                live_typed_mention=live and bool(self.runtime.settings.mcp_identity.doors),
                hand=hand,
            )
            if hand.lease is not None and hand.thread is not None:
                await self._drain_lease(hand.lease, hand.thread, guild_id, tenant_id)
        finally:
            if hand.lease is not None and hand.thread is not None:
                self._let_go(hand.lease, hand.thread)

    def _claim_thread(
        self,
        thread: discord.Thread,
        *,
        new_turn: bool = True,
        task: asyncio.Task[Any] | None = None,
    ) -> Lease[int, discord.Message] | None:
        """Take a free thread and the lease of its messages. None, with nothing taken, when a
        turn has it or this process may start no more work. `new_turn` forgets that an
        earlier turn found the thread closed."""
        queue = self._messages.queue
        assert queue is not None
        # Asked first: taking the thread already starts a reply in it.
        if thread.id in self._processing or not self._messages.may_act():
            return None
        self._processing.add(thread.id)
        if new_turn:
            self._thread_stops.claim(thread.id)
        owner = task or asyncio.current_task()
        if owner is not None:
            self._processing_tasks[thread.id] = owner
        lease = queue.own(thread.id, task=task)
        if lease is None:
            self._release_thread(thread.id)
        return lease

    def _enqueue(
        self, thread: discord.Thread, message: discord.Message, *, waits: bool = True
    ) -> str:
        """Give a message to the thread's lease; the answer is `MessageQueue.add`'s. Any other
        than `added` leaves it stored, for whoever has its row."""
        queue = self._messages.queue
        assert queue is not None
        before, marker = self._markers.get(id(message)), _Marker()
        if before is not None:  # admitted again: what is up now belongs to this placement
            marker.shown, before.shown = before.shown, None
        if waits or before is not None:
            self._markers[id(message)] = marker  # the queue may end it at once
        answer = queue.add(thread.id, message)
        if answer == "added":
            if thread.id != message.channel.id:
                self._sent_on[message.id] = thread
        else:
            self._retire_marker(message)
            if answer == "unowned":
                log.error("discord.queue.thread_without_lease", thread_id=str(thread.id))
        placed = self._placing.pop(id(message), None)
        if placed is not None and not placed.done():
            placed.set_result(answer == "added")
        return answer

    async def _queue_opening(self, thread: discord.Thread, message: discord.Message) -> None:
        """Let an opening mention wait in a thread that another turn has. It is never offered
        to the running reply, which may be another agent's than its own channel chose."""
        if self._enqueue(thread, message) == "added":
            await self._show_marker(message, self._markers.get(id(message)), "⌛")

    async def _show_marker(
        self, message: discord.Message, marker: _Marker | None, emoji: str, *, promise: bool = True
    ) -> bool:
        """Show that a message waits. Nothing when that placement is over, or when this process
        may no longer keep the promise of a turn. 👀 promises none: the reply has it."""

        def waits() -> bool:
            return marker is not None and self._markers.get(id(message)) is marker

        may = self._messages.may_act if promise else self._messages.owns
        if marker is None or not waits() or not may() or self._thread_lost(message):
            return False
        try:
            with while_wanted(lambda: waits() and may()):
                await message.add_reaction(emoji)
        except Exception as exc:
            log.warning("mention_queue.reaction_failed", err_type=type(exc).__name__)
            return waits()
        if waits():
            before, marker.shown = marker.shown, emoji
            if before is not None and before != emoji:
                self._spawn(self._remove_mention_reaction(message, before))
            return True
        # Its turn came while Discord was asked. A later placement may show the same by now.
        later = self._markers.get(id(message))
        if later is None or later.shown != emoji:
            await self._remove_mention_reaction(message, emoji)
        return False

    def _retire_marker(self, message: discord.Message) -> None:
        """A placement is over, in this step; what it shows comes off in the background."""
        marker = self._markers.pop(id(message), None)
        if marker is not None and marker.shown is not None:
            self._spawn(self._remove_mention_reaction(message, marker.shown))

    def _take_opened(
        self,
        thread: discord.Thread,
        message: discord.Message,
        hand: HandOver,
        parent: asyncio.Task[Any] | None,
    ) -> None:
        """Take the thread an opening mention runs in, in the step that made it known. Another
        turn can have it first: then the mention waits behind that one."""
        if thread.id in self._processing:
            queued = self._enqueue(thread, message) == "added"
        else:
            hand.lease, queued = self._claim_thread(thread, task=parent), False
        if hand.lease is None:
            hand.left = True  # said here: a cancel can come before the turn hears of it
            raise NotStarted(queued=queued)
        hand.thread = thread

    async def _drain_lease(
        self,
        lease: Lease[int, discord.Message],
        thread: discord.Thread,
        guild_id: str,
        tenant_id: uuid.UUID,
        *,
        first: discord.Message | None = None,
        live: bool = False,
    ) -> None:
        async def run(
            messages: list[discord.Message], handed: Callable[[Collection[Key]], None]
        ) -> Collection[Key]:
            return await self._run_turn(
                thread, guild_id, tenant_id, messages, handed, first=first, live=live
            )

        # A stop that reached the turn before its card: the lease still has its messages.
        with contextlib.suppress(NotStarted):
            await lease.drain(compose=self._compose_turns, run=run)

    async def _run_turn(
        self,
        thread: discord.Thread,
        guild_id: str,
        tenant_id: uuid.UUID,
        messages: list[discord.Message],
        handed: Callable[[Collection[Key]], None],
        *,
        first: discord.Message | None,
        live: bool,
    ) -> Collection[Key]:
        """One turn of a leased thread. Returns the messages that were somebody else's: then
        nothing ran. `NotStarted` when this process may start nothing any more."""
        hand = HandOver(tuple(key_of(m) for m in messages), handed, thread=thread)
        for message in messages:
            self._retire_marker(message)  # it waits no longer
        # The turn before this one is over; this one registers its own Stop and its own card.
        self._typed_stops.release(thread.id)
        self._accepting.pop(thread.id, None)
        try:
            if self._thread_stops.get(thread.id) is not None:
                # Checked before every turn, so a thread lost mid-drain starts nothing more.
                await self._messages.end(hand.keys, "refused", None)
                hand.settle()
            elif len(messages) == 1 and messages[0] is first:
                await self._handle_mention(
                    messages[0],
                    guild_id,
                    tenant_id,
                    live_typed_mention=live,
                    hand=hand,
                    in_thread=thread,
                )
            else:
                await self._handle_mention(
                    messages[0],
                    guild_id,
                    tenant_id,
                    content_override=compose_queued_content(messages),
                    attachments_override=[a for m in messages for a in m.attachments],
                    admitted_message_ids=tuple(str(m.id) for m in messages),
                    query_messages=tuple(messages),
                    hand=hand,
                    in_thread=thread,
                )
            if hand.left:
                raise NotStarted(queued=False)
            return hand.lost
        finally:
            if hand.settled:  # else the queue still has some of them, for a later turn
                for message in messages:
                    self._sent_on.pop(message.id, None)

    def _let_go(
        self, lease: Lease[int, discord.Message], thread: discord.Thread, *, resume: bool = False
    ) -> None:
        """Free the thread in this step; the queue ends what still waits, in the background.
        `resume`: nothing ran here, so what came meanwhile is admitted again instead."""
        stopped = self._thread_stops.get(thread.id) is not None
        leaving: Leaving[int, discord.Message] | None = None

        async def say(message: discord.Message) -> bool:
            return leaving is not None and await self._messages.say_not_handled(
                thread, message, live=lambda: leaving is not None and leaving.live
            )

        leaving = lease.release(
            say=None if stopped else say,
            resume=self._resumer(thread) if resume and not stopped else None,
        )

    def _resumer(self, thread: discord.Thread) -> Callable[[discord.Message], asyncio.Task[None]]:
        """Admit messages again in the order they came: each waits until the one before it
        was placed or ended, also when one in between is cancelled while it waits."""
        last: asyncio.Future[bool] | None = None

        def resume(message: discord.Message) -> asyncio.Task[None]:
            nonlocal last
            before = last
            placed: asyncio.Future[bool] = asyncio.get_running_loop().create_future()
            last = placed
            self._placing[id(message)] = placed

            async def admit_again() -> None:
                if before is not None:
                    await asyncio.wait({before})
                await self.on_message(message, resume_admitted=True, in_thread=thread)

            def over(_: object) -> None:
                if self._placing.get(id(message)) is placed:
                    del self._placing[id(message)]
                if placed.done() and placed.result():
                    return  # it waits in a lease again, whose queue clears up after it
                self._sent_on.pop(message.id, None)
                self._retire_marker(message)

                def pass_on(_: object = None) -> None:
                    if not placed.done():
                        placed.set_result(False)

                if before is None or before.done():
                    pass_on()
                else:
                    before.add_done_callback(pass_on)

            task = self._spawn(admit_again())
            self._intake.add(task)
            task.add_done_callback(self._intake.discard)
            task.add_done_callback(over)
            return task

        return resume

    def _accepts(self, thread_id: int, reply: steering.Reply) -> uuid.UUID | None:
        """The card of that very reply; None while it has none that is up and recorded."""
        found = self._accepting.get(thread_id)
        return found[1] if found is not None and found[0] is reply else None

    def _recorded_on_card(
        self, thread_id: int, message_ids: tuple[str, ...], *, hand: HandOver | None
    ) -> _RecordedCard:
        """What the card's transaction writes about messages, and what follows once it is up."""
        if self._messages.queue is None:
            return {"message_ids": message_ids}
        running = self._processing.reply(thread_id)

        def accept_follow_ups(intent_id: uuid.UUID) -> None:
            # The card's id can be recorded late, and then belongs to no later reply.
            if running is not None and self._processing.reply(thread_id) is running:
                self._accepting[thread_id] = (running, intent_id)

        if hand is None:
            # Nobody asked for this turn. Its message can have been edited into a mention
            # meanwhile, and has an owner and an ending of its own then.
            return {"message_ids": (), "on_card": accept_follow_ups}
        return {
            "message_ids": message_ids,
            "hand": hand,
            "may_act": self._messages.may_act,
            "on_card": accept_follow_ups,
        }

    def _check_may_start(self) -> None:
        """Asked after the waits of a turn that is about to begin something: a recording
        process that stops or lost its messages leaves them to the next one."""
        if self._messages.may_not_start():
            raise NotStarted(queued=False)

    def _queue_ended(self, message: discord.Message, how: Ended) -> None:
        place = self._sent_on.pop(message.id, None) or message.channel
        if how == "left" and self._thread_stops.get(place.id) is not None:
            self._messages.refuse_left(message)
        self._retire_marker(message)

    def _release_leased(self, thread_id: int) -> None:
        self._accepting.pop(thread_id, None)
        self._release_thread(thread_id)

    def _served(self) -> dict[uuid.UUID, discord.Guild]:
        """The servers this process answers in, by tenant. No I/O."""
        return {
            derive_tenant_uuid(platform="discord", workspace_id=str(guild.id)): guild
            for guild in self.guilds
            if self._allows_guild(guild.id)
        }

    async def _may_send(self, tenant_id: uuid.UUID, place: object, message_id: str) -> Permission:
        """Whether a notice about a message may be posted in `place`, a channel or a thread.

        "no" closes the message for good and in silence, so it is only said of what is
        certain: a rule that was read, a thread that is gone, a room that takes no messages.
        """
        guild = self._served().get(tenant_id)
        # The gate is also shut when its own read failed, so neither proves anything.
        if guild is None or not await self.serves_now(guild.id):
            return "unknown"
        return await self._rule_on(guild, place, message_id)

    async def _may_send_once(
        self, tenant_id: uuid.UUID, place: object, message_id: str
    ) -> Permission:
        """`_may_send` for a notice that is sent now or never, often while the database is away.

        What was read as a no stays a no, confirmed or not. Only what nobody could read, or not
        in time, counts as open, as it did when the message arrived.
        """
        guild = self._served().get(tenant_id)
        if guild is None:
            return "no"

        async def in_time[T](read: Coroutine[Any, Any, T]) -> T | None:
            # A limit for each, so that one slow read leaves the other its chance to say no.
            try:
                return await within(_MAY_SEND_ONCE_S, read)
            except Exception as error:
                log.warning("discord.message.rule_unread", error_type=type(error).__name__)
                return None

        if self._needs_gate(guild.id) and await in_time(self._read_guild_served(guild.id)) is False:
            return "no"
        rule = await in_time(self._rule_on(guild, place, message_id, confirm=False))
        return "no" if rule == "no" else "yes"

    async def _rule_on(
        self, guild: discord.Guild, place: object, message_id: str, *, confirm: bool = True
    ) -> Permission:
        """`confirm`: a "no" closes the message, so it must be more than a careful guess."""
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(guild.id))
        if not isinstance(place, discord.abc.Messageable):
            return "no"
        if getattr(getattr(place, "guild", None), "id", None) != guild.id:
            return "no"
        place_id = int(getattr(place, "id", 0))
        if isinstance(place, discord.Thread):
            channel_id, thread_id = str(place.parent_id), str(place.id)
        else:
            # A thread opened on the message has its id, and can have a rule of its own.
            channel_id, thread_id = str(place_id), message_id

        async def category() -> tuple[str | None, bool]:
            return await _resolve_category(place)

        if self._thread_stops.get(place_id) is not None:
            return "no"
        state = await protection_state(
            self.runtime.sessionmaker,
            tenant_id=tenant_id,
            channel_id=channel_id,
            thread_id=thread_id,
            resolve_category=category,
        )
        if state is not ProtectionState.PROTECTED:
            return "yes" if state.may_post else "unknown"
        if not confirm:
            return "no"
        # It also says so when the category could not be read: a guess, and no reason to close.
        category_id, unresolved = await category()
        rule = await confirmed_protection(
            self.runtime.sessionmaker,
            tenant_id=tenant_id,
            channel_id=channel_id,
            thread_id=thread_id,
            category_id=None if unresolved else category_id,
        )
        return "unknown" if rule is None else "no"

    async def _recorded_stop(self, message: discord.Message, thread: discord.Thread) -> bool:
        """`_typed_stop` for a recorded mention: recorded first, so that nobody else can also
        act on it, and then only the reply that ran at that moment is stopped."""
        bot_id = self.user.id if self.user is not None else None
        if thread.id not in self._processing or not is_stop_request(message.content, bot_id=bot_id):
            return False
        is_admin = isinstance(message.author, discord.Member) and (
            admin_caller(message.author).is_server_admin
        )
        outcome, cancel = self._typed_stops.find(
            thread.id, author_id=message.author.id, is_admin=is_admin
        )
        log.info(
            "turn.stop_typed",
            platform="discord",
            thread_id=str(thread.id),
            pressed_by=str(message.author.id),
            outcome=outcome,
        )
        if outcome == "no_running_turn":
            return False
        if not await self._messages.end([key_of(message)], "refused", None):
            return True
        if outcome == "stopped" and cancel is not None:
            cancel.set()
        text = {
            "stopped": STOPPED,
            "already_stopping": ALREADY_STOPPING,
            "not_allowed": STOP_NOT_ALLOWED,
        }[outcome]
        await self._messages.say(thread, message, notice_card(text), reply=True)
        return True

    async def _typed_stop(
        self, message: discord.Message, thread: discord.Thread, *, mentioned: bool
    ) -> bool:
        """Stop a running reply for its requester or a current server admin."""
        bot_id = self.user.id if self.user is not None else None
        if not is_stop_request(message.content, bot_id=bot_id):
            return False

        thread_id, author_id = thread.id, message.author.id
        is_admin = isinstance(message.author, discord.Member) and (
            admin_caller(message.author).is_server_admin
        )
        if thread_id not in self._processing:
            return False
        outcome = self._typed_stops.stop(thread_id, author_id=author_id, is_admin=is_admin)
        log.info(
            "turn.stop_typed",
            platform="discord",
            thread_id=str(thread_id),
            pressed_by=str(author_id),
            outcome=outcome,
        )
        if outcome == "no_running_turn" or (outcome == "not_allowed" and not mentioned):
            return False
        reply = {
            "stopped": STOPPED,
            "already_stopping": ALREADY_STOPPING,
            "not_allowed": STOP_NOT_ALLOWED,
        }[outcome]
        await self._reply_quietly(message, reply)
        return True

    async def _reply_quietly(self, message: discord.Message, text: str) -> None:
        try:
            await message.reply(view=notice_card(text), mention_author=False)
        except discord.HTTPException as exc:
            log.warning("turn.stop_typed_reply_failed", message_id=str(message.id), error=str(exc))

    async def _queue_behind_inflight_turn(self, thread_id: int, message: discord.Message) -> None:
        """Queue ``message`` behind the thread's in-flight turn, then mark it ⌛.

        Where messages are recorded it goes to the thread's lease, or stays
        stored when that takes nothing any more, and then nothing is shown.

        The append happens before the first await. The in-flight turn's drain
        loop and ``finally`` can run while this coroutine is suspended in
        ``add_reaction``; a message appended only after the reaction would land
        in ``_pending`` after the last drain, stranded until some later mention
        in the thread. Slack fixed the same ordering as WR-05.

        The reaction is a cosmetic hint, so its failure (missing Add Reactions
        permission, rate limit, a connection error surviving discord.py's
        retry) is logged and swallowed rather than dropping the queued message
        into the prologue error path.
        """
        queue = self._messages.queue
        if queue is None:
            self._queued_reactions[id(message)] = "⌛"
            self._thread_queue.enqueue(thread_id, message)
        elif (
            not isinstance(message.channel, discord.Thread)
            or self._enqueue(message.channel, message) != "added"
        ):
            return
        # Read in the step of the add: a later placement has a marker of its own.
        marker = None if queue is None else self._markers.get(id(message))
        generation = self._processing.generation(thread_id)
        notify = self._processing.should_notify(thread_id)
        # 👀 says the running reply took it (`daimon.core.turn.steering`), files and all.
        tenant_id = (
            derive_tenant_uuid(platform="discord", workspace_id=str(message.guild.id))
            if message.guild is not None
            else None
        )

        async def answer_name() -> str | None:
            if tenant_id is None or isinstance(message, ButtonMessage):
                return None
            from daimon.core.stores.answering import current_answer_name

            channel = message.channel
            roles = event_roles(message.author)
            return await current_answer_name(
                self.runtime.sessionmaker,
                tenant_id=tenant_id,
                platform="discord",
                channel_id=str(
                    channel.parent_id if isinstance(channel, discord.Thread) else channel.id
                ),
                thread_id=str(channel.id) if isinstance(channel, discord.Thread) else None,
                user_id=str(message.author.id),
                default=self.runtime.deployment_default,
                event_role_ids=roles,
            )

        if queue is None:
            steered = await self._processing.offer_for_answer(
                thread_id,
                str(message.author.id),
                message.content,
                str(message.id),
                answer=answer_name,
                load=functools.partial(attached, message) if message.attachments else None,
            )
        else:
            offered = await queue.offer_for_answer(
                thread_id,
                str(message.author.id),
                message.content,
                str(message.id),
                answer=answer_name,
                load=(
                    functools.partial(_in_time, functools.partial(attached, message))
                    if message.attachments
                    else None
                ),
            )
            if offered == "stopping":
                return  # the next process has it, and this one promises nothing more
            steered = offered in ("taken", "offered")
        # 📨 says it joins the next turn, whose ⏳ replaces it; no notice is posted.
        mail = message.guild is not None and await self._message_feature_on(
            message,
            derive_tenant_uuid(platform="discord", workspace_id=str(message.guild.id)),
            "status_reactions",
            per_agent=True,
        )
        emoji = "👀" if steered else QUEUED if mail else "⌛"
        if queue is not None:
            waits = await self._show_marker(message, marker, emoji, promise=not steered)

            def queued() -> bool:
                current = self._processing.is_current(thread_id, generation)
                return current and self._messages.may_act()

            if waits and notify and not mail and not steered and queued():
                with while_wanted(queued):
                    await message.channel.send(QUEUE_NOTICE)
            return
        if id(message) in self._queued_reactions:
            self._queued_reactions[id(message)] = emoji
        try:
            if self._thread_lost(message):
                return  # no reaction in a gone or closed thread; the release finishes the row
            await message.add_reaction(emoji)
        except Exception as exc:
            # best-effort queue marker after the message is already queued; see docstring
            log.warning(
                "mention_queue.reaction_failed",
                thread_id=str(thread_id),
                err_type=type(exc).__name__,
            )
        finally:
            # The drain can finish while add_reaction is still in flight.
            if id(message) not in self._queued_reactions and not self._thread_lost(message):
                await self._remove_mention_reaction(message, emoji)
        if (
            notify
            and not mail
            and not steered
            and not self._thread_lost(message)
            and self._processing.is_current(thread_id, generation)
        ):
            try:
                await message.channel.send(QUEUE_NOTICE)
            except Exception as exc:
                log.warning(
                    "mention_queue.notice_failed",
                    thread_id=str(thread_id),
                    err_type=type(exc).__name__,
                )

    def _thread_lost(self, message: discord.Message) -> bool:
        """Whether `message` sits in a thread that is gone or closed.

        A reaction there fails the same way every other write does, so none is
        issued. A message in the parent channel (the 👀 on a channel mention) is
        not in the lost thread and is still cleared.
        """
        channel = message.channel
        return (
            isinstance(channel, discord.Thread) and self._thread_stops.get(channel.id) is not None
        )

    async def _add_mention_reaction(self, message: discord.Message, emoji: str) -> None:
        """A cosmetic marker on the trigger: its failure is logged, never raised."""
        try:
            if not self._thread_lost(message) and self._messages.may_say():
                with while_wanted(self._messages.may_say):
                    await message.add_reaction(emoji)
        except Exception as exc:
            log.warning("mention.reaction_failed", emoji=emoji, err_type=type(exc).__name__)

    async def _remove_mention_reaction(self, message: discord.Message, emoji: str) -> None:
        if message.guild is None or self.user is None or self._thread_lost(message):
            return
        try:
            await message.remove_reaction(emoji, self.user)
        except Exception as exc:
            log.warning("mention.reaction_clear_failed", emoji=emoji, err_type=type(exc).__name__)

    async def _clear_queued_reactions(self, messages: list[discord.Message]) -> None:
        """Take each message's queue marker off, whether its group ran, was refused or dropped."""
        for message in messages:
            emoji = self._queued_reactions.pop(id(message), "⌛")
            await self._remove_mention_reaction(message, emoji)

    async def _drop_queued(self, messages: list[discord.Message], tenant_id: uuid.UUID) -> None:
        """Give up on messages queued behind a turn whose thread is gone or closed.

        No turn will run them, so their admission rows are finished (startup
        replay must not start them again). Their markers come off where the
        thread still stands; a lost thread takes no reaction call.
        """
        if not messages:
            return
        await self._clear_queued_reactions(messages)
        try:
            await self._finish_admitted_messages(
                tenant_id, tuple(str(m.id) for m in messages), discard_committed=True
            )
        except Exception as exc:  # the rows stay pending; replay finds the thread gone
            log.warning("thread_gone.finish_queued_failed", err_type=type(exc).__name__)
        log.info("thread_gone.queued_dropped", dropped=len(messages))

    async def _release_and_clear(
        self, thread_id: int, tenant_id: uuid.UUID, *, clear_reactions: bool
    ) -> None:
        """Release a thread's turn slot; messages that arrived after the last drain go with it.
        For a process that keeps no record; with one, `_let_go` does this.

        A stopped thread's leftover queue is dropped (admissions finished);
        otherwise the callers' own cleanup stands. The stop is read before the
        release, which forgets it.
        """
        stopped = self._thread_stops.get(thread_id) is not None
        self._release_thread(thread_id)
        if stopped:
            await self._drop_queued(self._pending.pop(thread_id, []), tenant_id)
        elif clear_reactions:
            await self._clear_queued_reactions(self._pending.pop(thread_id, []))

    async def _handle_prologue_failure(
        self,
        message: discord.Message,
        exc: Exception,
        guild_id: str,
        *,
        post_state: ProtectionState,
    ) -> None:
        """Best-effort error render for on_message prologue failures (a backstop).

        Never raises — a failure here would defeat the whole point of the
        boundary it's called from. Mirrors _flip_failed_best_effort's
        try/log-only shape for the send itself. Posts only where the agent may
        post (``post_state``); otherwise the log is all there is.
        """
        log.exception(
            "mention_prologue_failed", guild_id=guild_id, channel_id=str(message.channel.id)
        )
        sentry_sdk.capture_exception(exc)
        if not post_state.may_post:
            return
        rid = generate_request_id()
        try:
            await message.channel.send(view=notice_card(render_error(exc, request_id=rid)))
        except discord.HTTPException:
            log.exception("mention_prologue_error_send_failed", guild_id=guild_id)

    @property
    def _thread_queue(self) -> ThreadQueue[int, discord.Message]:
        return ThreadQueue(self._processing, self._pending, start_turn=self._processing.start_turn)

    @staticmethod
    def _compose_turns(queued: list[discord.Message]) -> list[list[discord.Message]]:
        """One turn for each person, and for each button press and plain "yes" on its own."""
        groups: list[list[discord.Message]] = []
        for author_messages in group_by_author(
            queued, lambda m: m.author.id, separate=lambda m: isinstance(m, ButtonMessage)
        ):
            pending: list[discord.Message] = []
            for queued_message in author_messages:
                if is_affirmative(queued_message.content):
                    if pending:
                        groups.append(pending)
                        pending = []
                    groups.append([queued_message])
                else:
                    pending.append(queued_message)
            if pending:
                groups.append(pending)
        return groups

    async def _drain_pending_mentions(
        self, thread_id: int, guild_id: str, tenant_id: uuid.UUID
    ) -> None:
        draining: dict[int, discord.Message] = {}

        def compose(queued: list[discord.Message]) -> list[list[discord.Message]]:
            draining.update((id(message), message) for message in queued)
            return DaimonBot._compose_turns(queued)

        async def run(messages: list[discord.Message]) -> None:
            # The turn before this one is over; this group's turn registers its own Stop.
            self._typed_stops.release(thread_id)
            if self._thread_stops.get(thread_id) is not None:
                # Checked before every group, so a thread lost mid-drain starts nothing more.
                for message in messages:
                    draining.pop(id(message), None)
                await self._drop_queued(messages, tenant_id)
                return
            try:
                await self._handle_mention(
                    messages[0],
                    guild_id,
                    tenant_id,
                    content_override=compose_queued_content(messages),
                    attachments_override=[a for m in messages for a in m.attachments],
                    admitted_message_ids=tuple(str(m.id) for m in messages),
                    query_messages=tuple(messages),
                )
            finally:
                await self._clear_queued_reactions(messages)
                for message in messages:
                    draining.pop(id(message), None)

        async def taken(messages: list[discord.Message]) -> None:
            await self._drop_queued(messages, tenant_id)

        try:
            await self._thread_queue.drain(
                thread_id, compose=compose, run=run, steered=(lambda m: str(m.id), taken)
            )
        finally:
            # A cancelled/escaping author turn can leave the rest of its popped
            # batch unrun. Those messages must not retain a queue marker either.
            await self._clear_queued_reactions(list(draining.values()))

    async def _handle_mention(
        self,
        message: discord.Message,
        guild_id: str,
        tenant_id: uuid.UUID,
        *,
        content_override: str | None = None,
        created_thread_ids: list[int] | None = None,
        attachments_override: list[discord.Attachment] | None = None,
        admitted_message_ids: tuple[str, ...] = (),
        query_messages: tuple[discord.Message, ...] = (),
        unprompted: bool = False,
        live_typed_mention: bool = False,
        hand: HandOver | None = None,
        in_thread: discord.Thread | None = None,
    ) -> None:
        """Orchestrate thread creation/lookup, session lifecycle, and turn execution.

        When ``content_override`` is provided (drain path for queued mentions),
        it replaces ``message.content`` as the active user query. Facts about the
        person (roles, admin, display name, history permission) come from the newest
        of ``query_messages``; the place, the message id and the reply target still
        come from ``message``.

        ``created_thread_ids``, when provided, receives the id of a bot-created
        thread even if the turn subsequently fails — the return value dies with
        the exception, and the caller (on_message's channel branch) needs the id
        to drain any follow-up mentions queued during the (still-registered)
        turn.

        ``attachments_override``, when provided (drain path), replaces
        ``message.attachments`` wholesale for the turn -- it carries the merged
        attachments from ALL of the queued author's messages, not just
        ``message``'s own.

        ``unprompted`` marks a turn nobody @mentioned (organic thread
        participation) so the context tells the agent it chose to speak.

        ``hand`` carries a recorded turn's messages: each way out of here ends them, hands
        them to the card or says why it left them. ``in_thread`` is the thread such a turn
        runs in, which is not ``message.channel`` for an opening mention that waited there.
        """
        rid = generate_request_id()
        structlog.contextvars.bind_contextvars(rid=rid)
        surface = _TurnFailureSurface(thread=in_thread)
        # Given on only when set: whoever stands in for `_orchestrate` need not know them.
        recorded: _RecordedTurn = {}
        if hand is not None:
            recorded = {"hand": hand, "in_thread": in_thread}
        working = "👀"
        try:
            # Before admit(): resolving seeded agents/environments can take tens
            # of seconds. Queued mentions already have their own hourglass.
            if not unprompted and content_override is None:
                working = await self.working_mark(message, tenant_id)
                await self._add_mention_reaction(message, working)
            await self._orchestrate(
                message,
                guild_id,
                tenant_id,
                content_override=content_override,
                created_thread_ids=created_thread_ids,
                attachments_override=attachments_override,
                admitted_message_ids=admitted_message_ids,
                query_messages=query_messages,
                unprompted=unprompted,
                live_typed_mention=live_typed_mention,
                failure_surface=surface,
                **recorded,
            )
        except MessagesLost:
            log.info("discord.turn.messages_lost", message_id=str(message.id))
        except NotStarted as exc:
            log.info("discord.turn.not_started", message_id=str(message.id), queued=exc.queued)
            if hand is not None:
                hand.left = True
            if exc.queued:
                await self._show_marker(message, self._markers.get(id(message)), "⌛")
        except _ThreadOpenFailed as exc:
            # Already answered in the channel; only record it.
            log.warning(
                "turn.thread_open_failed", error=str(exc), channel_id=str(message.channel.id)
            )
            _capture_turn_error(
                exc.__cause__ or exc, rid=rid, tenant_id=tenant_id, guild_id=guild_id
            )
            if hand is not None:
                failed = notice_card(THREAD_OPEN_FAILED_NOTICE)
                say = functools.partial(
                    self._messages.say, message.channel, message, failed, reply=True
                )
                await self._messages.end(hand.keys, "failed", say)
                hand.settle()
        except (
            DaimonError,
            _anthropic.APIError,
            ProviderError,
            discord.HTTPException,
            SQLAlchemyError,
        ) as exc:
            if isinstance(exc, AdmissionDenied) and exc.reason == "membership_unavailable":
                await self._show_turn_error(
                    message, tenant_id, guild_id, rid, exc, surface=surface, hand=hand
                )
                return
            log_anthropic_overload(
                exc,
                tenant_id=tenant_id,
                path="mention",
                alert_webhook_url=self.runtime.settings.ops.alert_webhook_url,
            )
            log.warning(
                "turn.failed",
                error=str(exc),
                channel_id=str(message.channel.id),
                causes=backend_refusal_causes(exc),
            )
            shown = await self._show_turn_error(
                message, tenant_id, guild_id, rid, exc, surface=surface, hand=hand
            )
            if (
                shown
                and isinstance(exc, AdmissionDenied)
                and surface.private_offer is not None
                and self._messages.may_say()
            ):
                await self._offer_after_refusal(message, exc, surface)
        except Exception as exc:  # mention-turn adapter boundary
            log.exception(
                "turn.failed.unexpected", error=str(exc), channel_id=str(message.channel.id)
            )
            await self._show_turn_error(
                message, tenant_id, guild_id, rid, exc, surface=surface, hand=hand
            )
        finally:
            if hand is None:
                ran_in = (
                    created_thread_ids[0]
                    if created_thread_ids
                    else message.channel.id
                    if isinstance(message.channel, discord.Thread)
                    else None
                )
            else:
                ran_in = None if hand.thread is None or hand.left else hand.thread.id
                self._check_settled(hand, message)
            await self._retire_gone_thread(tenant_id, ran_in)
            await self._finish_admitted_messages(
                tenant_id,
                admitted_message_ids or (str(message.id),),
                discard_committed=bool(admitted_message_ids),
            )
            # One slot per turn: a follow-up drained after this re-enters
            # admission instead of keeping the slot (wait_for_slot).
            release_turn_slot()
            structlog.contextvars.unbind_contextvars("rid")
            # With status reactions the turn's card has put ✅ in its place, or no turn ran.
            if not unprompted and content_override is None:
                await self._remove_mention_reaction(message, working)

    def _check_settled(self, hand: HandOver, message: discord.Message) -> None:
        """Every way out of a turn says what became of its messages; one that did not is a
        bug. They are let go of, and the pass tells their sender."""
        if hand.settled or hand.lost or hand.left:
            return
        task = asyncio.current_task()
        if task is not None and task.cancelling():
            return  # the thread's lease ends them, or the next process
        log.error("discord.turn.unsettled", message_id=str(message.id), stage=hand.stage)
        hand.settle()

    async def _show_turn_error(
        self,
        message: discord.Message,
        tenant_id: uuid.UUID,
        guild_id: str,
        rid: str,
        exc: Exception,
        *,
        surface: _TurnFailureSurface,
        hand: HandOver | None,
    ) -> bool:
        """Show a failed turn's error, and end its messages when no card has them yet.

        False when somebody else has the messages: then nothing was said, and the caller
        adds nothing. An error after the card is up goes onto that card, which is the ending.
        """
        if hand is None:
            await self._render_turn_error(message, tenant_id, guild_id, rid, exc, surface=surface)
            return True
        if hand.stage == "carded":
            if not self.may_show_failure():
                return False
            with while_wanted(self.may_show_failure):
                await self._render_turn_error(
                    message, tenant_id, guild_id, rid, exc, surface=surface
                )
            return True
        if self._messages.closing:
            log.info("discord.turn.left_at_close", message_id=str(message.id), stage=hand.stage)
            hand.settle()
            return False
        thread = hand.thread
        # A failure that is itself the thread's loss counts like one a notice met.
        if thread is not None and (stop := stop_reason_of(exc)) is not None:
            self._thread_stops.signal(thread.id, reason=stop[0], code=stop[1], phase="failure")
        place: discord.abc.Messageable = thread if thread is not None else message.channel
        text = self._turn_error_text(exc, rid=rid, tenant_id=tenant_id, guild_id=guild_id)

        async def say(kind: Literal["failed", "uncertain"] = "failed") -> bool:
            words = UNSURE_NOTICE if kind == "uncertain" else text
            return await self._messages.say(place, message, notice_card(words))

        if hand.stage != "before":
            work = self._messages.fail_live(hand, say)
            hand.settle()  # the work has tokens of its own
            await asyncio.shield(work)
            return True
        if thread is not None and self._thread_stops.get(thread.id) is not None:
            ended = await self._messages.end(hand.keys, "refused", None)
        elif isinstance(exc, AdmissionDenied) and exc.reason == "membership_unavailable":
            ended = await self._messages.end(hand.keys, "refused", say)
        else:
            ended = await self._messages.end(hand.keys, "failed", say)
        hand.settle()
        return ended

    def _turn_error_text(
        self, exc: Exception, *, rid: str, tenant_id: uuid.UUID, guild_id: str
    ) -> str:
        if isinstance(exc, AdmissionDenied) and exc.reason == "membership_unavailable":
            return admission_refusal_message(exc.reason, self.runtime.settings)
        _capture_turn_error(exc, rid=rid, tenant_id=tenant_id, guild_id=guild_id)
        return render_error(exc, request_id=rid)

    async def _refuse_turn(
        self,
        hand: HandOver | None,
        message: discord.Message,
        target: discord.abc.Messageable,
        text: str | None,
    ) -> bool:
        """Answer a turn that admission turned away; None when nothing may be posted. False
        when this process did not end its messages: then nothing more may be shown either."""
        if hand is None:
            if text is not None:
                await target.send(view=notice_card(text))
            return True
        say = None
        if text is not None:
            say = functools.partial(self._messages.say, target, message, notice_card(text))
        ended = await self._messages.end(hand.keys, "refused", say)
        hand.settle()
        return ended and self._messages.owns()

    async def _offer_after_refusal(
        self, message: discord.Message, exc: AdmissionDenied, surface: _TurnFailureSurface
    ) -> None:
        """After gate A refused this turn's answer, the Private answer offer follows it."""
        from daimon.adapters.discord.private_answer import show_private_offer

        offer = surface.private_offer
        refused = exc.detail == AUDIENCE_CONTAINED or (
            surface.audience_refused is not None and surface.audience_refused()
        )
        if offer is None or not refused:
            return
        thread = surface.thread
        if thread is not None and self._thread_stops.get(thread.id) is not None:
            return
        target: discord.abc.Messageable = thread if thread is not None else message.channel
        transport = DiscordPostTransport(self, target, name="Daimon", avatar_url=None, builtin=True)

        async def send(card: discord.ui.LayoutView) -> object:
            if isinstance(target, discord.Thread):
                return await safe_thread_send(
                    target, view=card, transport=transport, before_retry=self._still_may_say
                )
            return await transport.send(view=card)

        with self._while_may_say():
            await show_private_offer(
                self,
                replace(offer, thread_id=str(thread.id) if thread is not None else None),
                send=send,
                refused=True,
            )

    def may_show_failure(self) -> bool:
        """Whether a card may be turned into a failure. Whoever takes the card over shows its
        answer if there is one: no late failure of a process that lost it may overwrite that."""
        return self._messages.may_say()

    async def _still_may_say(self) -> bool:
        return self._messages.may_say()

    @contextlib.contextmanager
    def _while_may_say(self) -> Iterator[None]:
        """Every send of a `DiscordPostTransport` in here asks `may_say` in the step before, and
        every request again that discord.py repeats by itself."""
        if self._messages.queue is None:
            yield
            return

        async def check() -> None:
            if not self._messages.may_say():
                raise discord.ClientException("this process may no longer post")

        with (
            output_authorization(OutputAuthorization(check)),
            while_wanted(self._messages.may_say),
        ):
            yield

    async def _offer_after_answer(
        self,
        surface: _TurnFailureSurface,
        *,
        thread: discord.Thread,
        answered: bool,
        send: Callable[..., Awaitable[object]],
    ) -> None:
        """The Private answer offer under an answer in a contained room, or after a
        refusal gate A kept from raising."""
        from daimon.adapters.discord.private_answer import show_private_offer

        offer = surface.private_offer
        refused = surface.audience_refused is not None and surface.audience_refused()
        if offer is None or not (answered or refused):
            return
        offer = replace(offer, thread_id=str(thread.id))
        if refused:
            transport = DiscordPostTransport(
                self, thread, name="Daimon", avatar_url=None, builtin=True
            )

            async def post(card: discord.ui.LayoutView) -> object:
                return await safe_thread_send(
                    thread, view=card, transport=transport, before_retry=self._still_may_say
                )
        else:

            async def post(card: discord.ui.LayoutView) -> object:
                return await send(view=card)

        with self._while_may_say():
            await show_private_offer(self, offer, send=post, refused=refused and not answered)

    async def _render_turn_error(
        self,
        message: discord.Message,
        tenant_id: uuid.UUID,
        guild_id: str,
        rid: str,
        exc: Exception,
        *,
        surface: _TurnFailureSurface | None = None,
    ) -> None:
        """Sentry-tag + post a rendered error for a turn failure caught in _handle_mention.

        The error goes where the turn was: onto its status card while that is
        still up, else into its thread, and into the mention's channel only when
        no thread was opened. Never raises: a failed error post is logged, so
        nothing escapes `_handle_mention` into the prologue handler, which would
        post into the parent channel for a thread that no longer exists.

        A thread that is gone or closed gets no error anywhere: there is nobody
        to read it, and the parent channel must not be told about it.
        """
        thread = surface.thread if surface is not None else None
        if thread is not None:
            # A failure that is itself the thread's loss (a write outside the
            # turn's transport) counts the same as one the transport saw.
            if (stop := stop_reason_of(exc)) is not None:
                self._thread_stops.signal(thread.id, reason=stop[0], code=stop[1], phase="failure")
            if self._thread_stops.get(thread.id) is not None:
                log.info("turn.error_not_posted", reason="thread_stopped", thread_id=thread.id)
                return
        try:
            error_text = self._turn_error_text(exc, rid=rid, tenant_id=tenant_id, guild_id=guild_id)
            if surface is not None and surface.end_card is not None:
                try:
                    await surface.end_card(error_text)
                    return
                except Exception as card_exc:  # the card is best effort; the post below is not
                    log.warning("turn.error_card_failed", error_type=type(card_exc).__name__)
                    if (stop := stop_reason_of(card_exc)) is not None and thread is not None:
                        self._thread_stops.signal(
                            thread.id, reason=stop[0], code=stop[1], phase="failure"
                        )
                    if thread is not None and self._thread_stops.get(thread.id) is not None:
                        return  # the card write found the thread lost: say nothing anywhere
            target: discord.abc.Messageable = thread if thread is not None else message.channel
            transport = DiscordPostTransport(
                self,
                target,
                name="Daimon",
                avatar_url=None,
                builtin=True,
            )
            if isinstance(target, discord.Thread):
                await safe_thread_send(target, view=notice_card(error_text), transport=transport)
            else:
                await transport.send(view=notice_card(error_text))
        except Exception as post_exc:  # the error post is the last resort; never raise from it
            if thread is not None and (stop := stop_reason_of(post_exc, write="send")) is not None:
                self._thread_stops.signal(thread.id, reason=stop[0], code=stop[1], phase="failure")
            log.warning(
                "turn.error_post_failed",
                error_type=type(post_exc).__name__,
                thread_id=thread.id if thread is not None else None,
            )

    async def _dispatch_continuations(
        self, *, tenant_id: uuid.UUID, thread: discord.Thread, guild_id: str
    ) -> None:
        """Claim and run any pending continuations for `thread`, guard already held.

        Callers must already own this thread's `_processing` slot. The
        turn-completion path does (`on_message` holds it for the whole turn);
        anything outside a turn goes through
        `dispatch_continuations_in_thread`, which takes the guard first.
        """
        if self.draining:
            return
        await dispatch_pending_continuations(
            self.runtime.sessionmaker,
            self.runtime.anthropic,
            tenant_id=tenant_id,
            thread=thread,
            run_follow_up=lambda row, decision: self._run_continuation_turn(
                row, decision, thread=thread, tenant_id=tenant_id, guild_id=guild_id
            ),
            may_post=lambda: self._may_post_in(tenant_id=tenant_id, channel=thread),
            client=self,
            public_base_url=self.runtime.settings.mcp.app_root_url,
            identity_enabled=identity_enabled_for(self.runtime.settings, "discord", guild_id),
            default_agent_name=self.runtime.deployment_default.agent_name,
        )

    async def _may_post_in(self, *, tenant_id: uuid.UUID, channel: object) -> bool:
        """The access policy's may-post decision for a channel or thread."""
        state = await _channel_protection_state(
            self.runtime.sessionmaker, tenant_id=tenant_id, channel=channel
        )
        return state.may_post

    async def dispatch_continuations_in_thread(
        self, *, tenant_id: uuid.UUID, thread: discord.Thread, guild_id: str
    ) -> None:
        await self._wait_for_orphan_recovery()
        if self._messages.queue is not None:
            await self._dispatch_leased(tenant_id=tenant_id, thread=thread, guild_id=guild_id)
            return
        if not claim_dispatch(
            self._processing,
            thread.id,
            self._deferred_dispatch,
            thread.id,
            (tenant_id, thread, guild_id),
        ):
            return
        self._thread_stops.claim(thread.id)
        self._track_processing_task(thread.id)
        try:
            await dispatch_and_drain(
                lambda: self._dispatch_continuations(
                    tenant_id=tenant_id, thread=thread, guild_id=guild_id
                ),
                lambda: self._drain_pending_mentions(thread.id, guild_id, tenant_id),
                drain_on_error=True,
            )
        finally:
            await self._release_and_clear(thread.id, tenant_id, clear_reactions=False)

    async def _dispatch_leased(
        self, *, tenant_id: uuid.UUID, thread: discord.Thread, guild_id: str
    ) -> None:
        """`dispatch_continuations_in_thread` where the thread's messages have a lease."""
        if thread.id in self._processing:
            self._deferred_dispatch[thread.id] = (tenant_id, thread, guild_id)
            return
        if (lease := self._claim_thread(thread)) is None:
            return  # the pending rows wait for the next process
        try:
            await dispatch_and_drain(
                lambda: self._dispatch_continuations(
                    tenant_id=tenant_id, thread=thread, guild_id=guild_id
                ),
                lambda: self._drain_lease(lease, thread, guild_id, tenant_id),
                drain_on_error=True,
            )
        finally:
            self._let_go(lease, thread)

    async def turn_model_marks(
        self, admission: Admission, *, tenant_id: uuid.UUID, thread_id: int | str
    ) -> tuple[str, ...]:
        """The model and effort emoji for a prompted turn's trigger message, when the setting
        is on and they differ from the pair last shown in this thread."""
        if not admission.shown("model_reactions", "discord"):
            return ()
        model_id, effort = turn_model(admission)
        marks = model_marks(model_id, effort)
        if not marks:
            return ()
        async with self.runtime.sessionmaker() as session:
            shown = await last_model_marks(
                session, tenant_id=tenant_id, platform="discord", thread_id=str(thread_id)
            )
        return () if shown == marks else marks

    async def _thread_started_from(self, message: discord.Message) -> discord.Thread | None:
        """The thread already opened on `message` (it shares the message's id), if any."""
        try:
            found = await self._channel_by_id(message.id)
        except discord.NotFound:
            return None
        # On any failure to reach Discord the caller still shows the usual notice.
        except discord.HTTPException as exc:
            log.warning("discord.thread_lookup_failed", message_id=message.id, status=exc.status)
            return None
        except (aiohttp.ClientError, TimeoutError, OSError) as exc:
            log.warning(
                "discord.thread_lookup_failed",
                message_id=message.id,
                error_type=type(exc).__name__,
            )
            return None
        if isinstance(found, discord.Thread) and found.parent_id == message.channel.id:
            return found
        return None

    async def _channel_by_id(self, channel_id: int) -> object:
        """Cached channel, else a REST fetch (raises NotFound/Forbidden)."""
        return self.get_channel(channel_id) or await self.fetch_channel(channel_id)

    async def _post_github_request_expiry(self, request: AccessRequest) -> bool:
        if request.thread_id.startswith(DM_SCOPE_PREFIX):
            return await show_expired(self, self.runtime, request)
        try:
            channel = await self._channel_by_id(int(request.thread_id))
            if not isinstance(channel, discord.abc.Messageable):
                return True
            await channel.send(
                view=notice_card("Stopped waiting for GitHub access. Ask again any time."),
                allowed_mentions=discord.AllowedMentions.none(),
            )
            return True
        except (discord.NotFound, discord.Forbidden, ValueError):
            return True
        except discord.HTTPException:
            return False

    async def _send_connect_notice(self, notice: ConnectNotice) -> bool:
        from daimon.core.stores.tenants import get_tenant

        async with self.runtime.sessionmaker() as session:
            tenant = await get_tenant(session, notice.tenant_id)
        if tenant is None:
            return True
        try:
            if (
                notice.encrypted_origin_followup is not None
                and notice.origin_followup_expires_at is not None
                and datetime.now(UTC) < notice.origin_followup_expires_at
            ):
                credentials = build_multifernet(
                    tuple(key.get_secret_value() for key in self.runtime.settings.crypto.keys)
                )
                application_id, interaction_token = decrypt_token(
                    credentials, notice.encrypted_origin_followup
                ).split(":", 1)
                body = card_message_body(notice.text)
                body["flags"] |= 64  # only the person who connected sees it
                body["allowed_mentions"] = {"parse": []}
                async with (
                    aiohttp.ClientSession() as client,
                    client.post(
                        f"https://discord.com/api/v10/webhooks/{application_id}/{interaction_token}",
                        json=body,
                        timeout=aiohttp.ClientTimeout(total=10),
                    ) as response,
                ):
                    if response.status < 300:
                        return True
                    if response.status == 429:
                        return False
                    if response.status >= 500:
                        return False
            if (notice.origin_thread_id or "").startswith(DM_SCOPE_PREFIX):
                await show_connected(self, self.runtime, tenant, notice)
                return True
            # Only the person who connected hears about it, privately. Nobody else in
            # the channel needs a follow-up message.
            return True
        except aiohttp.ClientError:
            return False
        except (discord.NotFound, discord.Forbidden, ValueError, LookupError):
            return True
        except discord.HTTPException:
            return False

    async def _poll_watch_import_notices(self) -> None:
        from daimon.adapters.discord.budget_notice import send_watch_notice

        async def deliver(
            watch: WatchRow, workspace_id: str, text: str, /, *, attempt: NoticeAttempt
        ) -> SentNotice | Unclear | Refused | bool:
            sent = await send_watch_notice(
                self.runtime,
                self.open_member_dm,
                self.is_closed,
                bot_user_id=self.user.id if self.user else None,
                tenant_id=watch.tenant_id,
                workspace_id=workspace_id,
                recipient_id=watch.owner_external_id,
                text=text,
                attempt=attempt,
            )
            return sent if sent is not None else False

        await poll_watch_notices(
            self.runtime.sessionmaker,
            deliver=deliver,
            server_of=lambda workspace_id: server_name(self, workspace_id),
        )

    async def member_reads_channel(self, guild_id: int, channel_id: int, user_id: int) -> bool:
        """Whether a member may view `channel_id` and read its history (a lead's sales channel)."""
        guild = self.get_guild(guild_id) or await self.fetch_guild(guild_id)
        member = guild.get_member(user_id) or await guild.fetch_member(user_id)
        channel = guild.get_channel(channel_id) or await self.fetch_channel(channel_id)
        if not isinstance(channel, discord.abc.GuildChannel):
            return False
        allowed = channel.permissions_for(member)
        return allowed.view_channel and allowed.read_message_history

    def _card_rounds(self) -> Callable[[], Awaitable[int]]:
        """One round of the workflow cards and, where connections are set up, of the
        connection requests."""
        links = web_at(self.runtime, self._channel_by_id)
        send = card_sender(self.runtime.sessionmaker, self.open_member_dm, client=self)
        workflows = chat_cards.follower(
            self.runtime.sessionmaker,
            self.runtime.settings,
            platform="discord",
            links=links,
            send=send,
            edit=lambda tenant_id, place, card: card_editor(
                self._channel_by_id, place, card, client=self, tenant_id=tenant_id
            ),
        )
        if self.runtime.connections is None:
            return workflows
        return connection_chat_cards.follower(
            lambda: self.runtime.connections,
            self.runtime.settings,
            platform="discord",
            send=send,
            workflow_round=workflows,
        )

    async def _human_member_present(self, guild_id: int, user_id: int) -> bool:
        guild = self.get_guild(guild_id) or await self.fetch_guild(guild_id)
        member = await guild.fetch_member(user_id)
        return not member.bot

    async def open_member_dm(self, guild_id: int, user_id: int) -> discord.abc.Messageable:
        """A DM with a human member of `guild_id` (routine delivery fallback).

        Same membership rule as the direct-message tool: the recipient must be
        a current, non-bot member of the tenant's guild.
        """
        guild = self.get_guild(guild_id) or await self.fetch_guild(guild_id)
        member = guild.get_member(user_id) or await guild.fetch_member(user_id)
        if member.bot:
            raise LookupError("the routine's creator is not a human member")
        return await member.create_dm()

    async def _open_wake_thread(self, wake: WakeThread) -> bool:
        """The wake poller's hook: dispatch a thread's due wakes, spawned.

        Goes through `dispatch_continuations_in_thread`, so a wake takes the
        same per-thread guard and the same admit -> bind -> run path as any
        continuation. A thread Discord says is gone or forbidden has its wakes
        settled, unless `bot_access_wait` is on and the bot is only missing access.
        That, and any other failure, returns False and the poller pushes the thread
        back. While draining, the rows are left for the next process.
        """
        if self.draining:
            return True
        tenant = await get_tenant_liveness(self.runtime.sessionmaker, wake.tenant_id)
        if tenant is None or tenant.archived_at is not None:
            # Archived, whatever the scope (thread, private chat or channel): no new post. The
            # rows are pushed back, not offered every poll, and run if the server comes back
            # (as on Slack and Teams).
            return False
        from daimon.core.continuity.timers import timer_dispatch_scope

        scope = timer_dispatch_scope(wake.platform, wake.thread_id)
        if scope == "dm":
            self._spawn(self._go_on_in_private(wake))
            return await self._open_scope_timers(wake)
        if scope == "channel":
            return await self._open_scope_timers(wake, run_timer=self._run_channel_timer)
        try:
            thread_id = int(wake.thread_id)
        except ValueError:
            # A scope that names no Discord channel can never open: settle, do not retry.
            await skip_thread_wakes(
                self.runtime.sessionmaker,
                thread=wake,
                reason="thread_unavailable",
                now=datetime.now(UTC),
            )
            return True
        try:
            channel = self.get_channel(thread_id) or await self.fetch_channel(thread_id)
        except (discord.NotFound, discord.Forbidden) as exc:
            channel = None
            if (
                isinstance(exc, discord.Forbidden)
                and is_missing_access(exc.status, exc.code)
                and await bot_access_wait_on(
                    self.runtime.sessionmaker, tenant_id=wake.tenant_id, platform="discord"
                )
            ):
                # The bot cannot see it yet: keep the wakes and look again, as for any thread
                # that could not be opened.
                log.info("wake.bot_access_unavailable", thread_id=wake.thread_id)
                return False
        except discord.HTTPException as exc:
            log.warning("wake.thread_fetch_failed", thread_id=wake.thread_id, error=str(exc))
            return False
        if not isinstance(channel, discord.Thread):
            await skip_thread_wakes(
                self.runtime.sessionmaker,
                thread=wake,
                reason="thread_unavailable",
                now=datetime.now(UTC),
            )
            return True
        self._spawn(
            self.dispatch_continuations_in_thread(
                tenant_id=wake.tenant_id, thread=channel, guild_id=str(channel.guild.id)
            )
        )
        return True

    async def _go_on_in_private(self, wake: WakeThread) -> None:
        """Run what is queued for a private chat, but for its timers (`_open_scope_timers`)."""
        from daimon.adapters.discord.commands.direct_messages import DirectMessageCog

        cog = self.get_cog("DirectMessageCog")
        if not isinstance(cog, DirectMessageCog):
            return

        async def tell(row: TaskContinuationRow, text: str) -> None:
            user_id = int(row.requester_external_user_id)
            user = self.get_user(user_id) or await self.fetch_user(user_id)
            tenant = await get_tenant_liveness(self.runtime.sessionmaker, row.tenant_id)
            server = server_name(self, tenant.external_id) if tenant is not None else None
            await user.send(
                view=notice_card(with_server(text, server)),
                allowed_mentions=discord.AllowedMentions.none(),
            )

        async def run_turn(row: TaskContinuationRow, chat: DirectMessageRow, seed: str) -> None:
            if row.reason == "github_access_ready":
                await as_notice(
                    lambda: show_ready(self, self.runtime, row.idempotency_key),
                    call="discord.ready_card",
                )
            confirmed = row.reason == "confirmed_call"
            async with send_prefix(
                self._confirmed_call_prefix(row.tenant_id, row) if confirmed else None
            ):
                await cog.go_on(row, chat, seed)

        await dispatch_private_continuations(
            self.runtime.sessionmaker,
            self.runtime.anthropic,
            tenant_id=wake.tenant_id,
            platform="discord",
            scope_id=wake.thread_id,
            run_turn=run_turn,
            sent_at=lambda i: discord.utils.snowflake_time(int(i)) if i.isdigit() else None,
            tell=tell,
            dispatch_errors=(discord.HTTPException, SQLAlchemyError, MAResolverMissError),
            reasons=PRIVATE_REASONS,
        )

    async def _open_scope_timers(
        self, wake: WakeThread, *, run_timer: RunScopeTimer | None = None
    ) -> bool:
        """Dispatch the due timers of a private DM or channel scope, each in its own task."""
        from daimon.core.continuity.scope_timers import dispatch_scope_timer
        from daimon.core.continuity.wakes import (
            claim_wake,
            list_dispatchable_wakes,
            settle_wake,
        )

        rows = await list_dispatchable_wakes(
            self.runtime.sessionmaker,
            tenant_id=wake.tenant_id,
            platform=wake.platform,
            thread_id=wake.thread_id,
            now=datetime.now(UTC),
        )
        for row in rows:
            if row.reason in PRIVATE_REASONS and row.thread_id.startswith(DM_SCOPE_PREFIX):
                continue  # `_go_on_in_private` runs it.
            if row.reason != "timer":
                # Nothing else runs in a channel's scope; never leave one listed forever.
                claim = await claim_wake(
                    self.runtime.sessionmaker,
                    idempotency_key=row.idempotency_key,
                    now=datetime.now(UTC),
                )
                if claim is not None:
                    await settle_wake(
                        self.runtime.sessionmaker,
                        claim,
                        status="skipped",
                        now=datetime.now(UTC),
                        skip_reason="thread_unavailable",
                        row=row,
                    )
                continue
            self._spawn(
                dispatch_scope_timer(
                    self.runtime.sessionmaker,
                    row,
                    run_timer=run_timer or self._run_dm_timer,
                    dispatch_errors=(discord.HTTPException,),
                )
            )
        return True

    async def _run_channel_timer(self, row: TaskContinuationRow, seed: str) -> None:
        """Run one started timer as an unattended turn of its owner and post it in the channel."""
        from daimon.adapters.discord.timer_delivery import (
            ChannelAccess,
            deliver_channel_timer,
            require_channel_timer_access,
        )
        from daimon.core.direct_messages import DirectMessageAccessRevoked, run_channel_timer

        async def check_access() -> ChannelAccess:
            return await require_channel_timer_access(self.runtime.sessionmaker, row, self)

        async def run_turn(access: ChannelAccess) -> str:
            member = access.member
            role = (
                Role.ADMIN
                if is_member_guild_admin(member, guild_owner_id=member.guild.owner_id)
                else Role.USER
            )
            async with self.runtime.sessionmaker() as session:
                standing = await requester_standing(
                    session,
                    tenant_id=row.tenant_id,
                    user_id=row.requester_external_user_id,
                    channel_id=row.parent_channel_id,
                    event_role_ids=member_role_ids(member),
                    resolver=self.membership_resolver,
                )
            try:
                reply = await run_channel_timer(
                    self.runtime.turn_deps,
                    row,
                    prompt=seed,
                    role=role,
                    role_ids=tuple(member_role_ids(member)),
                    category_id=access.category_id,
                    requester_org=standing,
                )
            except DirectMessageAccessRevoked as error:
                log.info("timer.refused", place="channel", reason=error.reason)
                raise AdmissionDenied(reason="invoker_not_allowed") from None
            return reply.text

        await deliver_channel_timer(
            row,
            check_access=check_access,
            run_turn=run_turn,
            channel_for=self.get_partial_messageable,
        )

    async def _run_dm_timer(self, row: TaskContinuationRow, seed: str) -> None:
        """Run one started timer as a private DM turn of its owner and DM the reply."""
        from daimon.adapters.discord.timer_delivery import deliver_dm_timer
        from daimon.core.direct_messages import (
            DirectMessageAccessRevoked,
            DirectMessageClaimLost,
            run_dm_timer,
        )

        async def run_turn() -> str:
            async with self.runtime.sessionmaker() as session:
                standing = await requester_standing(
                    session,
                    tenant_id=row.tenant_id,
                    user_id=row.requester_external_user_id,
                    is_dm=True,
                    resolver=self.membership_resolver,
                )
            try:
                reply = await run_dm_timer(
                    self.runtime.turn_deps, row, prompt=seed, requester_org=standing
                )
            except DirectMessageAccessRevoked as error:
                log.info("timer.refused", place="dm", reason=error.reason)
                raise AdmissionDenied(reason="invoker_not_allowed") from None
            except DirectMessageClaimLost:
                # The owner's DM fence dropped mid-turn: offer the timer again.
                raise DeliveryRetry from None
            return reply.text

        await deliver_dm_timer(
            self.runtime.sessionmaker,
            row,
            run_turn=run_turn,
            open_dm=self.open_member_dm,
            member_present=self._human_member_present,
            dm_policy=lambda tenant_id: env_dm_policy(
                self.runtime.settings.direct_message_policies, tenant_id
            ),
            membership_resolver=self.membership_resolver,
            server_of=lambda guild_id: server_name(self, guild_id),
        )

    async def _open_watch_report(self, row: TaskContinuationRow) -> None:
        """The report poller's hook: dispatch one watch report in its own task."""
        if self.draining:
            return
        from daimon.core.continuity.watch_reports import dispatch_watch_report

        self._spawn(
            dispatch_watch_report(
                self.runtime.sessionmaker,
                row,
                run_report=self._run_watch_report,
                dispatch_errors=(discord.HTTPException,),
            )
        )

    def _watch_report_dm_opener(self, owner: str) -> Callable[[], Awaitable[str]] | None:
        """How a DM watch report opens its owner's DM before its turn, sending nothing, when
        any server is signed (`needs_signing_key`); None otherwise."""
        settings = self.runtime.settings
        if settings.discord is None or not settings.mcp_identity.needs_signing_key:
            return None
        from daimon.core.discord_membership import open_discord_dm

        return functools.partial(
            open_discord_dm, settings.discord.bot_token.get_secret_value(), owner
        )

    async def _run_watch_report(self, row: TaskContinuationRow, seed: str) -> None:
        """Run one started watch report into the owner's DM or a new thread."""
        from daimon.adapters.discord.watch_delivery import (
            FinishedReport,
            deliver_dm_report,
            open_report_thread,
        )
        from daimon.core.continuity.watch_turn import watch_delivery_scope
        from daimon.core.direct_messages import (
            DirectMessageAccessRevoked,
            dm_watch_source,
            run_dm_watch,
        )
        from daimon.core.stores.watches import get_firing, get_watch
        from daimon.core.turn.admission import DmSource

        async with self.runtime.sessionmaker() as db:
            firing = await get_firing(db, row.idempotency_key)
            watch = None if firing is None else await get_watch(db, firing.watch_id)
        if firing is None or watch is None:
            raise AdmissionDenied(reason="runs_elsewhere")
        if watch_delivery_scope(watch) == "dm":

            async def refuse_dm_report(error: DirectMessageAccessRevoked) -> NoReturn:
                log.info("watch_report.dm_refused", reason=error.reason)
                if error.reason in ("dm_disabled", "source_sealed", "dm_gone"):
                    raise await pause_for_lost_access(
                        self.runtime.sessionmaker,
                        row,
                        "Watch paused: it can no longer report in your DMs.",
                    ) from None
                raise AdmissionDenied(reason="invoker_not_allowed") from None

            async def run_turn(current: WatchRow) -> FinishedReport:
                async with self.runtime.sessionmaker() as session:
                    standing = await requester_standing(
                        session,
                        tenant_id=row.tenant_id,
                        user_id=current.owner_external_id,
                        is_dm=True,
                        resolver=self.membership_resolver,
                    )
                try:
                    if current.thread_id.startswith(DM_SCOPE_PREFIX):
                        # Made in a DM: the rules of the conversation it was made in.
                        source, budget = await dm_watch_source(
                            self.runtime.turn_deps,
                            tenant_id=row.tenant_id,
                            scope_id=current.thread_id,
                            owner=current.owner_external_id,
                        )
                    else:
                        source = DmSource(
                            channel_id=current.parent_channel_id, thread_id=current.thread_id
                        )
                        budget = current.parent_channel_id
                    reply = await run_dm_watch(
                        self.runtime.turn_deps,
                        row,
                        requester_org=standing,
                        owner_user_id=current.owner_external_id,
                        prompt=seed,
                        source=source,
                        budget_channel_id=budget,
                        open_dm=self._watch_report_dm_opener(current.owner_external_id),
                    )
                except DirectMessageAccessRevoked as error:
                    await refuse_dm_report(error)

                async def may_leave() -> None:
                    try:
                        await reply.may_leave()
                    except DirectMessageAccessRevoked as error:
                        await refuse_dm_report(error)

                return FinishedReport(reply.text, may_leave)

            await deliver_dm_report(
                self.runtime.sessionmaker,
                row,
                run_turn=run_turn,
                open_dm=self.open_member_dm,
                member_present=self._human_member_present,
                dm_policy=lambda tenant_id: env_dm_policy(
                    self.runtime.settings.direct_message_policies, tenant_id
                ),
                membership_resolver=self.membership_resolver,
                server_of=lambda guild_id: server_name(self, guild_id),
            )
            return
        if watch_delivery_scope(watch) != "new_thread":
            raise AdmissionDenied(reason="runs_elsewhere")
        thread = await open_report_thread(self.runtime.sessionmaker, row, client=self)
        lease = None if self._messages.queue is None else self._claim_thread(thread)
        if lease is None and (thread.id in self._processing or self._messages.queue is not None):
            # Someone is already talking in it; the report waits for that turn.
            raise SessionBusyError(
                pending_reasons=("watch_report",),
                retry_after=datetime.now(UTC) + timedelta(seconds=30),
            )
        if lease is None:
            self._processing.add(thread.id)
            self._thread_stops.claim(thread.id)
            self._track_processing_task(thread.id)
        try:
            # The normal continuation path, in the thread this firing made.
            await self._run_continuation_turn(
                row.model_copy(update={"thread_id": str(thread.id)}),
                ContinuationDecision(action="dispatch", seed_user_message=seed),
                thread=thread,
                tenant_id=row.tenant_id,
                guild_id=str(thread.guild.id),
            )
        finally:
            if lease is not None:
                self._let_go(lease, thread, resume=True)
            else:
                await self._release_and_clear(thread.id, row.tenant_id, clear_reactions=False)

    def _release_thread(self, thread_id: int) -> None:
        self._processing_tasks.pop(thread_id, None)
        self._thread_stops.release(thread_id)
        self._typed_stops.release(thread_id)

        def resume(_key: int, request: tuple[uuid.UUID, discord.Thread, str]) -> None:
            tenant_id, thread, guild_id = request
            self._spawn(
                self.dispatch_continuations_in_thread(
                    tenant_id=tenant_id,
                    thread=thread,
                    guild_id=guild_id,
                )
            )

        release_thread(
            self._processing,
            thread_id,
            self._deferred_dispatch,
            dispatch_keys=lambda: [thread_id],
            draining=self.draining,
            resume=resume,
        )

    async def _run_continuation_turn(
        self,
        row: TaskContinuationRow,
        decision: ContinuationDecision,
        *,
        thread: discord.Thread,
        tenant_id: uuid.UUID,
        guild_id: str,
    ) -> None:
        surface = _TurnFailureSurface(thread=thread)
        try:
            with observe_turn(
                self.runtime.sessionmaker,
                tenant_id=tenant_id,
                platform="discord",
                channel_id=str(thread.parent_id),
                thread_id=str(thread.id),
                origin="handoff",
            ):
                async with contextlib.AsyncExitStack() as origins:
                    return await self._run_continuation_turn_observed(
                        row,
                        decision,
                        thread=thread,
                        tenant_id=tenant_id,
                        guild_id=guild_id,
                        surface=surface,
                        origins=origins,
                    )
        except Exception as exc:
            if isinstance(exc, _anthropic.APIError):
                log_anthropic_overload(
                    exc,
                    tenant_id=tenant_id,
                    path="continuation",
                    alert_webhook_url=self.runtime.settings.ops.alert_webhook_url,
                )
            # The dispatcher settles the row; the card this turn posted is ours to end.
            await self._end_continuation_card(row, exc, surface)
            raise

    async def _end_continuation_card(
        self, row: TaskContinuationRow, exc: Exception, surface: _TurnFailureSurface
    ) -> None:
        """Turn a failed continuation's still-pending card into plain copy; never raises."""

        membership_refusal = (
            exc
            if isinstance(exc, AdmissionDenied) and exc.reason == "membership_unavailable"
            else None
        )
        if membership_refusal is not None and not membership_refusal.send_attempted:
            if surface.discard_card_for_retry is not None:
                try:
                    await surface.discard_card_for_retry()
                except Exception as card_exc:
                    log.warning(
                        "continuation.retry_card_cleanup_failed", error_type=type(card_exc).__name__
                    )
            return
        if surface.end_card is None or (
            surface.thread is not None and self._thread_stops.get(surface.thread.id) is not None
        ):
            return
        text = (
            admission_refusal_message(membership_refusal.reason, self.runtime.settings)
            if membership_refusal is not None
            else render_error(exc, request_id=bound_request_id())
        )
        try:
            await surface.end_card(text)
        except Exception as card_exc:  # best effort: the row is settled either way
            log.warning("continuation.error_card_failed", error_type=type(card_exc).__name__)

    async def _run_continuation_turn_observed(
        self,
        row: TaskContinuationRow,
        decision: ContinuationDecision,
        *,
        thread: discord.Thread,
        tenant_id: uuid.UUID,
        guild_id: str,
        surface: _TurnFailureSurface,
        origins: contextlib.AsyncExitStack,
    ) -> None:
        """Run the destination agent's first turn for one dispatched continuation.

        Same admit -> bind_session -> run_prepared_turn path an ordinary
        mention takes, seeded with the requester's own words
        (`decision.seed_user_message`) instead of a Discord message, and
        framed with a one-time `HandoffNotice` since this is the receiving
        agent's first turn in the thread. Raises on failure (propagates to
        `continuation_dispatch`'s caller, which settles the row) rather than
        rendering its own error -- there is no lifecycle message to attach
        one to before `bind_session` has even run.
        """
        _ = guild_id  # kept for parity with _handle_mention's error-context signature
        # Read the predecessor BEFORE bind_session decides the replacement --
        # once it runs, the old row is superseded and this is the only chance
        # to read what it was running.
        async with self.runtime.sessionmaker() as session:
            predecessor = await get_live_thread_session(
                session,
                tenant_id=tenant_id,
                platform="discord",
                thread_id=row.thread_id,
                account_id=row.requester_account_id,
            )
            from_ma_agent_id = predecessor.ma_agent_id if predecessor is not None else None
            asking_ma_agent_id = await load_asking_agent_id(
                session, row, live_ma_agent_id=from_ma_agent_id
            )
        from_name = (
            predecessor.effective_config.agent_name
            if predecessor is not None and predecessor.effective_config is not None
            else None
        )

        # Watches and long-job completions require fresh REST-only owner access.
        # Other continuations retain their existing requester-role resolution.
        if row.reason in ("watch_fired", "watch_report", "job_finished"):
            access = await require_watch_thread_access(self.runtime.sessionmaker, row, self)
            member = access.member
            role = (
                Role.ADMIN
                if is_member_guild_admin(member, guild_owner_id=member.guild.owner_id)
                else Role.USER
            )
            _role_ids = member_role_ids(member)
            event_role_ids = tuple(_role_ids)
            category_id, category_unresolved = access.category_id, False
        else:
            membership = await requester_membership(thread.guild, row.requester_external_user_id)
            role = Role.ADMIN if membership.is_admin else Role.USER
            _role_ids = list(membership.role_ids)
            event_role_ids = None if membership.is_member is None else tuple(_role_ids)
            post_state = await _channel_protection_state(
                self.runtime.sessionmaker, tenant_id=tenant_id, channel=thread
            )
            if not post_state.may_post:
                raise AdmissionDenied(reason="writers_none")
            category_id, category_unresolved = await _resolve_category(thread, fetch=False)
        admission = await admit(
            self.runtime.turn_deps,
            event_role_ids=event_role_ids,
            tenant_id=tenant_id,
            requester_org=RequesterOrg.HOST,
            # Only a failed lookup has no event evidence; then the member mirror
            # and one fresh fetch decide the person's standing.
            standing=StandingRequest(event_role_ids),
            platform="discord",
            external_user_id=row.requester_external_user_id,
            channel_id=row.parent_channel_id,
            thread_id=row.thread_id,
            role=role,
            role_ids=tuple(_role_ids),
            verified_membership=True
            if row.reason in ("watch_fired", "watch_report", "job_finished")
            else None,
            origin=row.reason,
            attended=continuation_attended(row),
            now=datetime.now(UTC),
            category_id=category_id,
            category_unresolved=category_unresolved,
            public_thread=is_public_thread(thread),
        )
        if (
            row.reason in ("watch_fired", "watch_report", "job_finished")
            and admission.account_id != row.requester_account_id
        ):
            raise AdmissionDenied(reason="invoker_not_allowed")
        # A wake runs only as the agent it was queued for; a thread rerouted in
        # the meantime refuses it here, before any card, bind or billed turn.
        check_wake_responder(
            reason=row.reason,
            target_ma_agent_id=row.target_ma_agent_id,
            target_name=row.target_name,
            admitted_ma_agent_id=admission.agent.id,
            admitted_name=admission.agent.name,
            asking_ma_agent_id=asking_ma_agent_id,
        )
        turn_deadline_at = turn_deadline(now=datetime.now(UTC), ceiling_s=admission.turn_ceiling_s)
        agent = admission.agent
        try:
            async with self.runtime.sessionmaker.begin() as identity_session:
                identity = await resolve_agent_identity(
                    identity_session,
                    tenant_id=tenant_id,
                    agent_name=agent.name,
                    display_name=admission.display_name(agent.name),
                    is_builtin=is_builtin_agent(
                        name=agent.name,
                        metadata=agent.metadata,
                        default_agent_name=self.runtime.deployment_default.agent_name,
                    ),
                    public_base_url=self.runtime.settings.mcp.app_root_url,
                    enabled=identity_enabled_for(self.runtime.settings, "discord", guild_id),
                    background_sessionmaker=self.runtime.sessionmaker,
                    wait_for_face=True,
                )
        except Exception as exc:
            log.warning("discord.identity_resolution_failed", error_type=type(exc).__name__)
            identity = AgentIdentity(name=agent.name, avatar_url=None, builtin=True)

        # kwargs are forwarded verbatim to discord.py's overloaded send()/edit().
        recorder = TurnPostRecorder(
            sessionmaker=self.runtime.sessionmaker,
            tenant_id=tenant_id,
            ma_agent_id=agent.id,
            requester_id=int(row.requester_external_user_id),
        )
        watch = TurnThreadWatch(self._thread_stops, thread.id)
        transport = DiscordPostTransport(
            self,
            thread,
            name=identity.name,
            avatar_url=identity.avatar_url,
            builtin=identity.builtin,
            identity_enabled=identity_enabled_for(self.runtime.settings, "discord", guild_id),
            watch=watch,
        )

        async def _edit_message(
            msg: discord.Message,
            **kwargs: Any,  # noqa: ANN401
        ) -> discord.Message | None:
            return await transport.edit(msg, **kwargs)

        async def _urgent_edit_message(
            msg: discord.Message,
            **kwargs: Any,  # noqa: ANN401
        ) -> discord.Message | None:
            return await transport.edit(msg, _urgent=True, **kwargs)

        async def _delete_message(msg: discord.Message) -> None:
            await transport.delete(msg)

        cancel = asyncio.Event()
        # A thread lost mid-turn sets the same event Stop does: the normal interrupt path.
        self._thread_stops.watch(thread.id, cancel)
        self._typed_stops.watch(
            thread.id, requester_id=int(row.requester_external_user_id), cancel=cancel
        )

        async def watch_binding() -> None:
            from daimon.core.stores.watches import watch_seed

            if row.reason in ("watch_fired", "watch_report"):
                async with self.runtime.sessionmaker() as db:
                    seed = await watch_seed(db, row, now=datetime.now(UTC))
                if seed is None:
                    raise AdmissionDenied(reason="runs_elsewhere")
            try:
                access = await require_watch_thread_access(self.runtime.sessionmaker, row, self)
            except BotAccessUnavailable:
                # Lost while the turn runs: it cannot be retried, and nothing is paused.
                raise AdmissionDenied(reason="invoker_not_allowed") from None
            member = access.member
            live_role = (
                Role.ADMIN
                if is_member_guild_admin(member, guild_owner_id=member.guild.owner_id)
                else Role.USER
            )
            if live_role is not role or set(member_role_ids(member)) != set(_role_ids):
                raise AdmissionDenied(reason="invoker_not_allowed")

        def _make_lifecycle(
            turn_id: uuid.UUID, on_first_post: Callable[[discord.Message], Awaitable[None]]
        ) -> DiscordTurnLifecycle:
            lifecycle = DiscordTurnLifecycle(
                sessionmaker=self.runtime.sessionmaker,
                alert_webhook_url=self.runtime.settings.ops.alert_webhook_url,
                tenant_id=tenant_id,
                budget_channel_id=admission.budget_channel_id,
                requester_id=int(row.requester_external_user_id),
                requester_is_admin=admission.is_admin,
                in_dm=isinstance(thread, discord.DMChannel),
                notify_on_completion=admission.shown("completion_pings"),
                render_tables=admission.shown("table_rendering"),
                status_reactions=admission.shown("status_reactions"),
                post_pre_tool_text=admission.shown("pre_tool_messages"),
                card_timer=admission.shown("card_timer"),
                answer_message_cap=admission.answer_message_cap,
                send=recorder.sender(thread, turn_card_intent_id=turn_id, transport=transport),
                edit=_edit_message,
                urgent_edit=_urgent_edit_message,
                delete=_delete_message,
                agent_name=admission.display_name(agent.name),
                fallback_active=lambda: transport.fallback_used,
                thread_stopped=watch.is_stopped,
                may_show_failure=self.may_show_failure,
                model_id=shown_model(admission).id,
                turn_id=turn_id,
                markup=self.runtime.turn_deps.markup,
                cancel_view=CancelView(
                    allowed_user_id=int(row.requester_external_user_id),
                    cancel=cancel,
                    turn_id=turn_id,
                ),
                unprompted=False,
                on_first_post=on_first_post,
                on_replacement=lambda msg: recorder.message(
                    thread, msg, turn_card_intent_id=turn_id
                ),
            )

            if row.reason in ("watch_fired", "watch_report", "job_finished"):
                lifecycle.set_output_authorization(OutputAuthorization(watch_binding))
            return lifecycle

        turn_card_intent, lifecycle = await post_initial_turn_card(
            self.runtime.sessionmaker,
            tenant_id=tenant_id,
            thread_id=row.thread_id,
            make_lifecycle=_make_lifecycle,
            channel_id=row.parent_channel_id,
            owner_key=self.runtime.owner_key,
        )
        self._track_live_turn_card(turn_card_intent.id)
        lifecycle_holder: list[DiscordTurnLifecycle] = [lifecycle]

        async def _end_card_with_error(text: str) -> None:
            current = lifecycle_holder[0]
            if current.ended:
                return  # the card already became the answer or its own error
            with while_wanted(self.may_show_failure):
                if current.message_ref is not None:
                    await current.end_card(text)
                else:
                    await transport.send(view=notice_card(text))
            shown_on = current.message_ref
            if shown_on is not None and str(shown_on.id) != current.card_message_id:
                return  # an earlier card still shows its Stop button; recovery retires it
            await retire_terminal_turn_card(
                self.runtime.sessionmaker,
                intent_id=turn_card_intent.id,
                expected_message_id=current.card_message_id,
                no_post_confirmed=not current.first_post_attempted,
            )

        surface.end_card = _end_card_with_error

        async def _discard_card_for_retry() -> None:
            current = lifecycle_holder[0]
            if current.ended:
                return
            deleted_id = await current.discard_for_retry()
            if deleted_id != current.card_message_id or (
                deleted_id is None and current.first_post_attempted
            ):
                return
            await retire_terminal_turn_card(
                self.runtime.sessionmaker,
                intent_id=turn_card_intent.id,
                expected_message_id=deleted_id,
                no_post_confirmed=not current.first_post_attempted,
            )

        surface.discard_card_for_retry = _discard_card_for_retry

        origin_context = turn_origin(
            self.runtime.sessionmaker,
            tenant_id=tenant_id,
            account_id=admission.account_id,
            platform="discord",
            attended=continuation_attended(row),
            parent_channel_id=row.parent_channel_id,
            thread_id=row.thread_id,
            platform_channel_id=row.thread_id,
            public_thread=is_public_thread(thread),
            responder_ma_agent_id=str(agent.id),
            responder_name=admission.config.agent_name or agent.name,
            configuration_target_ma_agent_id=admission.config.configuration_target_ma_agent_id,
            configuration_target_name=admission.config.configuration_target_name,
            role=Role.ADMIN if admission.is_platform_admin else Role.USER,
            sender_foreign=admission.hold is not None and admission.hold.client,
            shared_channel=admission.shared_channel,
            is_setup=admission.config.thread_binding_kind == "setup",
        )
        prepared_origin = None

        session_account_id = admission.account_id
        prepared = await bind_session(
            self.runtime.turn_deps,
            admission,
            tenant_id=tenant_id,
            platform="discord",
            external_user_id=row.requester_external_user_id,
            thread_id=row.thread_id,
            session_account_id=session_account_id,
            reuse_existing=True,
            deadline=turn_deadline_at,
        )

        watch.session_id = prepared.ma_session_id

        work_left_out = not handoff_work_may_cross(row, destination=prepared.space_binding)

        transfer_kind = prepared.continuity.transfer_kind
        workspace: Literal["transferred", "transcript_only", "history_only"] = (
            "transferred"
            if transfer_kind == "full"
            else "transcript_only"
            if transfer_kind == "transcript"
            else "history_only"
        )
        # Only a handoff hands the task to a different agent, so only a handoff
        # gets the one-time notice. `private_input_applied` re-runs the SAME
        # agent that just asked for the value, so framing it as "X handed you
        # this" would describe a transfer that never happened.
        handoff_notice = (
            HandoffNotice(
                from_name=from_name or "the previous agent",
                from_ma_agent_id=from_ma_agent_id or "",
                requested_by=f"<@{row.requester_external_user_id}>",
                requested_work=None if work_left_out else decision.seed_user_message,
                workspace=workspace,
            )
            if row.reason == "task_handoff"
            else None
        )
        session_state = prepared.continuity.session_state()
        if work_left_out:
            session_state = session_state.model_copy(
                update={"lost": (*session_state.lost, HANDOFF_WORK_LOSS)}
            )
        if session_state.state == "continued" and not session_state.lost:
            session_state = None
        seed_message = HANDOFF_WORK_LEFT_OUT if work_left_out else decision.seed_user_message or ""

        async def _reseed_continuation_message() -> str:
            async with self.runtime.sessionmaker() as session:
                recovery_origin = await get_active_origin(
                    session,
                    origin_id=origin.id,
                    tenant_id=tenant_id,
                    account_id=admission.account_id,
                    platform="discord",
                    now=datetime.now(UTC),
                )
            if recovery_origin is None:
                raise UserFacingError("This setup expired. Mention me again to continue.")
            return (
                render_turn_origin(
                    recovery_origin,
                    **backend_facts(admission),
                    responder_handle=_responder_handle(self.runtime.settings),
                    session_state=session_state,
                    handoff=handoff_notice,
                    effective_is_admin=admission.is_admin,
                )
                + "\n"
                + seed_message
            )

        def _recovery_lifecycle(cancel_event: asyncio.Event) -> TurnLifecycle:
            self._typed_stops.watch(
                thread.id, requester_id=int(row.requester_external_user_id), cancel=cancel_event
            )
            new_lifecycle = DiscordTurnLifecycle(
                sessionmaker=self.runtime.sessionmaker,
                alert_webhook_url=self.runtime.settings.ops.alert_webhook_url,
                tenant_id=tenant_id,
                budget_channel_id=admission.budget_channel_id,
                requester_id=int(row.requester_external_user_id),
                requester_is_admin=admission.is_admin,
                in_dm=isinstance(thread, discord.DMChannel),
                notify_on_completion=admission.shown("completion_pings"),
                render_tables=admission.shown("table_rendering"),
                status_reactions=admission.shown("status_reactions"),
                post_pre_tool_text=admission.shown("pre_tool_messages"),
                card_timer=admission.shown("card_timer"),
                answer_message_cap=admission.answer_message_cap,
                send=recorder.sender(
                    thread, turn_card_intent_id=turn_card_intent.id, transport=transport
                ),
                edit=_edit_message,
                urgent_edit=_urgent_edit_message,
                delete=_delete_message,
                agent_name=admission.display_name(agent.name),
                fallback_active=lambda: transport.fallback_used,
                thread_stopped=watch.is_stopped,
                may_show_failure=self.may_show_failure,
                model_id=shown_model(admission).id,
                turn_id=turn_card_intent.id,
                markup=self.runtime.turn_deps.markup,
                cancel_view=CancelView(
                    allowed_user_id=int(row.requester_external_user_id),
                    cancel=cancel_event,
                    turn_id=turn_card_intent.id,
                ),
                adopt_message_ref=lifecycle.release_message_ref(),
                adopt_pending_progress=lifecycle,
                unprompted=False,
                on_replacement=lambda msg: recorder.message(
                    thread, msg, turn_card_intent_id=turn_card_intent.id
                ),
            )
            if row.reason in ("watch_fired", "watch_report", "job_finished"):
                new_lifecycle.set_output_authorization(OutputAuthorization(watch_binding))
            lifecycle_holder[0] = new_lifecycle
            return new_lifecycle

        outcome: RunOutcome | None = None
        marker: TurnMarker | None = None
        archive_after = False
        watch.phase = "running"
        try:
            if prepared.mapping_id is not None and lifecycle.final_message_id is not None:
                marker = TurnMarker(lifecycle.final_message_id)
                await write_turn_marker(
                    self.runtime.sessionmaker,
                    marker,
                    prepared.mapping_id,
                    now=datetime.now(UTC),
                    owner_key=self.runtime.owner_key,
                    deadline=turn_deadline_at,
                )

            async with contextlib.AsyncExitStack() as running_origin:
                if prepared_origin is None:
                    origin = await running_origin.enter_async_context(origin_context)
                else:
                    await running_origin.enter_async_context(origins.pop_all())
                    origin = prepared_origin
                if row.reason == "confirmed_call":
                    running_origin.callback(
                        initial_send_prefix.reset,
                        initial_send_prefix.set(self._confirmed_call_prefix(tenant_id, row)),
                    )
                outcome = await run_prepared_turn(
                    self.runtime.turn_deps,
                    prepared,
                    tenant_id=tenant_id,
                    platform="discord",
                    thread_id=row.thread_id,
                    external_user_id=row.requester_external_user_id,
                    watch_row=row if row.reason in ("watch_fired", "watch_report") else None,
                    job_row=row if row.reason == "job_finished" else None,
                    continues=row,
                    origin="handoff" if handoff_notice is not None else "chat",
                    attended=False
                    if row.reason in ("watch_fired", "watch_report", "job_finished")
                    else continuation_attended(row),
                    user_message=(
                        render_turn_origin(
                            origin,
                            **backend_facts(admission),
                            responder_handle=_responder_handle(self.runtime.settings),
                            session_state=session_state,
                            handoff=handoff_notice,
                            effective_is_admin=admission.is_admin,
                        )
                        + "\n"
                        + seed_message
                    ),
                    lifecycle=lifecycle,
                    turn_card_intent_id=turn_card_intent.id,
                    cancel=cancel,
                    reseed_user_message=_reseed_continuation_message,
                    recovery_lifecycle=_recovery_lifecycle,
                    render_interval_s=2.0,
                    deadline=turn_deadline_at,
                    confirm_write=discord_confirmation_hook(
                        thread,
                        runtime=self.runtime,
                        tenant_id=tenant_id,
                        account_id=admission.account_id,
                        admission=admission,
                        client=self,
                    ),
                    marker=marker,
                    before_send=(
                        watch_binding
                        if row.reason in ("watch_fired", "watch_report", "job_finished")
                        else None
                    ),
                    **provider_action_options(
                        prepared,
                        lambda: discord_provider_action_hook(
                            thread,
                            thread_id=row.thread_id,
                            channel_id=thread.id,
                        ),
                    ),
                )
                await end_card_refused_by_the_room(lifecycle_holder[0], surface.end_card)
                # The run ended the card itself (answer, or red error card).
                surface.end_card = None
                surface.discard_card_for_retry = None
                archive_after = await self._archive_requested(origin.id)
        finally:
            try:
                await self._interrupt_stopped_turn(
                    thread.id,
                    tenant_id,
                    prepared,
                    prepared.ma_session_id,
                    outcome.ma_session_id if outcome is not None else None,
                )
            finally:
                await release_turn_marker(
                    self.runtime.sessionmaker,
                    self.runtime.turn_deps.running_turns,
                    marker,
                    turn_finished=lifecycle_holder[0].turn_finished,
                )
            if outcome is not None and not lifecycle_holder[0].card_discard_failed:
                await retire_terminal_turn_card(
                    self.runtime.sessionmaker,
                    intent_id=turn_card_intent.id,
                    expected_message_id=lifecycle_holder[0].card_message_id,
                    allow_prepared_without_message=not lifecycle_holder[0].first_post_attempted,
                )

        assert outcome is not None
        log_anthropic_overload(
            outcome.state.error.cause if outcome.state.error is not None else None,
            tenant_id=tenant_id,
            path="continuation",
            alert_webhook_url=self.runtime.settings.ops.alert_webhook_url,
        )
        if self._thread_stops.get(thread.id) is not None:
            # The thread is gone or closed: no answer, notice, file or archive to deliver.
            await self._retire_gone_thread(tenant_id, thread.id)
            return
        final_lifecycle = lifecycle_holder[0]
        if outcome.state.error is None and prepared.mapping_id is not None:
            if final_lifecycle.watermark_message_id is not None:
                async with self.runtime.sessionmaker() as session:
                    await update_watermark(
                        session,
                        id=prepared.mapping_id,
                        watermark_message_id=final_lifecycle.watermark_message_id,
                        delivered_answer_chunk_ids=final_lifecycle.delivered_answer_chunk_ids,
                    )
                    await session.commit()
            if (
                final_lifecycle.was_answered
                and final_lifecycle.feedback_message_id is not None
                and prepared.admission.shown("message_feedback")
            ):
                await seed_feedback_reactions(
                    thread,
                    message_id=final_lifecycle.feedback_message_id,
                    escalate=prepared.admission.feature_on("support_escalation"),
                )
        self._schedule_output_sweep(
            outcome,
            thread=thread,
            tenant_id=tenant_id,
            lifecycle=final_lifecycle,
            person_started=started_by_person(prepared.admission),
        )
        if archive_after:
            await self._archive_after_outputs(outcome, thread)

    async def on_guild_role_update(self, before: discord.Role, after: discord.Role) -> None:
        if not self._allows_guild(after.guild.id):
            return
        if before.permissions != after.permissions:
            clear_webhook_backoff(after.guild)
            await self._member_sync.admins_changed(after.guild, after.members)

    async def on_guild_role_delete(self, role: discord.Role) -> None:
        # A new role has no members, so only a delete and an update move admin flags.
        if self._allows_guild(role.guild.id):
            await self._member_sync.admins_changed(role.guild, role.guild.members)

    async def on_disconnect(self) -> None:
        # Events are lost until the gateway resumes: no room fact can be trusted. The
        # renewal loop is not cancelled: it lives for the process, so no disconnect and
        # resume order can leave zero loops, and a tick while disconnected only retries
        # unknown marks (nothing is published or read until `connected`).
        self._admission_events.clear()
        guilds = [guild for guild in self.guilds if self._allows_guild(guild.id)]
        await asyncio.gather(
            *(
                self._admission_invalidations.invalidate(guild.id, self._invalidate_admission)
                for guild in guilds
            ),
            self._audience_sync.disconnected(guilds),
        )

    async def on_resumed(self) -> None:
        # A resume fires no on_ready, so the renewal starts here too if it is not running,
        # first; each server's reconcile runs in its own task.
        self._audience_sync.connected()
        self._start_audience_renewal()
        if self.intents.members:
            await self._audience_sync.resumed([g for g in self.guilds if self._allows_guild(g.id)])

    async def on_guild_available(self, guild: discord.Guild) -> None:
        # After an outage the server's members must load again before its facts are
        # published. At startup on_ready's full reload covers every server.
        if not self._allows_guild(guild.id):
            return
        self._admission_events.forget(guild.id)
        await self._admission_invalidations.invalidate(guild.id, self._invalidate_admission)
        if self.is_ready() and self.intents.members:
            self._spawn(self._member_sync.reload_all([guild]))

    def _audience_event(self, event: str, guild_id: int, data: Mapping[str, Any]) -> None:
        if not self._allows_guild(guild_id):
            return
        if self._admission_events.is_material(event, guild_id, data):
            self._spawn(
                self._admission_invalidations.invalidate(guild_id, self._invalidate_admission)
            )
        self._audience_sync.gateway_event(event, guild_id, data, self.get_guild(guild_id))

    async def _invalidate_admission(
        self, guild_id: int, *, pause: Callable[[float], Awaitable[None]] = asyncio.sleep
    ) -> None:
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(guild_id))
        delays = (0.05, 0.15)
        for attempt in range(len(delays) + 1):
            try:
                await mark_material_change(self.runtime.sessionmaker, tenant_id)
                return
            except Exception as error:
                if attempt == len(delays):
                    log.warning(
                        "discord.admission.invalidation_failed",
                        guild_id=guild_id,
                        err_type=type(error).__name__,
                    )
                    return
            await pause(delays[attempt])

    def _start_audience_renewal(self) -> None:
        if self._audience_renewal is not None and not self._audience_renewal.done():
            return
        # Only the process that holds the gateway gets here: it renews the room facts.
        # Not in `_bg_tasks`: it never ends by itself, and tests drain that set.
        self._audience_renewal = asyncio.create_task(
            self._audience_sync.run(lambda: [g for g in self.guilds if self._allows_guild(g.id)]),
            name="discord.audience_renewal",
        )

    async def on_guild_update(self, before: discord.Guild, after: discord.Guild) -> None:
        if not self._allows_guild(after.id) or before.owner_id == after.owner_id:
            return
        owners = {before.owner_id, after.owner_id}
        await self._member_sync.admins_changed(after, [m for m in after.members if m.id in owners])

    async def on_member_join(self, member: discord.Member) -> None:
        if self._allows_guild(member.guild.id):
            await self._member_sync.joined(member)

    async def on_raw_member_remove(self, payload: discord.RawMemberRemoveEvent) -> None:
        # Raw, so a member missing from the cache still leaves the list.
        if self._allows_guild(payload.guild_id):
            await self._member_sync.left(payload.guild_id, payload.user.id)

    async def on_guild_unavailable(self, guild: discord.Guild) -> None:
        if self._allows_guild(guild.id):
            # Its cache is stale until the server's members load again.
            self._admission_events.forget(guild.id)
            await asyncio.gather(
                self._admission_invalidations.invalidate(guild.id, self._invalidate_admission),
                self._audience_sync.mark_unknown(guild),
            )

    async def on_member_update(self, before: discord.Member, after: discord.Member) -> None:
        if not self._allows_guild(after.guild.id):
            return
        if self.user is not None and after.id == self.user.id and before.roles != after.roles:
            clear_webhook_backoff(after.guild)
        if before.roles != after.roles:
            await self._member_sync.joined(after)

    async def on_guild_channel_update(
        self, before: discord.abc.GuildChannel, after: discord.abc.GuildChannel
    ) -> None:
        if not self._allows_guild(after.guild.id):
            return
        remember_guild_channels(
            self.runtime.sessionmaker, guild_id=after.guild.id, channels=[after]
        )
        if before.overwrites != after.overwrites:
            clear_webhook_backoff(after.guild)

    async def on_thread_create(self, thread: discord.Thread) -> None:
        if self._allows_guild(thread.guild.id):
            self._audience_sync.refresh(thread.guild)

    async def on_raw_thread_update(self, payload: discord.RawThreadUpdateEvent) -> None:
        if not self._allows_guild(payload.guild_id):
            return
        if (guild := self.get_guild(payload.guild_id)) is not None:
            self._audience_sync.refresh(guild)
        metadata = payload.data["thread_metadata"]
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(payload.guild_id))
        async with self.runtime.sessionmaker() as session:
            await update_lifecycle(
                session,
                tenant_id=tenant_id,
                platform="discord",
                parent_channel_id=str(payload.parent_id),
                thread_id=str(payload.thread_id),
                archived=metadata.get("archived"),
                locked=metadata.get("locked"),
            )
            await session.commit()

    async def on_raw_thread_delete(self, payload: discord.RawThreadDeleteEvent) -> None:
        if not self._allows_guild(payload.guild_id):
            return
        had_running_turn = payload.thread_id in self._processing
        # Every time, so a deployment can show whether this event beats the first 10003.
        log.info(
            "thread.deleted",
            thread_id=str(payload.thread_id),
            parent_id=str(payload.parent_id),
            guild_id=str(payload.guild_id),
            had_running_turn=had_running_turn,
        )
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(payload.guild_id))
        if had_running_turn:
            # Before any await: the turn stops at its next write or wait.
            self._thread_stops.signal(payload.thread_id, reason="gone", code=None, phase="running")
        await self._retire_thread_sessions(tenant_id, payload.thread_id)
        async with self.runtime.sessionmaker() as session:
            await update_lifecycle(
                session,
                tenant_id=tenant_id,
                platform="discord",
                parent_channel_id=str(payload.parent_id),
                thread_id=str(payload.thread_id),
                deleted=True,
            )
            await session.commit()

    async def _interrupt_stopped_turn(
        self, thread_id: int, tenant_id: uuid.UUID, prepared: PreparedTurn, *session_ids: str | None
    ) -> None:
        """After a turn whose thread was lost, request interruption of its bound session.

        A Stop that lands before the driver has read any events (while the question
        is still being sent) is finalised without a `user.interrupt`, so MA could
        go on running a turn nobody can read. An interrupt on an idle session is
        a no-op, so this is sent for every stopped turn without inspecting how far
        the driver got. Best effort; runs before the sessions are retired.
        """
        if self._thread_stops.get(thread_id) is None:
            return
        scope = Scope(
            tenant_id=str(tenant_id),
            account_id=str(prepared.session_account_id),
            principal_id="daimon",
            authorization_id="discord-thread-gone",
        )
        revision = prepared.admission.backend_revision
        profile = revision.profile if revision is not None else "anthropic.managed_agents"
        for session_id in dict.fromkeys(i for i in session_ids if i):
            try:
                if profile != "anthropic.managed_agents":
                    scope = admitted_session_scope(
                        prepared.admission, tenant_id=tenant_id, session_id=session_id
                    )
                if prepared.session_ref is not None and (
                    prepared.session_ref.kind != "session"
                    or prepared.session_ref.provider != get_profile(profile).provider
                    or prepared.session_ref.tenant_id != scope.tenant_id
                    or prepared.session_ref.account_id != scope.account_id
                ):
                    log.info(
                        "thread_gone.interrupt_skipped",
                        session_id=session_id,
                        reason="mismatched_provider_binding",
                    )
                    continue
                if (
                    prepared.backend is not None
                    and prepared.backend.capabilities().profile_id != profile
                ):
                    log.info(
                        "thread_gone.interrupt_skipped",
                        session_id=session_id,
                        reason="mismatched_provider_profile",
                    )
                    continue
                if profile == "anthropic.managed_agents":
                    await interrupt_orphaned_session(
                        self.runtime.anthropic, session_id=session_id, scope=scope
                    )
                    continue
                backend, ref = prepared.backend, prepared.session_ref
                if backend is None or ref is None or ref.id != session_id:
                    log.info(
                        "thread_gone.interrupt_skipped",
                        session_id=session_id,
                        reason="missing_authorized_provider_binding",
                    )
                    continue
                async with asyncio.timeout(ORPHAN_INTERRUPT_TIMEOUT_S):
                    snapshot = await backend.events.reconcile(scope, ref)
                    if snapshot.session != ref or snapshot.active_root_turn is None:
                        log.info(
                            "thread_gone.interrupt_skipped",
                            session_id=session_id,
                            reason="missing_authorized_active_root",
                        )
                        continue
                    await backend.events.cancel(
                        scope,
                        ref,
                        turn_id=snapshot.active_root_turn,
                        key=str(uuid.uuid4()),
                    )
            except ScopeViolation:
                log.info(
                    "thread_gone.interrupt_skipped",
                    session_id=session_id,
                    reason="mismatched_admission_scope",
                )
            except UnsupportedCapability:
                log.info(
                    "thread_gone.interrupt_skipped",
                    session_id=session_id,
                    reason="provider_cancel_unsupported",
                )
            except Exception as exc:  # best effort; the sweep and retired rows cover the rest
                log.warning(
                    "thread_gone.interrupt_failed",
                    session_id=session_id,
                    err_type=type(exc).__name__,
                )

    async def _retire_gone_thread(self, tenant_id: uuid.UUID, thread_id: int | None) -> None:
        """After a turn: if its thread was deleted, nothing in it may be revived.

        A closed (archived) thread keeps its sessions; it can be mentioned again.
        """
        if thread_id is None:
            return
        stop = self._thread_stops.get(thread_id)
        if stop is not None and stop.reason == "gone":
            await self._retire_thread_sessions(tenant_id, thread_id)

    async def _retire_thread_sessions(self, tenant_id: uuid.UUID, thread_id: int) -> None:
        """Mark every account's live session in a deleted thread dead and clear its turn marker.

        Neither startup replay nor orphan recovery then revives a conversation
        nobody can reach. Best effort: a failure is logged and the sessions stay
        live, where the next boot's recovery finds the thread gone.
        """
        try:
            async with self.runtime.sessionmaker() as session:
                rows = await list_live_thread_sessions(
                    session, tenant_id=tenant_id, platform="discord", thread_id=str(thread_id)
                )
                for row in rows:
                    await clear_active_turn(session, id=row.id)
                    await mark_dead(session, id=row.id)
                await session.commit()
        except Exception as exc:  # cleanup of a conversation nobody can reach
            log.warning(
                "thread_gone.retire_failed", thread_id=str(thread_id), err_type=type(exc).__name__
            )

    async def _orchestrate(
        self,
        message: discord.Message,
        guild_id: str,
        tenant_id: uuid.UUID,
        *,
        content_override: str | None = None,
        created_thread_ids: list[int] | None = None,
        attachments_override: list[discord.Attachment] | None = None,
        admitted_message_ids: tuple[str, ...] = (),
        query_messages: tuple[discord.Message, ...] = (),
        unprompted: bool = False,
        live_typed_mention: bool = False,
        failure_surface: _TurnFailureSurface | None = None,
        hand: HandOver | None = None,
        in_thread: discord.Thread | None = None,
    ) -> None:
        with observe_turn(
            self.runtime.sessionmaker,
            tenant_id=tenant_id,
            platform="discord",
            channel_id=str(message.channel.id),
            alertable=not unprompted,
        ):
            async with contextlib.AsyncExitStack() as origins:
                return await self._orchestrate_observed(
                    message,
                    guild_id,
                    tenant_id,
                    origins=origins,
                    content_override=content_override,
                    created_thread_ids=created_thread_ids,
                    attachments_override=attachments_override,
                    admitted_message_ids=admitted_message_ids,
                    query_messages=query_messages,
                    unprompted=unprompted,
                    live_typed_mention=live_typed_mention,
                    failure_surface=failure_surface,
                    hand=hand,
                    in_thread=in_thread,
                )

    async def _orchestrate_observed(
        self,
        message: discord.Message,
        guild_id: str,
        tenant_id: uuid.UUID,
        *,
        origins: contextlib.AsyncExitStack | None = None,
        content_override: str | None = None,
        created_thread_ids: list[int] | None = None,
        attachments_override: list[discord.Attachment] | None = None,
        admitted_message_ids: tuple[str, ...] = (),
        query_messages: tuple[discord.Message, ...] = (),
        unprompted: bool = False,
        live_typed_mention: bool = False,
        failure_surface: _TurnFailureSurface | None = None,
        hand: HandOver | None = None,
        in_thread: discord.Thread | None = None,
    ) -> None:
        author = newest_message(query_messages or (message,)).author
        room = in_thread or message.channel
        async with guard_selfhosted_channel(
            self.runtime.sessionmaker,
            tenant_id=tenant_id,
            platform="discord",
            channel_id=str(room.parent_id if isinstance(room, discord.Thread) else room.id),
            thread_id=str(room.id) if isinstance(room, discord.Thread) else None,
            caller_id=str(author.id),
            event_role_ids=event_roles(author),
            default=self.runtime.deployment_default,
            force=False,
        ):
            return await self._orchestrate_observed_guarded(
                message,
                guild_id,
                tenant_id,
                origins=origins,
                content_override=content_override,
                created_thread_ids=created_thread_ids,
                attachments_override=attachments_override,
                admitted_message_ids=admitted_message_ids,
                query_messages=query_messages,
                unprompted=unprompted,
                live_typed_mention=live_typed_mention,
                failure_surface=failure_surface,
                hand=hand,
                in_thread=in_thread,
            )

    async def _opened_thread_facts(
        self,
        thread: discord.Thread,
        admission: Admission,
        *,
        tenant_id: uuid.UUID,
        cancel: asyncio.Event,
    ) -> bool:
        async def published() -> bool:
            if cancel.is_set():
                return False
            try:
                async with self.runtime.sessionmaker() as session:
                    rows = await list_channel_facts(session, tenant_id=tenant_id)
            except SQLAlchemyError as exc:
                log.warning("discord.opened_thread_facts_failed", error_type=type(exc).__name__)
                return False
            return any(
                row.channel_id == str(thread.id)
                and row.parent_id == str(thread.parent_id)
                and row.public_thread
                for row in rows
            )

        if await published():
            return True

        # A create response can arrive before the gateway event. reconcile()
        # observes the publisher with asyncio.wait, so cancelling this waiter
        # leaves the shared publisher and its other waiters running.
        budget = admission.facts_wait
        remaining = FACTS_WAIT_S - budget.waited_s
        if remaining <= 0 or cancel.is_set():
            return False
        started = monotonic()
        refresh = asyncio.create_task(self._audience_sync.reconcile(thread.guild))
        stop = asyncio.create_task(cancel.wait())
        try:
            done, _ = await asyncio.wait(
                {refresh, stop}, timeout=remaining, return_when=asyncio.FIRST_COMPLETED
            )
            if refresh not in done or cancel.is_set() or not refresh.result():
                return False
            return await published()
        except Exception as exc:
            log.warning("discord.opened_thread_refresh_failed", error_type=type(exc).__name__)
            return False
        finally:
            await cancel_and_drain(refresh, stop)
            budget.waited_s += monotonic() - started

    async def _orchestrate_observed_guarded(
        self,
        message: discord.Message,
        guild_id: str,
        tenant_id: uuid.UUID,
        *,
        origins: contextlib.AsyncExitStack | None = None,
        content_override: str | None = None,
        created_thread_ids: list[int] | None = None,
        attachments_override: list[discord.Attachment] | None = None,
        admitted_message_ids: tuple[str, ...] = (),
        query_messages: tuple[discord.Message, ...] = (),
        unprompted: bool = False,
        live_typed_mention: bool = False,
        failure_surface: _TurnFailureSurface | None = None,
        hand: HandOver | None = None,
        in_thread: discord.Thread | None = None,
    ) -> None:
        """Core orchestration logic extracted for clean error boundary.

        ``created_thread_ids``, when provided, receives the id of a
        bot-created thread as soon as it exists — even if this call later
        raises — so the caller can still drain any mentions queued against
        that thread during this turn.

        ``attachments_override``, when provided, replaces ``message.attachments``
        wholesale for the attachment split below -- the drain path uses this to
        carry the merged attachments from all of a queued author's messages
        (for the merged-attachments path).

        ``unprompted`` marks the trigger as one nobody @mentioned; it reaches
        the agent as an attribute on the ``<user_query>`` element.

        ``failure_surface``, when provided, receives the turn's thread and a way
        to end its status card, so an error raised past this point is shown
        there (see `_render_turn_error`).

        ``hand`` and ``in_thread`` belong to a recorded turn (see ``_handle_mention``): the
        turn runs in ``in_thread``, whose history it reads, whatever channel ``message`` is in.
        """
        if origins is None:
            async with contextlib.AsyncExitStack() as owned_origins:
                return await DaimonBot._orchestrate_observed(
                    self,
                    message,
                    guild_id,
                    tenant_id,
                    origins=owned_origins,
                    content_override=content_override,
                    created_thread_ids=created_thread_ids,
                    attachments_override=attachments_override,
                    admitted_message_ids=admitted_message_ids,
                    query_messages=query_messages,
                    unprompted=unprompted,
                    live_typed_mention=live_typed_mention,
                    failure_surface=failure_surface,
                    hand=hand,
                    in_thread=in_thread,
                )
        surface = failure_surface if failure_surface is not None else _TurnFailureSurface()
        # Serialize every turn against the boot snapshot, including a turn
        # that arrives before on_ready, so a marker written by this process
        # cannot be mistaken for an orphan.
        await self._wait_for_orphan_recovery()
        if self.user is None:
            log.warning("orchestrate_called_before_ready")
            if hand is not None:
                hand.settle()  # left waiting: the pass tells their sender
            return
        # --- Thread classification (no DB lookup — respond to all mentions) ---
        room = in_thread or message.channel
        if isinstance(room, discord.Thread):
            parent_channel_id = str(room.parent_id)
            thread = room
        else:
            parent_channel_id = str(room.id)
            thread = None

        # Queued messages are one turn, admitted as the newest one alone would be: every fact
        # about the person comes from it. The place and the reply target stay `message`'s.
        newest = newest_message(query_messages or (message,))
        author = newest.author
        is_admin = isinstance(author, discord.Member) and is_member_guild_admin(
            author, guild_owner_id=message.guild.owner_id if message.guild else None
        )
        role = Role.ADMIN if is_admin else Role.USER
        # Cache-only: on_message's protection check already fetched an uncached
        # parent when a category is protected, and cached it.
        category_id, category_unresolved = await _resolve_category(room, fetch=False)

        # --- Stage one: admission (identity, config cascade, missing-config
        # bail, MA resolve/retrieve, balance gate, cap gate) -- admit(). ---
        async def show_typing_while_waiting() -> None:
            # Admission waits for room facts: show activity once; a failure changes nothing.
            try:
                async with room.typing():
                    pass
            except Exception as exc:
                log.debug("discord.facts_wait_typing_failed", error=str(exc))

        self._check_may_start()
        try:
            request_roles = event_roles(author)
            admission = await admit(
                self.runtime.turn_deps,
                event_role_ids=request_roles,
                origin="chat",
                tenant_id=tenant_id,
                requester_org=RequesterOrg.HOST,
                # Admission works out the standing in its own transaction.
                standing=StandingRequest(request_roles),
                platform="discord",
                external_user_id=str(author.id),
                channel_id=parent_channel_id,
                thread_id=str(thread.id) if thread else None,
                role=role,
                now=self._ingress_clock() if self._ingress_clock is not None else datetime.now(UTC),
                category_id=category_id,
                category_unresolved=category_unresolved,
                public_thread=is_public_thread(thread),
                on_facts_wait=show_typing_while_waiting,
            )
        except MissingTurnConfigError as err:
            log.info(
                "missing_config",
                guild_id=guild_id,
                channel_id=parent_channel_id,
                missing=list(err.missing),
            )
            if unprompted:
                return  # nobody asked; a notice per quiet burst would spam the thread
            target = thread or message.channel
            await self._refuse_turn(hand, message, target, NOT_SET_UP_NOTICE)
            return
        except MAResolverMissError as err:
            log.warning(
                "resolver.miss",
                kind=err.kind,
                daimon_tag=err.daimon_tag,
                tenant_id=str(err.tenant_id),
            )
            if unprompted:
                return
            target = thread or message.channel
            await self._refuse_turn(hand, message, target, SETUP_OUT_OF_DATE_NOTICE)
            return
        except AdmissionDenied as err:
            if unprompted:
                # An unprompted turn that cannot be admitted stays silent: the
                # balance or cap notice is owed to someone who asked, and every
                # quiet burst would otherwise repost it.
                log.info(
                    "thread_participation.skipped",
                    reason=err.reason,
                    guild_id=guild_id,
                    tenant_id=str(tenant_id),
                )
                return
            target = thread or message.channel
            if err.reason == "writers_none":
                # Nothing is posted into a protected channel, a refusal
                # included; the author gets the quiet signal instead.
                log.info(
                    "turn.skipped.writers_none",
                    guild_id=guild_id,
                    channel_id=parent_channel_id,
                    user_id=str(message.author.id),
                )
                if await self._refuse_turn(hand, message, target, None):
                    await self._signal_protected_channel(message)
            elif err.reason in ("invoker_not_allowed", "membership_unavailable"):
                log.info(
                    f"turn.skipped.{err.reason}",
                    guild_id=guild_id,
                    user_id=str(message.author.id),
                )
            elif err.reason == "runs_elsewhere":
                log.info(
                    "turn.skipped.runs_elsewhere",
                    guild_id=guild_id,
                    channel_id=parent_channel_id,
                    user_id=str(message.author.id),
                )
            elif err.reason == "own_agents_only":
                log.info(
                    "turn.skipped.own_agents_only",
                    guild_id=guild_id,
                    channel_id=parent_channel_id,
                    user_id=str(message.author.id),
                )
            elif err.reason == "client_requester":
                log.info(
                    "turn.skipped.client_requester",
                    guild_id=guild_id,
                    user_id=str(message.author.id),
                )
            elif err.reason == "balance_depleted":
                log.info("turn.skipped.over_balance", guild_id=guild_id, tenant_id=str(tenant_id))
            elif err.reason == "channel_budget_exceeded":
                log.info(
                    "turn.skipped.over_channel_budget",
                    guild_id=guild_id,
                    channel_id=parent_channel_id,
                )
            elif err.reason == "allowance_exhausted":
                log.info(
                    "turn.skipped.allowance_exhausted",
                    guild_id=guild_id,
                    user_id=str(message.author.id),
                )
            elif err.reason == "cap_exceeded":
                log.info(
                    "turn.skipped.over_cap",
                    guild_id=guild_id,
                    user_id=str(message.author.id),
                )
            else:
                log.info(
                    f"turn.skipped.{err.reason}",
                    guild_id=guild_id,
                    channel_id=parent_channel_id,
                    user_id=str(message.author.id),
                    cause=err.cause,
                    provider=err.provider,
                    site=err.site,
                    ref=short_ref(bound_request_id()),
                )
            if err.reason != "writers_none":
                await self._refuse_turn(
                    hand,
                    message,
                    target,
                    admission_refusal_message(
                        err.reason,
                        self.runtime.settings,
                        cause=err.cause,
                        provider=err.provider,
                        # A provider refusal is the one an admin looks up.
                        request_id=bound_request_id()
                        if err.reason == "backend_unsupported"
                        else None,
                    ),
                )
            return
        is_admin = admission.is_admin

        agent = admission.agent
        surface.private_offer = _private_offer_for(
            newest,
            admission,
            tenant_id=tenant_id,
            channel_id=parent_channel_id,
            question=content_override if content_override is not None else message.content,
            unprompted=unprompted,
        )

        # --- Create thread + status embed BEFORE session create ---
        # MA sessions.create can hold its HTTP response for minutes while it
        # provisions the session (the record exists server-side in ~1s; the
        # response is what stalls). The thread and a thinking embed go up
        # first, behind only the short naming call, so the user gets early
        # feedback; the lifecycle adopts the embed and edits it in place once
        # SSE events flow.
        recorder = TurnPostRecorder(
            sessionmaker=self.runtime.sessionmaker,
            tenant_id=tenant_id,
            ma_agent_id=agent.id,
            requester_id=message.author.id,
        )
        is_thread_mention = thread is not None
        if thread is None:
            # `_open_thread` runs in a task of its own, which ends long before the turn.
            turn_task = asyncio.current_task()

            def _answer_in(opened: discord.Thread) -> discord.Thread:
                # Not recorded as an `auto_thread` post: it is not our thread to tidy.
                if hand is not None:
                    self._take_opened(opened, message, hand, turn_task)
                    return opened
                self._processing.add(opened.id)
                self._thread_stops.claim(opened.id)
                self._track_processing_task(opened.id)
                if created_thread_ids is not None:
                    created_thread_ids.append(opened.id)
                return opened

            async def _open_thread() -> discord.Thread:
                # Another participant may have opened a thread from this message already.
                started = message.thread
                if started is not None and started.parent_id == message.channel.id:
                    return _answer_in(started)
                async with self.runtime.sessionmaker() as session:
                    unposted_thread_id = await unposted_thread_for_message(
                        session, tenant_id=tenant_id, message_id=str(message.id)
                    )
                if unposted_thread_id is not None:
                    existing = self.get_channel(
                        int(unposted_thread_id)
                    ) or await self.fetch_channel(int(unposted_thread_id))
                    if (
                        isinstance(existing, discord.Thread)
                        and existing.parent_id == message.channel.id
                    ):
                        if hand is not None:
                            self._take_opened(existing, message, hand, turn_task)
                            return existing
                        self._processing.add(existing.id)
                        self._thread_stops.claim(existing.id)
                        if created_thread_ids is not None:
                            created_thread_ids.append(existing.id)
                        return existing
                # Name before creation to avoid a Discord rename system message.
                # The fallback title quotes the message, never the agent's
                # internal name (a slug means nothing to the reader).
                naming = self.runtime.settings.thread_naming
                place = FeaturePlace.of(tenant_id, "discord", parent_channel_id, agent_id=agent.id)
                style: TitleStyle = (
                    "title"
                    if (await self._place_value(place, "thread_title_style")) == "title"
                    else "sentence"
                )
                archive = await self._place_value(place, "thread_auto_archive")
                archive_after: Literal[1440, 10080] = 1440 if archive == "1440" else 10080
                bot_names = self._plain_text_names(message.guild)
                message_text = strip_mentions(message.content, bot_names)
                attachment_names = [a.filename for a in message.attachments]
                opening_text = naming_text(message_text, attachment_names)
                # Line breaks kept: the fallback takes only the first line,
                # while the naming model reads the whole collapsed message.
                thread_name = fallback_thread_name(
                    "\n".join(
                        strip_mentions(line, bot_names) for line in message.content.splitlines()
                    ),
                    default=attachment_names[0][: TITLE_MAX_CHARS[style]]
                    if attachment_names
                    else f"Chat with {_resolve_bot_display_name(self.runtime.settings)}",
                    max_chars=TITLE_MAX_CHARS[style],
                )
                try:
                    backend = (
                        admission.backend_revision.backend
                        if admission.backend_revision is not None
                        else None
                    )
                    if (
                        await self._feature_on("thread_naming", tenant_id, parent_channel_id)
                        and opening_text
                    ):
                        async with contextlib.AsyncExitStack() as typing:
                            try:
                                await typing.enter_async_context(message.channel.typing())
                            except Exception as exc:  # best effort: typing never stops the open
                                log.warning("discord.thread_open_typing_failed", error=str(exc))
                            selfhosted = await typing.enter_async_context(
                                open_side_calls(
                                    self.runtime.sessionmaker,
                                    tenant_id,
                                    backend,
                                    agent_id=agent.id,
                                    settings=self.runtime.settings,
                                )
                            )
                            self._check_may_start()
                            thread_name = await generate_thread_name(
                                fallback=thread_name,
                                message_text=opening_text,
                                message_id=message.id,
                                anthropic=self.runtime.anthropic,
                                sessionmaker=self.runtime.sessionmaker,
                                tenant_id=tenant_id,
                                platform_user_id=str(message.author.id),
                                markup=self.runtime.settings.billing.markup,
                                max_input_chars=naming.max_input_chars,
                                timeout_seconds=naming.timeout_seconds,
                                channel_id=admission.budget_channel_id,
                                agent_id=agent.id,
                                style=style,
                                provider=backend,
                                openai_project=self.runtime.turn_deps.openai_project,
                                selfhosted=selfhosted,
                            )
                    self._check_may_start()
                    with while_wanted(lambda: not self._messages.may_not_start()):
                        opened = await message.create_thread(
                            name=thread_name,
                            auto_archive_duration=archive_after,
                        )
                except NotStarted:
                    raise
                except NoLongerWanted as exc:
                    raise NotStarted(queued=False) from exc
                except Exception as exc:
                    # Another bot may have threaded this message first; answer there.
                    opened = await self._thread_started_from(message)
                    if opened is None:
                        # Only a failure before the thread exists is "couldn't open".
                        if hand is None:  # a recorded message is ended first, then told
                            await _explain_thread_open_failure(message)
                        raise _ThreadOpenFailed(str(exc)) from exc
                    log.info("discord.thread_reused_foreign", thread_id=opened.id)
                    return _answer_in(opened)
                if hand is not None:
                    try:
                        self._take_opened(opened, message, hand, turn_task)
                    except NotStarted:
                        # Daimon's own thread all the same. A failed note changes nothing now.
                        with contextlib.suppress(Exception):
                            await recorder.opened_thread(opened)
                        raise
                    await recorder.opened_thread(opened)
                    return opened
                # No await between creation and registration: follow-ups must queue
                # behind this turn. The channel branch owns the eventual cleanup.
                self._processing.add(opened.id)
                self._thread_stops.claim(opened.id)
                self._track_processing_task(opened.id)
                if created_thread_ids is not None:
                    created_thread_ids.append(opened.id)
                await recorder.opened_thread(opened)
                return opened

            discord_settings = self.runtime.settings.discord
            assert discord_settings is not None
            thread = await _open_thread_with_notice(
                message,
                _open_thread(),
                after_s=discord_settings.thread_open_notice_after_s,
                acknowledged=not unprompted,
            )
            # The reply is bound to the task that runs the turn: here, not in the opener's.
            if hand is not None and hand.lease is not None and not hand.lease.start_turn():
                raise NotStarted(queued=False)

        surface.thread = thread
        self._processing.set_responder(thread.id, admission.config.agent_name or agent.name)

        # --- Wire lifecycle with send/edit callables ---
        # kwargs are forwarded verbatim to discord.py's overloaded send()/edit().

        try:
            async with self.runtime.sessionmaker.begin() as identity_session:
                identity = await resolve_agent_identity(
                    identity_session,
                    tenant_id=tenant_id,
                    agent_name=agent.name,
                    display_name=admission.display_name(agent.name),
                    is_builtin=is_builtin_agent(
                        name=agent.name,
                        metadata=agent.metadata,
                        default_agent_name=self.runtime.deployment_default.agent_name,
                    ),
                    public_base_url=self.runtime.settings.mcp.app_root_url,
                    enabled=identity_enabled_for(self.runtime.settings, "discord", guild_id),
                    background_sessionmaker=self.runtime.sessionmaker,
                    wait_for_face=True,
                )
        except Exception as exc:
            log.warning("discord.identity_resolution_failed", error_type=type(exc).__name__)
            identity = AgentIdentity(name=agent.name, avatar_url=None, builtin=True)

        watch = TurnThreadWatch(self._thread_stops, thread.id)
        transport = DiscordPostTransport(
            self,
            thread,
            name=identity.name,
            avatar_url=identity.avatar_url,
            builtin=identity.builtin,
            identity_enabled=identity_enabled_for(self.runtime.settings, "discord", guild_id),
            watch=watch,
        )

        async def _edit_message(
            msg: discord.Message,
            **kwargs: Any,  # noqa: ANN401
        ) -> discord.Message | None:
            return await transport.edit(msg, **kwargs)

        async def _urgent_edit_message(
            msg: discord.Message,
            **kwargs: Any,  # noqa: ANN401
        ) -> discord.Message | None:
            return await transport.edit(msg, _urgent=True, **kwargs)

        async def _delete_message(msg: discord.Message) -> None:
            await transport.delete(msg)

        cancel = asyncio.Event()
        # A thread lost mid-turn sets the same event Stop does: the normal interrupt path.
        self._thread_stops.watch(thread.id, cancel)
        self._typed_stops.watch(thread.id, requester_id=message.author.id, cancel=cancel)

        marks_to_show = await self.turn_model_marks(
            admission, tenant_id=tenant_id, thread_id=thread.id
        )

        def _make_lifecycle(
            turn_id: uuid.UUID, on_first_post: Callable[[discord.Message], Awaitable[None]]
        ) -> DiscordTurnLifecycle:
            return DiscordTurnLifecycle(
                sessionmaker=self.runtime.sessionmaker,
                alert_webhook_url=self.runtime.settings.ops.alert_webhook_url,
                tenant_id=tenant_id,
                budget_channel_id=admission.budget_channel_id,
                requester_id=message.author.id,
                requester_is_admin=is_admin,
                notify_on_completion=admission.shown("completion_pings"),
                trigger_message=message,
                acknowledgment_managed=True,
                render_tables=admission.shown("table_rendering"),
                status_reactions=admission.shown("status_reactions"),
                post_pre_tool_text=admission.shown("pre_tool_messages"),
                card_timer=admission.shown("card_timer"),
                answer_message_cap=admission.answer_message_cap,
                model_marks=marks_to_show,
                conversation_id=str(thread.id),
                send=recorder.sender(thread, turn_card_intent_id=turn_id, transport=transport),
                edit=_edit_message,
                urgent_edit=_urgent_edit_message,
                delete=_delete_message,
                agent_name=admission.display_name(agent.name),
                fallback_active=lambda: transport.fallback_used,
                thread_stopped=watch.is_stopped,
                may_show_failure=self.may_show_failure,
                model_id=shown_model(admission).id,
                turn_id=turn_id,
                markup=self.runtime.turn_deps.markup,
                cancel_view=CancelView(
                    allowed_user_id=message.author.id, cancel=cancel, turn_id=turn_id
                ),
                unprompted=unprompted,
                on_first_post=on_first_post,
                on_replacement=lambda msg: recorder.message(
                    thread, msg, turn_card_intent_id=turn_id
                ),
            )

        turn_card_intent, lifecycle = await post_initial_turn_card(
            self.runtime.sessionmaker,
            tenant_id=tenant_id,
            thread_id=str(thread.id),
            channel_id=parent_channel_id,
            make_lifecycle=_make_lifecycle,
            owner_key=self.runtime.owner_key,
            **self._recorded_on_card(
                thread.id, admitted_message_ids or (str(message.id),), hand=hand
            ),
        )
        if self._messages.queue is None:
            self._committed_message_ids.update(admitted_message_ids or (str(message.id),))
        self._track_live_turn_card(turn_card_intent.id)
        turn_send = recorder.sender(
            thread, turn_card_intent_id=turn_card_intent.id, transport=transport
        )
        # Whichever lifecycle renders the turn: dead-session recovery swaps in a
        # fresh one, and the watermark write and error card must read THAT one.
        lifecycle_holder: list[DiscordTurnLifecycle] = [lifecycle]
        if surface.private_offer is not None:
            surface.audience_refused = lambda: stopped_for_outsiders(lifecycle_holder[0])

        async def _end_card_with_error(text: str) -> None:
            """Turn the still-pending card into the error; raises only if nothing showed."""
            current = lifecycle_holder[0]
            if current.ended:
                # The card already became the answer or its own error card:
                # never overwrite it. The caller posts the error under it.
                raise RuntimeError("turn card already ended")
            with while_wanted(self.may_show_failure):
                if current.message_ref is not None:
                    # No replacement post: retiring the intent below is only right
                    # when the card itself now shows the error.
                    await current.end_card(text)
                else:
                    await turn_send(view=notice_card(text))
            shown_on = current.message_ref
            if shown_on is not None and str(shown_on.id) != current.card_message_id:
                # An earlier edit replaced the card; the original may still show
                # its Stop button, so its intent stays for recovery.
                return
            try:
                await retire_terminal_turn_card(
                    self.runtime.sessionmaker,
                    intent_id=turn_card_intent.id,
                    expected_message_id=current.card_message_id,
                    no_post_confirmed=not current.first_post_attempted,
                )
            except Exception as exc:  # the error is on screen; recovery retires it later
                log.warning("turn.error_card_retire_failed", error_type=type(exc).__name__)

        surface.end_card = _end_card_with_error

        async def _show_ending(card: discord.ui.LayoutView) -> None:
            """End the card of a turn that did not run."""
            with while_wanted(self.may_show_failure):
                if lifecycle.message_ref is not None:
                    await lifecycle.edit_card(**card_edit(card))
                else:
                    await turn_send(view=card)

        # Over a cap the turn waits here, behind its ordinary card, with the
        # same ⌛ a mention queued behind its thread's turn gets (a drained
        # follow-up already carries one). Stop ends the wait like any turn; the
        # max wait is a safeguard that ends the card with the ordinary error.
        # The ⌛ add and remove are background tasks, never awaited here, so a
        # slow reaction call cannot hold up Stop, the max wait or a granted slot.
        assert self.runtime.settings.discord is not None
        marked: list[asyncio.Task[None]] = []

        def _mark_queued() -> None:
            marked.append(self._spawn(self._add_mention_reaction(message, "⌛")))

        async def _unmark_queued(added: asyncio.Task[None]) -> None:
            await asyncio.wait({added})  # removing before the add lands would leave ⌛ behind
            await self._remove_mention_reaction(message, "⌛")

        try:
            slot = await wait_for_slot(
                cancel,
                sessionmaker=self.runtime.sessionmaker,
                tenant_id=tenant_id,
                default_cap=self.runtime.settings.discord.max_concurrent_turns_per_tenant,
                on_queued=_mark_queued if not unprompted and content_override is None else None,
            )
        finally:
            for added in marked:
                self._spawn(_unmark_queued(added))
        if slot != "started":
            ended = {
                "cancelled": "Send a message to start again.",
                "timed_out": QUEUE_TIMED_OUT_TEXT,
                "balance_depleted": admission_refusal_message(
                    "balance_depleted", self.runtime.settings
                ),
                "cap_exceeded": admission_refusal_message("cap_exceeded", self.runtime.settings),
                "allowance_exhausted": admission_refusal_message(
                    "allowance_exhausted", self.runtime.settings
                ),
                "queue_full": TENANT_CAP_NOTICE,
            }[slot]
            ended_card = notice_card(ended, title="Stopped." if slot == "cancelled" else None)
            await _show_ending(ended_card)
            await retire_terminal_turn_card(
                self.runtime.sessionmaker,
                intent_id=turn_card_intent.id,
                expected_message_id=lifecycle.card_message_id,
                no_post_confirmed=not lifecycle.first_post_attempted,
            )
            return

        # The per-turn ceiling clock starts here, once admission
        # has passed and the turn holds its slot, and covers session
        # bind/create (bind_session) plus the driver pump (run_prepared_turn)
        # as ONE shared budget -- admit() and the queue wait are outside it.
        turn_deadline_at = turn_deadline(
            now=self._ingress_clock() if self._ingress_clock is not None else datetime.now(UTC),
            ceiling_s=admission.turn_ceiling_s,
        )

        discord_settings = self.runtime.settings.discord
        assert discord_settings is not None, (
            "_orchestrate called without discord settings — entrypoint must validate at boot"
        )
        # Each caller in a thread keys their own session on their own account,
        # so nobody reuses another caller's session identity.
        session_account_id = admission.account_id

        request = _MessageRequest(
            text=message.content,
            edited=message.edited_at is not None,
            author_id=message.author.id,
            channel_id=message.channel.id,
            message_id=message.id,
            mention_ids=tuple(str(u.id) for u in message.mentions if not getattr(u, "bot", True)),
            attachments=tuple(message.attachments),
        )

        def still_original() -> bool:
            mentions = tuple(str(u.id) for u in message.mentions if not getattr(u, "bot", True))
            return (
                self._unedited.get(request.message_id) is message
                and message.edited_at is None
                and message.content == request.text
                and message.author.id == request.author_id
                and tuple(message.attachments) == request.attachments
                and request.mention_ids == mentions
            )

        def typed_mention(bot_user: discord.ClientUser | None) -> bool:
            return (
                live_typed_mention
                and bot_user is not None
                and is_public_thread(thread)
                and content_override is None
                and request.message_id != request.channel_id
                and not request.edited
                and has_explicit_mention(request.text, bot_user.id)
                and message.edited_at is None
                and not is_eval_tenant(tenant_id)
            )

        def is_opening_mention(
            destination: discord.Thread, bot_user: discord.ClientUser | None
        ) -> bool:
            return (
                opening_thread_matches(
                    destination,
                    message_id=request.message_id,
                    channel_id=request.channel_id,
                    guild_id=guild_id,
                )
                and bot_user is not None
                and typed_mention(bot_user)
            )

        async def open_receiver_place(current: Admission) -> Admission:
            def unbound(
                reason: Literal["edited", "thread", "admission", "facts", "cancelled"],
            ) -> Admission:
                log.info("discord.opening_receiver_unbound", thread_id=thread.id, reason=reason)
                return current

            if not still_original():
                return unbound("edited")
            if not is_opening_mention(thread, self.user):
                return unbound("thread")
            completed = complete_opened_thread_admission(current, thread_id=str(thread.id))
            if completed is None:
                return unbound("admission")
            if cancel.is_set():
                return unbound("cancelled")
            if not await self._opened_thread_facts(
                thread, current, tenant_id=tenant_id, cancel=cancel
            ):
                return unbound("cancelled" if cancel.is_set() else "facts")
            if cancel.is_set():
                return unbound("cancelled")
            if not still_original():
                return unbound("edited")
            return completed

        receiver_settings = self.runtime.turn_deps.settings
        revision = admission.backend_revision
        hosted_receiver_backend = revision is not None and revision.backend in OWNED_PROVIDERS
        opening_receiver_channel_mention = (
            not is_thread_mention
            and content_override is None
            and has_explicit_mention(request.text, self.user.id)
        )
        opening_receiver_candidate = opening_receiver_channel_mention and live_typed_mention
        if (
            opening_receiver_channel_mention
            and not live_typed_mention
            and not request.edited
            and message.edited_at is None
            and not is_eval_tenant(tenant_id)
            and receiver_settings is not None
            and (
                eligible_agent_doors(
                    receiver_settings,
                    agent,
                    workspace=f"discord:{guild_id}",
                    provider=revision.backend,
                )
                if hosted_receiver_backend and revision is not None
                else eligible_agent_doors(receiver_settings, agent, workspace=f"discord:{guild_id}")
            )
        ):
            log.info("discord.opening_receiver_unbound", thread_id=thread.id, reason="not_live")
        if (
            not hosted_receiver_backend
            and opening_receiver_candidate
            and receiver_settings is not None
            and eligible_agent_doors(receiver_settings, agent, workspace=f"discord:{guild_id}")
        ):
            admission = await open_receiver_place(admission)

        # --- Stage two: bind_session (find-or-create, mapping write,
        # recorder binding) -- bind_session(). ---
        try:
            prepared = await bind_session(
                self.runtime.turn_deps,
                admission,
                tenant_id=tenant_id,
                platform="discord",
                external_user_id=str(request.author_id),
                thread_id=str(thread.id),
                session_account_id=session_account_id,
                reuse_existing=is_thread_mention,
                deadline=turn_deadline_at,
            )
        except SessionAgentMismatch as error:
            # Replace this attempt's status card; the mapped session and its
            # workspace remain intact for the previous responder. No handoff
            # binding authorized this responder change (a handoff would have
            # resolved via config.thread_binding_kind == "handoff" instead),
            # so the copy offers the handoff rather than describing an error.
            owner_name = await _resolve_agent_display_name(
                self.runtime.anthropic,
                tenant_id=tenant_id,
                ma_agent_id=error.source_agent_id,
                records=self.runtime.sessionmaker,
            )
            error_text = render_error(
                error,
                request_id=generate_request_id(),
                new_responder=agent.name,
                owner=owner_name,
                channel=f"<#{parent_channel_id}>",
                offer_button=True,
            )
            # Local import: thread_handoff imports this module.
            from daimon.adapters.discord.thread_handoff import hand_over_controls

            controls = hand_over_controls(agent_id=agent.id, agent_name=agent.name)
            summary, separator, remaining = error_text.partition("\nNew thread → ")
            responder, _, request_id_line = remaining.partition("\n`rid: ")
            handoff_card = card_view(
                summary,
                title="Switch agent",
                fields=[("New thread", f"New thread → {responder}")] if separator else [],
                footer=f"rid: {request_id_line.rstrip('`')}" if request_id_line else None,
                controls=controls,
                timeout=None,
            )
            await _show_ending(handoff_card)
            await retire_terminal_turn_card(
                self.runtime.sessionmaker,
                intent_id=turn_card_intent.id,
                expected_message_id=lifecycle.card_message_id,
                no_post_confirmed=not lifecycle.first_post_attempted,
            )
            return
        except SessionPreparationFailed:
            # Nothing was attempted -- bind_session did not run the turn
            # against a configuration nobody asked for, so no turn to render
            # here either; the copy says what was preserved and asks for a retry.
            failure_card = notice_card(render_preparation_failed(agent.name))
            await _show_ending(failure_card)
            await retire_terminal_turn_card(
                self.runtime.sessionmaker,
                intent_id=turn_card_intent.id,
                expected_message_id=lifecycle.card_message_id,
                no_post_confirmed=not lifecycle.first_post_attempted,
            )
            return
        except SessionBusyError as busy:
            # Nothing failed and nothing is misconfigured: the previous turn in
            # this thread is still running, and the session it is running in
            # belongs to the OUTGOING responder. Making the change around it
            # would answer as one agent inside another agent's workspace, so no
            # turn runs here -- the person is told the in-flight message
            # finishes first and the switch applies to their next one. A seal
            # that landed while the turn was prepared, or a session that runs for
            # another audience of this room, defers it the same way with no switch
            # to announce; the next message is prepared for it, so it says to send again.
            busy_card = notice_card(
                render_access_changed_try_again()
                if access_changed(busy.pending_reasons)
                else render_current_work_must_finish(agent.name, handoff=True)
            )
            await _show_ending(busy_card)
            await retire_terminal_turn_card(
                self.runtime.sessionmaker,
                intent_id=turn_card_intent.id,
                expected_message_id=lifecycle.card_message_id,
                no_post_confirmed=not lifecycle.first_post_attempted,
            )
            return

        log.info(
            "session.ready",
            session_id=prepared.ma_session_id,
            thread_id=thread.id,
            reused=prepared.reused,
        )
        watch.session_id = prepared.ma_session_id
        if lifecycle.model_marked:
            async with self.runtime.sessionmaker.begin() as marks_session:
                await record_model_marks(
                    marks_session,
                    tenant_id=tenant_id,
                    platform="discord",
                    thread_id=str(thread.id),
                    marks=marks_to_show,
                )
        # What happened to the workspace is the agent's to say, from the turn controls.
        session_state = (
            None
            if prepared.continuity.state == "continued"
            else prepared.continuity.session_state()
        )

        outcome: RunOutcome | None = None
        marker: TurnMarker | None = None
        archive_after = False
        try:
            # Flag the turn as in flight. The render loop lives in THIS process, so
            # if the container is recreated mid-turn the embed freezes forever while
            # MA completes and bills the answer server-side. Recording the embed's
            # id is what lets the next boot find it and say so.
            if prepared.mapping_id is not None and lifecycle.final_message_id is not None:
                marker = TurnMarker(lifecycle.final_message_id)
                await write_turn_marker(
                    self.runtime.sessionmaker,
                    marker,
                    prepared.mapping_id,
                    now=datetime.now(UTC),
                    owner_key=self.runtime.owner_key,
                    deadline=turn_deadline_at,
                )

            # Names-only <keys> context: stored key names for THIS agent, named
            # only while the mounted `.env` is still exactly today's agent_files
            # rows (see `list_mounted_key_names`). One extra read per turn.
            async with self.runtime.sessionmaker() as _keys_session:
                _live_row_for_keys = await get_live_thread_session(
                    _keys_session,
                    tenant_id=tenant_id,
                    platform="discord",
                    thread_id=str(thread.id),
                    account_id=session_account_id,
                )
                key_names = await list_mounted_key_names(
                    _keys_session,
                    tenant_id=tenant_id,
                    agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(agent.id)),
                    env_sha256=answering_env_sha256(prepared, _live_row_for_keys),
                )

            # Split trigger-message attachments: API-consumable images → vision
            # blocks; everything else (data files, unsupported/oversized images)
            # → signed CDN URL surfaced to the agent (it has bash + network egress
            # and curls the file itself). If it needs the file on a notebook
            # workspace to publish, it uploads on demand via the
            # create_attachment_upload_url MCP tool — the bot no longer uploads
            # eagerly, so there is nothing to silently skip.
            #
            # attachments_override (drain path) replaces message.attachments
            # wholesale with the merged attachments from all of the queued
            # author's messages -- otherwise only the first queued message's
            # attachments would ever reach the turn.
            attachments = (
                attachments_override if attachments_override is not None else message.attachments
            )
            target = thread or message.channel

            # --- Build user message (XML history for thread mentions, raw for channel) ---
            # Continuation turns (reused session with a watermark) use delta context
            # (messages since the watermark). First turns use the full snapshot.
            # History images are intentionally NOT inlined as vision blocks: MA
            # persists and replays every image block across turns, so re-sending the
            # thread's history images each turn compounds the per-request image count
            # past the API's 20-image threshold, which drops its per-image dimension
            # limit from 8000px to 2000px and 400s ordinary photos. History images
            # already carry url= in their <attachment/> XML, so the agent can curl +
            # read them on demand instead. (build_context_xml still reports the
            # history image attachments; we just don't download them here.)
            # The turn's own status card is already posted and would read as an empty
            # message from the agent right before the query. Earlier turns' cards stay.
            own_card_ids = tuple(i for i in (lifecycle.card_message_id,) if i is not None)

            post_agent = PostAgentNames(
                self.runtime.sessionmaker, self.runtime.anthropic, tenant_id
            )

            if isinstance(room, discord.Thread):
                if prepared.reused and prepared.watermark is not None:
                    user_message, _ = await build_delta_xml(
                        thread,
                        trigger=message,
                        after_message_id=int(prepared.watermark),
                        bot_user_id=self.user.id if self.user else None,
                        bot_display_name=discord_settings.bot_display_name,
                        is_admin=is_admin,
                        unprompted=unprompted,
                        key_names=key_names,
                        excluded_message_ids=(
                            *(
                                _live_row_for_keys.delivered_answer_chunk_ids or ()
                                if _live_row_for_keys is not None
                                and _live_row_for_keys.id == prepared.mapping_id
                                else ()
                            ),
                            *own_card_ids,
                        ),
                        query_text=content_override,
                        query_message_ids=tuple(int(i) for i in admitted_message_ids),
                        query_messages=query_messages,
                        post_agent=post_agent,
                    )
                else:
                    user_message, _ = await build_context_xml(
                        thread,
                        trigger=message,
                        limit=admission.history_depth.replay,
                        bot_user_id=self.user.id if self.user else None,
                        bot_display_name=discord_settings.bot_display_name,
                        is_admin=is_admin,
                        unprompted=unprompted,
                        key_names=key_names,
                        query_text=content_override,
                        query_message_ids=tuple(int(i) for i in admitted_message_ids),
                        query_messages=query_messages,
                        excluded_message_ids=own_card_ids,
                        post_agent=post_agent,
                    )
            else:
                if isinstance(message.channel, discord.TextChannel):
                    user_message, _ = await build_channel_context_xml(
                        message.channel,
                        trigger=message,
                        thread=thread,
                        limit=admission.history_depth.backfill,
                        bot_user_id=self.user.id if self.user else None,
                        bot_display_name=discord_settings.bot_display_name,
                        is_admin=is_admin,
                        key_names=key_names,
                        query_text=content_override,
                        query_message_ids=tuple(int(i) for i in admitted_message_ids),
                        query_messages=query_messages,
                        post_agent=post_agent,
                    )
                else:
                    # Forum/voice channels: fall back to raw message content
                    user_message = (
                        content_override if content_override is not None else message.content
                    )

            # Inline only the trigger message's images as base64 vision blocks.
            # Images we can't inline (too large, too many, unsupported, fetch error)
            # are not dropped: their signed CDN URL is surfaced in the prefix so the
            # agent can still reach them (curl + read to view, or pass to an external
            # API). Inlined images get a URL line too, a handle for external APIs.
            attachment_prefix, image_blocks = await prepare_attachments(attachments)
            forward_messages = query_messages or (message,)
            # A forward from a sealed channel stays out of every turn but that channel's own.
            sealed_sources = await self._sealed_forward_sources(forward_messages, room, tenant_id)

            def _prefix_with_forwards(*, omit_oversized_image_urls: bool) -> str:
                # A forwarded message's content is untrusted text the person could see.
                forwarded = "\n".join(
                    forwarded_lines(
                        forward_messages,
                        omit_oversized_image_urls=omit_oversized_image_urls,
                        sealed_sources=sealed_sources,
                        parent_of=lambda channel_id: getattr(
                            self.get_channel(channel_id), "parent_id", None
                        ),
                    )
                )
                return "\n".join(part for part in (attachment_prefix, forwarded) if part)

            synthetic_prefix = _prefix_with_forwards(omit_oversized_image_urls=False)
            if synthetic_prefix:
                user_message = synthetic_prefix + "\n" + user_message

            # --- Run the turn (run_prepared_turn owns the driver
            # call and the one-shot dead-session recovery cycle). ---

            async def _reseed_user_message() -> str:
                """Full history re-seed for the recreated session (dead-session recovery).

                ``omit_oversized_image_urls=True`` is what stops recovery from
                recreating the failure it is recovering from. An oversized image in
                the history is the most likely reason the previous session died:
                the agent curls the URL, ``read``s it at full size, and MA
                terminates the session. Reseeding that same URL into the fresh
                session just repeats it, so the thread recovers, dies, recovers,
                dies -- each cycle billing a full agentic run. Observed on a staging
                thread: two consecutive recoveries burned 243k
                then 62k input tokens and both ended terminated. Withholding the
                URL (rather than only warning about it, which the model may ignore)
                is what actually breaks the loop.
                """
                full_message, _ = await build_context_xml(
                    thread,
                    trigger=message,
                    limit=admission.history_depth.replay,
                    bot_user_id=self.user.id if self.user else None,
                    bot_display_name=discord_settings.bot_display_name,
                    omit_oversized_image_urls=True,
                    is_admin=is_admin,
                    unprompted=unprompted,
                    key_names=key_names,
                    query_text=content_override,
                    query_message_ids=tuple(int(i) for i in admitted_message_ids),
                    query_messages=query_messages,
                    excluded_message_ids=(
                        *own_card_ids,
                        *(i for i in (lifecycle_holder[0].card_message_id,) if i is not None),
                    ),
                    post_agent=post_agent,
                )
                reseed_prefix = _prefix_with_forwards(omit_oversized_image_urls=True)
                if reseed_prefix:
                    full_message = reseed_prefix + "\n" + full_message
                async with self.runtime.sessionmaker() as session:
                    recovery_origin = await get_active_origin(
                        session,
                        origin_id=origin.id,
                        tenant_id=tenant_id,
                        account_id=admission.account_id,
                        platform="discord",
                        now=datetime.now(UTC),
                    )
                if recovery_origin is None:
                    raise UserFacingError("This setup expired. Mention me again to continue.")
                return (
                    render_turn_origin(
                        recovery_origin,
                        **backend_facts(admission),
                        responder_handle=_responder_handle(self.runtime.settings),
                        session_state=session_state,
                        effective_is_admin=admission.is_admin,
                    )
                    + "\n"
                    + full_message
                )

            def _recovery_lifecycle(cancel_event: asyncio.Event) -> TurnLifecycle:
                self._typed_stops.watch(
                    thread.id, requester_id=request.author_id, cancel=cancel_event
                )
                new_lifecycle = DiscordTurnLifecycle(
                    sessionmaker=self.runtime.sessionmaker,
                    alert_webhook_url=self.runtime.settings.ops.alert_webhook_url,
                    tenant_id=tenant_id,
                    budget_channel_id=admission.budget_channel_id,
                    requester_id=request.author_id,
                    requester_is_admin=is_admin,
                    notify_on_completion=admission.shown("completion_pings"),
                    trigger_message=message,
                    acknowledgment_managed=True,
                    render_tables=admission.shown("table_rendering"),
                    status_reactions=admission.shown("status_reactions"),
                    post_pre_tool_text=admission.shown("pre_tool_messages"),
                    card_timer=admission.shown("card_timer"),
                    answer_message_cap=admission.answer_message_cap,
                    send=turn_send,
                    edit=_edit_message,
                    urgent_edit=_urgent_edit_message,
                    delete=_delete_message,
                    agent_name=admission.display_name(agent.name),
                    fallback_active=lambda: transport.fallback_used,
                    thread_stopped=watch.is_stopped,
                    may_show_failure=self.may_show_failure,
                    model_id=shown_model(admission).id,
                    turn_id=turn_card_intent.id,
                    markup=self.runtime.turn_deps.markup,
                    cancel_view=CancelView(
                        allowed_user_id=request.author_id,
                        cancel=cancel_event,
                        turn_id=turn_card_intent.id,
                    ),
                    # Take over the failed attempt's message so its upstream-error
                    # card is edited into this turn's card rather than left
                    # standing next to a second, successful message.
                    adopt_message_ref=lifecycle.release_message_ref(),
                    adopt_pending_progress=lifecycle,
                    unprompted=unprompted,
                    on_replacement=lambda msg: recorder.message(
                        thread, msg, turn_card_intent_id=turn_card_intent.id
                    ),
                )
                lifecycle_holder[0] = new_lifecycle
                return new_lifecycle

            log.info(
                "turn.started",
                guild_id=guild_id,
                channel_id=parent_channel_id,
                thread_id=thread.id,
                session_id=prepared.ma_session_id,
            )

            if prepared.hosted_reads_company_data and opening_receiver_candidate:
                prepared = replace(
                    prepared, admission=await open_receiver_place(prepared.admission)
                )
            elif (
                hosted_receiver_backend
                and opening_receiver_candidate
                and revision is not None
                and receiver_settings is not None
                and is_opening_mention(thread, self.user)
                and eligible_agent_doors(
                    receiver_settings,
                    agent,
                    workspace=f"discord:{guild_id}",
                    provider=revision.backend,
                )
            ):
                log.info("discord.opening_receiver_unbound", thread_id=thread.id, reason="mount")

            direct_mention_message_id = (
                str(request.message_id)
                if (not hosted_receiver_backend or prepared.hosted_reads_company_data)
                and typed_mention(self.user)
                and is_direct_mention_admission(prepared.admission, thread_id=str(thread.id))
                else None
            )
            origin_context = turn_origin(
                self.runtime.sessionmaker,
                tenant_id=tenant_id,
                account_id=admission.account_id,
                platform="discord",
                parent_channel_id=parent_channel_id,
                thread_id=str(thread.id),
                public_thread=is_public_thread(thread),
                responder_ma_agent_id=str(agent.id),
                responder_name=admission.config.agent_name or agent.name,
                configuration_target_ma_agent_id=admission.config.configuration_target_ma_agent_id,
                configuration_target_name=admission.config.configuration_target_name,
                role=Role.ADMIN if admission.is_platform_admin else Role.USER,
                sender_foreign=admission.hold is not None and admission.hold.client,
                shared_channel=admission.shared_channel,
                is_setup=admission.config.thread_binding_kind == "setup",
                message_text=request.text,
                queued_message=content_override is not None,
                # A thread opened from this message lives beside it: the message
                # stays readable in the channel it was posted in.
                platform_channel_id=str(request.channel_id),
                platform_message_id=str(request.message_id),
                direct_mention_message_id=direct_mention_message_id,
                direct_mention_user_id=(
                    str(request.author_id) if direct_mention_message_id is not None else None
                ),
                mention_check=still_original,
            )

            watch.phase = "running"
            async with origin_context as origin:
                outcome = await run_prepared_turn(
                    self.runtime.turn_deps,
                    prepared,
                    tenant_id=tenant_id,
                    platform="discord",
                    thread_id=str(thread.id),
                    external_user_id=str(request.author_id),
                    context_mention_ids=tuple(
                        str(u.id) for u in message.mentions if not getattr(u, "bot", True)
                    ),
                    context_message_text=message.content,
                    user_message=(
                        render_turn_origin(
                            origin,
                            **backend_facts(admission),
                            responder_handle=_responder_handle(self.runtime.settings),
                            session_state=session_state,
                            effective_is_admin=admission.is_admin,
                        )
                        + "\n"
                        + user_message
                    ),
                    # A reply nobody asked for has no request to look up.
                    request_text=(
                        None
                        if unprompted
                        else content_override
                        if content_override is not None
                        else message.content
                    ),
                    request_attachments_text=attachment_prefix,
                    lifecycle=lifecycle,
                    turn_card_intent_id=turn_card_intent.id,
                    cancel=cancel,
                    reseed_user_message=_reseed_user_message,
                    recovery_lifecycle=_recovery_lifecycle,
                    image_blocks=image_blocks,
                    video_attachments=video_attachments(attachments),
                    workspace_files=workspace_files(attachments),
                    render_interval_s=2.0,
                    deadline=turn_deadline_at,
                    confirm_write=discord_confirmation_hook(
                        thread,
                        runtime=self.runtime,
                        tenant_id=tenant_id,
                        account_id=admission.account_id,
                        admission=admission,
                        client=self,
                    ),
                    marker=marker,
                    room_write=(
                        self.write_host(thread) if direct_mention_message_id is not None else None
                    ),
                    direct_mention_message_id=origin.direct_mention_message_id,
                    mention_check=still_original,
                    **provider_action_options(
                        prepared,
                        lambda: discord_provider_action_hook(
                            thread,
                            thread_id=str(thread.id),
                            channel_id=thread.id,
                        ),
                    ),
                )
                await end_card_refused_by_the_room(lifecycle_holder[0], surface.end_card)
                # The run ended the card itself (answer, or red error card).
                surface.end_card = None
                archive_after = await self._archive_requested(origin.id)
        finally:
            # Runs on any exception, not just the happy path: whatever else
            # went wrong, the thread must not be left holding its active_turn
            # marker -- except when the shutdown drain cancelled the turn, whose
            # still-running session the next process's orphan sweep recovers
            # through that marker. A dead-session recovery notes its replacement
            # mapping on the marker, so that is released too. A ceiling breach is not
            # a special case here: run_prepared_turn already marked the
            # active mapping dead and returns a normal RunOutcome, so it takes
            # this same path.
            try:
                await self._interrupt_stopped_turn(
                    thread.id,
                    tenant_id,
                    prepared,
                    prepared.ma_session_id,
                    outcome.ma_session_id if outcome is not None else None,
                )
            finally:
                await release_turn_marker(
                    self.runtime.sessionmaker,
                    self.runtime.turn_deps.running_turns,
                    marker,
                    turn_finished=lifecycle_holder[0].turn_finished,
                )
            if outcome is not None and not lifecycle_holder[0].card_discard_failed:
                await retire_terminal_turn_card(
                    self.runtime.sessionmaker,
                    intent_id=turn_card_intent.id,
                    expected_message_id=lifecycle_holder[0].card_message_id,
                    allow_prepared_without_message=not lifecycle_holder[0].first_post_attempted,
                )

        # Reached only on the non-exceptional path -- any raise inside the try
        # propagates past this point once the finally block above has run.
        assert outcome is not None
        log_anthropic_overload(
            outcome.state.error.cause if outcome.state.error is not None else None,
            tenant_id=tenant_id,
            path="mention",
            alert_webhook_url=self.runtime.settings.ops.alert_webhook_url,
        )
        if self._thread_stops.get(thread.id) is not None:
            # The thread is gone or closed: the turn was interrupted and there is no
            # answer, notice, reaction, file or archive left to deliver.
            return
        state = outcome.state
        mapping_id = outcome.mapping_id
        final_lifecycle = lifecycle_holder[0]

        if state.error is not None:
            log.warning(
                "turn.error",
                thread_id=thread.id,
                session_id=outcome.ma_session_id,
                kind=state.error.kind,
            )
        else:
            log.info("turn.completed", thread_id=thread.id, session_id=outcome.ma_session_id)
            # --- Persist consumed-input boundary and delivered answer chunks ---
            if mapping_id is not None and final_lifecycle.watermark_message_id is not None:
                async with self.runtime.sessionmaker() as _wm_session:
                    await update_watermark(
                        _wm_session,
                        id=mapping_id,
                        watermark_message_id=final_lifecycle.watermark_message_id,
                        delivered_answer_chunk_ids=final_lifecycle.delivered_answer_chunk_ids,
                    )
                    await _wm_session.commit()
            # The lifecycle flag below excludes a cancelled turn, which also
            # reaches this branch with a non-None final_message_id -- seeding
            # the vote affordance under a cancellation notice is exactly what
            # this guard prevents. Not gated on mapping_id, which is about
            # session mapping, not whether the turn actually answered.
            if (
                final_lifecycle.was_answered
                and final_lifecycle.feedback_message_id is not None
                and prepared.admission.shown("message_feedback")
            ):
                await seed_feedback_reactions(
                    thread,
                    message_id=final_lifecycle.feedback_message_id,
                    escalate=prepared.admission.feature_on("support_escalation"),
                )
            # A change queued behind this turn (it was already running when the
            # change landed) applies at the caller's NEXT message, not this one
            # -- said only after the answer, so it never reads as a caveat on
            # work that already finished.
            if prepared.continuity.pending:
                await turn_send(
                    view=notice_card(render_current_work_must_finish(agent.name, handoff=False))
                )
            if surface.private_offer is not None:
                await self._offer_after_answer(
                    surface, thread=thread, answered=final_lifecycle.was_answered, send=turn_send
                )
            # Any task handed to another agent in THIS thread, with work to
            # continue, gets its first turn dispatched now -- still inside this
            # turn's concurrency guard, so nothing else can land in the thread
            # first.
            await self._dispatch_continuations(
                tenant_id=tenant_id, thread=thread, guild_id=guild_id
            )
        self._schedule_output_sweep(
            outcome,
            thread=thread,
            tenant_id=tenant_id,
            lifecycle=final_lifecycle,
            person_started=started_by_person(prepared.admission),
        )
        if archive_after:
            await self._archive_after_outputs(outcome, thread)
