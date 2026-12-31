"""SlackApp Socket Mode listener skeleton.

Ack-first entry point with dedup gate, per-event token resolution,
Slack Connect requester handling (members of another workspace run held),
uninstall teardown routing, and SIGTERM drain.  Turn orchestration is delegated here.
fills in ``_orchestrate``.

Error boundary: ``_handle_app_mention`` is the named listener boundary.
Core helpers (stores, crypto) carry no try/except — they propagate to here.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import time
import uuid
from collections.abc import Awaitable, Callable, Coroutine
from datetime import UTC, datetime
from typing import Any, Literal, cast

import aiohttp
import anthropic
import structlog
from cryptography.fernet import InvalidToken
from daimon.adapters.slack import connection_cards, workflow_asks, workflow_cards
from daimon.adapters.slack.admin import WorkspaceWebClient, resolve_requester
from daimon.adapters.slack.agent_setup.actions import (
    handle_agent_setup_action,
    handle_agent_setup_command,
    model_suggestions,
)
from daimon.adapters.slack.agent_setup.add_skill import (
    evaluate_add_skill_submission,
    run_add_skill_submission,
)
from daimon.adapters.slack.agent_setup.avatar import evaluate_avatar_submission
from daimon.adapters.slack.agent_setup.channel_skills import (
    evaluate_channel_skills_submission,
    run_channel_skills_submission,
)
from daimon.adapters.slack.agent_setup.operator_tokens import (
    evaluate_operator_token_submission,
    run_operator_token_submission,
)
from daimon.adapters.slack.agent_setup.panel_views import (
    ACTION_BACKEND_SELECT,
    CALLBACK_ADD_SKILL,
    CALLBACK_AVATAR_UPLOAD,
    CALLBACK_CHANNEL_SKILLS,
    CALLBACK_OPERATOR_MINT,
)
from daimon.adapters.slack.agent_setup.state import decode_private_metadata
from daimon.adapters.slack.agent_setup.submit import (
    evaluate_new_agent_submission,
    run_new_agent_submission,
)
from daimon.adapters.slack.attachments import attachments_for_turn, proxy_context
from daimon.adapters.slack.billing_panel.actions import (
    handle_billing_command,
    handle_panel_action,
    handle_topup_select,
)
from daimon.adapters.slack.billing_panel.redeem import (
    REDEEM_CALLBACK_ID,
    evaluate_redeem_submission,
    handle_redeem_open,
    run_redeem_submission,
)
from daimon.adapters.slack.billing_panel.views import PANEL_ACTION_IDS, REDEEM_OPEN_ACTION_ID
from daimon.adapters.slack.blockkit import (
    error_blocks_from_text,
    notice_fields,
    notice_update_fields,
)
from daimon.adapters.slack.boot_sweep import (
    recover_slack_card_intents,
    retire_orphaned_turns,
    snapshot_slack_card_intents,
    stop_orphan_sessions,
)
from daimon.adapters.slack.budget_notice import slack_budget_alerter, with_budget_notifier
from daimon.adapters.slack.channel_listing import list_all_once
from daimon.adapters.slack.channel_reads import load_channel_read_policy
from daimon.adapters.slack.click_replies import CLICK_REPLY_ERRORS
from daimon.adapters.slack.connection_cards import retire_lapsed_sign_ins
from daimon.adapters.slack.context import (
    build_channel_context_xml,
    build_context_xml,
    build_delta_xml,
)
from daimon.adapters.slack.continuation_dispatch import dispatch_pending_continuations
from daimon.adapters.slack.credential_requests import (
    evaluate_credential_submission,
    handle_credential_request_click,
    refuse_retired_submission,
    run_connect_submission,
    run_env_credential_submission,
    run_env_file_credential_submission,
    run_repo_bind_credential_submission,
    run_skill_repo_credential_submission,
)
from daimon.adapters.slack.direct_messages import (
    DM_PICK_ACTION_ID,
    go_on_in_private,
    handle_direct_message,
    handle_dm_agent_pick,
    handle_dm_command,
    is_direct_message_event,
    tell_lapsed_reminders,
)
from daimon.adapters.slack.errors import (
    TURN_ERRORS,
    TurnFailure,
    bound_request_id,
    not_set_up_notice,
    render_error,
    render_error_notice,
    setup_out_of_date_notice,
)
from daimon.adapters.slack.external_access import (
    TRY_AGAIN_NOTICE,
    external_action_allowed,
    external_submission_allowed,
    host_only_notice,
    refusal_view,
    refuse_external_click,
)
from daimon.adapters.slack.feedback import (
    FEEDBACK_DETAILS_ACTION_ID,
    evaluate_feedback_text_submission,
    handle_feedback_details_click,
    handle_feedback_vote,
    run_feedback_text_submission,
)
from daimon.adapters.slack.gating import (
    is_external_interactive,
    is_plain_text_mention_event,
    mentions_bot,
    payload_proves_host,
)
from daimon.adapters.slack.github_connect import (
    ACTION_CANCEL,
    ACTION_UPDATE,
    handle_github_cancel_click,
    handle_github_command,
    handle_github_update_click,
)
from daimon.adapters.slack.help import handle_help_command
from daimon.adapters.slack.here import (
    handle_here_command,
    handle_make_confidential,
)
from daimon.adapters.slack.interactions import build_retry_handlers, resolve_web_client
from daimon.adapters.slack.lifecycle import SlackTurnLifecycle
from daimon.adapters.slack.member_sync import SlackMemberSync
from daimon.adapters.slack.memory import handle_memory_command
from daimon.adapters.slack.model_search import option_groups
from daimon.adapters.slack.names import (
    event_channel,
    remember_event_channel,
    remember_payload_names,
)
from daimon.adapters.slack.output_delivery import deliver_session_outputs
from daimon.adapters.slack.own_cards import handle_own_card_click, is_own_card_action
from daimon.adapters.slack.privacy_panel.actions import (
    handle_privacy_block_action,
    handle_privacy_command,
)
from daimon.adapters.slack.privacy_panel.submit import (
    evaluate_delete_submission,
    run_purge_and_update,
)
from daimon.adapters.slack.provider_actions import ACTION_PREFIX as PROVIDER_ACTION_PREFIX
from daimon.adapters.slack.provider_actions import SlackProviderActions, provider_action_options
from daimon.adapters.slack.requester_org import decide_requester_org
from daimon.adapters.slack.routine_delivery import make_slack_owner_dm, make_slack_poster
from daimon.adapters.slack.routines_panel.actions import (
    handle_routine_action,
    handle_routines_command,
)
from daimon.adapters.slack.routines_panel.submit import (
    evaluate_routines_create_submission,
    run_routines_create_submission,
    run_routines_delete_submission,
)
from daimon.adapters.slack.runtime import (
    SlackRuntime,
    admission_refusal_message,
    resolve_bot_display_name,
    responder_account,
    responder_handle,
)
from daimon.adapters.slack.settings import (
    handle_settings_change,
    handle_settings_command,
    is_settings_action,
)
from daimon.adapters.slack.setup_conversations import handle_setup_lifecycle
from daimon.adapters.slack.shared_channel import (
    ENVELOPE_EXT_SHARED_KEY,
    SharedChannelProbe,
    handle_shared_channel_event,
)
from daimon.adapters.slack.support_escalation import (
    ASK_HUMAN_ACTION_ID,
    SUPPORT_CALLBACK_ID,
    SupportSubmission,
    evaluate_menu_submission,
    evaluate_support_submission,
    handle_ask_human_click,
    handle_option_pick,
    run_support_submission,
)
from daimon.adapters.slack.support_menu_form import MENU_CALLBACK_ID, OPTION_ACTION_ID
from daimon.adapters.slack.support_post import (
    SETTLE_ACCEPT_ACTION_ID,
    SETTLE_DECLINE_ACTION_ID,
    SETTLE_SET_ACTION_ID,
)
from daimon.adapters.slack.support_settle import (
    SETTLE_CALLBACK_ID,
    evaluate_settle_submission,
    handle_settle_click,
    run_settle_submission,
)
from daimon.adapters.slack.thread_handoff import (
    HAND_OVER_ACTION_ID,
    build_hand_over_blocks,
    handle_hand_over_click,
)
from daimon.adapters.slack.thread_model import (
    PICK_ACTION_ID as THREAD_MODEL_PICK_ACTION_ID,
)
from daimon.adapters.slack.thread_model import (
    SHORTCUT_CALLBACK_ID as THREAD_MODEL_SHORTCUT_ID,
)
from daimon.adapters.slack.thread_model import (
    THREAD_MODEL_ACTION_IDS,
    handle_thread_model_cancel,
    handle_thread_model_confirm,
    handle_thread_model_pick,
    handle_thread_model_shortcut,
    thread_model_suggestions,
)
from daimon.adapters.slack.tool_confirmation import (
    CONFIRMATION_CUSTOM_ID_PREFIX,
)
from daimon.adapters.slack.vision import (
    SlackFile,
    video_attachments,
    workspace_files,
)
from daimon.adapters.slack.watch_access import require_watch_post_access
from daimon.adapters.slack.workflow_cards import (
    FORM_CALLBACK_ID,
    card_editor,
    card_sender,
    handle_workflow_click,
    handle_workflows_command,
    is_workflow_action,
    submit_job,
    web_at,
)
from daimon.adapters.slack.workflow_delivery import make_slack_workflow_poster
from daimon.core.access_policy import DM_SCOPE_PREFIX, real_thread_id
from daimon.core.agent_identity import (
    AgentIdentity,
    identity_enabled_for,
    is_builtin_agent,
    resolve_agent_identity,
)
from daimon.core.anthropic_guard import guard_selfhosted_channel
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.channel_budget_notice import run_budget_alert_poller
from daimon.core.channel_listing import run_channel_listing
from daimon.core.connections import chat_cards as connection_chat_cards
from daimon.core.continuity.continuation import (
    WATCH_REASONS,
    check_wake_responder,
    continuation_attended,
    load_asking_agent_id,
)
from daimon.core.continuity.messages import (
    access_changed,
    render_access_changed_try_again,
    render_current_work_must_finish,
    render_preparation_failed,
    render_responder_changed_without_handoff,
)
from daimon.core.continuity.wakes import WakeThread, run_wake_poller, skip_thread_wakes
from daimon.core.credential_requests import SLACK_ACTION_ID as SLACK_CREDENTIAL_ACTION_ID
from daimon.core.defaults.provisioning import teardown_slack_install
from daimon.core.dm_access import CHAT_OVER, private_chat_over
from daimon.core.errors import DaimonError, UserFacingError
from daimon.core.features.registry import limit_int
from daimon.core.features.snapshot import FeaturePlace, place_feature
from daimon.core.fire.delivery import routine_poster
from daimon.core.github_connect_delivery import run_connect_notice_poller
from daimon.core.github_credentials import build_multifernet, decrypt_token
from daimon.core.github_request_cards import slack_dm_card_text
from daimon.core.github_request_expiry import run_request_expiry_poller
from daimon.core.host_calls import wake_prefix
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.observability import capture_exception_with_scope
from daimon.core.ops_events import OpsEvent, report_ops_event
from daimon.core.outbound.opt_out import untag_opted_out
from daimon.core.output_runtime import OutputRuntime
from daimon.core.platform_words import words_for
from daimon.core.routine_delivery import run_delivery_poller
from daimon.core.stores.answering import current_answer_name
from daimon.core.stores.credential_requests import peek_credential_request
from daimon.core.stores.domain import Role, TaskContinuationRow
from daimon.core.stores.github_access_requests import AccessRequest
from daimon.core.stores.github_connect_notices import ConnectNotice
from daimon.core.stores.slack_bot_tokens import get_slack_bot_token
from daimon.core.stores.slack_event_dedup import insert_if_new
from daimon.core.stores.slack_turn_contexts import (
    create_slack_turn_context,
    delete_slack_turn_context,
)
from daimon.core.stores.tenants import get_tenant, get_tenant_liveness, get_turn_cap
from daimon.core.stores.thread_agent_bindings import get_binding as get_setup_binding
from daimon.core.stores.thread_sessions import (
    clear_active_turn,
    get_live_thread_session,
    mark_turn_active,
    update_watermark,
)
from daimon.core.stores.turn_card_intents import (
    create_turn_card_intent,
    record_turn_card_message,
    retire_turn_card_intent,
)
from daimon.core.stores.turn_origins import get_active_origin
from daimon.core.turn import turn_deadline
from daimon.core.turn.admission import (
    Admission,
    AdmissionDenied,
    MissingTurnConfigError,
    admit,
    backend_facts,
)
from daimon.core.turn.bookkeeping import release_turn_markers
from daimon.core.turn.errors import (
    SessionAgentMismatch,
    SessionBusyError,
    SessionPreparationFailed,
)
from daimon.core.turn.lifecycle import TurnLifecycle
from daimon.core.turn.mutation_gate import send_prefix
from daimon.core.turn.outcomes import observe_turn, record_refusal
from daimon.core.turn.prepare import bind_session
from daimon.core.turn.protection import protection_state, turn_target_protected
from daimon.core.turn.run import RunOutcome, run_prepared_turn
from daimon.core.turn.shown_model import shown_model
from daimon.core.turn.slots import (
    QUEUE_TIMED_OUT_TEXT,
    holding,
    release_turn_slot,
    wait_for_slot,
)
from daimon.core.turn.state import ToolUseBlock
from daimon.core.turn.steering import Attached
from daimon.core.turn.thread_queue import (
    QUEUE_NOTICE,
    HeldThreads,
    ThreadQueue,
    claim_dispatch,
    dispatch_and_drain,
    group_by_author,
    release_thread,
)
from daimon.core.turn_keys import answering_env_sha256, list_mounted_key_names
from daimon.core.turn_origin import (
    build_handoff_notice,
    render_turn_origin,
    turn_origin,
)
from daimon.core.turn_queue import TurnQueue
from daimon.core.workflows import answers, chat_cards
from daimon.core.workspace_admission import AllowedWorkspaces
from mux.errors import MuxError, ProviderError, ScopeViolation
from slack_sdk.errors import SlackApiError
from slack_sdk.socket_mode.async_client import AsyncBaseSocketModeClient
from slack_sdk.socket_mode.request import SocketModeRequest
from slack_sdk.socket_mode.response import SocketModeResponse
from slack_sdk.web.async_client import AsyncWebClient
from sqlalchemy.exc import SQLAlchemyError

log = structlog.get_logger()
TENANT_CAP_NOTICE = (
    f"This {words_for('slack').space} has too many chats at once right now — try again in a moment."
)

# Grace window for graceful shutdown drain. Must be strictly less
# than the deployment's 90s stop grace: the drain, the cleanup wait for
# cancelled turns, client.close() and the health-server cleanup all follow it.
_DRAIN_GRACE_S: float = 50.0
_DRAIN_CLEANUP_S: float = 5.0

# Recovery gates turn admission, so retry transient failures with a capped
# delay instead of leaving the process permanently unable to turn.
_ORPHAN_RECOVERY_RETRY_DELAY_S: float = 1.0
_ORPHAN_RECOVERY_MAX_RETRY_DELAY_S: float = 30.0

# Marks a request queued behind the thread's active turn.
_PENDING_REACTION = "hourglass_flowing_sand"

_CANCEL_NOT_AUTHOR = "Only the person who asked, or a workspace admin, can stop this reply."
_CANCEL_ROLE_UNKNOWN = "I couldn't check your role just now. Try again in a moment."
_CANCEL_TURN_ENDED = "This reply has already finished — there is nothing left to cancel."


def _log_bg_task_exception(task: asyncio.Task[None]) -> None:
    """Done-callback: surface escaped background-task exceptions immediately
    instead of asyncio's GC-time 'Task exception was never retrieved'."""
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        log.error("bg_task_failed", task_name=task.get_name(), exc_info=exc)


#: How long a positive host-member verdict is reused.
_HOST_MEMBER_TTL_S = 600.0
#: The longest a membership lookup may hold an acknowledgement or a 3-second trigger id.
_HOST_CHECK_TIMEOUT_S = 1.5

type HostCheck = Literal["member", "not_member", "unavailable"]


def _payload_team_id(payload: dict[str, Any]) -> str:
    """The workspace an interactive payload is addressed to (the host)."""
    team: dict[str, Any] = payload.get("team") or {}
    return str(team.get("id") or "")


def _payload_ids(payload: dict[str, Any]) -> tuple[str, str]:
    """The (team_id, user_id) a view submission came from."""
    user: dict[str, Any] = payload.get("user") or {}
    return _payload_team_id(payload), str(user.get("id") or "")


def _view_metadata(payload: dict[str, Any]) -> dict[str, Any]:
    view: dict[str, Any] = payload.get("view") or {}
    return decode_private_metadata(str(view.get("private_metadata") or ""))


type _SubmissionJob = Callable[[], Coroutine[Any, Any, None]]
# What a view submission acks with (None: an empty ack) and the job to spawn after.
type _Submitted = tuple[dict[str, Any] | None, _SubmissionJob | None]
type _SubmissionHandler = Callable[[dict[str, Any]], Awaitable[_Submitted]]


def _reaction(event: dict[str, Any]) -> str:
    """A queued message's mark: 👀 once a running reply took it, else ⌛."""
    return "eyes" if event.get("_steered") else _PENDING_REACTION


def _author_id(event: dict[str, Any]) -> str:
    """The Slack user id that authored an event, or "" when there is none.

    One spelling, used by both the drain partition and
    ``_compose_queued_content`` — deriving the author two different ways is how
    a partition key and a rendered attribution drift apart.
    """
    return str(event.get("user") or "")


def _compose_queued_content(events: list[dict[str, Any]]) -> str:
    """Compose pending mention texts into a single composite user message.

    Single-author: texts joined by blank lines so the model sees them as
    one continuing thought from the same speaker. Multi-author: each prefixed
    with ``[user_id]: `` so the agent can attribute who said what.
    Mirrors Discord's ``_compose_queued_content`` (bot.py:102-114).
    """
    if not events:
        return ""
    user_ids = {_author_id(e) for e in events}
    if len(user_ids) == 1:
        return "\n\n".join(str(e.get("text", "")) for e in events)
    return "\n\n".join(f"[{_author_id(e)}]: {e.get('text', '')}" for e in events)


def _is_top_level(event: dict[str, Any]) -> bool:
    """Whether the event was posted in the channel itself, not in a thread.

    Decided from the event, never from the session: a first turn in an
    existing thread still replays that thread.
    """
    thread_ts = event.get("thread_ts")
    return not thread_ts or thread_ts == event.get("ts")


def _envelope_event_time(payload: dict[str, Any]) -> datetime | None:
    """The Events API envelope's `event_time` (epoch seconds), or None."""
    raw = payload.get("event_time")
    if isinstance(raw, bool) or not isinstance(raw, int | float):
        return None
    return datetime.fromtimestamp(raw, tz=UTC)


def _mentions_app(payload: dict[str, Any], event: dict[str, Any]) -> bool:
    """The message tags the app, so it also arrives as `app_mention`."""
    text = str(event.get("text") or "")
    found = cast("list[dict[str, Any]]", payload.get("authorizations") or [])
    return any(f"<@{a.get('user_id')}>" in text for a in found)


def _is_removal(event: dict[str, Any]) -> bool:
    """An uninstall, or a revoked bot token: the events that tear an install down."""
    etype = event.get("type")
    return etype == "app_uninstalled" or (etype == "tokens_revoked" and _revokes_bot_token(event))


def _revokes_bot_token(event: dict[str, Any]) -> bool:
    """Return True if a ``tokens_revoked`` event revoked the workspace bot token.

    Slack sends ``tokens_revoked`` with ``{"tokens": {"oauth": [...], "bot": [...]}}``.
    The ``oauth`` list fires when a single member revokes their own user token —
    daimon triggers exactly that itself, from /privacy → Disconnect. Only a
    non-empty ``bot`` list means the install is actually gone, so only that may
    reach teardown; treating the whole event as an uninstall let one member's
    Disconnect archive the tenant and delete the bot token for everyone.
    """
    tokens: dict[str, Any] = event.get("tokens") or {}
    return bool(tokens.get("bot"))


def _steer_key(event: dict[str, Any]) -> str:
    """The key a message is steered by (`daimon.core.turn.steering`)."""
    return f"{event.get('channel')}:{event.get('event_ts') or event.get('ts')}"


def _collect_files(events: list[dict[str, Any]]) -> list[SlackFile]:
    """Flatten the ``files`` arrays across events, preserving order.

    Slack file objects arrive as untyped dicts on the event; we narrow to the
    ``SlackFile`` fields the adapter reads. Events without a ``files`` key
    contribute nothing.
    """
    return [cast(SlackFile, f) for event in events for f in event.get("files", [])]


class SlackApp:
    """Socket Mode listener skeleton.

    Owns the ack-first dispatch, pre-turn safety gates, teardown routing,
    and SIGTERM drain.  Turn orchestration is injected via
    ``_orchestrate``.
    """

    def __init__(
        self, *, runtime: SlackRuntime, member_sync: SlackMemberSync | None = None
    ) -> None:
        self.runtime = with_budget_notifier(runtime)
        # Keeps workspace member lists for web access; None leaves them alone.
        self.member_sync = member_sync
        # Slack timestamps are unique only within a workspace conversation.
        self._processing: HeldThreads[tuple[str, str, str]] = HeldThreads()
        self._pending: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        # Continuation dispatches skipped because the conversation was processing,
        # keyed by team, channel, and thread ts: re-run when it is released (see
        # `_release_thread`). Last writer wins; a dispatch reads every pending
        # row for the thread, so one entry is enough.
        self._deferred_dispatch: dict[tuple[str, str, str], dict[str, Any]] = {}
        # Per-tenant turn slots, with the queue a turn waits in at the cap.
        self.turn_queue = TurnQueue.from_settings(runtime.settings.turn_queue, platform="slack")
        # Background task references (prevent GC before done-callbacks fire).
        self._bg_tasks: set[asyncio.Task[None]] = set()
        # Mention handlers can be acked and running before they acquire a
        # thread's _processing slot. Drain waits for these too, closing that
        # pre-orchestration gap without changing crash recovery semantics.
        self._mention_tasks: set[asyncio.Task[None]] = set()
        self._mention_acks_pending: int = 0
        # UUID action keys are global; status timestamps need conversation scope.
        self._cancel_registry: dict[str | tuple[str, str, str], tuple[asyncio.Event, str]] = {}
        # Bot user id per workspace, resolved lazily via auth.test. The id is
        # immutable for a given app+workspace, so the cache never invalidates.
        self._bot_user_ids: dict[str, str] = {}
        # The host workspace's name per team, from auth.test, for copy shown to external members.
        self._workspace_names: dict[str, str] = {}
        self._shared_channels = SharedChannelProbe()
        # Host-member verdicts (positive only) per (team, user), with their expiry.
        self._host_members: dict[tuple[str, str], float] = {}
        self._host_member_clock: Callable[[], float] = time.monotonic
        # Tool-write confirmation cards awaiting a click (in-process, like the
        # cancel registry above); a private chat's are here too.
        self._confirmations = runtime.confirmations
        self._provider_actions = SlackProviderActions()
        # Chains output sweeps per MA session so two never overlap.
        self._output_sweeps: dict[str, asyncio.Task[None]] = {}
        # Drain flag — set on SIGTERM; blocks new mention handling.
        self.draining: bool = False
        self._orphan_recovery_task: asyncio.Task[None] | None = None
        self._card_recovery_task: asyncio.Task[None] | None = None

    @property
    def _view_submissions(self) -> dict[str, _SubmissionHandler]:
        return {
            "privacy_delete": self._submit_privacy_delete,
            "routines__create": self._submit_routines_create,
            "routines__delete_confirm": self._submit_routines_delete,
            "agent_setup__new_agent": self._submit_new_agent,
            REDEEM_CALLBACK_ID: self._submit_redeem,
            CALLBACK_CHANNEL_SKILLS: self._submit_channel_skills,
            CALLBACK_OPERATOR_MINT: self._submit_operator_token,
            CALLBACK_ADD_SKILL: self._submit_add_skill,
            CALLBACK_AVATAR_UPLOAD: self._submit_avatar,
            "feedback_text": self._submit_feedback_text,
            SUPPORT_CALLBACK_ID: self._submit_support,
            MENU_CALLBACK_ID: self._submit_menu,
            SETTLE_CALLBACK_ID: self._submit_settle,
            FORM_CALLBACK_ID: self._submit_workflow_form,
            workflow_asks.ASK_FORM: self._submit_ask_form,
        }

    async def _submit_workflow_form(self, payload: dict[str, Any]) -> _Submitted:
        # The ack closes the form; the run card, or what to tell the person, follows.
        return None, submit_job(self.runtime, payload)

    async def _claim_thread_reply(self, event: dict[str, Any], *, team_id: str) -> None:
        await workflow_asks.claim_event(self.runtime, event, team_id=team_id)

    async def _submit_ask_form(self, payload: dict[str, Any]) -> _Submitted:
        return None, lambda: workflow_asks.submit_ask_form(self.runtime, payload)

    def _with_web_client(
        self, team_id: str, run: Callable[[AsyncWebClient], Awaitable[None]]
    ) -> _SubmissionJob:
        async def job() -> None:
            web_client = await resolve_web_client(self.runtime, team_id=team_id)
            if web_client is not None:
                await run(web_client)

        return job

    async def _submit_privacy_delete(self, payload: dict[str, Any]) -> _Submitted:
        decision = evaluate_delete_submission(
            payload, delete_enabled=self.runtime.settings.privacy.delete_enabled
        )
        account_id, view_id = decision.account_id, decision.view_id
        if not decision.proceed or account_id is None or view_id is None:
            return decision.response_payload, None
        team_id, user_id = _payload_ids(payload)
        tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
        return decision.response_payload, self._with_web_client(
            team_id,
            lambda wc: run_purge_and_update(
                self.runtime,
                wc,
                account_id=account_id,
                tenant_id=tenant_id,
                platform_user_id=user_id,
                view_id=view_id,
            ),
        )

    async def _submit_routines_create(self, payload: dict[str, Any]) -> _Submitted:
        decision = evaluate_routines_create_submission(payload)
        if not decision.proceed:
            return decision.response_payload, None
        team_id, user_id = _payload_ids(payload)
        # view_submission payloads carry no top-level "channel": the invoking
        # channel lives in the view's private_metadata.
        meta = _view_metadata(payload)
        return decision.response_payload, self._with_web_client(
            team_id,
            lambda wc: run_routines_create_submission(
                self.runtime,
                wc,
                team_id=team_id,
                user_id=user_id,
                channel_id=str(meta.get("channel_id") or ""),
                extra=decision.extra,
            ),
        )

    async def _submit_routines_delete(self, payload: dict[str, Any]) -> _Submitted:
        # No form fields to validate: an empty ack pops the confirm modal back
        # to the panel, then delete + refresh run in the background.
        team_id, user_id = _payload_ids(payload)
        meta = _view_metadata(payload)
        return None, self._with_web_client(
            team_id,
            lambda wc: run_routines_delete_submission(
                self.runtime,
                wc,
                team_id=team_id,
                user_id=user_id,
                channel_id=str(meta.get("channel_id") or ""),
                routine_id=str(meta.get("routine_id") or ""),
                root_view_id=str(meta.get("root_view_id") or ""),
            ),
        )

    async def _submit_new_agent(self, payload: dict[str, Any]) -> _Submitted:
        decision = evaluate_new_agent_submission(payload)
        panel_meta = decision.panel_meta
        if not decision.proceed or panel_meta is None:
            return decision.response_payload, None
        team_id, user_id = _payload_ids(payload)
        view: dict[str, Any] = payload.get("view") or {}
        extra = decision.extra
        # The invoking channel comes from the view's metadata, so success and
        # refusal ephemerals reach a real channel rather than "" (channel_not_found).
        return decision.response_payload, self._with_web_client(
            team_id,
            lambda wc: run_new_agent_submission(
                self.runtime,
                wc,
                team_id=team_id,
                user_id=user_id,
                channel_id=panel_meta.channel_id,
                view_id=str(view.get("id") or ""),
                meta=panel_meta,
                name=str(extra.get("name") or ""),
                purpose=str(extra["purpose"]) if extra.get("purpose") else None,
                model=str(extra.get("model") or ""),
            ),
        )

    async def _submit_credential(self, payload: dict[str, Any]) -> _Submitted:
        decision = evaluate_credential_submission(payload)
        if not decision.proceed:
            return decision.response_payload, None
        team_id, user_id = _payload_ids(payload)

        async def dispatch_continuations() -> None:
            """Run whatever the just-saved value unblocked.

            Addressed from the request row, never from the form: the modal
            carries routing handles only, and the thread that is waiting is the
            one the request was minted in, which may not be where the form was
            submitted from.
            """
            async with self.runtime.sessionmaker() as session:
                row = await peek_credential_request(session, token=decision.token)
            if row is None or row.origin_thread_id is None:
                return
            web_client = await resolve_web_client(self.runtime, team_id=team_id)
            if web_client is None:
                return
            await self.dispatch_continuations_in_thread(
                web_client=web_client,
                tenant_id=row.tenant_id,
                channel=row.parent_channel_id or row.channel_id,
                thread_id=row.origin_thread_id,
                account_id=row.account_id,
                team_id=team_id,
            )

        async def job() -> None:
            common: dict[str, Any] = {
                "team_id": team_id,
                "user_id": user_id,
                "channel_id": decision.channel_id,
                "message_ts": decision.message_ts,
                "token": decision.token,
                "dispatch_continuations": dispatch_continuations,
            }
            if decision.kind == "env":
                await run_env_credential_submission(self.runtime, value=decision.value, **common)
            elif decision.kind == "env_file":
                await run_env_file_credential_submission(
                    self.runtime, file_id=decision.file_id or "", **common
                )
            elif decision.kind == "connect":
                await run_connect_submission(
                    self.runtime,
                    team_id=team_id,
                    user_id=user_id,
                    channel_id=decision.channel_id,
                    message_ts=decision.message_ts,
                    token=decision.token,
                    value=decision.value,
                )
            elif decision.kind == "skill_repo":
                await run_skill_repo_credential_submission(
                    self.runtime, value=decision.value, **common
                )
            elif decision.kind == "repo":
                await run_repo_bind_credential_submission(
                    self.runtime, value=decision.value, **common
                )
            else:
                await refuse_retired_submission(
                    self.runtime,
                    team_id=team_id,
                    user_id=user_id,
                    channel_id=decision.channel_id,
                    token=decision.token,
                    kind=decision.kind,
                )

        return decision.response_payload, job

    async def _submit_redeem(self, payload: dict[str, Any]) -> _Submitted:
        decision = evaluate_redeem_submission(payload)
        if not decision.proceed:
            return decision.response_payload, None
        team_id, user_id = _payload_ids(payload)
        return decision.response_payload, self._with_web_client(
            team_id,
            lambda wc: run_redeem_submission(
                self.runtime, wc, team_id=team_id, user_id=user_id, decision=decision
            ),
        )

    async def _submit_channel_skills(self, payload: dict[str, Any]) -> _Submitted:
        submission = evaluate_channel_skills_submission(payload)
        if submission is None:
            return None, None
        team_id, user_id = _payload_ids(payload)
        return None, self._with_web_client(
            team_id,
            lambda wc: run_channel_skills_submission(
                self.runtime, wc, team_id=team_id, user_id=user_id, submission=submission
            ),
        )

    async def _submit_operator_token(self, payload: dict[str, Any]) -> _Submitted:
        # An empty ack closes the form; the token arrives as an ephemeral and
        # the routing view refreshes.
        submission = evaluate_operator_token_submission(payload)
        if submission is None:
            return None, None
        team_id, user_id = _payload_ids(payload)
        return None, self._with_web_client(
            team_id,
            lambda wc: run_operator_token_submission(
                self.runtime, wc, team_id=team_id, user_id=user_id, submission=submission
            ),
        )

    async def _submit_add_skill(self, payload: dict[str, Any]) -> _Submitted:
        # Pure but slow, so off the loop: errors, a fresh preview, or close and add.
        decision = await asyncio.to_thread(evaluate_add_skill_submission, payload)
        if not decision.proceed:
            return decision.response_payload, None
        team_id, user_id = _payload_ids(payload)
        return decision.response_payload, self._with_web_client(
            team_id,
            lambda wc: run_add_skill_submission(
                self.runtime, wc, team_id=team_id, user_id=user_id, decision=decision
            ),
        )

    async def _submit_avatar(self, payload: dict[str, Any]) -> _Submitted:
        return evaluate_avatar_submission(payload), None

    async def _submit_feedback_text(self, payload: dict[str, Any]) -> _Submitted:
        decision = evaluate_feedback_text_submission(payload)
        if not decision.proceed:
            return decision.response_payload, None
        team_id, user_id = _payload_ids(payload)

        async def job() -> None:
            await run_feedback_text_submission(
                self.runtime, team_id=team_id, user_id=user_id, decision=decision
            )

        return decision.response_payload, job

    async def _submit_support(self, payload: dict[str, Any]) -> _Submitted:
        return self._support_submitted(evaluate_support_submission(payload))

    async def _submit_menu(self, payload: dict[str, Any]) -> _Submitted:
        return self._support_submitted(evaluate_menu_submission(payload))

    def _support_submitted(self, submission: SupportSubmission) -> _Submitted:
        if not submission.proceed:
            return submission.response_payload, None
        return submission.response_payload, lambda: run_support_submission(self.runtime, submission)

    async def _submit_settle(self, payload: dict[str, Any]) -> _Submitted:
        submission = evaluate_settle_submission(payload)
        if not submission.proceed:
            return submission.response_payload, None
        return submission.response_payload, lambda: run_settle_submission(self.runtime, submission)

    def _spawn(self, coro: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        """Fire-and-forget a background task, tracked so it isn't GC'd."""
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        task.add_done_callback(_log_bg_task_exception)
        return task

    def start_orphan_recovery(self) -> asyncio.Task[None]:
        """Start one recovery sweep before Socket Mode accepts turns."""
        if self._orphan_recovery_task is None:
            self._orphan_recovery_task = self._spawn(self._recover_orphaned_turns())
        return self._orphan_recovery_task

    def start_wake_poller(self) -> asyncio.Task[None]:
        """Poll the wake queue for Slack threads with due work until draining."""
        return self._spawn(
            run_wake_poller(
                self.runtime.sessionmaker,
                platform="slack",
                open_thread=self._open_wake_thread,
                should_stop=lambda: self.draining,
            )
        )

    def start_github_request_expiry_poller(self) -> asyncio.Task[None]:
        return self._spawn(
            run_request_expiry_poller(
                self.runtime.sessionmaker,
                platform="slack",
                post=self._post_github_request_expiry,
                should_stop=lambda: self.draining,
                retire_sign_ins=lambda: retire_lapsed_sign_ins(self.runtime),
            )
        )

    def start_connect_notice_poller(self) -> asyncio.Task[None]:
        return self._spawn(
            run_connect_notice_poller(
                self.runtime.sessionmaker,
                platform="slack",
                deliver=self._send_connect_notice,
                should_stop=lambda: self.draining,
            )
        )

    def start_channel_listing(self) -> asyncio.Task[None]:
        async def client_for(team_id: str) -> AsyncWebClient | None:
            return await resolve_web_client(self.runtime, team_id=team_id)

        return self._spawn(
            run_channel_listing(
                lambda: list_all_once(self.runtime.sessionmaker, client_for),
                platform="slack",
                should_stop=lambda: self.draining,
            )
        )

    async def _send_connect_notice(self, notice: ConnectNotice) -> bool:
        async with self.runtime.sessionmaker() as session:
            tenant = await get_tenant(session, notice.tenant_id)
        if tenant is None:
            return True
        client = await resolve_web_client(self.runtime, team_id=tenant.external_id)
        if client is None:
            return False
        text = notice.text
        if (notice.origin_thread_id or "").startswith(DM_SCOPE_PREFIX):
            # Only a repo the link itself was made for is named beside the connected ones.
            repo = notice.requested_repo
            connected = {row["name"].casefold() for row in notice.connected_repos}
            asked = [] if repo is None or repo.casefold() in connected else [repo]
            server = await self._workspace_name(tenant.external_id, client)
            text = slack_dm_card_text(text, server=server, repo_names=asked)
        try:
            if (
                notice.encrypted_origin_followup is not None
                and notice.origin_followup_expires_at is not None
                and datetime.now(UTC) < notice.origin_followup_expires_at
            ):
                credentials = build_multifernet(
                    tuple(key.get_secret_value() for key in self.runtime.settings.crypto.keys)
                )
                response_url = decrypt_token(credentials, notice.encrypted_origin_followup)
                async with (
                    aiohttp.ClientSession() as followup_client,
                    followup_client.post(
                        response_url,
                        json={
                            **notice_fields(text, neutral=True),
                            "response_type": "ephemeral",
                        },
                        timeout=aiohttp.ClientTimeout(total=10),
                    ) as response,
                ):
                    if response.status < 300:
                        body = await response.text()
                        if not body.lstrip().startswith("{"):
                            return True
                        try:
                            parsed = cast(object, json.loads(body))
                            if not isinstance(parsed, dict):
                                return True
                            payload = cast(dict[str, object], parsed)
                            if payload.get("ok", True):
                                return True
                        except ValueError:
                            return True
                    if response.status >= 500:
                        return False
            if notice.origin_parent_channel_id is None:
                return True  # Old invitations have no private origin; never open a DM.
            await client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]
                channel=notice.origin_parent_channel_id,
                user=notice.requester_platform_user_id,
                thread_ts=real_thread_id(notice.origin_thread_id),
                **notice_fields(text, neutral=True),
            )
            return True
        except aiohttp.ClientError:
            return False
        except SlackApiError as error:
            return cast(str, error.response["error"]) in ("user_not_found", "account_inactive")

    async def _post_github_request_expiry(self, request: AccessRequest) -> bool:
        from daimon.adapters.slack.agent_setup.github_requests import request_card_text

        try:
            async with self.runtime.sessionmaker() as session:
                tenant = await get_tenant(session, request.tenant_id)
            if tenant is None:
                return True
            client = await resolve_web_client(self.runtime, team_id=tenant.external_id)
            if client is None:
                return False
            await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                channel=request.parent_channel_id,
                thread_ts=real_thread_id(request.thread_id),
                **notice_fields(
                    await request_card_text(
                        client,
                        request,
                        "Stopped waiting for GitHub access. Ask again any time.",
                        name=functools.partial(self._workspace_name, tenant.external_id, client),
                    )
                ),
            )
            return True
        except SlackApiError as error:
            return error.response.get("error") in (  # pyright: ignore[reportUnknownMemberType]
                "channel_not_found",
                "is_archived",
            )

    def start_delivery_poller(self) -> asyncio.Task[None]:
        """Post routine results and budget alerts to their destinations until draining."""
        self._spawn(
            run_budget_alert_poller(
                self.runtime.sessionmaker,
                platform="slack",
                alerter=slack_budget_alerter(self.runtime),
                settings=self.runtime.settings,
                should_stop=lambda: self.draining,
            )
        )
        results = make_slack_poster(self.runtime)
        sm, settings = self.runtime.sessionmaker, self.runtime.settings
        return self._spawn(
            run_delivery_poller(
                sm,
                platform="slack",
                post=routine_poster(sm, results, platform="slack", settings=settings),
                workflow=make_slack_workflow_poster(self.runtime),
                run_cards=connection_chat_cards.follower(
                    lambda: self.runtime.connections,
                    settings,
                    platform="slack",
                    send=card_sender(self.runtime),
                    workflow_round=chat_cards.follower(
                        sm,
                        settings,
                        platform="slack",
                        links=web_at(self.runtime),
                        send=card_sender(self.runtime),
                        edit=card_editor(self.runtime),
                    ),
                ),
                should_stop=lambda: self.draining,
                owner_dm=make_slack_owner_dm(self.runtime),
            )
        )

    async def _open_wake_thread(self, wake: WakeThread) -> bool:
        """The wake poller's hook: dispatch a thread's due wakes, spawned.

        Goes through `dispatch_continuations_in_thread`, so a wake takes the
        same per-thread guard and the same admit -> bind -> run path as any
        continuation. A workspace that is archived or has no stored bot token
        returns False, and the poller pushes its rows back rather than
        offering them every poll; they run if the workspace comes back.
        """
        if self.draining:
            return True
        async with self.runtime.sessionmaker() as session:
            tenant = await get_tenant(session, wake.tenant_id)
        if tenant is None or tenant.archived_at is not None:
            return False
        web_client = await resolve_web_client(self.runtime, team_id=tenant.external_id)
        if web_client is None:
            return False
        self._spawn(
            self.dispatch_continuations_in_thread(
                web_client=web_client,
                tenant_id=wake.tenant_id,
                channel=wake.parent_channel_id,
                thread_id=wake.thread_id,
                account_id=wake.requester_account_id,
                team_id=tenant.external_id,
            )
        )
        return True

    async def _recover_orphaned_turns(self) -> None:
        delay_s = _ORPHAN_RECOVERY_RETRY_DELAY_S
        while True:
            try:
                unstopped = await retire_orphaned_turns(self.runtime, now=datetime.now(UTC))
                if unstopped:
                    self._spawn(stop_orphan_sessions(self.runtime, unstopped))
                intents = await snapshot_slack_card_intents(self.runtime.sessionmaker)
                if intents:
                    self._card_recovery_task = self._spawn(
                        recover_slack_card_intents(self.runtime, intents)
                    )
                return
            except Exception:
                log.exception("slack.turn.orphan_recovery_failed", retry_delay_s=delay_s)
                await asyncio.sleep(delay_s)
                delay_s = min(delay_s * 2, _ORPHAN_RECOVERY_MAX_RETRY_DELAY_S)

    async def _wait_for_orphan_recovery(self) -> None:
        if self._orphan_recovery_task is not None:
            await self._orphan_recovery_task

    def _forget_output_sweep(self, session_id: str, task: asyncio.Task[None]) -> None:
        """Done-callback: drop the chain entry only if it still points at ``task``."""
        if self._output_sweeps.get(session_id) is task:
            del self._output_sweeps[session_id]

    def _schedule_output_sweep(
        self,
        outcome: RunOutcome,
        web_client: AsyncWebClient,
        *,
        channel: str,
        thread_id: str,
        team_id: str,
        requester_user_id: str,
    ) -> None:
        """Serialize the file sweep after a tool turn."""

        outputs = outcome.outputs
        if outputs is None or not any(
            isinstance(block, ToolUseBlock) for block in outcome.state.content
        ):
            return
        # Read the chain link synchronously, before spawning, so it cannot be lost.
        previous = self._output_sweeps.get(outputs.session_id)
        task = self._spawn(
            self._sweep_session_outputs(
                previous,
                web_client,
                outputs=outputs,
                channel_id=channel,
                thread_ts=thread_id,
                team_id=team_id,
                requester_user_id=requester_user_id,
            )
        )
        self._output_sweeps[outputs.session_id] = task
        task.add_done_callback(functools.partial(self._forget_output_sweep, outputs.session_id))

    async def _sweep_session_outputs(
        self,
        previous: asyncio.Task[None] | None,
        web_client: AsyncWebClient,
        *,
        outputs: OutputRuntime,
        channel_id: str,
        thread_ts: str,
        team_id: str,
        requester_user_id: str,
    ) -> None:
        """Detached post-turn output sweep, chained per MA session.

        Awaiting ``previous`` preserves the serial-sweep-per-session invariant
        post-then-delete needs: two overlapping sweeps could both list a file
        before either deletes it, double-posting with no crash anywhere.
        """
        if previous is not None:
            # That task already logged its own failure; only its completion
            # matters here. CancelledError is a BaseException and deliberately
            # NOT suppressed — a SIGTERM cancellation propagates and correctly
            # cancels this chained successor too.
            with contextlib.suppress(Exception):
                await previous
        try:
            # A person who asked never to be tagged is named in the sweep, not pinged.
            requester_label = await untag_opted_out(
                self.runtime.sessionmaker,
                tenant_id=derive_tenant_uuid(platform="slack", workspace_id=team_id),
                platform="slack",
                text=f"<@{requester_user_id}>",
            )
        except Exception:  # named boundary: the files still go out, pinging nobody
            log.warning("slack.output_delivery.opt_out_lookup_failed", exc_info=True)
            requester_label = "@someone"
        session_id = outputs.session_id
        try:
            await deliver_session_outputs(
                outputs,
                web_client,
                channel_id=channel_id,
                thread_ts=thread_ts,
                notice_keys=self.runtime.notice_keys,
                team_id=team_id,
                noticed_files=self.runtime.noticed_files,
                requester_user_id=requester_user_id,
                requester_label=requester_label,
                sessions=self.runtime.sessionmaker,
            )
        except Exception as exc:  # named boundary: a sweep failure must never escape
            log.warning(
                "slack.output_delivery.unhandled_error",
                tenant_id=str(derive_tenant_uuid(platform="slack", workspace_id=team_id)),
                platform="slack",
                session_id=session_id,
                thread_id=thread_ts,
                error_type=type(exc).__name__,
            )
            report_ops_event(
                self.runtime.sessionmaker,
                OpsEvent(
                    "delivery.output_failed",
                    derive_tenant_uuid(platform="slack", workspace_id=team_id),
                    reason=type(exc).__name__,
                    platform="slack",
                    thread_id=thread_ts,
                    session_id=session_id,
                ),
                logged=False,
            )

    async def _workspace_refused(self, payload: dict[str, Any]) -> bool:
        """Whether the allowed list refuses the workspace this envelope came from.

        The one check at the way in, for every kind of envelope. It reads the database
        only when a list is set for Slack and the workspace is not on it, and afresh each
        time, so a retire takes effect at the next event. A workspace that is archived,
        retired or unknown is refused; so is one whose row cannot be read.
        """
        allowed = AllowedWorkspaces.of(self.runtime.settings)
        if not allowed.restricts("slack"):
            return False
        event: dict[str, Any] = payload.get("event") or {}
        team: object = payload.get("team")
        user: object = payload.get("user")
        sender_team = (
            str(cast("dict[str, Any]", user).get("team_id") or "") if isinstance(user, dict) else ""
        )
        in_team: str = (
            str(cast("dict[str, Any]", team).get("id") or "")
            if isinstance(team, dict)
            else str(team or "")
        )
        team_id = str(payload.get("team_id") or event.get("team") or in_team or sender_team or "")
        if allowed.allows("slack", team_id):
            return False
        try:
            row = await get_tenant_liveness(
                self.runtime.sessionmaker,
                derive_tenant_uuid(platform="slack", workspace_id=team_id),
            )
        except Exception:  # an unreadable row is not a reason to answer an unlisted workspace
            log.warning("slack.workspace_gate_unread", team_id=team_id)
            return True
        return allowed.refuses_row("slack", team_id, row)

    async def on_request(
        self,
        client: AsyncBaseSocketModeClient,
        req: SocketModeRequest,
    ) -> None:
        """Ack-first Socket Mode event handler.

        ``send_socket_mode_response`` MUST be the first awaited line for all
        envelope types EXCEPT ``view_submission``, where the ack carries the
        computed ``response_action`` payload.

        For ``view_submission`` we call the PURE ``evaluate_delete_submission``
        (no I/O) before the single ack, then ack exactly once with the
        computed payload, then spawn the background purge if needed.

        For all other types (events_api, slash_commands, block_actions) the
        unconditional empty ack fires first; all I/O is spawned as background
        tasks.
        """
        # req.payload field annotation is `dict` (SDK normalises all input to dict in __init__).
        # Annotate explicitly as dict[str, Any] — the Unknown parameter is an SDK stub gap.
        payload: dict[str, Any] = req.payload  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]
        raw_event: object = payload.get("event")
        event_for_ack: dict[str, Any] = (
            cast(dict[str, Any], raw_event) if isinstance(raw_event, dict) else {}
        )
        # Pure and I/O-free, so it can run before the ack like the other checks;
        # the tenant switch is read later, only for a message that matched.
        is_plain_text_mention = req.type == "events_api" and is_plain_text_mention_event(
            event_for_ack, bot_names=(resolve_bot_display_name(self.runtime.settings),)
        )
        is_app_mention = req.type == "events_api" and (
            event_for_ack.get("type") == "app_mention"
            or is_direct_message_event(event_for_ack)
            or is_plain_text_mention
        )
        received_before_drain = is_app_mention and not self.draining

        # view_submission acks WITH the computed response_action payload.
        # evaluate_delete_submission is PURE (no I/O), safe to call before the ack.
        # All other envelope types fall through to the unconditional empty ack below.
        if (
            req.type == "interactive"
            and payload.get("type") in {"view_submission", "block_suggestion"}
            and await self._workspace_refused(payload)
        ):
            await client.send_socket_mode_response(SocketModeResponse(envelope_id=req.envelope_id))
            return
        if req.type == "interactive" and payload.get("type") == "view_submission":
            view_vs: dict[str, Any] = payload.get("view") or {}
            cb_id: str = str(view_vs.get("callback_id") or "")
            submitter = (
                "member"
                if external_submission_allowed(cb_id)
                else await self._submitter_check(payload)
            )
            if submitter != "member":
                # Only the feedback form opened from their own answer is open to
                # a member of another workspace, or to anyone whose workspace the
                # payload and users.info cannot place; everything else is the host's.
                log.info("slack.on_request.external_submission_refused", callback_id=cb_id)
                await client.send_socket_mode_response(
                    SocketModeResponse(
                        envelope_id=req.envelope_id,
                        payload=refusal_view(
                            self._workspace_names.get(_payload_team_id(payload)),
                            text=TRY_AGAIN_NOTICE if submitter == "unavailable" else None,
                        ),
                    )
                )
                return
            # Each submit handler is pure before the ack (which may carry its
            # response_action payload); any I/O runs in the spawned job after it.
            submit = self._view_submissions.get(cb_id)
            if submit is None and cb_id.startswith("credential_request__"):
                submit = self._submit_credential
            ack_payload: dict[str, Any] | None = None
            followup: _SubmissionJob | None = None
            if submit is None:
                log.info("slack.on_request.unknown_view_submission_callback", callback_id=cb_id)
            else:
                ack_payload, followup = await submit(payload)
            await client.send_socket_mode_response(
                SocketModeResponse(envelope_id=req.envelope_id, payload=ack_payload)
            )
            if followup is not None:
                self._spawn(followup())
            return  # view_submission fully handled

        # A search in a model select is answered in the ack, like a view_submission.
        if req.type == "interactive" and payload.get("type") == "block_suggestion":
            await client.send_socket_mode_response(
                SocketModeResponse(
                    envelope_id=req.envelope_id, payload=await self._model_suggestions(payload)
                )
            )
            return

        # ACK FIRST for all non-view_submission envelope types.
        if is_app_mention:
            # Cover the ack-to-task handoff too: a signal can arrive while the ack or the
            # gate's read is suspended after Slack has received the response.
            self._mention_acks_pending += 1
        try:
            await client.send_socket_mode_response(  # ACK FIRST — no I/O before this line
                SocketModeResponse(envelope_id=req.envelope_id)
            )
        except BaseException:
            if is_app_mention:
                self._mention_acks_pending -= 1
            raise
        try:
            refused = await self._workspace_refused(payload)
        finally:
            if is_app_mention:
                # Counted through the gate's read too, since a signal can arrive while it is
                # suspended. No await occurs between here and the handler task's
                # registration below.
                self._mention_acks_pending -= 1
        if refused:
            # Acked, and nothing more: no reply, no row, no name, no run. A removal is the
            # one exception: it must always reach the teardown, which for a workspace that
            # is already archived or retired cleans up and changes neither state nor clock.
            if req.type == "events_api" and _is_removal(event_for_ack):
                raw_team = payload.get("team_id") or event_for_ack.get("team")
                self._spawn(
                    self._handle_teardown(
                        team_id=str(raw_team or ""), event_time=_envelope_event_time(payload)
                    )
                )
            return
        # For /billing's top spenders; in the background, never failing the event.
        remember_payload_names(self.runtime.sessionmaker, req.type, payload)
        if req.type == "events_api" and all(event_channel(payload)):
            self._spawn(remember_event_channel(self.runtime, payload))

        if req.type == "events_api":
            event: dict[str, Any] = event_for_ack
            if payload.get("is_ext_shared_channel") is True:
                # The envelope's own word that the channel is shared with another
                # organisation travels with the event to the turn.
                event = {**event, ENVELOPE_EXT_SHARED_KEY: True}
            team_id_raw = payload.get("team_id") or event.get("team")
            team_id: str = str(team_id_raw) if team_id_raw is not None else ""
            etype: str | None = event.get("type")
            members = self.member_sync
            # A workspace not loaded since start (a new install) loads on its first event.
            if members is not None and members.claim_load(team_id):
                self._spawn(members.load(team_id))
            if etype == "app_mention":
                task = self._spawn(
                    self._handle_app_mention(
                        event,
                        team_id=team_id,
                        received_before_drain=received_before_drain,
                    )
                )
                self._mention_tasks.add(task)
                task.add_done_callback(self._mention_tasks.discard)
            elif is_direct_message_event(event) and received_before_drain:
                task = self._spawn(handle_direct_message(self.runtime, event, team_id=team_id))
                self._mention_tasks.add(task)
                task.add_done_callback(self._mention_tasks.discard)
            elif is_plain_text_mention:
                task = self._spawn(
                    self._handle_app_mention(
                        event,
                        team_id=team_id,
                        received_before_drain=received_before_drain,
                        by_name=True,
                    )
                )
                self._mention_tasks.add(task)
                task.add_done_callback(self._mention_tasks.discard)
            elif (
                etype == "message"
                and event.get("thread_ts")
                and event.get("subtype") is None
                and event.get("channel_type") in ("channel", "group")
                and not _mentions_app(payload, event)
            ):
                # A thread reply that names no one may answer a workflow's ask there.
                self._spawn(self._claim_thread_reply(event, team_id=team_id))
            elif etype in {"channel_shared", "channel_unshared"}:
                self._spawn(
                    handle_shared_channel_event(
                        self.runtime.sessionmaker, self._shared_channels, event, team_id=team_id
                    )
                )
            elif etype == "member_joined_channel":
                self._on_member_joined_channel(event, team_id=team_id)
            elif etype in {"team_join", "user_change"} and members is not None:
                self._spawn(members.user_event(team_id, event.get("user")))
            elif etype in {
                "channel_archive",
                "channel_unarchive",
                "channel_deleted",
                "group_archive",
                "group_unarchive",
                "group_deleted",
            } or (etype == "message" and event.get("subtype") == "message_deleted"):
                self._spawn(handle_setup_lifecycle(self.runtime, event, team_id=team_id))
            elif etype == "app_uninstalled" or (
                etype == "tokens_revoked" and _revokes_bot_token(event)
            ):
                self._spawn(
                    self._handle_teardown(team_id=team_id, event_time=_envelope_event_time(payload))
                )
        elif req.type == "slash_commands":
            # Slash commands arrive as req.type == "slash_commands".
            # Log req.type for unknown commands so the envelope type can be
            # confirmed from staging logs.
            cmd: str = str(payload.get("command") or "")
            runtime = self.runtime
            handler: Callable[[], Coroutine[Any, Any, None]] | None = None
            if cmd == "/dm-me":
                handler = lambda: handle_dm_command(runtime, payload)  # noqa: E731
            elif cmd == "/help":
                # The help text is open to everyone: it reveals nothing of the host's.
                self._spawn(handle_help_command(runtime, payload))
            elif cmd == "/here":
                handler = lambda: handle_here_command(runtime, payload)  # noqa: E731
            elif cmd == "/settings":
                handler = lambda: handle_settings_command(runtime, payload)  # noqa: E731
            elif cmd == "/routines":
                handler = lambda: handle_routines_command(runtime, payload)  # noqa: E731
            elif cmd == "/workflows":
                handler = lambda: handle_workflows_command(runtime, payload)  # noqa: E731
            elif cmd == "/billing":
                handler = lambda: handle_billing_command(runtime, payload)  # noqa: E731
            elif cmd == "/privacy":
                handler = lambda: handle_privacy_command(runtime, payload)  # noqa: E731
            elif cmd == "/github" and str(payload.get("text") or "").strip().startswith("connect"):
                handler = lambda: handle_github_command(runtime, payload)  # noqa: E731
            elif cmd in ("/agent-setup", "/github"):
                handler = lambda: handle_agent_setup_command(runtime, payload)  # noqa: E731
            elif cmd == "/memory":
                handler = lambda: handle_memory_command(runtime, payload)  # noqa: E731
            else:
                log.info(
                    "slack.on_request.unknown_command",
                    command=cmd,
                    req_type=req.type,
                )
            if handler is not None:
                # Slash payloads carry no sender workspace, so every command but
                # /help needs a users.info-verified host member.
                self._spawn(self._gated_slash(payload, handler))
        elif req.type == "interactive":
            if payload.get("type") == "block_actions":
                actions: list[dict[str, Any]] = payload.get("actions") or []
                action_id: str = str(actions[0].get("action_id") or "") if actions else ""
                # A member of another workspace (Slack Connect) reaches only the
                # allowlisted controls; everything else is the host's. A click
                # whose payload does not prove host membership is checked with
                # users.info first; a failed or unplaceable lookup counts as external.
                if action_id == "cancel_turn" or external_action_allowed(action_id):
                    # Own-turn controls: each handler binds the click to the
                    # clicker's own turn, so no membership check is needed here.
                    self._route_block_action(payload, action_id)
                elif is_external_interactive(payload):
                    log.info("slack.on_request.external_block_action_refused")
                    self._spawn(self._refuse_external_click(payload))
                elif payload_proves_host(payload):
                    self._route_block_action(payload, action_id)
                else:
                    # Slack did not say whose workspace the clicker is in:
                    # users.info decides before anything runs.
                    self._spawn(self._verify_then_route_block_action(payload, action_id))
            elif (
                payload.get("type") == "message_action"
                and payload.get("callback_id") == THREAD_MODEL_SHORTCUT_ID
            ):
                # A shortcut is the host's, like every control but the allowlisted ones.
                self._spawn(self._gated_shortcut(payload))
        else:
            # Log unrecognised envelope types so the envelope key can be
            # confirmed or corrected from staging logs.
            log.debug("slack.on_request.unrecognised_envelope_type", req_type=req.type)

    @staticmethod
    def _cancel_registry_key(
        key: str, *, team_id: str = "", channel: str = ""
    ) -> str | tuple[str, str, str]:
        # Lifecycle's temporary action key is a UUID; only Slack message ts
        # values need conversation scope. Empty context supports bare lifecycle
        # callbacks used by unit tests.
        return (team_id, channel, key) if team_id and channel and "." in key else key

    def _register_cancel(
        self,
        status_ts: str,
        cancel: asyncio.Event,
        author_id: str,
        *,
        team_id: str = "",
        channel: str = "",
    ) -> None:
        """Register a turn's cancel Event under its action or scoped status key."""
        self._cancel_registry[
            self._cancel_registry_key(status_ts, team_id=team_id, channel=channel)
        ] = (cancel, author_id)

    def _deregister_cancel(self, status_ts: str, *, team_id: str = "", channel: str = "") -> None:
        """Remove a turn's cancel registry entry on turn completion."""
        self._cancel_registry.pop(
            self._cancel_registry_key(status_ts, team_id=team_id, channel=channel), None
        )

    async def _handle_teardown(self, *, team_id: str, event_time: datetime | None = None) -> None:
        """Archive the install: soft-archive the tenant, delete the bot token.

        Reached from app_uninstalled unconditionally, and from tokens_revoked
        only when the event names the bot token (see _revokes_bot_token).

        Soft-archives the tenant and deletes the bot-token row so subsequent
        events see no token and are dropped cleanly. `event_time` is the
        envelope's: a delivery that arrives after the workspace reinstalled
        finds a newer token and tears nothing down.
        """
        await teardown_slack_install(
            self.runtime.sessionmaker,
            team_id=team_id,
            now=datetime.now(UTC),
            event_time=event_time,
            allowed=AllowedWorkspaces.of(self.runtime.settings),
        )
        if self.member_sync is not None:
            self.member_sync.forget(team_id)

    async def _handle_block_action(self, payload: dict[str, Any]) -> None:
        """Author- or admin-gated cancel handler for block_actions interactive payloads.

        Looks up the action's per-turn key first, which is registered before
        the initial post response returns; then falls back to status_ts for
        recovered and legacy cards. If the clicker is the turn's original
        author or a current host-workspace admin, sets the cancel Event so the
        driver cancel-race loop picks it up. A refused click — anyone else, an
        admin check Slack could not answer, or no matching registry entry — is
        answered with an ephemeral, because a button that does nothing is
        indistinguishable from a dead bot. The missing-entry case is the same
        symptom as a turn orphaned by a deploy, so the notice is what lets the
        user tell the two apart.
        """
        actions: list[dict[str, Any]] = payload.get("actions") or []
        if not actions or actions[0].get("action_id") != "cancel_turn":
            return
        container: dict[str, Any] | None = payload.get("container")
        status_ts: str = (container.get("message_ts") if container is not None else "") or ""
        user_info: dict[str, Any] | None = payload.get("user")
        clicker: str = (user_info.get("id") if user_info is not None else "") or ""
        action_key = str(actions[0].get("value") or "")
        team: dict[str, Any] = payload.get("team") or {}
        channel_info: dict[str, Any] = payload.get("channel") or {}
        team_id = str(team.get("id") or "")
        channel = str(channel_info.get("id") or (container or {}).get("channel_id") or "")
        entry = self._cancel_registry.get(action_key) or self._cancel_registry.get(
            (team_id, channel, status_ts)
        )
        if entry is None:
            await self._refuse_cancel(payload, clicker=clicker, text=_CANCEL_TURN_ENDED)
            return
        cancel, author_id = entry
        if clicker != author_id:
            admin = await self._clicker_is_admin(team_id, clicker)
            if admin is not True:
                text = _CANCEL_NOT_AUTHOR if admin is False else _CANCEL_ROLE_UNKNOWN
                await self._refuse_cancel(payload, clicker=clicker, text=text)
                return
        log.info(
            "turn.stop_pressed",
            platform="slack",
            team_id=team_id,
            status_ts=status_ts,
            requester_id=author_id,
            pressed_by=clicker,
            by_admin=clicker != author_id,
        )
        cancel.set()

    async def _clicker_is_admin(self, team_id: str, clicker: str) -> bool | None:
        """The clicker's live host-workspace admin status; None when Slack could not say."""
        if not (team_id and clicker):
            return False
        try:
            client = await resolve_web_client(self.runtime, team_id=team_id)
            if client is None:
                return None
            requester = await resolve_requester(client, user_id=clicker, host_team_id=team_id)
        except (SlackApiError, aiohttp.ClientError, InvalidToken, SQLAlchemyError) as exc:
            log.warning("slack.cancel_admin_check_failed", team_id=team_id, exc_info=exc)
            return None
        return None if requester is None else requester.is_admin

    def _on_member_joined_channel(self, event: dict[str, Any], *, team_id: str) -> None:
        """Hook for a member joining a channel: nothing yet.

        The bot's own join of a shared channel is where the first-answer notice
        for people from the other organisation will attach.
        """

    def _route_block_action(self, payload: dict[str, Any], action_id: str) -> None:
        """Hand a verified block action to its handler."""
        if action_id == "cancel_turn":
            # Existing cancel path — KEEP unchanged.
            self._spawn(self._handle_block_action(payload))
        elif (
            action_id.startswith("routine_action:")
            or action_id == "routines_refresh"
            or action_id == "routines_create"
        ):
            self._spawn(handle_routine_action(self.runtime, payload))
        elif is_settings_action(action_id):
            self._spawn(handle_settings_change(self.runtime, payload))
        elif action_id in THREAD_MODEL_ACTION_IDS:
            handler = {
                "thread_model_pick": handle_thread_model_pick,
                "thread_model_confirm": handle_thread_model_confirm,
            }.get(action_id, handle_thread_model_cancel)
            self._spawn(handler(self.runtime, payload))
        elif action_id == DM_PICK_ACTION_ID:
            self._spawn(handle_dm_agent_pick(self.runtime, payload))
        elif answers.parse_action(action_id) is not None:
            self._spawn(workflow_asks.handle_ask_action(self.runtime, payload))
        elif action_id == "billing_topup":
            self._spawn(handle_topup_select(self.runtime, payload))
        elif action_id == REDEEM_OPEN_ACTION_ID:
            self._spawn(handle_redeem_open(self.runtime, payload))
        elif action_id == "here_make_confidential":
            self._spawn(handle_make_confidential(self.runtime, payload))
        elif action_id in PANEL_ACTION_IDS:
            self._spawn(handle_panel_action(self.runtime, payload))
        elif action_id in (
            "privacy_delete_open",
            "privacy_export",
            "privacy_slack_disconnect",
        ):
            self._spawn(handle_privacy_block_action(self.runtime, payload))
        elif action_id.startswith("agent_setup__"):
            self._spawn(handle_agent_setup_action(self.runtime, payload))
        elif action_id.startswith("github_new_repo__"):
            from daimon.adapters.slack.agent_setup.github_new_repo import handle_action

            self._spawn(handle_action(self.runtime, payload))
        elif action_id.startswith("github_link__"):
            from daimon.adapters.slack.agent_setup.github_link import handle_action

            self._spawn(handle_action(self.runtime, payload))
        elif action_id.startswith("github_request__"):
            from daimon.adapters.slack.agent_setup.github_requests import handle_action

            self._spawn(handle_action(self.runtime, payload))
        elif action_id.partition(":")[0] == SLACK_CREDENTIAL_ACTION_ID:
            self._spawn(handle_credential_request_click(self.runtime, payload))
        elif action_id == ACTION_UPDATE:
            self._spawn(handle_github_update_click(self.runtime, payload))
        elif action_id == ACTION_CANCEL:
            self._spawn(handle_github_cancel_click(self.runtime, payload))
        elif action_id.startswith("feedback_vote:"):
            self._spawn(handle_feedback_vote(self.runtime, payload))
        elif action_id == FEEDBACK_DETAILS_ACTION_ID:
            self._spawn(handle_feedback_details_click(self.runtime, payload))
        elif action_id == ASK_HUMAN_ACTION_ID:
            self._spawn(handle_ask_human_click(self.runtime, payload))
        elif action_id == OPTION_ACTION_ID:
            self._spawn(handle_option_pick(self.runtime, payload))
        elif action_id in (SETTLE_SET_ACTION_ID, SETTLE_ACCEPT_ACTION_ID, SETTLE_DECLINE_ACTION_ID):
            self._spawn(handle_settle_click(self.runtime, payload))
        elif action_id.startswith(PROVIDER_ACTION_PREFIX):
            self._spawn(self._provider_actions.handle_click(payload))
        elif action_id.startswith(CONFIRMATION_CUSTOM_ID_PREFIX):
            self._spawn(self._confirmations.handle_click(payload))
        elif is_workflow_action(action_id):
            self._spawn(handle_workflow_click(self.runtime, payload))
        elif connection_cards.is_run_card_action(action_id):
            self._spawn(connection_cards.press_run_card(self.runtime, payload))
        elif is_own_card_action(action_id):
            self._spawn(handle_own_card_click(self.runtime, payload))
        elif action_id == HAND_OVER_ACTION_ID:
            self._spawn(handle_hand_over_click(self.runtime, payload, app=self))

    async def _lookup_host_member(self, team_id: str, user_id: str) -> bool:
        """Ask users.info whether `user_id` is a host member; cache a positive answer only."""
        try:
            client = await resolve_web_client(self.runtime, team_id=team_id)
            if client is None:
                return False
            requester = await resolve_requester(client, user_id=user_id, host_team_id=team_id)
        except (SlackApiError, aiohttp.ClientError, InvalidToken, SQLAlchemyError) as exc:
            log.warning("slack.host_member_check_failed", team_id=team_id, exc_info=exc)
            return False
        member = requester is not None and requester.is_host_member
        if member:
            self._host_members[(team_id, user_id)] = self._host_member_clock() + _HOST_MEMBER_TTL_S
        return member

    async def _host_check(self, team_id: str, user_id: str) -> HostCheck:
        """Whether users.info places `user_id` in the host workspace, within a short budget.

        A recent positive answer is reused (negatives and failures never are). The
        lookup is bounded so an acknowledgement or a 3-second trigger id is never
        spent waiting on Slack: on timeout the answer is "unavailable", nothing runs,
        and the lookup keeps going in the background so a retry finds its result.
        """
        if not (team_id and user_id):
            return "not_member"
        expires = self._host_members.get((team_id, user_id))
        if expires is not None and self._host_member_clock() < expires:
            return "member"
        lookup = self._spawn_value(self._lookup_host_member(team_id, user_id))
        try:
            member = await asyncio.wait_for(asyncio.shield(lookup), timeout=_HOST_CHECK_TIMEOUT_S)
        except TimeoutError:
            log.warning("slack.host_member_check_timed_out", team_id=team_id)
            return "unavailable"
        return "member" if member else "not_member"

    def _spawn_value(self, coro: Coroutine[Any, Any, bool]) -> asyncio.Task[bool]:
        task = asyncio.create_task(coro)
        self._bg_tasks.add(cast("asyncio.Task[None]", task))
        task.add_done_callback(self._bg_tasks.discard)  # pyright: ignore[reportArgumentType]
        return task

    async def _submitter_check(self, payload: dict[str, Any]) -> HostCheck:
        """A submission's sender: the payload's proof, else users.info."""
        if is_external_interactive(payload):
            return "not_member"
        if payload_proves_host(payload):
            return "member"
        user: dict[str, Any] = payload.get("user") or {}
        return await self._host_check(_payload_team_id(payload), str(user.get("id") or ""))

    async def _model_suggestions(self, payload: dict[str, Any]) -> dict[str, Any]:
        """The options a model select asks for; only a verified host member's search is answered."""
        action_id = str(payload.get("action_id") or "")
        if action_id not in (THREAD_MODEL_PICK_ACTION_ID, ACTION_BACKEND_SELECT):
            return option_groups(())
        if await self._submitter_check(payload) != "member":
            log.info("slack.on_request.unverified_model_search_refused")
            return option_groups(())
        if action_id == THREAD_MODEL_PICK_ACTION_ID:
            return await thread_model_suggestions(self.runtime, payload)
        return await model_suggestions(self.runtime, payload)

    async def _verify_then_route_block_action(
        self, payload: dict[str, Any], action_id: str
    ) -> None:
        user: dict[str, Any] = payload.get("user") or {}
        check = await self._host_check(_payload_team_id(payload), str(user.get("id") or ""))
        if check == "member":
            self._route_block_action(payload, action_id)
            return
        log.info("slack.on_request.unverified_block_action_refused", check=check)
        await self._refuse_external_click(
            payload, text=TRY_AGAIN_NOTICE if check == "unavailable" else None
        )

    async def _gated_shortcut(self, payload: dict[str, Any]) -> None:
        """Run the thread model shortcut for a verified host member; anyone else is refused."""
        check = await self._submitter_check(payload)
        if check == "member":
            await handle_thread_model_shortcut(self.runtime, payload)
            return
        log.info("slack.on_request.unverified_shortcut_refused", check=check)
        await self._refuse_external_click(
            payload, text=TRY_AGAIN_NOTICE if check == "unavailable" else None
        )

    async def _gated_slash(
        self,
        payload: dict[str, Any],
        handler: Callable[[], Coroutine[Any, Any, None]],
    ) -> None:
        """Run a slash command for a verified host member; anyone else gets a one-line refusal."""
        team_id = str(payload.get("team_id") or "")
        user_id = str(payload.get("user_id") or "")
        check = await self._host_check(team_id, user_id)
        if check == "member":
            await handler()
            return
        log.info(
            "slack.on_request.unverified_slash_refused", command=payload.get("command"), check=check
        )
        text = (
            TRY_AGAIN_NOTICE
            if check == "unavailable"
            else host_only_notice(self._workspace_names.get(team_id))
        )
        try:
            client = await resolve_web_client(self.runtime, team_id=team_id)
            if client is not None:
                await client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]  # slack_sdk **kwargs: Unknown
                    channel=str(payload.get("channel_id") or ""),
                    user=user_id,
                    **notice_fields(text),
                )
        except (SlackApiError, aiohttp.ClientError, InvalidToken, SQLAlchemyError) as exc:
            log.warning("slack.slash_refusal_notice_failed", team_id=team_id, exc_info=exc)

    async def _untag_for(self, team_id: str, text: str) -> str:
        """``text`` with anyone who asked never to be tagged shown by plain name."""
        return await untag_opted_out(
            self.runtime.sessionmaker,
            tenant_id=derive_tenant_uuid(platform="slack", workspace_id=team_id),
            platform="slack",
            text=text,
        )

    async def _refuse_external_click(
        self, payload: dict[str, Any], *, text: str | None = None
    ) -> None:
        """Say a control is for the host workspace's people, as an ephemeral to the clicker."""
        team_id = _payload_team_id(payload)
        try:
            client = await resolve_web_client(self.runtime, team_id=team_id)
            if client is None:
                return
            if team_id not in self._workspace_names:
                await self._bot_user_id(team_id, client)
            await refuse_external_click(
                client,
                payload,
                workspace_name=self._workspace_names.get(team_id),
                text=text,
                untag=functools.partial(self._untag_for, team_id),
            )
        except (SlackApiError, aiohttp.ClientError, InvalidToken, SQLAlchemyError) as exc:
            log.warning("slack.external_refusal_notice_failed", team_id=team_id, exc_info=exc)

    async def _refuse_cancel(self, payload: dict[str, Any], *, clicker: str, text: str) -> None:
        """Best-effort ephemeral explaining a refused Cancel click.

        Resolving the client hits the token store; a workspace whose token is
        gone or unreadable has nothing to notify with, so those failures are
        logged and dropped rather than raised into the background task.
        """
        team: dict[str, Any] = payload.get("team") or {}
        team_id = str(team.get("id") or "")
        channel_info: dict[str, Any] = payload.get("channel") or {}
        container: dict[str, Any] = payload.get("container") or {}
        channel = str(channel_info.get("id") or container.get("channel_id") or "")
        message: dict[str, Any] = payload.get("message") or {}
        parent_thread_ts = message.get("thread_ts")
        if not (team_id and channel and clicker):
            return
        try:
            client = await resolve_web_client(self.runtime, team_id=team_id)
            if client is None:
                return
            await client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]  # slack_sdk **kwargs: Unknown
                channel=channel,
                user=clicker,
                **notice_fields(text),
                **({"thread_ts": parent_thread_ts} if parent_thread_ts else {}),
            )
        except (SlackApiError, InvalidToken, SQLAlchemyError) as exc:
            log.warning("slack.cancel_refusal_notice_failed", team_id=team_id, exc_info=exc)

    async def _claim_event(self, team_id: str, channel: str, event_ts: str) -> bool:
        """Record the event's ts; False when it was already handled (a Slack retry)."""
        async with self.runtime.sessionmaker() as s:
            is_new = await insert_if_new(s, team_id=team_id, channel=channel, event_ts=event_ts)
            await s.commit()
        if not is_new:
            log.debug("slack.event_dropped.duplicate", team_id=team_id, event_ts=event_ts)
        return is_new

    async def _plain_text_mentions_on(self, tenant_id: uuid.UUID, channel_id: str) -> bool:
        """Read the typed-mention setting for a message that already names the bot as text.
        A failed read leaves the message unaddressed, as with the setting off."""
        place = FeaturePlace.of(tenant_id, "slack", channel_id)
        found = await place_feature(
            self.runtime.sessionmaker, self.runtime.settings, place, "plain_text_mentions"
        )
        return found.on

    async def _handle_app_mention(
        self,
        event: dict[str, Any],
        *,
        team_id: str,
        received_before_drain: bool = False,
        by_name: bool = False,
    ) -> None:
        """Pre-turn safety gates → orchestration seam (turn body injected).

        ``by_name`` is a channel ``message`` event that typed "@<bot name>"
        (``is_plain_text_mention_event``). It runs the same gates, except that
        the tenant's plain-text switch stands in for the explicit mention, and
        it is dropped when it also carries a real mention: that message's
        ``app_mention`` event runs the turn, so it runs once.

        The cap is fetched before these gates so no await splits the queue
        check from its thread claim. Gate order (strict):
        1. Draining check (fast path — no I/O).
        1a. BY NAME: the plain-text switch; off or unreadable drops silently.
        1b. MAY POST: the access-policy protection state; anything but
            unprotected returns silently, before any other I/O can fail.
        2. TOKEN RESOLVE: get_slack_bot_token; drop on None.
        3. PER-EVENT CLIENT: decrypt + AsyncWebClient(token=...) — never cached.
        4. EXPLICIT MENTION GATE: drop events whose text lacks <@bot_user_id>;
           runs before the Connect gate so un-mentioned external senders are
           dropped silently rather than sent a rejection ephemeral.
        4a. BOT AUTHOR: a bot-authored event drops unless its user is a listed QA bot.
        5. DEDUP: insert_if_new, once the event is known to address the bot.
        6. SLACK CONNECT GATE: ephemeral rejection for external-workspace senders.
        7. TENANT RESOLVE: derive_tenant_uuid.
        8. Handoff to _orchestrate.

        The full handler body is wrapped in the listener-boundary catch
        (``TURN_ERRORS``).  Core helpers
        are try/except-free — exceptions propagate to this boundary.
        """
        if self.draining and not received_before_drain:
            # Mentions that arrive during the drain window are acked by on_request
            # (ack-first is unconditional) but dropped here before the dedup insert.
            # Slack considers them delivered; they will not be redelivered to the
            # replacement instance — this is inherent to ack-first + drain.
            return
        if await workflow_asks.claim_event(self.runtime, event, team_id=team_id):
            return  # a workflow ask's answer, not a turn

        tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
        # Most named messages meet a switch that is off: one read, then nothing.
        # It posts nothing, so the may-post rule below still holds.
        if by_name and not await self._plain_text_mentions_on(
            tenant_id, str(event.get("channel") or "")
        ):
            return
        if await workflow_cards.claim_mention(self.runtime, event, team_id=team_id):
            return  # a workflow's mention trigger started a run, not a turn

        await self._wait_for_orphan_recovery()

        channel: str = event.get("channel") or ""
        event_ts: str = event.get("event_ts") or event.get("ts") or ""
        client: AsyncWebClient | None = None

        # (0) MAY POST — decided FIRST, before dedup, the token read or any
        # notice, and never raises. A protected channel, or one whose
        # protection can't be established, hears nothing from this event: no
        # rejection, no reply, not even the boundary's error post below.
        post_state = await protection_state(
            self.runtime.sessionmaker,
            tenant_id=tenant_id,
            channel_id=channel,
            thread_id=event.get("thread_ts") or event.get("ts"),
        )
        if not post_state.may_post:
            log.info(
                "turn.skipped.writers_none",
                team_id=team_id,
                channel_id=channel,
                state=post_state.value,
            )
            return

        failure = TurnFailure()
        try:
            # (2) TOKEN RESOLVE — token-existence = tenant liveness.
            async with self.runtime.sessionmaker() as s:
                row = await get_slack_bot_token(s, team_id=team_id)
            if row is None:
                log.error("slack.event_dropped.no_token", team_id=team_id)
                return

            # (3) PER-EVENT CLIENT — decrypt and construct; NEVER cache on self/runtime.
            token = decrypt_token(self.runtime.fernet, row.encrypted_token)
            client = WorkspaceWebClient(  # per-event only
                token=token,
                retry_handlers=build_retry_handlers(),
                session=self.runtime.slack_http,
            ).bind_workspace(self.runtime, team_id)

            # (4) EXPLICIT MENTION GATE — Slack has been observed delivering
            # app_mention events for un-mentioned thread replies; require the
            # <@bot_user_id> token in the text (Discord parity). Runs BEFORE the
            # Slack Connect gate so external senders who never addressed the bot
            # are dropped silently instead of receiving a rejection ephemeral.
            # The bot user id is resolved once per workspace via auth.test and
            # cached. A failed resolution drops the event without the boundary's
            # error reply: whether the event addressed the bot is unknown, so
            # nothing is posted into a thread that may never have mentioned it.
            try:
                bot_user_id = await self._bot_user_id(team_id, client)
            except (SlackApiError, aiohttp.ClientError, TimeoutError) as exc:
                log.error(
                    "slack.event_dropped.bot_user_id_unresolved",
                    team_id=team_id,
                    channel=channel,
                    event_ts=event_ts,
                    exc_info=exc,
                )
                capture_exception_with_scope(exc)
                return
            mentioned = bool(event.get("_handover_agent_id")) or mentions_bot(
                event, bot_user_id=bot_user_id
            )
            if by_name and mentioned:
                return  # its app_mention event runs the turn
            if not by_name and not mentioned:
                log.info(
                    "slack.event_dropped.no_explicit_mention",
                    team_id=team_id,
                    channel=channel,
                    event_ts=event_ts,
                )
                return
            # (4a) BOT AUTHOR — a bot cannot be placed by users.info, so only a
            # listed QA bot starts a turn; others and Daimon's own echo drop
            # silently, before any dedup row, card or turn slot.
            if event.get("bot_id"):
                bot_author = str(event.get("user") or "")
                if bot_author == bot_user_id or bot_author not in self._qa_bot_user_ids():
                    log.info(
                        "slack.event_dropped.bot_author",
                        team_id=team_id,
                        channel=channel,
                        event_ts=event_ts,
                        author=bot_author,
                    )
                    return
            # (4b) DEDUP — only once the event addresses the bot: an app_mention
            # without <@bot> claiming the ts would drop the same message's
            # by-name event.
            if not await self._claim_event(team_id, channel, event_ts):
                return
            if by_name:
                log.info(
                    "plain_text_mention.accepted",
                    team_id=team_id,
                    channel=channel,
                    event_ts=event_ts,
                )

            # (5) A sender from another workspace (Slack Connect) is not turned
            # away here: their organisation is decided from users.info in the
            # turn body, and they run as a plain user held to this channel.

            # (6) TENANT RESOLVE — derived above, before the may-post check.

            # (7) Orchestration seam — turn body is delegated here.
            await self._orchestrate(
                event,
                team_id=team_id,
                channel=channel,
                event_ts=event_ts,
                web_client=client,
                tenant_id=tenant_id,
                failure=failure,
            )

        except TURN_ERRORS as exc:
            log.error(
                "slack.handle_app_mention_failed",
                team_id=team_id,
                channel=channel,
                event_ts=event_ts,
                request_id=failure.request_id,
                exc_info=exc,
                causes=backend_refusal_causes(exc),
            )
            capture_exception_with_scope(exc)
            # Before the per-event client exists there is no token to post
            # with, so the log line is all that can be done. (post_state is
            # always may-post here: anything else returned above.)
            if client is not None and post_state.may_post and not failure.shown:
                with contextlib.suppress(SlackApiError, aiohttp.ClientError, TimeoutError):
                    await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]  # slack_sdk **kwargs: Unknown
                        channel=channel,
                        thread_ts=event.get("thread_ts") or event_ts,
                        **render_error_notice(exc, request_id=failure.request_id),
                    )

    async def _channel_shared(
        self, client: AsyncWebClient, *, team_id: str, channel: str, envelope_flag: bool = False
    ) -> bool | None:
        """Whether Slack says `channel` is shared with another organisation; None if unknown.

        A direct message is never a shared channel, so it is not asked.
        """
        if channel.startswith("D"):
            return None
        return await self._shared_channels.is_shared(
            client, team_id=team_id, channel_id=channel, envelope_flag=envelope_flag
        )

    def _qa_bot_user_ids(self) -> tuple[str, ...]:
        slack = self.runtime.settings.slack
        return slack.qa_bot_user_ids if slack is not None else ()

    async def _bot_user_id(self, team_id: str, client: AsyncWebClient) -> str:
        """This app's bot user in `team_id`, resolved via auth.test once per workspace.

        Empty when Slack names no user; that result is not cached, so the next
        event asks again. Raises what auth.test raises: `SlackApiError`, or a
        network error or timeout.
        """
        bot_user_id = self._bot_user_ids.get(team_id)
        if bot_user_id is not None:
            return bot_user_id
        auth_resp = await client.auth_test()  # pyright: ignore[reportUnknownMemberType]  # SDK kwargs
        bot_user_id = str(auth_resp.get("user_id") or "")
        workspace_name: object = auth_resp.get("team")
        if isinstance(workspace_name, str) and workspace_name:
            self._workspace_names[team_id] = workspace_name
        if bot_user_id:
            self._bot_user_ids[team_id] = bot_user_id
        return bot_user_id

    async def _workspace_name(self, team_id: str, client: AsyncWebClient) -> str | None:
        """The workspace's name, or None when Slack does not give it: never its id."""
        if team_id not in self._workspace_names:
            # The SDK raises the last two for a 200 that is not a JSON object.
            with contextlib.suppress(*CLICK_REPLY_ERRORS, AttributeError, ValueError):
                await self._bot_user_id(team_id, client)
        return self._workspace_names.get(team_id)

    def _history_page_limit(self) -> int:
        slack_settings = self.runtime.settings.slack
        assert slack_settings is not None, (
            "SlackApp requires slack settings (entrypoint validates at boot)"
        )
        return slack_settings.history_page_limit

    async def _attached(
        self, event: dict[str, Any], team_id: str, web_client: AsyncWebClient
    ) -> Attached:
        """A message with files as a new reply takes it, for a running reply to take instead."""
        files = _collect_files([event])
        token, http = web_client.token or "", self.runtime.http_client
        prefix, images = await attachments_for_turn(
            files,
            token=token,
            http_client=http,
            proxy=proxy_context(self.runtime.settings, team_id),
        )
        return Attached(
            "\n".join(part for part in (prefix, str(event.get("text") or "")) if part),
            images,
            video_attachments(files, token=token, http_client=http),
            workspace_files(files, token=token, http_client=http),
        )

    async def _orchestrate(
        self,
        event: dict[str, Any],
        *,
        team_id: str,
        channel: str,
        event_ts: str,
        web_client: AsyncWebClient,
        tenant_id: uuid.UUID,
        failure: TurnFailure | None = None,
    ) -> None:
        """Per-thread queue + ⌛ reaction + coalesce drain + per-tenant cap + turn.

        Gate order (strict):
        1. Per-thread queue check: if thread already processing → reactions_add ⌛
           and enqueue. No slot consumed. The drain or the owner's finally
           removes the ⌛ once that request settles.
        2. Per-tenant cap: read-check-increment in one synchronous span (no await
           between read and increment) — mirrors Discord bot.py:516-529.
        3. Turn body via ``_run_thread_turn``.
        4. Drain loop: pending events coalesced into one follow-up turn.
        5. Finally: release thread slot + in-flight slot.
        """
        thread_id: str = event.get("thread_ts") or event.get("ts") or ""
        if not thread_id:
            log.warning("slack.event_dropped.no_ts", team_id=team_id, channel=channel)
            return
        thread_key = (team_id, channel, thread_id)

        # Setup instructions mention this bot inside the thread. Its own echoed
        # app_mention must not run a turn; a listed QA bot may still address Daimon.
        if event.get("bot_id"):
            async with self.runtime.sessionmaker() as session:
                setup_root = await get_setup_binding(
                    session,
                    tenant_id=tenant_id,
                    platform="slack",
                    parent_channel_id=channel,
                    thread_id=thread_id,
                )
            if setup_root is not None:
                if str(event.get("ts") or "") == thread_id:
                    return
                if event.get("user") == await self._bot_user_id(team_id, web_client):
                    return

        assert self.runtime.settings.slack is not None, (
            "SlackApp._orchestrate requires slack settings (entrypoint validates at boot)"
        )
        cap = await get_turn_cap(
            self.runtime.sessionmaker,
            tenant_id=tenant_id,
            default=self.runtime.settings.slack.max_concurrent_turns_per_tenant,
        )

        # (1) Per-thread queue check — queued mentions don't consume a slot.
        if thread_key in self._processing:
            # Append before awaiting reactions_add so a Slack API error on the
            # reaction call does not drop the enqueued event.
            self._pending.setdefault(thread_key, []).append(event)
            generation = self._processing.generation(thread_key)
            notify = self._processing.should_notify(thread_key)

            # 👀 says the running reply took it (`daimon.core.turn.steering`), files and all.
            async def answer_name() -> str | None:
                return await current_answer_name(
                    self.runtime.sessionmaker,
                    tenant_id=tenant_id,
                    platform="slack",
                    channel_id=channel,
                    thread_id=thread_id,
                    user_id=_author_id(event),
                    default=self.runtime.deployment_default,
                )

            if not event.get("_handover_agent_id") and await self._processing.offer_for_answer(
                thread_key,
                _author_id(event),
                str(event.get("text") or ""),
                _steer_key(event),
                answer=answer_name,
                load=functools.partial(self._attached, event, team_id, web_client)
                if event.get("files")
                else None,
            ):
                event["_steered"] = True
            with contextlib.suppress(SlackApiError, aiohttp.ClientError, asyncio.TimeoutError):
                await web_client.reactions_add(  # pyright: ignore[reportUnknownMemberType]  # slack_sdk **kwargs: Unknown
                    channel=channel,
                    timestamp=event.get("_reaction_ts") or event_ts,
                    name=_reaction(event),
                )
            if (
                notify
                and not event.get("_steered")
                and self._processing.is_current(thread_key, generation)
            ):
                with contextlib.suppress(SlackApiError, aiohttp.ClientError, TimeoutError):
                    await web_client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]  # slack_sdk **kwargs: Unknown
                        channel=channel, thread_ts=thread_id, text=QUEUE_NOTICE
                    )
            return

        # (2) Per-tenant turn slot. Admission is one synchronous span (no await
        # between the queue check above and the claim). Over the cap the turn
        # queues: it posts the ordinary card and waits after it
        # (`wait_for_slot` in _run_thread_turn). Only a full queue refuses.
        ticket = self.turn_queue.admit(tenant_id, cap=cap, team_id=team_id, channel_id=channel)
        if ticket is None:
            count = self.turn_queue.in_flight(tenant_id)
            # The rejection below is an ephemeral — it appears in no channel
            # history and no API read. The structured log and outcome row are the server-side
            # trace a shed turn leaves; without it a shed mention is
            # indistinguishable from a dropped event.
            record_refusal(
                self.runtime.sessionmaker,
                tenant_id=tenant_id,
                platform="slack",
                channel_id=channel,
                thread_id=thread_id,
            )
            log.info(
                "turn.skipped.concurrency_shed",
                tenant_id=str(tenant_id),
                team_id=team_id,
                channel_id=channel,
                thread_id=thread_id,
                in_flight=count,
                cap=cap,
                reason="queue_full",
            )
            # Even an ephemeral notice stays out of a protected channel. This
            # branch always returns, so awaiting here can't race the queue check.
            if await turn_target_protected(
                self.runtime.sessionmaker,
                tenant_id=tenant_id,
                channel_id=channel,
                thread_id=thread_id,
            ):
                return
            await web_client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]
                channel=channel,
                user=str(event.get("user") or ""),
                # Real thread only — a shed root mention has no thread yet.
                thread_ts=event.get("thread_ts"),
                **notice_fields(TENANT_CAP_NOTICE),
            )
            return

        # (3) Run turn + (4) drain loop, (5) finally release.
        with holding(ticket):
            self._processing.add(thread_key)
            error: Exception | None = None
            try:
                # A protected channel hears nothing from the agent: no reply, no
                # acknowledgement, role, refusal or error notice. Checked right after
                # the thread is claimed -- an await before the claim would let a
                # second mention slip past the queue check -- and before anything
                # is posted; the finally releases the claim.
                if await turn_target_protected(
                    self.runtime.sessionmaker,
                    tenant_id=tenant_id,
                    channel_id=channel,
                    thread_id=thread_id,
                ):
                    log.info(
                        "turn.skipped.writers_none",
                        tenant_id=str(tenant_id),
                        team_id=team_id,
                        channel_id=channel,
                        thread_id=thread_id,
                    )
                    return
                # Immediate ack: session cold-start (defaults reconcile + MA session
                # create) can take seconds before the first status message posts.
                # Inside the try/finally so a transport error here still releases
                # the thread-processing flag and tenant in-flight slot.
                with contextlib.suppress(SlackApiError, aiohttp.ClientError, asyncio.TimeoutError):
                    await web_client.reactions_add(  # pyright: ignore[reportUnknownMemberType]  # slack_sdk **kwargs: Unknown
                        channel=channel,
                        timestamp=event.get("_reaction_ts") or event_ts,
                        name="eyes",
                    )
                await self._run_thread_turn(
                    event,
                    channel=channel,
                    web_client=web_client,
                    tenant_id=tenant_id,
                    thread_id=thread_id,
                    team_id=team_id,
                    files=_collect_files([event]),
                    failure=failure,
                )
                await self._drain_pending_mentions(
                    channel=channel,
                    web_client=web_client,
                    tenant_id=tenant_id,
                    thread_id=thread_id,
                    team_id=team_id,
                )
            except TURN_ERRORS as exc:
                error = exc
                raise
            finally:
                self._release_thread(thread_key)
                still_pending = self._pending.pop(thread_key, [])
                await self._notify_undrained_mentions(
                    still_pending,
                    channel=channel,
                    web_client=web_client,
                    thread_id=thread_id,
                    error=error,
                )

    @property
    def _thread_queue(self) -> ThreadQueue[tuple[str, str, str], dict[str, Any]]:
        return ThreadQueue(self._processing, self._pending, start_turn=self._processing.start_turn)

    async def _drain_pending_mentions(
        self,
        *,
        channel: str,
        web_client: AsyncWebClient,
        tenant_id: uuid.UUID,
        thread_id: str,
        team_id: str,
    ) -> None:
        def author(event: dict[str, Any]) -> str | None:
            if user := _author_id(event):
                return user
            log.warning(
                "slack.drain.skipped_authorless_event", thread_id=thread_id, team_id=team_id
            )
            return None

        # Composed events leave the thread queue before their batch runs, so the
        # owner's cleanup never sees them. Whatever was composed but not run when
        # the drain exits (authorless events, batches abandoned by a cancel) is
        # cleared here.
        unsettled: dict[int, dict[str, Any]] = {}

        def compose(queued: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
            unsettled.update((id(event), event) for event in queued)
            return group_by_author(
                queued, author, separate=lambda event: bool(event.get("_handover_agent_id"))
            )

        async def run(user_events: list[dict[str, Any]]) -> None:
            failure = TurnFailure()
            try:
                await self._run_thread_turn(
                    user_events[0],
                    channel=channel,
                    web_client=web_client,
                    tenant_id=tenant_id,
                    thread_id=thread_id,
                    content_override=_compose_queued_content(user_events),
                    team_id=team_id,
                    # Merge files from ALL of this author's queued events,
                    # in first-seen order — user_events[0] alone would
                    # silently drop files on their later mentions.
                    files=_collect_files(user_events),
                    failure=failure,
                )
            except TURN_ERRORS as exc:
                log.exception(
                    "slack.drain.turn_failed",
                    thread_id=thread_id,
                    team_id=team_id,
                    request_id=failure.request_id,
                    exc_info=exc,
                    causes=backend_refusal_causes(exc),
                )
                if not failure.shown:
                    with contextlib.suppress(SlackApiError, aiohttp.ClientError, TimeoutError):
                        await web_client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                            channel=channel,
                            thread_ts=thread_id,
                            **render_error_notice(exc, request_id=failure.request_id),
                        )
            finally:
                for event in user_events:
                    unsettled.pop(id(event), None)
                await self._clear_pending_reactions(
                    user_events, channel=channel, web_client=web_client
                )

        async def taken(events: list[dict[str, Any]]) -> None:
            await self._clear_pending_reactions(events, channel=channel, web_client=web_client)

        try:
            await self._thread_queue.drain(
                (team_id, channel, thread_id),
                compose=compose,
                run=run,
                steered=(_steer_key, taken),
            )
        finally:
            await self._clear_pending_reactions(
                list(unsettled.values()), channel=channel, web_client=web_client
            )

    async def _clear_pending_reactions(
        self,
        events: list[dict[str, Any]],
        *,
        channel: str,
        web_client: AsyncWebClient,
    ) -> None:
        """Remove the ⌛ from requests whose queued work has settled.

        Best-effort: a second removal, or one after a failed add, reports
        ``no_reaction``, and a stale ⌛ is cosmetic, so no error may reach the
        turn that settled these requests.
        """
        for event in events:
            q_channel: str = event.get("channel") or channel
            q_ts: str = event.get("_reaction_ts") or event.get("event_ts") or event.get("ts") or ""
            try:
                await web_client.reactions_remove(  # pyright: ignore[reportUnknownMemberType]  # slack_sdk **kwargs: Unknown
                    channel=q_channel,
                    timestamp=q_ts,
                    name=_reaction(event),
                )
            except (SlackApiError, aiohttp.ClientError, TimeoutError) as exc:
                log.info(
                    "slack.pending_reaction.remove_failed",
                    channel_id=q_channel,
                    message_ts=q_ts,
                    error=str(exc),
                )

    async def _notify_undrained_mentions(
        self,
        events: list[dict[str, Any]],
        *,
        channel: str,
        web_client: AsyncWebClient,
        thread_id: str,
        error: Exception | None,
    ) -> None:
        """Tell mentions queued (⌛) but never drained why: `error`, when the owner raised a
        known one.

        Best-effort: posting failures are ignored.
        """
        notice = (
            notice_fields("Something went wrong handling that.\n\nTry again.")
            if error is None or not events
            else render_error_notice(error, request_id=bound_request_id())
        )
        for queued_event in events:
            q_channel: str = queued_event.get("channel") or channel
            with contextlib.suppress(SlackApiError, aiohttp.ClientError, TimeoutError):
                await web_client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                    channel=q_channel,
                    **notice,
                    thread_ts=thread_id,
                )
        await self._clear_pending_reactions(events, channel=channel, web_client=web_client)

    async def _run_thread_turn(
        self,
        event: dict[str, Any],
        *,
        channel: str,
        web_client: AsyncWebClient,
        tenant_id: uuid.UUID,
        thread_id: str,
        team_id: str,
        content_override: str | None = None,
        files: list[SlackFile] | None = None,
        failure: TurnFailure | None = None,
    ) -> None:
        try:
            with observe_turn(
                self.runtime.sessionmaker,
                tenant_id=tenant_id,
                platform="slack",
                channel_id=channel,
                thread_id=thread_id,
            ):
                return await self._run_thread_turn_observed(
                    event,
                    channel=channel,
                    web_client=web_client,
                    tenant_id=tenant_id,
                    thread_id=thread_id,
                    team_id=team_id,
                    content_override=content_override,
                    files=files,
                    failure=failure,
                )
        finally:
            # One slot per turn: a drained follow-up re-enters admission
            # instead of keeping the slot (wait_for_slot).
            release_turn_slot()

    async def _run_thread_turn_observed(
        self,
        event: dict[str, Any],
        *,
        channel: str,
        web_client: AsyncWebClient,
        tenant_id: uuid.UUID,
        thread_id: str,
        team_id: str,
        content_override: str | None = None,
        files: list[SlackFile] | None = None,
        failure: TurnFailure | None = None,
    ) -> None:
        async with guard_selfhosted_channel(
            self.runtime.sessionmaker,
            tenant_id=tenant_id,
            platform="slack",
            channel_id=channel,
            thread_id=thread_id,
            caller_id=str(event.get("user") or ""),
            default=self.runtime.deployment_default,
            force=False,
        ):
            return await self._run_thread_turn_observed_guarded(
                event,
                channel=channel,
                web_client=web_client,
                tenant_id=tenant_id,
                thread_id=thread_id,
                team_id=team_id,
                content_override=content_override,
                files=files,
                failure=failure,
            )

    async def _run_thread_turn_observed_guarded(
        self,
        event: dict[str, Any],
        *,
        channel: str,
        web_client: AsyncWebClient,
        tenant_id: uuid.UUID,
        thread_id: str,
        team_id: str,
        content_override: str | None = None,
        files: list[SlackFile] | None = None,
        failure: TurnFailure | None = None,
    ) -> None:
        """Turn body: admission → card+Cancel → bind_session → marker → context → turn → watermark.

        Immediately after admission, the lifecycle is constructed and its
        status card + Cancel registration are posted (``post_initial()``)
        -- before ``bind_session``, since MA ``sessions.create`` plus the
        interstitial history replay and image download below can hold for
        minutes and the user must see something first. Once ``bind_session``
        returns, the turn marker (message ts, channel, start time) is written
        against the mapping row.

        On first mention for a thread: creates a new MA session + ``thread_sessions``
        row, replays thread history via ``build_context_xml`` (one Slack page),
        or for a top-level mention the channel's preceding messages via
        ``build_channel_context_xml``.
        On follow-up mentions: reuses the existing MA session, replays only the
        delta since the watermark via ``build_delta_xml``.

        One ~45-minute ceiling deadline is computed after admission and shared
        by both the ``bind_session`` and ``run_prepared_turn`` calls below.

        Mirrors Discord ``_orchestrate`` (bot.py:831-1098).
        Errors propagate to whoever started the turn (``_handle_app_mention`` or
        the drain). One raised while the status card is still up is shown on that
        card first, and ``failure`` says so.
        """
        # The bot account the mention names, resolved before anything is
        # posted. The mention gate has cached it, so this is normally no Slack
        # call.
        account = responder_account(await self._bot_user_id(team_id, web_client))
        # --- Live admin lookup: one users.info per turn, before admit().
        # requester is None on "lookup failed", distinct from "not an admin",
        # so the role write below can skip on failure rather than demoting a
        # real admin on a transient Slack error. is_admin and author_name are
        # the local values the context builders also consume — a second lookup
        # would violate the one-call-per-turn constraint.
        author_id = str(event.get("user") or "")
        requester = await resolve_requester(
            web_client,
            user_id=author_id,
            host_team_id=team_id,
            allow_bot=bool(event.get("bot_id")),
        )
        if requester is None:
            await web_client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]  # SDK kwargs
                channel=channel,
                thread_ts=thread_id,
                **notice_fields(
                    "Couldn't check your workspace role, so there is no reply.\n\nTry again."
                ),
            )
            return
        # users.info places the requester; the event's own team fields can only
        # add `OTHER`. A member of another workspace runs as a plain user held
        # to this channel, never as an admin, whatever their own workspace says.
        standing = decide_requester_org(requester, event=event)
        is_admin = standing.is_admin
        author_name = requester.display_name
        channel_shared = await self._channel_shared(
            web_client,
            team_id=team_id,
            channel=channel,
            envelope_flag=bool(event.get(ENVELOPE_EXT_SHARED_KEY)),
        )

        # --- Stage one: admission (identity, config cascade, missing-config
        # bail, MA resolve/retrieve, balance gate, cap gate) -- admit(). ---
        try:
            admission = await admit(
                self.runtime.turn_deps,
                event_role_ids=None,
                origin="chat",
                tenant_id=tenant_id,
                requester_org=standing.org,
                requester_home_id=standing.home_id,
                channel_shared=channel_shared,
                platform="slack",
                external_user_id=author_id,
                channel_id=channel,
                thread_id=thread_id,
                role=Role.ADMIN if is_admin else Role.USER,
                now=datetime.now(UTC),
            )
        except MissingTurnConfigError as err:
            log.info(
                "slack.missing_config",
                team_id=team_id,
                channel_id=channel,
                missing=list(err.missing),
            )
            await web_client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                channel=channel,
                thread_ts=thread_id,
                **notice_fields(not_set_up_notice(foreign=standing.foreign)),
            )
            return
        except MAResolverMissError as err:
            log.warning(
                "slack.resolver.miss",
                kind=err.kind,
                daimon_tag=err.daimon_tag,
                tenant_id=str(err.tenant_id),
            )
            await web_client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                channel=channel,
                thread_ts=thread_id,
                **notice_fields(setup_out_of_date_notice(foreign=standing.foreign)),
            )
            return
        except AdmissionDenied as err:
            if err.reason == "writers_none":
                # Nothing may be posted into a protected channel, a refusal
                # included; the log is the only trace.
                log.info(
                    "turn.skipped.writers_none",
                    tenant_id=str(tenant_id),
                    team_id=team_id,
                    channel_id=channel,
                    thread_id=thread_id,
                )
            elif err.reason == "invoker_not_allowed":
                log.info(
                    "turn.skipped.invoker_not_allowed",
                    tenant_id=str(tenant_id),
                    user_id=str(event.get("user") or ""),
                    team_id=team_id,
                    channel_id=channel,
                )
            elif err.reason == "runs_elsewhere":
                log.info(
                    "turn.skipped.runs_elsewhere",
                    tenant_id=str(tenant_id),
                    team_id=team_id,
                    channel_id=channel,
                    thread_id=thread_id,
                )
            elif err.reason == "own_agents_only":
                log.info(
                    "turn.skipped.own_agents_only",
                    tenant_id=str(tenant_id),
                    team_id=team_id,
                    channel_id=channel,
                    thread_id=thread_id,
                )
            elif err.reason == "client_requester":
                log.info(
                    "turn.skipped.client_requester",
                    tenant_id=str(tenant_id),
                    user_id=str(event.get("user") or ""),
                    team_id=team_id,
                    channel_id=channel,
                )
            elif err.reason == "balance_depleted":
                log.info(
                    "turn.skipped.over_balance",
                    tenant_id=str(tenant_id),
                    team_id=team_id,
                    channel_id=channel,
                    thread_id=thread_id,
                )
            elif err.reason == "channel_budget_exceeded":
                log.info(
                    "turn.skipped.over_channel_budget",
                    tenant_id=str(tenant_id),
                    team_id=team_id,
                    channel_id=channel,
                    thread_id=thread_id,
                )
            elif err.reason == "allowance_exhausted":
                log.info(
                    "turn.skipped.allowance_exhausted",
                    tenant_id=str(tenant_id),
                    user_id=str(event.get("user") or ""),
                    team_id=team_id,
                    channel_id=channel,
                    thread_id=thread_id,
                )
            elif err.reason == "cap_exceeded":
                log.info(
                    "turn.skipped.over_cap",
                    tenant_id=str(tenant_id),
                    user_id=str(event.get("user") or ""),
                    team_id=team_id,
                    channel_id=channel,
                    thread_id=thread_id,
                )
            else:
                log.info(
                    f"turn.skipped.{err.reason}",
                    tenant_id=str(tenant_id),
                    user_id=str(event.get("user") or ""),
                    team_id=team_id,
                    channel_id=channel,
                    thread_id=thread_id,
                    cause=err.cause,
                    provider=err.provider,
                    site=err.site,
                )
            if err.reason != "writers_none":
                await web_client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                    channel=channel,
                    thread_ts=thread_id,
                    **notice_fields(
                        admission_refusal_message(
                            err.reason,
                            self.runtime.settings,
                            foreign=standing.foreign,
                            cause=err.cause,
                            provider=err.provider,
                        )
                    ),
                )
            return
        is_admin = admission.is_admin
        if admission.config.agent_name is not None:
            self._processing.set_responder(
                (team_id, channel, thread_id), admission.config.agent_name
            )

        agent = admission.agent
        _lc_agent_name: str = admission.display_name(agent.name)
        _lc_model_id: str = shown_model(admission).id
        turn_identity: AgentIdentity | None = None
        try:
            async with self.runtime.sessionmaker.begin() as identity_session:
                turn_identity = await resolve_agent_identity(
                    identity_session,
                    tenant_id=tenant_id,
                    agent_name=agent.name,
                    display_name=_lc_agent_name,
                    is_builtin=is_builtin_agent(
                        name=agent.name,
                        metadata=agent.metadata,
                        default_agent_name=self.runtime.deployment_default.agent_name,
                    ),
                    public_base_url=self.runtime.settings.mcp.app_root_url,
                    enabled=identity_enabled_for(self.runtime.settings, "slack", team_id),
                    background_sessionmaker=self.runtime.sessionmaker,
                    wait_for_face=True,
                )
        except (anthropic.APIError, SQLAlchemyError) as exc:
            log.warning(
                "slack.agent_identity_lookup_failed",
                error_type=type(exc).__name__,
                causes=backend_refusal_causes(exc),
            )

        # Commit the intent before Slack can accept the initial card. If the
        # response is lost or this task is cancelled during the request, a
        # restart can still discover the prepared intent.
        async with self.runtime.sessionmaker() as intent_session:
            card_intent = await create_turn_card_intent(
                intent_session,
                tenant_id=tenant_id,
                platform="slack",
                thread_id=thread_id,
                turn_token=uuid.uuid4(),
                channel_id=channel,
            )
            await intent_session.commit()

        # lifecycle_holder tracks whichever SlackTurnLifecycle actually
        # completed the turn -- recovery_lifecycle rebuilds a fresh one against
        # the recreated session, and the watermark write further down must read
        # final_ts off THAT lifecycle, not the pre-recovery one.
        cancel_event = asyncio.Event()
        lifecycle = SlackTurnLifecycle(
            sessionmaker=self.runtime.sessionmaker,
            reply_people_cap=self._reply_people_cap(admission),
            alert_webhook_url=self.runtime.settings.ops.alert_webhook_url,
            ask_human=admission.feature_on("support_escalation"),
            vote_buttons=admission.shown("message_feedback", "slack"),
            tenant_id=tenant_id,
            budget_channel_id=admission.budget_channel_id,
            render_tables=admission.shown("table_rendering", "slack"),
            client=web_client,
            channel=channel,
            thread_ts=thread_id,
            cancel=cancel_event,
            author_id=str(event.get("user") or ""),
            requester_is_admin=is_admin,
            requester_foreign=standing.foreign,
            notify_on_completion=admission.shown("completion_pings", "slack"),
            card_timer=admission.shown("card_timer", "slack"),
            trigger_ts=str(event.get("_reaction_ts") or event.get("ts") or "") or None,
            agent_name=_lc_agent_name,
            model_id=_lc_model_id,
            markup=self.runtime.turn_deps.markup,
            register=functools.partial(self._register_cancel, team_id=team_id, channel=channel),
            deregister=functools.partial(self._deregister_cancel, team_id=team_id, channel=channel),
            register_pending=functools.partial(
                self._register_cancel, team_id=team_id, channel=channel
            ),
            deregister_pending=functools.partial(
                self._deregister_cancel, team_id=team_id, channel=channel
            ),
            intent_id=card_intent.id,
            identity=turn_identity,
            ma_agent_id=str(agent.id),
        )
        lifecycle_holder: list[SlackTurnLifecycle] = [lifecycle]

        # Post the status card and register Cancel BEFORE bind_session --
        # MA sessions.create plus the history replay and image download below
        # can hold for minutes, and the card must exist before all of that,
        # not merely before run_prepared_turn.
        await lifecycle.post_initial()

        # Make response timestamp persistence a gate before session or turn
        # work. A failure here leaves the visible card's prepared intent for
        # restart lookup and must not run an untracked turn.
        try:
            async with self.runtime.sessionmaker() as intent_session:
                recorded = await record_turn_card_message(
                    intent_session,
                    id=card_intent.id,
                    message_id=lifecycle.status_ts or "",
                )
                await intent_session.commit()
            if not recorded:
                raise RuntimeError("Slack initial card intent could not record its message ID")
        except BaseException:
            if lifecycle.status_ts is not None:
                self._deregister_cancel(lifecycle.status_ts, team_id=team_id, channel=channel)
            raise

        # Mapping-row ids the turn marker has been written against, tracked
        # from here rather than built inline in the finally below: unlike
        # Discord (whose try opens after bind_session, so `prepared` is bound
        # on every path that reaches its finally), this outer try opens BEFORE
        # bind_session, so neither `prepared` nor `outcome` is guaranteed bound
        # at the finally. The accumulator is bound on every path instead.
        _marker_mapping_ids: set[uuid.UUID] = set()

        # The outer try exists because post_initial() runs before bind_session:
        # a raise from the bind, the history replay, the image download, or the
        # turn-context write below would otherwise strand a live-looking card,
        # its Cancel registry entry and a turn marker. Its except turns the card
        # into the failure's notice, as Discord does, and re-raises; the caller
        # logs it and posts the notice only if the card could not be edited. The
        # finally is registry and marker hygiene. The marker clear
        # runs on any exception, not just the happy path, and covers BOTH
        # prepared.mapping_id and outcome.mapping_id because recovery moves
        # the turn to a new mapping row and leaves the marker on the old
        # one -- sufficient because
        # _recovery_lifecycle adopts the pre-recovery card, so the marker left
        # on the old mapping row still addresses the card being rendered into.
        # A ceiling breach is not a special case here either:
        # run_prepared_turn already marked the active mapping dead and returns
        # a normal RunOutcome, so it takes this same path. _deregister_cancel
        # is pop(ts, None), so the double call after on_terminal_success's own
        # finally is harmless; the observable effect is that a Cancel click on
        # a card left behind by a bind-phase failure now gets the honest
        # "already finished" ephemeral instead of silently setting a dead
        # Event. A marker-clear failure must not mask the turn's own outcome,
        # which is why each clear below is individually suppressed on
        # SQLAlchemyError -- a missed clear is recovered by the next boot sweep.
        intent_terminal = False
        try:
            # Over the cap the turn waits here, behind its ordinary card: the
            # queue is never shown. Before the ceiling clock starts, so the
            # wait does not eat the turn's budget.
            assert self.runtime.settings.slack is not None
            slot = await wait_for_slot(
                cancel_event,
                sessionmaker=self.runtime.sessionmaker,
                tenant_id=tenant_id,
                default_cap=self.runtime.settings.slack.max_concurrent_turns_per_tenant,
            )
            if slot != "started":
                await lifecycle.end_unstarted(
                    stopped=slot == "cancelled",
                    text={
                        "balance_depleted": admission_refusal_message(
                            "balance_depleted", self.runtime.settings, foreign=standing.foreign
                        ),
                        "cap_exceeded": admission_refusal_message(
                            "cap_exceeded", self.runtime.settings, foreign=standing.foreign
                        ),
                        "allowance_exhausted": admission_refusal_message(
                            "allowance_exhausted", self.runtime.settings, foreign=standing.foreign
                        ),
                        "queue_full": TENANT_CAP_NOTICE,
                    }.get(slot, QUEUE_TIMED_OUT_TEXT),
                )
                intent_terminal = True
                return

            # One shared ceiling deadline for THIS turn, computed once the clock
            # starts: right after admission passes, not before --
            # admit() itself is deliberately outside the ceiling. Passed as the
            # SAME value to both bind_session and run_prepared_turn below rather
            # than letting each default its own `deadline=None` window -- the
            # fail-safe default exists so no caller is ever unbounded, but a
            # caller that makes BOTH calls would otherwise get two independent
            # ~45-minute budgets (bind, then run) instead of one shared one.
            #
            # This budget does NOT cover the interstitial Slack-API work below
            # (build_context_xml / build_delta_xml thread-history replay,
            # download_as_image_blocks) or the create_slack_turn_context write --
            # all of that is adapter-owned I/O, neither bounded nor cancelled by
            # the deadline, and runs to completion regardless. That is deliberate,
            # not an oversight: it means the interstitial CONSUMES the shared
            # budget rather than getting a window of its own, so a slow history
            # replay leaves the pump less than the full ceiling, and an
            # interstitial that outruns the deadline entirely makes
            # run_prepared_turn fail immediately at its first await with a
            # ceiling TurnError. Bounding the interstitial itself is separate,
            # deferred work.
            turn_deadline_at = turn_deadline(
                now=datetime.now(UTC), ceiling_s=admission.turn_ceiling_s
            )

            # --- Stage two: bind_session (find-or-create, mapping write,
            # recorder binding) -- bind_session(). As on Discord,
            # session_account_id is the admitted caller's account, and threads
            # always pre-exist. ---
            try:
                prepared = await bind_session(
                    self.runtime.turn_deps,
                    admission,
                    tenant_id=tenant_id,
                    platform="slack",
                    external_user_id=str(event.get("user") or ""),
                    thread_id=thread_id,
                    session_account_id=admission.account_id,
                    reuse_existing=True,
                    deadline=turn_deadline_at,
                )
            except SessionPreparationFailed:
                # Nothing was attempted upstream (the PreparedTurn contract):
                # the old workspace is untouched, so this is not `render_error`'s
                # generic path -- the person is told plainly that the change
                # will be retried at their next message and no turn ran.
                explanation = render_preparation_failed(admission.agent.name)
                if lifecycle.status_ts is not None:
                    await web_client.chat_update(  # pyright: ignore[reportUnknownMemberType]  # SDK kwargs
                        channel=channel,
                        ts=lifecycle.status_ts,
                        text=explanation,
                        blocks=error_blocks_from_text(explanation),
                    )
                    intent_terminal = True
                else:
                    await lifecycle.post_notice(explanation, error=True)
                return
            except SessionBusyError as busy:
                # Nothing failed and nothing is misconfigured: the previous
                # turn in this thread is simply still running, and the session
                # it is running in belongs to the OUTGOING responder. Making
                # the change around it would answer as one agent inside
                # another agent's workspace, so no turn runs here -- the
                # person is told the in-flight message finishes first and the
                # switch takes effect at their next message. Changed access has
                # no switch to announce: the person is asked to send again.
                busy_text = (
                    render_access_changed_try_again()
                    if access_changed(busy.pending_reasons)
                    else render_current_work_must_finish(admission.agent.name, handoff=True)
                )
                if lifecycle.status_ts is not None:
                    await web_client.chat_update(  # pyright: ignore[reportUnknownMemberType]  # SDK kwargs
                        channel=channel,
                        ts=lifecycle.status_ts,
                        **notice_update_fields(busy_text, neutral=True),
                    )
                    intent_terminal = True
                else:
                    await lifecycle.post_notice(busy_text, neutral=True)
                return
            except SessionAgentMismatch as error:
                # The recorded (previous) responder's display name is a
                # best-effort live lookup -- it is purely cosmetic copy, so a
                # failed/404 retrieve falls back to a generic owner rather than
                # failing the whole explanation.
                owner_name = "the previous agent"
                try:
                    owner_agent = await retrieve_agent(
                        self.runtime.anthropic,
                        error.source_agent_id,
                        scope=resource_scope(tenant_id=str(tenant_id)),
                        records=self.runtime.sessionmaker,
                    )
                    owner_name = owner_agent.name
                except (anthropic.APIStatusError, ScopeViolation, ProviderError, DaimonError):
                    pass
                explanation = render_responder_changed_without_handoff(
                    new_responder=admission.agent.name,
                    owner=owner_name,
                    channel=f"<#{channel}>",
                    offer_button=True,
                )
                hand_over = build_hand_over_blocks(
                    text=explanation,
                    agent_id=admission.agent.id,
                    agent_name=admission.agent.name,
                )
                if lifecycle.status_ts is not None:
                    await web_client.chat_update(  # pyright: ignore[reportUnknownMemberType]  # SDK kwargs
                        channel=channel,
                        ts=lifecycle.status_ts,
                        **notice_update_fields(explanation, neutral=True, blocks=hand_over or None),
                    )
                    intent_terminal = True
                else:
                    await lifecycle.post_notice(explanation, blocks=hand_over or None, neutral=True)
                return
            ma_session_id = prepared.ma_session_id
            watermark = prepared.watermark
            reused = prepared.reused

            # Continuity facts about this bind, for `<turn_controls>` and the
            # pre-answer notices below. None on the ordinary "nothing changed"
            # path so a plain turn's controls are byte-identical to before
            # this existed.
            session_state = (
                prepared.continuity.session_state()
                if prepared.continuity.state != "continued"
                else None
            )

            # Turn marker: message ts + channel + start time, written as soon as
            # the mapping row is known and the card exists. Slack passes
            # active_turn_channel_id where Discord does not -- a Slack message is
            # addressed by (channel, ts), so a boot sweep cannot repair a wedged
            # card without the channel to address the update call.
            if prepared.mapping_id is not None and lifecycle.status_ts is not None:
                async with self.runtime.sessionmaker() as _at_session:
                    await mark_turn_active(
                        _at_session,
                        id=prepared.mapping_id,
                        active_turn_message_id=lifecycle.status_ts,
                        active_turn_channel_id=channel,
                        now=datetime.now(UTC),
                        deadline=turn_deadline_at,
                    )
                    await _at_session.commit()
                _marker_mapping_ids.add(prepared.mapping_id)

            log.info(
                "slack.session.ready",
                session_id=ma_session_id,
                thread_id=thread_id,
                reused=reused,
                watermark=watermark,
            )

            # Names-only <keys> context: stored key names for THIS agent, named
            # only while the mounted `.env` is still exactly today's agent_files
            # rows (see `list_mounted_key_names`). One extra read per turn.
            async with self.runtime.sessionmaker() as _keys_session:
                _live_row_for_keys = await get_live_thread_session(
                    _keys_session,
                    tenant_id=tenant_id,
                    platform="slack",
                    thread_id=thread_id,
                    account_id=admission.account_id,
                )
                key_names = await list_mounted_key_names(
                    _keys_session,
                    tenant_id=tenant_id,
                    agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(agent.id)),
                    env_sha256=answering_env_sha256(prepared, _live_row_for_keys),
                )

            # --- Build user message ---
            proxy_ctx = proxy_context(self.runtime.settings, team_id)

            user_text = (
                content_override if content_override is not None else str(event.get("text") or "")
            )

            async def _first_turn_context() -> str:
                """A top-level mention's channel up to the mention, else its thread.

                Rebuilt on a recovery reseed with the same cutoff (the
                trigger) and the access policy as it is then.
                """
                if _is_top_level(event):
                    return await build_channel_context_xml(
                        web_client,
                        channel=channel,
                        trigger_ts=str(event.get("ts") or thread_id),
                        user_query=user_text,
                        read_policy=await load_channel_read_policy(
                            self.runtime.sessionmaker,
                            tenant_id=tenant_id,
                            grant=admission.grant,
                            channel_id=channel,
                            thread_ts=thread_id,
                        ),
                        author_id=author_id,
                        is_admin=is_admin,
                        author_name=author_name,
                        proxy=proxy_ctx,
                        key_names=key_names,
                        limit=admission.history_depth.backfill,
                    )
                return await build_context_xml(
                    web_client,
                    channel=channel,
                    thread_ts=thread_id,
                    user_query=user_text,
                    author_id=author_id,
                    is_admin=is_admin,
                    author_name=author_name,
                    proxy=proxy_ctx,
                    key_names=key_names,
                    page_limit=min(self._history_page_limit(), admission.history_depth.replay),
                    status_ts=lifecycle.status_ts,
                )

            if not reused:
                user_message = await _first_turn_context()
            elif watermark is not None:
                # Continuation: replay only messages since the last watermark.
                user_message = await build_delta_xml(
                    web_client,
                    channel=channel,
                    thread_ts=thread_id,
                    watermark_ts=watermark,
                    user_query=user_text,
                    author_id=author_id,
                    is_admin=is_admin,
                    author_name=author_name,
                    proxy=proxy_ctx,
                    key_names=key_names,
                    page_limit=self._history_page_limit(),
                    status_ts=lifecycle.status_ts,
                )
            else:
                # Reused session with no watermark (prior turn's final_ts was None).
                # The MA session already holds prior context; replay only the new query.
                user_message = user_text

            # --- Attachments & vision ---
            files = files or []
            synthetic_prefix, image_blocks = await attachments_for_turn(
                files,
                token=web_client.token or "",
                http_client=self.runtime.http_client,
                proxy=proxy_ctx,
            )
            if synthetic_prefix:
                user_message = synthetic_prefix + "\n" + user_message

            # --- Run the turn (run_prepared_turn owns the driver
            # call and the one-shot dead-session recovery cycle). lifecycle and
            # lifecycle_holder were constructed above, before bind_session. ---
            log.info(
                "slack.turn.started",
                thread_id=thread_id,
                session_id=ma_session_id,
                reused=reused,
            )

            async def _reseed_user_message() -> str:
                """Full history re-seed for the recreated session (dead-session recovery)."""
                full_message = await _first_turn_context()
                if synthetic_prefix:
                    full_message = synthetic_prefix + "\n" + full_message
                async with self.runtime.sessionmaker() as session:
                    recovery_origin = await get_active_origin(
                        session,
                        origin_id=origin.id,
                        tenant_id=tenant_id,
                        account_id=admission.account_id,
                        platform="slack",
                        now=datetime.now(UTC),
                    )
                if recovery_origin is None:
                    raise UserFacingError("This setup expired. Please retry your message.")
                return (
                    render_turn_origin(
                        recovery_origin,
                        **backend_facts(admission),
                        responder_handle=responder_handle(self.runtime.settings),
                        responder_account=account,
                        session_state=session_state,
                        effective_is_admin=admission.is_admin,
                    )
                    + "\n"
                    + full_message
                )

            def _recovery_lifecycle(cancel: asyncio.Event) -> TurnLifecycle:
                new_lifecycle = SlackTurnLifecycle(
                    sessionmaker=self.runtime.sessionmaker,
                    reply_people_cap=self._reply_people_cap(admission),
                    alert_webhook_url=self.runtime.settings.ops.alert_webhook_url,
                    ask_human=admission.feature_on("support_escalation"),
                    vote_buttons=admission.shown("message_feedback", "slack"),
                    tenant_id=tenant_id,
                    budget_channel_id=admission.budget_channel_id,
                    render_tables=admission.shown("table_rendering", "slack"),
                    client=web_client,
                    channel=channel,
                    thread_ts=thread_id,
                    cancel=cancel,
                    author_id=str(event.get("user") or ""),
                    requester_is_admin=is_admin,
                    requester_foreign=standing.foreign,
                    notify_on_completion=admission.shown("completion_pings", "slack"),
                    card_timer=admission.shown("card_timer", "slack"),
                    trigger_ts=str(event.get("_reaction_ts") or event.get("ts") or "") or None,
                    agent_name=_lc_agent_name,
                    model_id=_lc_model_id,
                    markup=self.runtime.turn_deps.markup,
                    register=functools.partial(
                        self._register_cancel, team_id=team_id, channel=channel
                    ),
                    deregister=functools.partial(
                        self._deregister_cancel, team_id=team_id, channel=channel
                    ),
                    register_pending=functools.partial(
                        self._register_cancel, team_id=team_id, channel=channel
                    ),
                    deregister_pending=functools.partial(
                        self._deregister_cancel, team_id=team_id, channel=channel
                    ),
                    # Take over the failed attempt's card so it is edited into
                    # this turn's answer rather than left standing beside a
                    # second, successful card.
                    adopt_status_ts=lifecycle.status_ts,
                    header_customized=(
                        lifecycle.header_customized
                        and identity_enabled_for(self.runtime.settings, "slack", team_id)
                    ),
                    intent_id=card_intent.id,
                    identity=turn_identity,
                    ma_agent_id=str(agent.id),
                )
                lifecycle_holder[0] = new_lifecycle
                # An adopting lifecycle never posts, so it never re-registers
                # itself -- the entry left by the original post is still bound
                # to the first attempt's Event, and a click on the adopted card
                # must stop the turn that is actually running. This rebind is a
                # plain dict assignment, so re-registering the same key
                # overwrites in place, and it lands before the recovery turn's
                # first flush, not after it.
                if lifecycle.status_ts is not None:
                    self._register_cancel(
                        lifecycle.status_ts,
                        cancel,
                        str(event.get("user") or ""),
                        team_id=team_id,
                        channel=channel,
                    )
                return new_lifecycle

            async with self.runtime.sessionmaker() as s:
                turn_context = await create_slack_turn_context(
                    s,
                    tenant_id=tenant_id,
                    account_id=admission.account_id,
                    channel_id=channel,
                    thread_ts=thread_id,
                    started_at=datetime.now(tz=UTC),
                )
                await s.commit()

            try:
                async with turn_origin(
                    self.runtime.sessionmaker,
                    tenant_id=tenant_id,
                    account_id=admission.account_id,
                    platform="slack",
                    parent_channel_id=channel,
                    thread_id=thread_id,
                    responder_ma_agent_id=str(agent.id),
                    is_setup=admission.config.thread_binding_kind == "setup",
                    responder_name=admission.config.agent_name or agent.name,
                    configuration_target_ma_agent_id=admission.config.configuration_target_ma_agent_id,
                    configuration_target_name=admission.config.configuration_target_name,
                    role=Role.ADMIN if admission.is_platform_admin else Role.USER,
                    sender_foreign=admission.hold is not None and admission.hold.client,
                    shared_channel=admission.shared_channel,
                    platform_channel_id=channel,
                    platform_message_id=str(event.get("ts") or "") or None,
                ) as origin:
                    outcome = await run_prepared_turn(
                        self.runtime.turn_deps,
                        prepared,
                        tenant_id=tenant_id,
                        platform="slack",
                        thread_id=thread_id,
                        external_user_id=str(event.get("user") or ""),
                        user_message=(
                            render_turn_origin(
                                origin,
                                **backend_facts(admission),
                                responder_handle=responder_handle(self.runtime.settings),
                                responder_account=account,
                                session_state=session_state,
                                effective_is_admin=admission.is_admin,
                            )
                            + "\n"
                            + user_message
                        ),
                        request_text=user_text,
                        lifecycle=lifecycle,
                        cancel=cancel_event,
                        reseed_user_message=_reseed_user_message,
                        recovery_lifecycle=_recovery_lifecycle,
                        image_blocks=image_blocks or None,
                        video_attachments=video_attachments(
                            files,
                            token=web_client.token or "",
                            http_client=self.runtime.http_client,
                        ),
                        workspace_files=workspace_files(
                            files,
                            token=web_client.token or "",
                            http_client=self.runtime.http_client,
                        ),
                        render_interval_s=2.0,
                        deadline=turn_deadline_at,
                        confirm_write=self._confirmations.hook(
                            web_client,
                            team_id=team_id,
                            runtime=self.runtime,
                            tenant_id=tenant_id,
                            account_id=admission.account_id,
                            admission=admission,
                            channel=channel,
                            thread_ts=thread_id,
                            identity=turn_identity,
                            record_post=lifecycle.record_post,
                        ),
                        **provider_action_options(
                            prepared,
                            lambda: self._provider_actions.hook(
                                web_client,
                                channel=channel,
                                thread_ts=thread_id,
                                identity=turn_identity,
                                record_post=lifecycle.record_post,
                            ),
                        ),
                    )
                    intent_terminal = lifecycle_holder[0].told
            finally:
                # Leak-policy bookkeeping only — a delete failure must not mask the
                # turn's own outcome; stale rows age out via the reader-side TTL.
                with contextlib.suppress(SQLAlchemyError):
                    async with self.runtime.sessionmaker() as s:
                        await delete_slack_turn_context(s, id=turn_context.id)
                        await s.commit()

            if outcome.mapping_id is not None:
                _marker_mapping_ids.add(outcome.mapping_id)

            mapping_id = outcome.mapping_id
            final_lifecycle = lifecycle_holder[0]

            # --- Watermark --- Preserves Slack's original gate exactly (unconditional
            # on final_ts, no state.error branch) -- Discord's inline sequence had an
            # error-vs-success split here, but that is NOT one of the spec's four
            # named behaviour changes, so it is not introduced for Slack either.
            if mapping_id is not None and final_lifecycle.final_ts is not None:
                async with self.runtime.sessionmaker() as s:
                    await update_watermark(
                        s, id=mapping_id, watermark_message_id=final_lifecycle.final_ts
                    )
                    await s.commit()
                log.info(
                    "slack.watermark.updated",
                    thread_id=thread_id,
                    watermark=final_lifecycle.final_ts,
                )
            else:
                log.info(
                    "slack.turn.completed", thread_id=thread_id, session_id=outcome.ma_session_id
                )

            # Deferred-change notice: the bind ran this turn against the
            # session as it stood before the change (an active turn was
            # already running when the change landed), so the person is told
            # the change is saved and will apply at their NEXT message here,
            # not this one -- the answer they just got used the old config.
            if prepared.continuity.pending:
                await final_lifecycle.post_notice(
                    render_current_work_must_finish(admission.agent.name, handoff=False),
                    neutral=True,
                )

            # This turn's own marker is cleared BEFORE anything is dispatched.
            # A continuation's `bind_session` treats a marker on the thread's
            # live row as "a turn is still running", and a responder change
            # that cannot be made yet is deferred onto the session that is
            # running -- which is the OUTGOING agent's. Dispatching first
            # therefore ran the handoff's first turn inside the source agent's
            # workspace while the card credited the destination. The `finally`
            # below still clears every id; `clear_active_turn` is idempotent,
            # and a clear failure there is recovered by the next boot sweep.
            for _marker_id in _marker_mapping_ids:
                with contextlib.suppress(SQLAlchemyError):
                    async with self.runtime.sessionmaker() as _clear_session:
                        await clear_active_turn(_clear_session, id=_marker_id)
                        await _clear_session.commit()

            # Flush any task-continuation queued for this thread (e.g. by a
            # handoff tool call earlier in THIS turn). The common case is an
            # empty list. This thread's `_processing` slot is already held by
            # `_orchestrate` for the whole turn, so the unguarded entry is the
            # right one here -- `dispatch_continuations_in_thread` takes the
            # guard and is for callers outside a turn.
            await self._dispatch_continuations(
                web_client=web_client,
                tenant_id=tenant_id,
                channel=channel,
                thread_id=thread_id,
                account_id=admission.account_id,
                team_id=team_id,
            )

            self._schedule_output_sweep(
                outcome,
                web_client,
                channel=channel,
                thread_id=thread_id,
                team_id=team_id,
                requester_user_id=author_id,
            )
        except TURN_ERRORS as exc:
            failure = failure or TurnFailure()
            if lifecycle_holder[0].ended:
                # Once the person has the answer or a notice, whoever started the turn only
                # logs this. A card that ended without either still gets the notice.
                failure.shown = lifecycle_holder[0].told
            else:
                with contextlib.suppress(SlackApiError, aiohttp.ClientError, TimeoutError):
                    await lifecycle_holder[0].end_unstarted(
                        stopped=False, text=render_error(exc, request_id=failure.request_id)
                    )
                    failure.shown = intent_terminal = True
            raise
        finally:
            # Bookkeeping only -- see the comment above the try. Deregister
            # first (idempotent pop), then clear the marker on every mapping
            # row it could be stranded on, each id suppressed independently
            # so one failed clear cannot skip the other row.
            if lifecycle.status_ts is not None:
                self._deregister_cancel(lifecycle.status_ts, team_id=team_id, channel=channel)
            # A card whose notice was shown is as final as one with an answer.
            intent_terminal = intent_terminal or lifecycle_holder[0].told
            if intent_terminal and lifecycle_holder[0].status_ts is not None:
                try:
                    async with self.runtime.sessionmaker() as intent_session:
                        await retire_turn_card_intent(
                            intent_session,
                            id=card_intent.id,
                            expected_message_id=lifecycle_holder[0].status_ts,
                        )
                        await intent_session.commit()
                except SQLAlchemyError:
                    log.exception(
                        "slack.turn_card_intent.retire_failed",
                        intent_id=str(card_intent.id),
                    )
            # A turn the shutdown drain cancelled keeps its marker: the next
            # process reads the card and the provider's result through it.
            for _marker_id in _marker_mapping_ids:
                with contextlib.suppress(SQLAlchemyError):
                    await release_turn_markers(
                        self.runtime.sessionmaker,
                        self.runtime.turn_deps.running_turns,
                        {_marker_id: None},
                    )

    def _reply_people_cap(self, admission: Admission, attended: bool = True) -> int | None:
        """People an automatic reply may ping besides its author; None leaves it uncapped."""
        outbound = self.runtime.settings.outbound
        if not (attended and admission.feature_on("reach_budget")):
            return None
        found = admission.resolved("outbound_people")
        return outbound.max_people if found is None else limit_int(found.value)

    async def _run_continuation_turn(
        self,
        row: TaskContinuationRow,
        seed_user_message: str,
        *,
        web_client: AsyncWebClient,
        tenant_id: uuid.UUID,
        channel: str,
        thread_id: str,
        team_id: str,
    ) -> None:
        with observe_turn(
            self.runtime.sessionmaker,
            tenant_id=tenant_id,
            platform="slack",
            channel_id=channel,
            thread_id=thread_id,
            origin="handoff",
        ):
            return await self._run_continuation_turn_observed(
                row,
                seed_user_message,
                web_client=web_client,
                tenant_id=tenant_id,
                channel=channel,
                thread_id=thread_id,
                team_id=team_id,
            )

    async def _run_continuation_turn_observed(
        self,
        row: TaskContinuationRow,
        seed_user_message: str,
        *,
        web_client: AsyncWebClient,
        tenant_id: uuid.UUID,
        channel: str,
        thread_id: str,
        team_id: str,
    ) -> None:
        """Run the receiving agent's first turn for one dispatched continuation.

        Same path as an ordinary mention (admit -> bind_session ->
        run_prepared_turn), as the requester who asked for it and seeded with
        their own words. A `task_handoff` row is framed by a one-time
        `HandoffNotice` so the receiving agent's first reply shows it has the
        task; a `private_input_applied` row is the SAME agent resuming with a
        value it just asked for, so it gets no notice -- there is no transfer
        to announce and naming a "previous agent" would invent one.

        The outgoing agent's identity is read off the thread's live session
        row BEFORE `bind_session` runs, since that bind is what supersedes it.
        """
        if row.reason == "job_finished":
            # Native current owner membership has no complete proof on this path.
            # Cancel before preparation or output; never redirect to another destination.
            raise AdmissionDenied(reason="invoker_not_allowed")

        # Read the predecessor BEFORE bind_session decides the replacement --
        # once it runs, the old row is superseded and this is the only chance
        # to read what it was running.
        async with self.runtime.sessionmaker() as _predecessor_session:
            predecessor = await get_live_thread_session(
                _predecessor_session,
                tenant_id=tenant_id,
                platform="slack",
                thread_id=thread_id,
                account_id=row.requester_account_id,
            )
            from_ma_agent_id = predecessor.ma_agent_id if predecessor is not None else None
            asking_ma_agent_id = await load_asking_agent_id(
                _predecessor_session, row, live_ma_agent_id=from_ma_agent_id
            )
        from_name = (
            predecessor.effective_config.agent_name
            if predecessor is not None and predecessor.effective_config is not None
            else None
        )

        # The bot account the mention names, resolved before the card posts.
        # A continuation can be the first turn this process runs for the
        # workspace, so the gate may not have cached it yet. A failed lookup
        # runs the turn without it: the dispatcher settles a raising
        # continuation as failed and never retries it.
        try:
            account = responder_account(await self._bot_user_id(team_id, web_client))
        except (SlackApiError, aiohttp.ClientError, TimeoutError) as exc:
            log.warning(
                "slack.continuation.bot_user_id_unresolved",
                team_id=team_id,
                thread_id=thread_id,
                exc_info=exc,
            )
            account = None
        # The follow-up runs as the requester, so it carries their role as it
        # stands NOW, read from Slack the way a mention reads it: a verified
        # member of this workspace runs as themselves, anyone else from another
        # workspace runs as a plain user held to the channel. A failed lookup is
        # denied: a release would retry without bound while Slack stays down (a
        # release refunds the attempt count and a wake has no expiry), so the
        # row settles as denied instead.
        requester = await resolve_requester(
            web_client,
            user_id=row.requester_external_user_id,
            host_team_id=team_id,
            allow_bot=row.requester_external_user_id in self._qa_bot_user_ids(),
        )
        if requester is None:
            log.info(
                "slack.continuation.requester_lookup_failed",
                team_id=team_id,
                thread_id=thread_id,
            )
            raise AdmissionDenied(reason="invoker_not_allowed")
        if row.reason in WATCH_REASONS:
            # Every report rechecks the owner may still post here; a proved loss pauses it.
            await require_watch_post_access(self.runtime.sessionmaker, row, web_client)
        standing = decide_requester_org(requester)
        role = Role.ADMIN if standing.is_admin else Role.USER
        in_dm = thread_id.startswith(DM_SCOPE_PREFIX)
        thread_ts = real_thread_id(thread_id)  # none in a private chat
        follow_admission = await admit(
            self.runtime.turn_deps,
            event_role_ids=None,
            tenant_id=tenant_id,
            requester_org=standing.org,
            requester_home_id=standing.home_id,
            channel_shared=None
            if in_dm
            else await self._channel_shared(web_client, team_id=team_id, channel=channel),
            platform="slack",
            external_user_id=row.requester_external_user_id,
            origin=row.reason,
            attended=continuation_attended(row),
            channel_id=channel,
            thread_id=thread_id,
            role=role,
            now=datetime.now(UTC),
            # A continuation owed to a private DM conversation is a DM turn:
            # outside every pin, with the DM memory rule.
            is_dm=in_dm,
        )
        # A wake runs only as the agent it was queued for; a thread rerouted in
        # the meantime refuses it here, before any card, bind or billed turn.
        check_wake_responder(
            reason=row.reason,
            target_ma_agent_id=row.target_ma_agent_id,
            target_name=row.target_name,
            admitted_ma_agent_id=follow_admission.agent.id,
            admitted_name=follow_admission.agent.name,
            asking_ma_agent_id=asking_ma_agent_id,
        )
        follow_deadline = turn_deadline(
            now=datetime.now(UTC), ceiling_s=follow_admission.turn_ceiling_s
        )
        try:
            follow_prepared = await bind_session(
                self.runtime.turn_deps,
                follow_admission,
                tenant_id=tenant_id,
                platform="slack",
                external_user_id=row.requester_external_user_id,
                thread_id=thread_id,
                session_account_id=follow_admission.account_id,
                reuse_existing=True,
                deadline=follow_deadline,
            )
        except (MuxError, anthropic.APIError) as exc:
            # No card is up yet, and the dispatcher only settles the row. The bind can be
            # slow, so whether the agent may post here is asked again now.
            notice = render_error_notice(exc, request_id=bound_request_id())
            state = await protection_state(
                self.runtime.sessionmaker,
                tenant_id=tenant_id,
                channel_id=channel,
                thread_id=thread_id,
            )
            if state.may_post:
                with contextlib.suppress(SlackApiError, aiohttp.ClientError, TimeoutError):
                    await web_client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                        channel=channel,
                        thread_ts=thread_ts,
                        **notice,
                    )
            else:
                log.info(
                    "slack.continuation.notice_withheld",
                    thread_id=thread_id,
                    reason="dispatch_failed",
                    state=state.value,
                    causes=backend_refusal_causes(exc),
                )
            raise
        async with self.runtime.sessionmaker() as intent_session:
            card_intent = await create_turn_card_intent(
                intent_session,
                tenant_id=tenant_id,
                platform="slack",
                thread_id=thread_id,
                turn_token=uuid.uuid4(),
                channel_id=channel,
            )
            await intent_session.commit()
        follow_cancel = asyncio.Event()
        follow_identity: AgentIdentity | None = None
        try:
            async with self.runtime.sessionmaker.begin() as identity_session:
                follow_identity = await resolve_agent_identity(
                    identity_session,
                    tenant_id=tenant_id,
                    agent_name=follow_admission.agent.name,
                    display_name=follow_admission.display_name(follow_admission.agent.name),
                    is_builtin=is_builtin_agent(
                        name=follow_admission.agent.name,
                        metadata=follow_admission.agent.metadata,
                        default_agent_name=self.runtime.deployment_default.agent_name,
                    ),
                    public_base_url=self.runtime.settings.mcp.app_root_url,
                    enabled=identity_enabled_for(self.runtime.settings, "slack", team_id),
                    background_sessionmaker=self.runtime.sessionmaker,
                    wait_for_face=True,
                )
        except (anthropic.APIError, SQLAlchemyError) as exc:
            log.warning(
                "slack.agent_identity_lookup_failed",
                error_type=type(exc).__name__,
                causes=backend_refusal_causes(exc),
            )
        follow_lifecycle = SlackTurnLifecycle(
            sessionmaker=self.runtime.sessionmaker,
            reply_people_cap=self._reply_people_cap(
                follow_admission,
                attended=row.reason != "watch_fired" and continuation_attended(row),
            ),
            alert_webhook_url=self.runtime.settings.ops.alert_webhook_url,
            ask_human=follow_admission.feature_on("support_escalation"),
            vote_buttons=follow_admission.shown("message_feedback", "slack"),
            tenant_id=tenant_id,
            budget_channel_id=follow_admission.budget_channel_id,
            render_tables=follow_admission.shown("table_rendering", "slack"),
            client=web_client,
            channel=channel,
            thread_ts=thread_ts,
            cancel=follow_cancel,
            author_id=row.requester_external_user_id,
            requester_is_admin=follow_admission.is_admin,
            requester_foreign=standing.foreign,
            notify_on_completion=follow_admission.shown("completion_pings", "slack"),
            card_timer=follow_admission.shown("card_timer", "slack"),
            agent_name=follow_admission.display_name(follow_admission.agent.name),
            model_id=shown_model(follow_admission).id,
            markup=self.runtime.turn_deps.markup,
            register=functools.partial(self._register_cancel, team_id=team_id, channel=channel),
            deregister=functools.partial(self._deregister_cancel, team_id=team_id, channel=channel),
            register_pending=functools.partial(
                self._register_cancel, team_id=team_id, channel=channel
            ),
            deregister_pending=functools.partial(
                self._deregister_cancel, team_id=team_id, channel=channel
            ),
            intent_id=card_intent.id,
            identity=follow_identity,
            ma_agent_id=str(follow_admission.agent.id),
        )
        lifecycle_holder: list[SlackTurnLifecycle] = [follow_lifecycle]
        await follow_lifecycle.post_initial()
        try:
            async with self.runtime.sessionmaker() as intent_session:
                recorded = await record_turn_card_message(
                    intent_session,
                    id=card_intent.id,
                    message_id=follow_lifecycle.status_ts or "",
                )
                await intent_session.commit()
            if not recorded:
                raise RuntimeError("Slack continuation card intent could not record its message ID")
        except BaseException:
            if follow_lifecycle.status_ts is not None:
                self._deregister_cancel(
                    follow_lifecycle.status_ts, team_id=team_id, channel=channel
                )
            raise
        if follow_prepared.mapping_id is not None and follow_lifecycle.status_ts is not None:
            async with self.runtime.sessionmaker() as _at_session:
                await mark_turn_active(
                    _at_session,
                    id=follow_prepared.mapping_id,
                    active_turn_message_id=follow_lifecycle.status_ts,
                    active_turn_channel_id=channel,
                    now=datetime.now(UTC),
                    deadline=follow_deadline,
                )
                await _at_session.commit()

        handoff_notice = (
            build_handoff_notice(
                from_name=from_name,
                from_ma_agent_id=from_ma_agent_id,
                requested_by=f"<@{row.requester_external_user_id}>",
                requested_work=seed_user_message,
                transfer_kind=follow_prepared.continuity.transfer_kind,
            )
            if row.reason == "task_handoff"
            else None
        )

        async def _follow_up_reseed_user_message() -> str:
            async with self.runtime.sessionmaker() as session:
                recovery_origin = await get_active_origin(
                    session,
                    origin_id=follow_origin.id,
                    tenant_id=tenant_id,
                    account_id=follow_admission.account_id,
                    platform="slack",
                    now=datetime.now(UTC),
                )
            if recovery_origin is None:
                raise UserFacingError("This setup expired. Please retry your message.")
            return (
                render_turn_origin(
                    recovery_origin,
                    **backend_facts(follow_admission),
                    responder_handle=responder_handle(self.runtime.settings),
                    responder_account=account,
                    handoff=handoff_notice,
                    effective_is_admin=follow_admission.is_admin,
                )
                + "\n"
                + seed_user_message
            )

        def _follow_up_recovery_lifecycle(cancel: asyncio.Event) -> TurnLifecycle:
            new_lifecycle = SlackTurnLifecycle(
                sessionmaker=self.runtime.sessionmaker,
                reply_people_cap=self._reply_people_cap(
                    follow_admission,
                    attended=row.reason != "watch_fired" and continuation_attended(row),
                ),
                alert_webhook_url=self.runtime.settings.ops.alert_webhook_url,
                ask_human=follow_admission.feature_on("support_escalation"),
                vote_buttons=follow_admission.shown("message_feedback", "slack"),
                tenant_id=tenant_id,
                budget_channel_id=follow_admission.budget_channel_id,
                render_tables=follow_admission.shown("table_rendering", "slack"),
                client=web_client,
                channel=channel,
                thread_ts=thread_ts,
                cancel=cancel,
                author_id=row.requester_external_user_id,
                requester_is_admin=follow_admission.is_admin,
                requester_foreign=standing.foreign,
                notify_on_completion=follow_admission.shown("completion_pings", "slack"),
                card_timer=follow_admission.shown("card_timer", "slack"),
                agent_name=follow_admission.display_name(follow_admission.agent.name),
                model_id=shown_model(follow_admission).id,
                markup=self.runtime.turn_deps.markup,
                register=functools.partial(self._register_cancel, team_id=team_id, channel=channel),
                deregister=functools.partial(
                    self._deregister_cancel, team_id=team_id, channel=channel
                ),
                register_pending=functools.partial(
                    self._register_cancel, team_id=team_id, channel=channel
                ),
                deregister_pending=functools.partial(
                    self._deregister_cancel, team_id=team_id, channel=channel
                ),
                adopt_status_ts=follow_lifecycle.status_ts,
                header_customized=(
                    follow_lifecycle.header_customized
                    and identity_enabled_for(self.runtime.settings, "slack", team_id)
                ),
                intent_id=card_intent.id,
                identity=follow_identity,
                ma_agent_id=str(follow_admission.agent.id),
            )
            lifecycle_holder[0] = new_lifecycle
            if follow_lifecycle.status_ts is not None:
                self._register_cancel(
                    follow_lifecycle.status_ts,
                    cancel,
                    row.requester_external_user_id,
                    team_id=team_id,
                    channel=channel,
                )
            return new_lifecycle

        try:
            async with (
                turn_origin(
                    self.runtime.sessionmaker,
                    attended=continuation_attended(row),
                    tenant_id=tenant_id,
                    account_id=follow_admission.account_id,
                    platform="slack",
                    parent_channel_id=channel,
                    thread_id=thread_id,
                    responder_ma_agent_id=str(follow_admission.agent.id),
                    responder_name=follow_admission.config.agent_name
                    or follow_admission.agent.name,
                    configuration_target_ma_agent_id=(
                        follow_admission.config.configuration_target_ma_agent_id
                    ),
                    configuration_target_name=(follow_admission.config.configuration_target_name),
                    role=Role.ADMIN if follow_admission.is_platform_admin else Role.USER,
                    sender_foreign=follow_admission.hold is not None
                    and follow_admission.hold.client,
                    shared_channel=follow_admission.shared_channel,
                    is_setup=follow_admission.config.thread_binding_kind == "setup",
                    platform_channel_id=channel,
                ) as follow_origin,
                send_prefix(
                    wake_prefix(
                        self.runtime.sessionmaker,
                        self.runtime.settings.mcp,
                        tenant_id=tenant_id,
                        platform="slack",
                        thread_id=thread_id,
                        target_ma_agent_id=row.target_ma_agent_id,
                    )
                    if row.reason == "confirmed_call"
                    else None
                ),
            ):
                await run_prepared_turn(
                    self.runtime.turn_deps,
                    follow_prepared,
                    tenant_id=tenant_id,
                    platform="slack",
                    thread_id=thread_id,
                    external_user_id=row.requester_external_user_id,
                    watch_row=row if row.reason == "watch_fired" else None,
                    continues=row,
                    origin="handoff" if handoff_notice is not None else "chat",
                    attended=False if row.reason == "watch_fired" else continuation_attended(row),
                    user_message=(
                        render_turn_origin(
                            follow_origin,
                            **backend_facts(follow_admission),
                            responder_handle=responder_handle(self.runtime.settings),
                            responder_account=account,
                            handoff=handoff_notice,
                            effective_is_admin=follow_admission.is_admin,
                        )
                        + "\n"
                        + seed_user_message
                    ),
                    lifecycle=follow_lifecycle,
                    cancel=follow_cancel,
                    reseed_user_message=_follow_up_reseed_user_message,
                    recovery_lifecycle=_follow_up_recovery_lifecycle,
                    render_interval_s=2.0,
                    deadline=follow_deadline,
                    confirm_write=self._confirmations.hook(
                        web_client,
                        team_id=team_id,
                        runtime=self.runtime,
                        tenant_id=tenant_id,
                        account_id=follow_admission.account_id,
                        admission=follow_admission,
                        channel=channel,
                        thread_ts=thread_ts,
                        identity=follow_identity,
                        record_post=follow_lifecycle.record_post,
                    ),
                    **provider_action_options(
                        follow_prepared,
                        lambda: self._provider_actions.hook(
                            web_client,
                            channel=channel,
                            thread_ts=thread_ts,
                            identity=follow_identity,
                            record_post=follow_lifecycle.record_post,
                        ),
                    ),
                )
        except TURN_ERRORS as exc:
            # The dispatcher settles the row; the card this turn posted is ours to end.
            if not lifecycle_holder[0].ended:
                with contextlib.suppress(SlackApiError, aiohttp.ClientError, TimeoutError):
                    await lifecycle_holder[0].end_unstarted(
                        stopped=False, text=render_error(exc, request_id=bound_request_id())
                    )
            raise
        finally:
            final_lifecycle = lifecycle_holder[0]
            if final_lifecycle.status_ts is not None:
                self._deregister_cancel(final_lifecycle.status_ts, team_id=team_id, channel=channel)
            if final_lifecycle.told and final_lifecycle.status_ts is not None:
                try:
                    async with self.runtime.sessionmaker() as intent_session:
                        await retire_turn_card_intent(
                            intent_session,
                            id=card_intent.id,
                            expected_message_id=final_lifecycle.status_ts,
                        )
                        await intent_session.commit()
                except SQLAlchemyError:
                    log.exception(
                        "slack.turn_card_intent.retire_failed",
                        intent_id=str(card_intent.id),
                    )
            if follow_prepared.mapping_id is not None:
                with contextlib.suppress(SQLAlchemyError):
                    await release_turn_markers(
                        self.runtime.sessionmaker,
                        self.runtime.turn_deps.running_turns,
                        {follow_prepared.mapping_id: None},
                    )

    async def _dispatch_continuations(
        self,
        *,
        web_client: AsyncWebClient,
        tenant_id: uuid.UUID,
        channel: str,
        thread_id: str,
        account_id: uuid.UUID,
        team_id: str,
    ) -> None:
        """Claim and settle every pending continuation for this thread, guard held.

        Callers must already own this thread's `_processing` slot; the
        turn-completion path does (`_orchestrate` holds it for the whole turn).
        Anything outside a turn goes through `dispatch_continuations_in_thread`,
        which takes the guard first.

        The marker state is read back off the live row rather than passed as a
        constant: `decide_continuation`'s turn-running gate has to reflect the
        row, not the caller's expectation of it (a suppressed clear, or a turn
        that landed on a mapping row the caller never tracked, both leave the
        marker standing).
        """
        if thread_id.startswith(DM_SCOPE_PREFIX):
            await go_on_in_private(
                self.runtime,
                web_client,
                tenant_id=tenant_id,
                team_id=team_id,
                scope_id=thread_id,
                workspace_name=functools.partial(self._workspace_name, team_id, web_client),
            )
            async with self.runtime.sessionmaker() as session:
                over = await private_chat_over(
                    session,
                    tenant_id=tenant_id,
                    account_id=account_id,
                    platform="slack",
                    scope_id=thread_id,
                )
            if over is not None:
                skipped = await skip_thread_wakes(
                    self.runtime.sessionmaker,
                    thread=WakeThread(
                        tenant_id=tenant_id,
                        platform="slack",
                        parent_channel_id=channel,
                        thread_id=thread_id,
                        requester_account_id=account_id,
                    ),
                    reason="thread_unavailable",
                    now=datetime.now(UTC),
                )
                if over == CHAT_OVER:
                    await tell_lapsed_reminders(web_client, skipped)
                return
        async with self.runtime.sessionmaker() as _live_session:
            live_row = await get_live_thread_session(
                _live_session,
                tenant_id=tenant_id,
                platform="slack",
                thread_id=thread_id,
                account_id=account_id,
            )
        await dispatch_pending_continuations(
            self.runtime.sessionmaker,
            self.runtime.anthropic,
            web_client,
            tenant_id=tenant_id,
            channel=channel,
            thread_id=thread_id,
            active_turn=live_row is not None and live_row.active_turn_message_id is not None,
            page_limit=self._history_page_limit(),
            run_follow_up=lambda row, seed: self._run_continuation_turn(
                row,
                seed,
                web_client=web_client,
                tenant_id=tenant_id,
                channel=channel,
                thread_id=thread_id,
                team_id=team_id,
            ),
        )

    async def dispatch_continuations_in_thread(
        self,
        *,
        web_client: AsyncWebClient,
        tenant_id: uuid.UUID,
        channel: str,
        thread_id: str,
        account_id: uuid.UUID,
        team_id: str,
    ) -> None:
        await self._wait_for_orphan_recovery()
        request = dict(
            web_client=web_client,
            tenant_id=tenant_id,
            channel=channel,
            thread_id=thread_id,
            account_id=account_id,
            team_id=team_id,
        )
        thread_key = (team_id, channel, thread_id)
        if not claim_dispatch(
            self._processing,
            thread_key,
            self._deferred_dispatch,
            thread_key,
            request,
        ):
            return
        error: Exception | None = None
        try:
            await dispatch_and_drain(
                lambda: self._dispatch_continuations(
                    web_client=web_client,
                    tenant_id=tenant_id,
                    channel=channel,
                    thread_id=thread_id,
                    account_id=account_id,
                    team_id=team_id,
                ),
                lambda: self._drain_pending_mentions(
                    channel=channel,
                    web_client=web_client,
                    tenant_id=tenant_id,
                    thread_id=thread_id,
                    team_id=team_id,
                ),
            )
        except TURN_ERRORS as exc:
            error = exc
            raise
        finally:
            self._release_thread(thread_key)
            await self._notify_undrained_mentions(
                self._pending.pop(thread_key, []),
                channel=channel,
                web_client=web_client,
                thread_id=thread_id,
                error=error,
            )

    def _release_thread(self, thread_key: tuple[str, str, str]) -> None:
        release_thread(
            self._processing,
            thread_key,
            self._deferred_dispatch,
            dispatch_keys=lambda: [thread_key],
            draining=self.draining,
            resume=lambda _key, request: self._spawn(
                self.dispatch_continuations_in_thread(**request)
            ),
        )

    async def drain_and_close(self, client: AsyncBaseSocketModeClient) -> None:
        """Graceful shutdown drain.

        Sets draining=True so new mentions are rejected, ends every direct
        message burst's wait so it is answered now, waits for acked
        mention handlers and ``_processing`` to drain (or the grace window to
        elapse), then closes the WebSocket client. Cancels what still runs
        and waits for it to unwind, all within the deployment's 90s stop grace.
        """
        self.draining = True
        self.runtime.dm_bursts.stop()
        log.info(
            "slack.draining",
            inflight_threads=len(self._processing),
            inflight_mentions=len(self._mention_tasks) + self._mention_acks_pending,
        )
        deadline = asyncio.get_running_loop().time() + _DRAIN_GRACE_S
        while (
            self._processing or self._mention_tasks or self._mention_acks_pending
        ) and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.5)
        log.info(
            "slack.drain_complete",
            remaining_threads=len(self._processing),
            remaining_mentions=len(self._mention_tasks) + self._mention_acks_pending,
        )
        # Whatever still runs now is cancelled with the process. Each such turn
        # keeps its marker, so the next start finds its card and its result.
        # The provider client is still open here, so a private chat can
        # interrupt its session while it unwinds. Closing it first would turn
        # that into a connection error and let a thread turn clear its marker.
        self.turn_queue.stop_dispatch()
        cancelled, pending = await self.runtime.turn_deps.running_turns.cancel_for_shutdown(
            timeout=_DRAIN_CLEANUP_S
        )
        if cancelled:
            log.info("slack.drain_cancelled", turns=cancelled)
        if pending:
            log.warning("slack.drain_turn_cleanup_pending", remaining=pending)
        if self._card_recovery_task is not None and not self._card_recovery_task.done():
            self._card_recovery_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._card_recovery_task
        await client.close()
