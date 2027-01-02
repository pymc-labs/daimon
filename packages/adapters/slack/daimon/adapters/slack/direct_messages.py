"""Opt-in Slack IM conversations and /dm-me workspace selection."""

from __future__ import annotations

import contextlib
import uuid
from collections.abc import Awaitable, Callable, Iterable
from datetime import UTC, datetime
from functools import partial
from time import time
from typing import Any, Final, cast

import aiohttp
import anthropic
import structlog
from daimon.adapters.slack.agent_post import post_as_agent
from daimon.adapters.slack.agent_setup.github_requests import update_requester_card
from daimon.adapters.slack.attachments import attachments_for_turn, proxy_context
from daimon.adapters.slack.blockkit import notice_fields
from daimon.adapters.slack.errors import TURN_ERRORS, bound_request_id, render_error
from daimon.adapters.slack.gating import is_slack_connect_external
from daimon.adapters.slack.interactions import resolve_web_client
from daimon.adapters.slack.output_delivery import deliver_session_outputs
from daimon.adapters.slack.repeats import CALL_ERRORS, only_while
from daimon.adapters.slack.runtime import SlackRuntime, admission_refusal_message
from daimon.adapters.slack.user_groups import user_group_lookup
from daimon.adapters.slack.vision import (
    SlackFile,
    video_attachments,
    workspace_files,
)
from daimon.adapters.slack.workflow_asks import claim_event
from daimon.core.agent_identity import (
    AgentIdentity,
    agent_display_name,
    identity_enabled_for,
    is_builtin_agent,
    resolve_agent_identity,
)
from daimon.core.authz import Subject, build_subject
from daimon.core.card_step import as_notice
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.config import Settings
from daimon.core.continuity.continuation import WATCH_REASONS
from daimon.core.continuity.private_chats import (
    PRIVATE_REASONS,
    dispatch_private_continuations,
    queue_has_the_word,
)
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.direct_messages import (
    COLD_DM_START_LOST,
    DM_AGENT_REFUSED,
    ColdDmNotices,
    DirectMessageAccessRevoked,
    DirectMessageMembershipUnknown,
    DirectMessageReply,
    admit_cold_dm,
    cold_dm_text,
    files_unsent_message,
    is_sealed_slack_message,
    reply_to_dm_result,
    require_dm_delivery,
    require_dm_enabled,
    require_unsealed_source,
    sealed_channel_ids,
    start_cold_dm,
    start_dm,
    winning_cold_dm,
)
from daimon.core.dm_access import (
    decide_dm,
    list_routable_dm_agents,
    lookup_dm_groups,
)
from daimon.core.dm_debounce import (
    PICK_EXPIRED,
    PICK_SECONDS,
    DmAnswerIdentity,
    DmBurst,
    current_dm_answer_name,
    debounce_seconds,
)
from daimon.core.dm_failures import report_dm_issue
from daimon.core.dm_routing import DmChoose, DmDecision, DmRefused, DmStart, DmUnchecked, Route
from daimon.core.errors import DaimonError, UserFacingError
from daimon.core.github_request_cards import continuation_card_text
from daimon.core.handoff_context import TranscriptTurn
from daimon.core.host_calls import wake_prefix
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.notice_facts import brief
from daimon.core.slack_mrkdwn import escape_mrkdwn
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.direct_messages import DirectMessageRow, dm_enabled
from daimon.core.stores.domain import ContinuationReason, Role, TaskContinuationRow
from daimon.core.stores.github_access_requests import added_by_admin, lookup_request
from daimon.core.stores.identity import find_platform_principal
from daimon.core.turn.admission import admit
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.mutation_gate import send_prefix
from daimon.core.turn.steering import Attached
from daimon.core.turn_hold import RequesterOrg
from daimon.core.workspace_settings import set_dms
from slack_sdk.errors import SlackApiError
from slack_sdk.web.async_client import AsyncWebClient
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)
_SEEN_REACTION = "eyes"
_NOT_SENT = "Your message wasn't sent. Please send it again."


def is_direct_message_event(event: dict[str, Any]) -> bool:
    return bool(
        event.get("type") == "message"
        and event.get("channel_type") == "im"
        and not event.get("subtype")
        and not event.get("bot_id")
        and event.get("user")
    )


_REAUTHORIZE = (
    "Daimon can't use DMs in this workspace yet.\n\n"
    "Ask a workspace admin to finish Daimon's DM setup."
)
#: What an operator does about `_REAUTHORIZE`; logged, never posted.
DM_SETUP_STEPS = (
    "Reinstall or reauthorize the Slack app to grant the im:history and im:write bot scopes, "
    "subscribe it to the message.im event, and enable the App Home Messages tab."
)
DM_SETUP_DOCS = "https://pymc-labs.github.io/daimon/slack/#dm-setup"
_SCOPE_ERRORS = frozenset(
    {
        "missing_scope",
        "token_revoked",
        "token_expired",
        "invalid_auth",
        "not_authed",
        "account_inactive",
    }
)


def _log_dm_setup_needed(*, team_id: str, cause: str) -> None:
    log.warning(
        "slack.dm.setup_incomplete",
        team_id=team_id,
        cause=cause,
        steps=DM_SETUP_STEPS,
        docs=DM_SETUP_DOCS,
    )


def _error_message(exc: Exception, *, settings: Settings, team_id: str) -> str:
    """What a /dm-me or DM failure tells the person.

    Missing DM scopes and admission refusals have their own words. Everything
    else goes through `render_error`: `UserFacingError` text is shown, any
    other failure gets its cause lines and a Ref, never the exception's text.
    """
    if isinstance(exc, DirectMessageAccessRevoked) and exc.reason == "source_sealed":
        return str(exc)
    if isinstance(exc, DirectMessageMembershipUnknown):
        return files_unsent_message("this workspace")
    if isinstance(exc, SlackApiError):
        code = exc.response.get("error")  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]  # SlackApiError.response is untyped
        if code in _SCOPE_ERRORS:
            _log_dm_setup_needed(team_id=team_id, cause=str(code))  # pyright: ignore[reportUnknownArgumentType]  # SlackApiError.response is untyped
            return _REAUTHORIZE
    if isinstance(exc, AdmissionDenied):
        return admission_refusal_message(
            exc.reason, settings, in_dm=True, cause=exc.cause, provider=exc.provider
        )
    return render_error(exc, request_id=bound_request_id())


async def _live_role(
    client: AsyncWebClient, *, user_id: str, team_id: str, require_im_scopes: bool = False
) -> Role:
    response = await client.users_info(user=user_id)  # pyright: ignore[reportUnknownMemberType]
    if require_im_scopes:
        headers = cast(dict[str, str], response.headers or {})  # pyright: ignore[reportUnknownMemberType]  # SDK headers are untyped
        granted = next(
            (str(value) for key, value in headers.items() if key.lower() == "x-oauth-scopes"), ""
        )
        if not {"im:history", "im:write"} <= {scope.strip() for scope in granted.split(",")}:
            _log_dm_setup_needed(team_id=team_id, cause="im_scopes_not_granted")
            raise UserFacingError(_REAUTHORIZE)
    user = cast(dict[str, Any], response.get("user", {}))
    if (
        user.get("team_id") != team_id
        or user.get("deleted")
        or user.get("is_bot")
        or user.get("is_stranger")
    ):
        raise DirectMessageAccessRevoked(
            "not_a_member",
            message="Only current members of this workspace can use its DM conversations.",
        )
    return (
        Role.ADMIN
        if any(user.get(key) for key in ("is_admin", "is_owner", "is_primary_owner"))
        else Role.USER
    )


async def handle_dm_command(runtime: SlackRuntime, payload: dict[str, Any]) -> None:
    team_id = str(payload.get("team_id") or "")
    user_id = str(payload.get("user_id") or "")
    channel_id = str(payload.get("channel_id") or "")
    if not team_id or not user_id or not channel_id:
        return
    client: AsyncWebClient | None = None
    try:
        client = await resolve_web_client(runtime, team_id=team_id)
        if client is None:
            return
        action = str(payload.get("text") or "").strip().lower()
        role = await _live_role(
            client, user_id=user_id, team_id=team_id, require_im_scopes=action != "disable"
        )
        tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
        reply = refusal = None
        if action in {"enable", "disable"}:
            if role is not Role.ADMIN:
                refusal = "Only a workspace admin can turn Daimon DMs on or off here."
            else:
                async with runtime.sessionmaker.begin() as session:
                    await set_dms(
                        session,
                        tenant_id=tenant_id,
                        subject=Subject(is_admin=True, platform_user_id=user_id),
                        platform="slack",
                        enabled=action == "enable",
                    )
                reply = (
                    "Daimon DMs are on for this workspace."
                    if action == "enable"
                    else "Daimon DMs are off for this workspace."
                )
        elif action in {"", "move"}:
            await require_dm_enabled(runtime.turn_deps, tenant_id=tenant_id)
            if channel_id.startswith("D"):
                raise UserFacingError(
                    "You can't start a private conversation from here.\n\n"
                    "Run /dm-me in the channel you want to continue from."
                )
            admission = await admit(
                runtime.turn_deps,
                event_role_ids=None,
                origin="chat",
                tenant_id=tenant_id,
                requester_org=RequesterOrg.HOST,
                platform="slack",
                external_user_id=user_id,
                channel_id=channel_id,
                role=role,
                is_dm=True,
                dm_source_channel_id=channel_id,
                now=datetime.now(UTC),
            )
            require_unsealed_source(admission)
            response = await client.conversations_history(channel=channel_id, limit=12)  # pyright: ignore[reportUnknownMemberType]
            messages = cast(list[dict[str, Any]], response.get("messages", []))
            # /dm-me carries no thread_ts, so admission cannot see a thread sealed
            # on its own: drop such threads' roots and broadcast replies here.
            sealed = await sealed_channel_ids(runtime.turn_deps, tenant_id=tenant_id)
            messages = [
                item
                for item in messages
                if not is_sealed_slack_message(sealed, channel_id=channel_id, message=item)
            ]
            context = [
                TranscriptTurn(
                    role="user", text=f"{item.get('user', 'agent')}: {item.get('text', '')}"
                )
                for item in reversed(messages)
                if item.get("text")
            ]
            opened = await client.conversations_open(users=user_id)  # pyright: ignore[reportUnknownMemberType]
            dm_channel = str(cast(dict[str, Any], opened["channel"])["id"])
            source_url = f"slack://channel?team={team_id}&id={channel_id}"
            groups = await lookup_dm_groups(
                runtime.sessionmaker,
                tenant_id=tenant_id,
                user_id=user_id,
                groups=user_group_lookup(runtime, client, team_id=team_id, fresh=True),
            )
            await start_dm(
                runtime.turn_deps,
                admission,
                tenant_id=tenant_id,
                platform="slack",
                workspace_id=team_id,
                route_key=f"{team_id}:{dm_channel}",
                channel_id=dm_channel,
                external_user_id=user_id,
                source_url=source_url,
                source_channel_id=channel_id,
                source_thread_id=None,
                context=context,
                # Each copied message's thread, so a later thread-only seal ends
                # this DM too.
                source_thread_keys=[
                    f"{channel_id}:{item.get('thread_ts') or item.get('ts')}" for item in messages
                ],
                groups=groups,
            )
            await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                channel=dm_channel,
                **notice_fields(
                    f"Continuing from <#{channel_id}>.\n\nSend your next message here. "
                    "To start a new private conversation, run /dm-me in a channel.",
                    neutral=True,
                ),
                unfurl_links=False,
            )
            reply = "Ready in your DMs."
        else:
            refusal = (
                "That option isn't recognized.\n\n"
                "Run `/dm-me` in a channel to continue in a direct message. "
                "Admins: `/dm-me enable` or `/dm-me disable`."
            )
        fields: dict[str, Any] = (
            notice_fields(refusal) if refusal else notice_fields(reply or "", neutral=True)
        )
        await client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]
            channel=channel_id, user=user_id, **fields
        )
    except TURN_ERRORS as exc:
        log.warning(
            "slack.dm.command_failed",
            causes=backend_refusal_causes(exc),
            error_type=type(exc).__name__,
        )
        if client is not None:
            with contextlib.suppress(SlackApiError, aiohttp.ClientError, TimeoutError):
                await client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]
                    channel=channel_id,
                    user=user_id,
                    **notice_fields(
                        _error_message(exc, settings=runtime.settings, team_id=team_id)
                    ),
                )


#: Who has been told in this process that a private message has nothing to continue.
_COLD_DM_NOTICES = ColdDmNotices()


async def _explain_no_private_chat(
    client: AsyncWebClient,
    sessions: async_sessionmaker[AsyncSession],
    *,
    team_id: str,
    user_id: str,
    channel_id: str,
    dms_on: bool,
) -> None:
    """Answer a DM that has no conversation to continue, once per person per process."""
    person = f"{team_id}:{user_id}"
    if not _COLD_DM_NOTICES.first_time(person):
        return
    try:
        await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
            channel=channel_id, **notice_fields(cold_dm_text("slack", dms_on=dms_on))
        )
    except (SlackApiError, aiohttp.ClientError, TimeoutError) as exc:
        _COLD_DM_NOTICES.forget(person)
        tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
        log.warning(
            "slack.dm.cold_notice_failed", tenant_id=str(tenant_id), error_type=type(exc).__name__
        )
        await _report_dm_failed(
            sessions, tenant_id, team_id=team_id, channel_id=channel_id, user_id=user_id
        )


async def _report_dm_failed(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    *,
    team_id: str,
    channel_id: str,
    user_id: str,
) -> None:
    """Record a DM not sent as an issue, with its person and agent; the caller logs."""
    await report_dm_issue(
        sessions,
        tenant_id,
        "not_sent",
        platform="slack",
        route_key=f"{team_id}:{channel_id}",
        user_id=user_id,
    )


async def _react(client: AsyncWebClient, channel_id: str, event: dict[str, Any], add: bool) -> None:
    """Put the mark that says a message is held on, or take it off."""
    stamp = str(event.get("ts") or "")
    with contextlib.suppress(SlackApiError, aiohttp.ClientError, TimeoutError):
        if add:
            await client.reactions_add(name=_SEEN_REACTION, channel=channel_id, timestamp=stamp)  # pyright: ignore[reportUnknownMemberType]  # SDK kwargs are untyped
        else:
            await client.reactions_remove(  # pyright: ignore[reportUnknownMemberType]  # SDK kwargs are untyped
                name=_SEEN_REACTION, channel=channel_id, timestamp=stamp
            )


async def handle_direct_message(
    runtime: SlackRuntime, event: dict[str, Any], *, team_id: str
) -> None:
    """Answer a direct message, or the burst of them it opens, in one turn."""
    if not is_direct_message_event(event) or is_slack_connect_external(event, team_id=team_id):
        return
    channel_id = str(event.get("channel") or "")
    user_id = str(event.get("user") or "")
    message_id = str(event.get("ts") or "")
    if not channel_id or not message_id:
        return
    # A reply in the thread under a workflow's ask answers it, before any turn.
    if await claim_event(runtime, event, team_id=team_id):
        return
    key = (team_id, channel_id, user_id)
    bursts = runtime.dm_bursts
    # No await before this: a message sent meanwhile joins the burst instead of racing it.
    if (joined := bursts.join(key, event)) is not None:
        # The turn waiting or running here answers this message too; a running one
        # may take it at once, files and all (`daimon.core.turn.steering`).
        async def answer_name() -> str | None:
            identity = joined.answer_identity
            if identity is None:
                return None
            return await current_dm_answer_name(
                runtime.sessionmaker,
                identity,
                user_id=user_id,
                default=runtime.deployment_default,
            )

        await joined.offer_for_answer(
            user_id,
            event,
            answer_name,
            partial(_attached, runtime, event, team_id) if event.get("files") else None,
        )
        with contextlib.suppress(*TURN_ERRORS):
            if (client := await resolve_web_client(runtime, team_id=team_id)) is not None:
                await joined.mark(event, partial(_react, client, channel_id))
        return
    burst = bursts.open(key, event)
    thread_ts = event.get("thread_ts")
    thread_kwargs = {"thread_ts": thread_ts} if thread_ts else {}
    client: AsyncWebClient | None = None
    try:
        client = await resolve_web_client(runtime, team_id=team_id)
        if client is not None:
            await _answer_burst(runtime, client, burst, key, thread=thread_kwargs)
    except TURN_ERRORS as exc:
        await bursts.end(burst)  # its notice speaks for the whole burst
        await _tell_failure(
            runtime, client, exc, team_id=team_id, channel_id=channel_id, thread=thread_kwargs
        )
    finally:
        # An error no turn handled, or a cancellation: nothing left goes unheard.
        if left := await bursts.end(burst):
            tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
            log.warning(
                "slack.dm.not_sent",
                tenant_id=str(tenant_id),
                messages=len(left),
                client=client is not None,
            )
            await _report_dm_failed(
                runtime.sessionmaker,
                tenant_id,
                team_id=team_id,
                channel_id=channel_id,
                user_id=user_id,
            )
            if client is not None:
                with contextlib.suppress(SlackApiError, aiohttp.ClientError, TimeoutError):
                    await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                        channel=channel_id, **notice_fields(_NOT_SENT), **thread_kwargs
                    )


async def _media(
    runtime: SlackRuntime, token: str, files: list[SlackFile], team_id: str
) -> Attached:
    """A private chat's files as a turn takes them: the signed link lines (as the text),
    the inlined images, the clips, and every file as a working file."""
    prefix, images = await attachments_for_turn(
        files,
        token=token,
        http_client=runtime.http_client,
        proxy=proxy_context(runtime.settings, team_id),
    )
    return Attached(
        prefix,
        images,
        video_attachments(files, token=token, http_client=runtime.http_client),
        workspace_files(files, token=token, http_client=runtime.http_client),
    )


async def _attached(runtime: SlackRuntime, event: dict[str, Any], team_id: str) -> Attached:
    """A message with files as a new reply takes it, for a running reply to take instead."""
    client = await resolve_web_client(runtime, team_id=team_id)
    files = [cast("SlackFile", f) for f in event.get("files") or ()]
    media = await _media(runtime, (client.token if client else None) or "", files, team_id)
    text = "\n".join(part for part in (media.text, str(event.get("text") or "")) if part)
    return Attached(text, media.images, media.videos, media.files)


async def _answer_burst(
    runtime: SlackRuntime,
    client: AsyncWebClient,
    burst: DmBurst[dict[str, Any]],
    key: tuple[str, str, str],
    *,
    thread: dict[str, Any],
) -> None:
    """Answer every message of the burst, one turn per group, or tell it why not.

    A DM with no conversation is routed first: one agent starts at once; when several
    may answer, the burst is held for the person's pick (`_pick`).
    """
    team_id, channel_id, user_id = key
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    conversation = await _find_conversation(runtime, key)
    async with runtime.sessionmaker() as session:
        dms_on = await dm_enabled(session, tenant_id=tenant_id)
    if not dms_on:
        await runtime.dm_bursts.end(burst)  # one notice speaks for the whole burst
        await _explain_no_private_chat(
            client,
            runtime.sessionmaker,
            team_id=team_id,
            user_id=user_id,
            channel_id=channel_id,
            dms_on=dms_on,
        )
        return
    seconds = await debounce_seconds(runtime.sessionmaker, runtime.settings, tenant_id, "slack")
    react = partial(_react, client, channel_id)
    starts = conversation is None
    if conversation is None:
        role = await _live_role(client, user_id=user_id, team_id=team_id)
        decision, groups = await _decide_cold(
            runtime, client, team_id=team_id, user_id=user_id, role=role
        )
        route = decision.route
        if isinstance(route, DmChoose):
            conversation = await _pick(runtime, client, burst, key, route.agents, react)
        elif isinstance(route, DmStart):
            conversation = await _start_cold(
                runtime,
                client,
                team_id=team_id,
                user_id=user_id,
                channel_id=channel_id,
                role=role,
                agent=route.agent,
                groups=groups,
            )
        else:
            await runtime.dm_bursts.end(burst)  # one refusal speaks for the whole burst
            await _refuse_cold(
                client,
                route,
                runtime.sessionmaker,
                team_id=team_id,
                user_id=user_id,
                channel_id=channel_id,
            )
            return
        if conversation is None:
            if isinstance(route, DmStart):
                await _tell_lost_cold_start(runtime, client, key, burst=burst, thread=thread)
            return  # a pick that ended already told the person
    answer = _answerer(runtime, client, conversation, key, thread=thread, burst=burst, fresh=starts)
    await burst.answer(seconds, react, answer)


async def _tell_lost_cold_start(
    runtime: SlackRuntime,
    client: AsyncWebClient,
    key: tuple[str, str, str],
    *,
    burst: DmBurst[dict[str, Any]] | None = None,
    message_ts: str = "",
    card: tuple[str, str, str, str] | None = None,
    thread: dict[str, Any] | None = None,
) -> None:
    """Release a lost start's messages before its one notice is posted."""
    team_id, channel_id, user_id = key
    # Detach and refuse without yielding: a resend cannot join while marks clear.
    detached = (
        runtime.dm_bursts.detach_card(card, burst)
        if card is not None and burst is not None
        else runtime.dm_bursts.detach(burst)
        if burst is not None
        else None
    )
    if burst is not None and detached is None:
        return
    if detached is not None:
        await detached.close()
    log.warning("slack.dm.start_lost", team_id=team_id, user_id=user_id)
    if message_ts:
        try:
            await client.chat_update(  # pyright: ignore[reportUnknownMemberType]
                channel=channel_id, ts=message_ts, **notice_fields(COLD_DM_START_LOST)
            )
            return
        except (SlackApiError, aiohttp.ClientError, TimeoutError):
            pass  # the picker card may have gone; post the same notice below
    with contextlib.suppress(SlackApiError, aiohttp.ClientError, TimeoutError):
        await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
            channel=channel_id, **notice_fields(COLD_DM_START_LOST), **(thread or {})
        )


def _answerer(
    runtime: SlackRuntime,
    client: AsyncWebClient,
    conversation: DirectMessageRow,
    key: tuple[str, str, str],
    *,
    thread: dict[str, Any],
    continues: TaskContinuationRow | None = None,
    burst: DmBurst[dict[str, Any]] | None = None,
    fresh: bool = False,
) -> Callable[[list[dict[str, Any]]], Awaitable[None]]:
    """One turn per group of messages in `conversation`; its failure is told, not raised.

    `continues` is the queued work the turn carries on, its key and text as the group. Its
    failure is raised too, and told unless that is the queue's to do.

    `fresh` asks Slack for the person's groups, not the cache: for queued work, which may have
    waited, and for a conversation that starts here, which was decided on a fresh answer."""
    team_id, channel_id, user_id = key
    identity: AgentIdentity | None = None

    async def on_agent(name: str) -> None:
        nonlocal identity
        if burst is not None:
            burst.answer_identity = DmAnswerIdentity(
                conversation.tenant_id,
                "slack",
                conversation.channel_id,
                conversation.scope_id,
                name,
            )
        if not identity_enabled_for(runtime.settings, "slack", team_id):
            return
        try:
            agent = await find_agent_by_daimon_tag(
                runtime.anthropic,
                tenant_id=conversation.tenant_id,
                name=name,
                records=runtime.sessionmaker,
            )
            async with runtime.sessionmaker.begin() as session:
                identity = await resolve_agent_identity(
                    session,
                    tenant_id=conversation.tenant_id,
                    agent_name=name,
                    display_name=await agent_display_name(
                        runtime.sessionmaker,
                        tenant_id=conversation.tenant_id,
                        agent_id=agent.id if agent is not None else None,
                        fallback=name,
                    ),
                    is_builtin=is_builtin_agent(
                        name=name,
                        metadata=agent.metadata if agent is not None else None,
                        default_agent_name=runtime.deployment_default.agent_name,
                    ),
                    public_base_url=runtime.settings.mcp.app_root_url,
                    enabled=identity_enabled_for(runtime.settings, "slack", team_id),
                    background_sessionmaker=runtime.sessionmaker,
                    wait_for_face=True,
                )
        except (anthropic.APIError, SQLAlchemyError) as exc:
            log.warning(
                "slack.dm.identity_lookup_failed",
                error_type=type(exc).__name__,
                causes=backend_refusal_causes(exc),
            )

    async def answer(group: list[dict[str, Any]]) -> None:
        content = "\n\n".join(t for e in group if (t := str(e.get("text") or "")).strip())
        files = [cast("SlackFile", f) for e in group for f in e.get("files") or ()]
        if not content and not files:
            return

        async def standing() -> tuple[Role, frozenset[str] | None]:
            """Queued work is tried again where Slack does not say who the person is."""
            try:
                role = await _live_role(client, user_id=user_id, team_id=team_id)
            except (SlackApiError, aiohttp.ClientError, TimeoutError) as exc:
                if continues is None:
                    raise
                raise AdmissionDenied(reason="membership_unavailable") from exc
            return role, await lookup_dm_groups(
                runtime.sessionmaker,
                tenant_id=conversation.tenant_id,
                user_id=user_id,
                groups=user_group_lookup(runtime, client, team_id=team_id, fresh=fresh),
            )

        try:
            media = await _media(runtime, client.token or "", files, team_id)
            prefix = media.text

            async def reseed_prefix() -> str:
                return prefix

            reply = await reply_to_dm_result(
                runtime.turn_deps,
                platform="slack",
                route_key=f"{team_id}:{channel_id}",
                external_user_id=user_id,
                message_id=str(group[0].get("ts") or ""),
                merged_message_ids=tuple(str(e.get("ts") or "") for e in group[1:]),
                platform_channel_id=channel_id,
                expected_scope_id=conversation.scope_id,
                text=content,
                prefix=prefix,
                reseed_prefix=reseed_prefix,
                standing=standing,
                on_agent=on_agent,
                image_blocks=list(media.images) or None,
                video_attachments=media.videos,
                workspace_files=media.files,
                history_notes=[f"[attachment: {f['name']}]" for f in files],
                confirmation_for=lambda admission: runtime.confirmations.hook(
                    client,
                    channel=channel_id,
                    thread_ts=thread.get("thread_ts"),
                    team_id=team_id,
                    identity=identity,
                    runtime=runtime,
                    admission=admission,
                    tenant_id=conversation.tenant_id,
                    account_id=admission.account_id,
                ),
                continues=continues,
            )
            if reply is not None:
                await _post_answer(
                    client, identity, reply.text, channel_id=channel_id, thread=thread
                )
                await _deliver_files(
                    runtime, client, reply, team_id=team_id, channel_id=channel_id, thread=thread
                )
        except TURN_ERRORS as exc:
            if continues is None or not queue_has_the_word(exc):
                await _tell_failure(
                    runtime, client, exc, team_id=team_id, channel_id=channel_id, thread=thread
                )
            if continues is not None:
                raise

    return answer


def _sent_at(message_id: str) -> datetime | None:
    """When a message was sent, from its `ts`; None for an id that is no message."""
    try:
        return datetime.fromtimestamp(float(message_id), tz=UTC)
    except ValueError:
        return None


#: A finished job is not read out in a Slack direct message, and a timer or a watch is no answer
#: to the person: those stay with the general dispatcher.
LEFT_IN_PRIVATE: Final[frozenset[ContinuationReason]] = frozenset(
    (*WATCH_REASONS, "timer", "job_finished")
)
_NEXT_TURN: Final = PRIVATE_REASONS - LEFT_IN_PRIVATE


async def go_on_in_private(
    runtime: SlackRuntime,
    client: AsyncWebClient,
    *,
    tenant_id: uuid.UUID,
    team_id: str,
    scope_id: str,
    workspace_name: Callable[[], Awaitable[str | None]],
    may_start: Callable[[], bool] | None = None,
    before_notice: Callable[[], None] | None = None,
    still_ours: Callable[[], bool] = lambda: True,
) -> None:
    """Run the queued work of the private chat `scope_id` that is its next turn.

    `workspace_name` is asked only for a card that names the workspace. `may_start` and
    `before_notice` are the shared dispatcher's, and `still_ours` is asked before Slack's client
    repeats a notice."""

    async def show_ready(request_id: uuid.UUID) -> None:
        async with runtime.sessionmaker() as session:
            request = await lookup_request(session, request_id=request_id)
            if request is None or request.status != "ready":
                return
            by_admin = await added_by_admin(session, request)
        await update_requester_card(
            runtime,
            client,
            tenant_id=tenant_id,
            request_id=request.id,
            text=continuation_card_text(request, added_by_admin=by_admin),
            name=workspace_name,
            can_cancel=False,
        )

    async def run_turn(row: TaskContinuationRow, chat: DirectMessageRow, seed: str) -> None:
        if row.reason == "github_access_ready":
            await as_notice(lambda: show_ready(row.idempotency_key), call="slack.ready_card")
        key = (team_id, chat.channel_id, chat.external_user_id)
        answer = _answerer(runtime, client, chat, key, thread={}, continues=row, fresh=True)
        prefix = (
            wake_prefix(
                runtime.sessionmaker,
                runtime.settings.mcp,
                tenant_id=tenant_id,
                platform="slack",
                thread_id=scope_id,
                target_ma_agent_id=row.target_ma_agent_id,
            )
            if row.reason == "confirmed_call"
            else None
        )
        async with send_prefix(prefix):
            # A new id for each try: the conversation answers one id only once, and work that
            # was put back before its turn started is tried again. The queue runs it once.
            await answer([{"ts": f"{row.idempotency_key}:{uuid.uuid4()}", "text": seed}])

    async def tell(row: TaskContinuationRow, text: str) -> None:
        try:
            with only_while(still_ours):
                await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                    channel=row.parent_channel_id, **notice_fields(text)
                )
        except CALL_ERRORS:
            if before_notice is not None:
                before_notice()  # It was not repeated once it was not ours any more.
            raise

    await dispatch_private_continuations(
        runtime.sessionmaker,
        runtime.anthropic,
        tenant_id=tenant_id,
        platform="slack",
        scope_id=scope_id,
        run_turn=run_turn,
        sent_at=_sent_at,
        tell=tell,
        dispatch_errors=TURN_ERRORS,
        reasons=_NEXT_TURN,
        may_start=may_start,
        before_notice=before_notice,
    )


async def tell_lapsed_reminders(
    client: AsyncWebClient, rows: Iterable[TaskContinuationRow]
) -> None:
    """Say which reminders came due after their conversation was replaced: they ran nowhere."""
    for row in rows:
        if row.reason != "timer" or row.requested_work is None:
            continue
        text = (
            "A reminder from an earlier conversation is due:\n"
            f"“{escape_mrkdwn(brief(row.requested_work, 300))}”"
            "\n\nAsk Daimon here if you still want it done."
        )
        with contextlib.suppress(SlackApiError, aiohttp.ClientError, TimeoutError):
            await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                channel=row.parent_channel_id, **notice_fields(text, neutral=True)
            )


async def _post_answer(
    client: AsyncWebClient,
    identity: AgentIdentity | None,
    answer: str,
    *,
    channel_id: str,
    thread: dict[str, Any],
) -> None:
    for offset in range(0, len(answer), 3500):
        await post_as_agent(
            client,
            identity,
            channel=channel_id,
            text=answer[offset : offset + 3500],
            parse="none",
            unfurl_links=False,
            **thread,
        )


async def _deliver_files(
    runtime: SlackRuntime,
    client: AsyncWebClient,
    reply: DirectMessageReply,
    *,
    team_id: str,
    channel_id: str,
    thread: dict[str, Any],
) -> None:
    """Send the files the turn saved to the private chat, rechecking access before each."""
    if reply.outputs is None:
        return
    person = reply.conversation.external_user_id
    told = False

    async def live_groups() -> frozenset[str]:
        """The groups of the person, whom Slack still lists as a member."""
        try:
            await _live_role(client, user_id=person, team_id=team_id)
        except (SlackApiError, aiohttp.ClientError, TimeoutError) as exc:
            raise DirectMessageMembershipUnknown from exc
        groups = await lookup_dm_groups(
            runtime.sessionmaker,
            tenant_id=reply.conversation.tenant_id,
            user_id=person,
            groups=user_group_lookup(runtime, client, team_id=team_id),
        )
        if groups is None:
            raise DirectMessageMembershipUnknown
        return groups

    async def may_post() -> bool:
        nonlocal told
        try:
            await require_dm_delivery(runtime.turn_deps, reply, member_groups=await live_groups())
        except DirectMessageAccessRevoked as exc:
            log.info("slack.dm.output_suppressed", reason=exc.reason)
            unknown = isinstance(exc, DirectMessageMembershipUnknown)
            if (unknown or exc.reason == "source_sealed") and not told:
                told = True
                await _tell_failure(
                    runtime, client, exc, team_id=team_id, channel_id=channel_id, thread=thread
                )
            return False
        return True

    try:
        await deliver_session_outputs(
            reply.outputs,
            client,
            channel_id=channel_id,
            thread_ts=thread.get("thread_ts"),
            notice_keys=runtime.notice_keys,
            noticed_files=runtime.noticed_files,
            team_id=team_id,
            sessions=runtime.sessionmaker,
            may_post=may_post,
        )
    except Exception:  # named boundary: the answer is posted; a failed sweep is only logged
        log.warning("slack.dm.output_delivery_failed", exc_info=True)


async def _tell_failure(
    runtime: SlackRuntime,
    client: AsyncWebClient | None,
    exc: Exception,
    *,
    team_id: str,
    channel_id: str,
    thread: dict[str, Any],
) -> None:
    """Log a failed DM turn and, when a client is at hand, tell the person why."""
    log.warning(
        "slack.dm.turn_failed", causes=backend_refusal_causes(exc), error_type=type(exc).__name__
    )
    if client is None:
        return
    with contextlib.suppress(SlackApiError, aiohttp.ClientError, TimeoutError):
        await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
            channel=channel_id,
            **notice_fields(_error_message(exc, settings=runtime.settings, team_id=team_id)),
            **thread,
        )


#: The select a person picks their DM agent with when several may answer.
DM_PICK_ACTION_ID = "dm_pick_agent"
_UNCHECKED = "I couldn't check your access just now.\n\nTry again in a minute."


async def _decide_cold(
    runtime: SlackRuntime, client: AsyncWebClient, *, team_id: str, user_id: str, role: Role
) -> tuple[DmDecision, frozenset[str] | None]:
    """Which agent a DM with no conversation reaches, with the person's groups looked up afresh.

    When the agents cannot be listed the route is `unrouted`, which gets the guidance Slack
    gave before DM routing, rather than an error.
    """
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    groups = await lookup_dm_groups(
        runtime.sessionmaker,
        tenant_id=tenant_id,
        user_id=user_id,
        groups=user_group_lookup(runtime, client, team_id=team_id, fresh=True),
    )
    async with runtime.sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=tenant_id)
        try:
            agents = await list_routable_dm_agents(
                session,
                tenant_id=tenant_id,
                anthropic=runtime.turn_deps.anthropic,
                records=runtime.turn_deps.sessionmaker,
            )
        except (DaimonError, MAResolverMissError, anthropic.APIError) as error:
            log.warning(
                "slack.dm.agents_unlisted",
                causes=backend_refusal_causes(error),
                error_type=type(error).__name__,
            )
            return DmDecision(DmRefused("unrouted")), groups
        principal = await find_platform_principal(
            session, tenant_id=tenant_id, platform="slack", external_id=user_id
        )
        decision = await decide_dm(
            session,
            runtime.settings,
            policy,
            tenant_id=tenant_id,
            platform="slack",
            agents=agents,
            subject=build_subject(is_admin=role is Role.ADMIN, platform_user_id=user_id),
            account_id=None if principal is None else principal.account_id,
            groups=groups,
        )
    return decision, groups


async def _start_cold(
    runtime: SlackRuntime,
    client: AsyncWebClient,
    *,
    team_id: str,
    user_id: str,
    channel_id: str,
    role: Role,
    agent: str,
    groups: frozenset[str] | None,
    remember_pick: bool = False,
) -> DirectMessageRow | None:
    """Start a private conversation on `agent` in this DM.

    When another message started one first, that conversation answers instead.
    """
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    route_key = f"{team_id}:{channel_id}"
    admission = await admit_cold_dm(
        runtime.turn_deps,
        tenant_id=tenant_id,
        external_user_id=user_id,
        channel_id=channel_id,
        role=role,
        role_ids=(),
        event_role_ids=None,
        verified_membership=None,
        agent_name=agent,
        platform="slack",
    )
    started = await start_cold_dm(
        runtime.turn_deps,
        admission,
        tenant_id=tenant_id,
        workspace_id=team_id,
        route_key=route_key,
        external_user_id=user_id,
        remember_pick=remember_pick,
        platform="slack",
        groups=groups,
        channel_id=channel_id,
    )
    if started is not None:
        return started
    return await winning_cold_dm(
        runtime.sessionmaker,
        tenant_id=tenant_id,
        platform="slack",
        route_key=route_key,
        external_user_id=user_id,
    )


async def _refuse_cold(
    client: AsyncWebClient,
    route: Route,
    sessions: async_sessionmaker[AsyncSession],
    *,
    team_id: str,
    user_id: str,
    channel_id: str,
) -> None:
    """Say why a DM with no conversation gets no agent: unknown access, a lock, or nothing.

    An unrouted workspace with no default gets the guidance Slack gave before DM routing."""
    if isinstance(route, DmRefused) and route.reason in {"no_agent", "unrouted"}:
        await _explain_no_private_chat(
            client, sessions, team_id=team_id, user_id=user_id, channel_id=channel_id, dms_on=True
        )
        return
    text = _UNCHECKED if isinstance(route, DmUnchecked) else DM_AGENT_REFUSED
    await client.chat_postMessage(channel=channel_id, **notice_fields(text))  # pyright: ignore[reportUnknownMemberType]


async def _find_conversation(
    runtime: SlackRuntime, key: tuple[str, str, str]
) -> DirectMessageRow | None:
    team_id, channel_id, user_id = key
    return await winning_cold_dm(
        runtime.sessionmaker,
        tenant_id=derive_tenant_uuid(platform="slack", workspace_id=team_id),
        platform="slack",
        route_key=f"{team_id}:{channel_id}",
        external_user_id=user_id,
    )


async def _pick(
    runtime: SlackRuntime,
    client: AsyncWebClient,
    burst: DmBurst[dict[str, Any]],
    key: tuple[str, str, str],
    agents: tuple[str, ...],
    react: Callable[[dict[str, Any], bool], Awaitable[None]],
) -> DirectMessageRow | None:
    """Ask which agent answers, holding the burst until the conversation a pick starts.

    The pick may be handled by any process; the select carries its deadline in its block
    id, so a late one is refused there. Unpicked, the select says the choice expired; a
    refused pick ends the hold at once, its refusal speaking for the burst.
    """
    text = "Choose who to talk to for this private conversation."
    options = [
        {"text": {"type": "plain_text", "text": name[:75]}, "value": name} for name in agents[:100]
    ]
    blocks = [
        {
            "type": "section",
            "block_id": str(int(time() + PICK_SECONDS)),
            "text": {"type": "mrkdwn", "text": text},
            "accessory": {
                "type": "static_select",
                "action_id": DM_PICK_ACTION_ID,
                "placeholder": {"type": "plain_text", "text": "Choose an agent"},
                "options": options,
            },
        }
    ]
    posted = await client.chat_postMessage(channel=key[1], text=text, blocks=blocks)  # pyright: ignore[reportUnknownMemberType]
    card = (*key, str(posted.get("ts") or ""))
    runtime.dm_bursts.remember_card(card, burst)
    try:
        conversation = await burst.hold(
            partial(_find_conversation, runtime, key), react, PICK_SECONDS
        )
    finally:
        runtime.dm_bursts.forget_card(card, burst)
    if conversation is None and not burst.stopped:
        await runtime.dm_bursts.end(burst)
    if conversation is None and not (burst.stopped or burst.refused):
        try:
            await client.chat_update(  # pyright: ignore[reportUnknownMemberType]
                channel=key[1], ts=str(posted.get("ts") or ""), **notice_fields(PICK_EXPIRED)
            )
        except (SlackApiError, aiohttp.ClientError, TimeoutError):
            with contextlib.suppress(SlackApiError, aiohttp.ClientError, TimeoutError):
                await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                    channel=key[1], **notice_fields(PICK_EXPIRED)
                )
    return conversation


async def handle_dm_agent_pick(runtime: SlackRuntime, payload: dict[str, Any]) -> None:
    """Start the conversation on the agent a person picked; its held burst answers."""
    team = cast(dict[str, Any], payload.get("team") or {})
    user = cast(dict[str, Any], payload.get("user") or {})
    channel = cast(dict[str, Any], payload.get("channel") or {})
    team_id = str(team.get("id") or user.get("team_id") or "")
    user_id = str(user.get("id") or "")
    channel_id = str(channel.get("id") or "")
    actions = cast(list[dict[str, Any]], payload.get("actions") or [{}])
    agent = str(cast(dict[str, Any], actions[0].get("selected_option") or {}).get("value") or "")
    until = str(actions[0].get("block_id") or "")
    message_ts = str(cast(dict[str, Any], payload.get("container") or {}).get("message_ts") or "")
    if not team_id or not user_id or not channel_id:
        return
    card = (team_id, channel_id, user_id, message_ts)
    held = runtime.dm_bursts.card_burst(card)
    client = await resolve_web_client(runtime, team_id=team_id)
    if client is None:
        return
    late = not until.isdigit() or int(until) < time()
    claimed_refusal = False
    try:
        if message_ts:
            with contextlib.suppress(SlackApiError, aiohttp.ClientError, TimeoutError):
                await client.chat_update(  # pyright: ignore[reportUnknownMemberType]
                    channel=channel_id,
                    ts=message_ts,
                    **(
                        notice_fields(PICK_EXPIRED)
                        if late
                        else notice_fields(f"You chose {agent}.", neutral=True)
                    ),
                )
        if late:
            return
        role = await _live_role(client, user_id=user_id, team_id=team_id)
        decision, groups = await _decide_cold(
            runtime, client, team_id=team_id, user_id=user_id, role=role
        )
        route = decision.route
        if not decision.may_use(agent):
            refusal = _UNCHECKED if isinstance(route, DmUnchecked) else DM_AGENT_REFUSED
            if held is not None:
                claimed_refusal = runtime.dm_bursts.refuse_card(card, held)
                if not claimed_refusal:
                    return
            await client.chat_postMessage(channel=channel_id, **notice_fields(refusal))  # pyright: ignore[reportUnknownMemberType]
            return
        started = await _start_cold(
            runtime,
            client,
            team_id=team_id,
            user_id=user_id,
            channel_id=channel_id,
            role=role,
            agent=agent,
            groups=groups,
            remember_pick=True,
        )
        if started is None:
            await _tell_lost_cold_start(
                runtime,
                client,
                (team_id, channel_id, user_id),
                burst=held,
                message_ts=message_ts,
                card=card,
            )
            return
        if held is not None:
            held.wake()
    except TURN_ERRORS as exc:
        log.warning(
            "slack.dm.pick_failed",
            causes=backend_refusal_causes(exc),
            error_type=type(exc).__name__,
        )
        if (
            held is not None
            and not claimed_refusal
            and not runtime.dm_bursts.refuse_card(card, held)
        ):
            return
        with contextlib.suppress(SlackApiError, aiohttp.ClientError, TimeoutError):
            await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                channel=channel_id,
                **notice_fields(_error_message(exc, settings=runtime.settings, team_id=team_id)),
            )
