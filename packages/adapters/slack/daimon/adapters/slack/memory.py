"""Slack /memory forget-mine clears only the invoking person's notes."""

from __future__ import annotations

import contextlib
from typing import Any, cast

import aiohttp
import anthropic
import structlog
from daimon.adapters.slack.blockkit import notice_fields
from daimon.adapters.slack.interactions import resolve_web_client
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.memory_view import (
    get_own_personal_memory_store,
    memory_views_gone,
    parse_memory_args,
    personal_memory_reply,
    resolve_channel_agent,
)
from daimon.core.turn_hold import RequesterOrg
from slack_sdk.errors import SlackApiError
from slack_sdk.web.async_client import AsyncWebClient

log = structlog.get_logger()
VIEWS_GONE = memory_views_gone("/memory")


async def _requester_org(client: AsyncWebClient, *, team_id: str, user_id: str) -> RequesterOrg:
    try:
        info = await client.users_info(user=user_id)  # pyright: ignore[reportUnknownMemberType]
        user_team: object = cast("dict[str, Any]", info.get("user") or {}).get("team_id")
    except (SlackApiError, aiohttp.ClientError, TimeoutError, AttributeError):
        return RequesterOrg.UNKNOWN
    if not isinstance(user_team, str) or not user_team:
        return RequesterOrg.UNKNOWN
    return RequesterOrg.HOST if user_team == team_id else RequesterOrg.OTHER


async def _channel_shared(client: AsyncWebClient, *, channel_id: str) -> bool | None:
    try:
        info = await client.conversations_info(channel=channel_id)  # pyright: ignore[reportUnknownMemberType]
        shared: object = cast("dict[str, Any]", info.get("channel") or {}).get("is_ext_shared")
    except (SlackApiError, aiohttp.ClientError, TimeoutError, AttributeError):
        return None
    return shared if isinstance(shared, bool) else None


async def handle_memory_command(
    runtime: SlackRuntime, payload: dict[str, Any], client: AsyncWebClient | None = None
) -> None:
    """Answer only a personal erasure request, after Socket Mode acknowledged it."""
    team_id = str(payload.get("team_id") or "")
    user_id = str(payload.get("user_id") or "")
    channel_id = str(payload.get("channel_id") or "")
    request = parse_memory_args(str(payload.get("text") or ""))
    if client is None:
        client = await resolve_web_client(runtime, team_id=team_id)
    if client is None:
        log.warning("slack.memory_command.no_token", team_id=team_id)
        return
    neutral = True
    try:
        if request.kind == "invalid":
            message = VIEWS_GONE
        else:
            agent = await resolve_channel_agent(
                runtime.sessionmaker,
                runtime.anthropic,
                tenant_id=derive_tenant_uuid(platform="slack", workspace_id=team_id),
                platform="slack",
                user_id=user_id,
                channel_id=channel_id,
                default=runtime.deployment_default,
                requester_org=await _requester_org(client, team_id=team_id, user_id=user_id),
                channel_shared=await _channel_shared(client, channel_id=channel_id),
            )
            if agent is None:
                message = "No agent is available here."
            else:
                reply = await personal_memory_reply(
                    await get_own_personal_memory_store(
                        runtime.sessionmaker, runtime.anthropic, agent
                    ),
                    agent_name=agent.agent_name,
                    request=request,
                    command="/memory",
                    held=agent.hold is not None,
                )
                message = "\n\n".join(x for x in (reply.title, reply.hint) if x)
                neutral = not reply.error
        await client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]
            channel=channel_id, user=user_id, **notice_fields(message, neutral=neutral)
        )
    except (DaimonError, anthropic.APIError, SlackApiError) as exc:
        log.warning(
            "slack.memory_command.failed",
            team_id=team_id,
            exc_info=exc,
            causes=backend_refusal_causes(exc),
        )
        message = (
            str(exc)
            if isinstance(exc, DaimonError)
            else "Couldn't clear your notes. Try again in a minute."
        )
        with contextlib.suppress(SlackApiError):
            await client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]
                channel=channel_id, user=user_id, **notice_fields(message)
            )
