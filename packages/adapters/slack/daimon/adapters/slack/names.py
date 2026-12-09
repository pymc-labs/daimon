"""Remember the names Slack hands us on events, slash commands and clicks.

A message event from a person often carries `user_profile` (display and real
name); a slash command and an interaction carry the username. `/billing`
falls back to what is stored here when `users.info` does not answer in time.
Recording is best-effort and in the background (`daimon.core.platform_names`):
it never delays or fails the event.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, cast

import aiohttp
import structlog
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.platform_names import ChannelSighting, remember_channel_names, remember_user_name
from slack_sdk.errors import SlackApiError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.adapters.slack.runtime import SlackRuntime
    from slack_sdk.web.async_client import AsyncWebClient

log = structlog.get_logger()

#: People one answer asks Slack to name; a mention past this is shown without a lookup.
_NAME_LOOKUPS_MAX = 10

#: How long a channel looked up once is left alone; a rename reaches us on the next lookup.
_LOOKUP_TTL_S = 6 * 3600
#: (team id, channel id) -> when it was last looked up, so a busy channel is asked once.
_looked_up: dict[tuple[str, str], float] = {}
_LOOKUP_MEMO_SIZE = 5_000


def _text(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def _dict(value: object) -> dict[str, Any]:
    return cast("dict[str, Any]", value) if isinstance(value, dict) else {}


def payload_name(kind: str, payload: dict[str, Any]) -> tuple[str, str, str | None, str | None]:
    """(team id, user id, display name, handle) a Socket Mode payload names, or blanks."""
    if kind == "events_api":
        event = _dict(payload.get("event"))
        profile = _dict(event.get("user_profile"))
        team = _text(payload.get("team_id")) or _text(event.get("team")) or ""
        display = _text(profile.get("display_name")) or _text(profile.get("real_name"))
        return team, _text(event.get("user")) or "", display, _text(profile.get("name"))
    if kind == "slash_commands":
        team = _text(payload.get("team_id")) or ""
        return team, _text(payload.get("user_id")) or "", None, _text(payload.get("user_name"))
    if kind == "interactive":
        user = _dict(payload.get("user"))
        team = _text(_dict(payload.get("team")).get("id")) or _text(user.get("team_id")) or ""
        handle = _text(user.get("username")) or _text(user.get("name"))
        return team, _text(user.get("id")) or "", None, handle
    return "", "", None, None


def remember_payload_names(
    sessionmaker: async_sessionmaker[AsyncSession], kind: str, payload: dict[str, Any]
) -> None:
    """Store the name a payload carries for its person, if it carries one."""
    team_id, user_id, display, handle = payload_name(kind, payload)
    if not team_id or not user_id or (display is None and handle is None):
        return
    remember_user_name(
        sessionmaker,
        tenant_id=derive_tenant_uuid(platform="slack", workspace_id=team_id),
        platform="slack",
        user_id=user_id,
        display_name=display,
        handle=handle,
    )


async def look_up_user_names(
    client: AsyncWebClient,
    user_ids: Sequence[str],
    *,
    sessionmaker: async_sessionmaker[AsyncSession] | None = None,
    tenant_id: uuid.UUID | None = None,
) -> dict[str, str]:
    """The name Slack shows for each of ``user_ids`` it answers for, people and apps alike.

    For a name Daimon has not stored yet. Each one found is stored when a
    tenant is given. A failed lookup leaves that person out, never raises.
    """

    async def one(user_id: str) -> tuple[str, str | None, str | None]:
        try:
            info = await client.users_info(user=user_id)  # pyright: ignore[reportUnknownMemberType]  # slack_sdk **kwargs: Unknown
        except (TimeoutError, SlackApiError, aiohttp.ClientError):
            log.warning("slack.name_lookup_failed", user=user_id, exc_info=True)
            return user_id, None, None
        user = _dict(info.get("user"))  # pyright: ignore[reportUnknownMemberType,reportUnknownArgumentType]
        profile = _dict(user.get("profile"))
        display = (
            _text(profile.get("display_name"))
            or _text(profile.get("real_name"))
            or _text(user.get("real_name"))
        )
        return user_id, display, _text(user.get("name"))

    found: dict[str, str] = {}
    for user_id, display, handle in await asyncio.gather(
        *(one(user_id) for user_id in user_ids[:_NAME_LOOKUPS_MAX])
    ):
        if display is None and handle is None:
            continue
        found[user_id] = cast(str, display or handle)
        if sessionmaker is not None and tenant_id is not None:
            remember_user_name(
                sessionmaker,
                tenant_id=tenant_id,
                platform="slack",
                user_id=user_id,
                display_name=display,
                handle=handle,
            )
    return found


def event_channel(payload: dict[str, Any]) -> tuple[str, str]:
    """(team id, channel id) of a message event in a public or private channel, else blanks."""
    event = _dict(payload.get("event"))
    channel = _text(event.get("channel")) or ""
    team = _text(payload.get("team_id")) or _text(event.get("team")) or ""
    if event.get("type") not in {"message", "app_mention"} or channel[:1] not in {"C", "G"}:
        return "", ""
    return team, channel


async def remember_event_channel(runtime: SlackRuntime, payload: dict[str, Any]) -> None:
    """Store the name of the channel an event came from, asking Slack once per channel.

    Slack events carry the channel id only. Best-effort: a failed lookup is retried after
    the TTL, never raised.
    """
    from daimon.adapters.slack.interactions import resolve_web_client

    team_id, channel_id = event_channel(payload)
    if not team_id or not channel_id:
        return
    key, now = (team_id, channel_id), time.monotonic()
    if now - _looked_up.get(key, -_LOOKUP_TTL_S) < _LOOKUP_TTL_S:
        return
    if len(_looked_up) >= _LOOKUP_MEMO_SIZE:
        _looked_up.clear()
    _looked_up[key] = now
    try:
        client = await resolve_web_client(runtime, team_id=team_id)
        if client is None:
            return
        info = await client.conversations_info(channel=channel_id)  # pyright: ignore[reportUnknownMemberType]  # slack_sdk **kwargs: Unknown
    except SlackApiError:
        return
    channel = _dict(info.get("channel"))  # pyright: ignore[reportUnknownMemberType,reportUnknownArgumentType]
    name = _text(channel.get("name"))
    if name:
        kind = "private" if channel.get("is_private") is True else "public"
        remember_channel_names(
            runtime.sessionmaker,
            tenant_id=derive_tenant_uuid(platform="slack", workspace_id=team_id),
            platform="slack",
            names={channel_id: ChannelSighting(name, kind=kind)},
        )
