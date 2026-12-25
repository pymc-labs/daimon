"""Discord, Slack and Teams answered at their HTTP edge, so a test posts through Daimon's own
senders and every check they make. Each records what it was asked to post."""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qs

import discord
import httpx
import pytest
from daimon.adapters.mcp.tools.teams._client import TeamsBotClient

from .tools.conftest import patch_discord_http

GUILD = "7001"
SLACK_TEAM = "T7001"
ENTRA = "99999999-8888-7777-6666-555555555555"
_EVERYTHING = str(discord.Permissions.all().value)


def _user(user_id: str) -> dict[str, Any]:
    return {"id": user_id, "username": "ana", "discriminator": "0", "avatar": None, "flags": 0}


class ChatWires:
    """The three platforms, with one person in one channel; `threads` are Discord's, each with
    its channel. `posts` holds the
    `(platform, channel, body)` of every message Daimon posted; each gets the id `message`."""

    def __init__(
        self, monkeypatch: pytest.MonkeyPatch, *, threads: dict[str, str], message: str
    ) -> None:
        self.posts: list[tuple[str, str, str]] = []
        self._threads = threads
        self._message = message
        patch_discord_http(monkeypatch, self._discord)
        #: `McpRuntime.slack_http` and `McpRuntime.teams_client`.
        self.slack_http = SimpleNamespace(get=lambda: self)
        self.teams_client = TeamsBotClient(
            httpx.AsyncClient(transport=httpx.MockTransport(self._teams)),
            client_id="app-id",
            client_secret="secret",
            tenant_id=ENTRA,
        )

    async def _discord(self, route: discord.http.Route, kwargs: dict[str, Any]) -> Any:
        parts = route.url.removeprefix(discord.http.Route.BASE).split("?")[0].split("/")[1:]
        if parts[0] == "guilds" and len(parts) == 2:
            everyone = {
                "id": GUILD, "name": "@everyone", "permissions": _EVERYTHING, "position": 0,
                "color": 0, "hoist": False, "managed": False, "mentionable": False, "flags": 0,
            }  # fmt: skip
            return {
                "id": GUILD, "name": "guild", "owner_id": "1", "afk_timeout": 0,
                "verification_level": 0, "default_message_notifications": 0,
                "explicit_content_filter": 0, "roles": [everyone], "emojis": [], "features": [],
                "mfa_level": 0, "system_channel_flags": 0, "premium_tier": 0, "stickers": [],
                "preferred_locale": "en-US", "nsfw_level": 0, "premium_progress_bar_enabled": False,
            }  # fmt: skip
        if parts[0] == "guilds" and parts[2] == "members":
            return {
                "user": _user(parts[3]), "roles": [], "joined_at": "2026-01-01T00:00:00+00:00",
                "deaf": False, "mute": False, "flags": 0,
            }  # fmt: skip
        if parts == ["users", "@me", "channels"]:
            who = str(kwargs["json"]["recipient_id"])
            return {"id": f"9{who}", "type": 1, "recipients": [_user(who)]}
        if parts[0] == "channels" and parts[-1] == "messages":
            form = [p["value"] for p in kwargs.get("form") or [] if p["name"] == "payload_json"]
            body = form[0] if form else json.dumps(kwargs.get("json"))
            self.posts.append(("discord", parts[1], body))
            return {
                "id": self._message, "channel_id": parts[1], "type": 0, "content": "",
                "embeds": [], "attachments": [], "components": [], "author": _user("1"),
                "timestamp": "2026-01-01T00:00:00+00:00", "edited_timestamp": None, "tts": False,
                "mention_everyone": False, "mentions": [], "mention_roles": [], "pinned": False,
            }  # fmt: skip
        if parts[0] == "channels" and parts[1] in self._threads:
            return {
                "id": parts[1], "guild_id": GUILD, "name": "thread", "type": 11, "owner_id": "1",
                "parent_id": self._threads[parts[1]], "message_count": 0, "member_count": 1,
                "rate_limit_per_user": 0, "last_message_id": None,
                "thread_metadata": {
                    "archived": False, "auto_archive_duration": 60, "locked": False,
                    "archive_timestamp": "2026-01-01T00:00:00+00:00",
                },
            }  # fmt: skip
        if parts[0] == "channels" and len(parts) == 2:
            return {
                "id": parts[1], "guild_id": GUILD, "name": "room", "type": 0, "position": 0,
                "permission_overwrites": [], "nsfw": False, "parent_id": None,
            }  # fmt: skip
        raise AssertionError(f"unexpected Discord call: {route.method} {route.url}")

    closed = False

    def request(self, method: str, url: str, **kwargs: Any) -> Any:
        """The one call slack_sdk makes on its aiohttp session."""
        api = url.rsplit("/", 1)[1]
        sent = kwargs.get("json") or kwargs.get("data") or kwargs.get("params") or {}
        answers: dict[str, dict[str, Any]] = {
            "conversations.info": {"channel": {"id": sent.get("channel"), "is_private": False}},
            "users.info": {"user": {"id": sent.get("user"), "is_restricted": False}},
            "chat.postMessage": {"ts": self._message},
        }
        if api == "chat.postMessage":
            self.posts.append(("slack", str(sent["channel"]), json.dumps(dict(sent))))
        return _SlackAnswer({"ok": True, **answers[api]})

    def _teams(self, request: httpx.Request) -> httpx.Response:
        if "login.microsoftonline.com" in str(request.url):
            assert parse_qs(request.content.decode())["client_id"] == ["app-id"]
            return httpx.Response(200, json={"access_token": "tok", "expires_in": 3600})
        conversation = request.url.path.split("/conversations/")[1].split("/")
        if conversation[1] == "members":
            return httpx.Response(200, json={"aadObjectId": conversation[2]})
        self.posts.append(("teams", conversation[0], request.content.decode()))
        return httpx.Response(200, json={"id": self._message})


class _SlackAnswer:
    content_type = "application/json"
    status = 200
    headers: dict[str, str] = {}

    def __init__(self, body: dict[str, Any]) -> None:
        self._body = body

    async def __aenter__(self) -> _SlackAnswer:
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    async def json(self) -> dict[str, Any]:
        return self._body

    def raise_for_status(self) -> None:
        """The answer is always 200."""
