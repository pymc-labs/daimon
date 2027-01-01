"""Discord's REST API, simulated: who is in one guild, and what the room-fact reader lists.

The gateway sim (`tests/simulated/discord.py`) fills `channels`, `threads` and `members`
from what it shows the bot, so the REST side and the gateway side agree."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

import httpx
from daimon.testing.sim.network import StrictFake

HOST = "discord.com"


class DiscordAPI(StrictFake):
    """One guild that `owner` owns: everyone asked about is a member, with the roles
    `member_roles` names for them, unless they have `left`.

    The listing routes the room-fact reader uses (`discord_rest`) answer from
    `channels`, `threads` and `members` (user id to whether it is a bot); the owner is
    always a member."""

    def __init__(self, *, guild: int, owner: int) -> None:
        super().__init__(host=HOST)
        self.guild, self.owner = str(guild), str(owner)
        self.channels: list[dict[str, Any]] = []
        self.threads: Callable[[], list[dict[str, Any]]] = lambda: []
        self.members: dict[str, bool] = {}
        self.member_roles: dict[str, list[str]] = {}
        self.left: set[str] = set()
        #: Discord cannot answer a member lookup (a server error).
        self.down = False
        base = f"/api/v10/guilds/{self.guild}"
        self.route("GET", f"{base}/members/([0-9]+)", self._member)
        self.route("GET", f"{base}/members", self._members)
        self.route("GET", base, lambda r, m: self._json(self._guild()))
        self.route("GET", f"{base}/roles", lambda r, m: self._json(self._guild()["roles"]))
        self.route("GET", f"{base}/channels", lambda r, m: self._json(self.channels))
        self.route("GET", "/api/v10/channels/([0-9]+)", self._channel)
        self.route("GET", "/api/v10/users/@me", self._bot)
        self.route(
            "GET",
            f"{base}/threads/active",
            lambda r, m: self._json({"threads": self.threads(), "members": []}),
        )

    def refuse(self, status: int, message: str, param: str | None = None) -> httpx.Response:
        return httpx.Response(status, json={"message": message, "code": 0})

    @staticmethod
    def _json(body: object) -> httpx.Response:
        return httpx.Response(200, json=body)

    def _guild(self) -> dict[str, Any]:
        held = {role for roles in self.member_roles.values() for role in roles}
        roles = [{"id": role, "permissions": "0"} for role in (self.guild, *sorted(held))]
        return {"id": self.guild, "owner_id": self.owner, "roles": roles}

    def _channel(self, _: httpx.Request, match: re.Match[str]) -> httpx.Response:
        """The bot's own read of one channel or thread, as `bot_access_wait` makes it."""
        for found in (*self.channels, *self.threads()):
            if found["id"] == match[1]:
                return self._json(found)
        return httpx.Response(404, json={"message": "Unknown Channel", "code": 10003})

    def _bot(self, _: httpx.Request, __: re.Match[str]) -> httpx.Response:
        """The bot's own user: the one bot among the members."""
        bot = next(user_id for user_id, is_bot in self.members.items() if is_bot)
        return self._json({"id": bot, "username": "Daimon", "bot": True})

    def _member(self, _: httpx.Request, match: re.Match[str]) -> httpx.Response:
        if self.down:
            return httpx.Response(503, json={"message": "Service unavailable", "code": 0})
        if match[1] in self.left:
            return httpx.Response(404, json={"message": "Unknown Member", "code": 10007})
        roles = self.member_roles.get(match[1], [])
        return self._json({"user": {"id": match[1]}, "roles": roles})

    def _members(self, request: httpx.Request, _: re.Match[str]) -> httpx.Response:
        listed = {self.owner: False, **self.members}
        after = int(request.url.params.get("after", "0"))
        limit = int(request.url.params.get("limit", "1"))
        ids = sorted(int(user_id) for user_id in listed if int(user_id) > after)[:limit]
        page: list[dict[str, object]] = [
            {
                "user": {"id": str(i), "bot": listed[str(i)]},
                "roles": self.member_roles.get(str(i), []),
            }
            for i in ids
        ]
        return self._json(page)
