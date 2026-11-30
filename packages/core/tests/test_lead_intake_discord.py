"""The REST facts in the cases the parity server cannot hold."""

from __future__ import annotations

from typing import Any

import httpx
from daimon.core.lead_intake_discord import RestNativeLeadPermissions

GUILD, USER, SALES, THREAD = "10", "20", "30", "40"


def _server(everyone: int = 0, **status: int) -> httpx.MockTransport:
    channel: dict[str, Any] = {"id": SALES, "type": 0, "guild_id": GUILD, "parent_id": None,
                               "permission_overwrites": []}  # fmt: skip
    thread: dict[str, Any] = {"id": THREAD, "type": 12, "guild_id": GUILD, "parent_id": SALES}
    answers: dict[str, Any] = {
        f"guilds/{GUILD}": {"id": GUILD, "owner_id": "1"},
        f"guilds/{GUILD}/roles": [{"id": GUILD, "permissions": str(everyone | 1 << 10)}],
        f"guilds/{GUILD}/members/{USER}": {"roles": []},
        f"channels/{SALES}": channel,
        f"channels/{THREAD}": thread,
    }

    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path.split("/api/v10/", 1)[1]
        for prefix, code in status.items():
            if path.startswith(prefix.replace("__", "/")):
                return httpx.Response(code, json={})
        if path in answers:
            return httpx.Response(200, json=answers[path])
        return httpx.Response(404, json={})

    return httpx.MockTransport(handle)


async def _facts(transport: httpx.MockTransport, channel: str = SALES) -> Any:
    async with httpx.AsyncClient(transport=transport) as http:
        return await RestNativeLeadPermissions(http, guild_id=GUILD, user_id=USER).channel(channel)


async def test_an_administrator_everyone_makes_a_channel_public() -> None:
    assert (await _facts(_server(everyone=1 << 3))).everyone_can_view


async def test_facts_discord_will_not_give_are_unknown_not_an_error() -> None:
    assert await _facts(_server(**{f"guilds__{GUILD}__members": 404})) is None, "left the server"
    assert await _facts(_server(**{f"guilds__{GUILD}__roles": 403})) is None, "roles closed"
    assert await _facts(_server(), "#sales") is None, "not a channel id"
    refused = _server(**{f"channels__{THREAD}__thread-members": 403})
    assert await _facts(refused, THREAD) is None, "membership Daimon may not list"
    hidden = await _facts(_server(), THREAD)
    assert hidden is not None and hidden.thread_view_refusal, "not a member of the private thread"
