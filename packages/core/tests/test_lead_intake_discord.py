"""The REST facts in the cases the parity server cannot hold."""

from __future__ import annotations

from typing import Any

import httpx
import pytest
from daimon.core.lead_intake_discord import RestNativeLeadPermissions
from daimon.core.lead_intake_service import FailedForNow

GUILD, USER, SALES, THREAD = "10", "20", "30", "40"


ASKED: list[str] = []


def _server(
    everyone: int = 0,
    *,
    thread_error: bytes = b'{"code":10007}',
    member_error: bytes = b'{"code":10007}',
    **status: int,
) -> httpx.MockTransport:
    # The member sees the channel through their own overwrite; @everyone only through its role.
    channel: dict[str, Any] = {"id": SALES, "type": 0, "guild_id": GUILD, "parent_id": None,
                               "permission_overwrites": [
                                   {"id": USER, "type": 1, "allow": str(1 << 10), "deny": "0"}
                               ]}  # fmt: skip
    thread: dict[str, Any] = {"id": THREAD, "type": 12, "guild_id": GUILD, "parent_id": SALES}
    answers: dict[str, Any] = {
        f"guilds/{GUILD}": {"id": GUILD, "owner_id": "1"},
        f"guilds/{GUILD}/roles": [{"id": GUILD, "permissions": str(everyone)}],
        f"guilds/{GUILD}/members/{USER}": {"roles": []},
        f"channels/{SALES}": channel,
        f"channels/{THREAD}": thread,
    }

    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path.split("/api/v10/", 1)[1]
        ASKED.append(path)
        for prefix, code in status.items():
            if path.startswith(prefix.replace("__", "/")):
                return httpx.Response(code, content=member_error)
        if path in answers:
            return httpx.Response(200, json=answers[path])
        return httpx.Response(404, content=thread_error)

    return httpx.MockTransport(handle)


async def _facts(transport: httpx.MockTransport, channel: str = SALES) -> Any:
    async with httpx.AsyncClient(transport=transport) as http:
        return await RestNativeLeadPermissions(http, guild_id=GUILD, user_id=USER).channel(channel)


async def test_an_administrator_everyone_makes_a_channel_public() -> None:
    assert not (await _facts(_server())).everyone_can_view, "no view for @everyone: private"
    assert (await _facts(_server(everyone=1 << 3))).everyone_can_view, "Administrator sees all"


async def test_facts_discord_will_not_give_are_unknown_not_an_error() -> None:
    assert await _facts(_server(**{f"guilds__{GUILD}__members": 404})) is None, "left the server"
    assert await _facts(_server(**{f"guilds__{GUILD}__roles": 403})) is None, "roles closed"
    assert await _facts(_server(), "#sales") is None, "not a channel id"
    assert await _facts(_server(), "\u0661\u0662") is None, "digits, but not a Discord id"
    refused = _server(**{f"channels__{THREAD}__thread-members": 403})
    assert await _facts(refused, THREAD) is None, "membership Daimon may not list"
    hidden = await _facts(_server(), THREAD)
    assert hidden is not None and hidden.thread_view_refusal, "not a member of the private thread"


async def test_a_member_discord_will_not_give_is_asked_about_once() -> None:
    ASKED.clear()
    gone = _server(**{f"guilds__{GUILD}__members": 404})
    async with httpx.AsyncClient(transport=gone) as http:
        facts = RestNativeLeadPermissions(http, guild_id=GUILD, user_id=USER)
        assert await facts.channel(SALES) is None and await facts.channel(THREAD) is None
    assert sum(p.startswith(f"guilds/{GUILD}/members") for p in ASKED) == 1


@pytest.mark.parametrize("body", [b'{"code":10004}', b'{"code":10013}', b"<html>not found</html>"])
async def test_unavailable_private_thread_membership_is_not_a_view_refusal(body: bytes) -> None:
    with pytest.raises(FailedForNow, match="membership_unavailable"):
        await _facts(_server(thread_error=body), THREAD)


@pytest.mark.parametrize("body", [b'{"code":10004}', b'{"code":10013}', b"<html>not found</html>"])
async def test_unavailable_server_membership_is_retryable(body: bytes) -> None:
    with pytest.raises(FailedForNow, match="membership_unavailable"):
        await _facts(_server(member_error=body, **{f"guilds__{GUILD}__members": 404}))
