"""The stand-in's `/control`, as a booted demo drives it from outside the process: each change
shows in what the stand-in then answers at Discord's paths."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from daimon.testing.discord_standin import (
    FINANCE,
    FINANCE_ROLE,
    FORBIDDEN_WORD,
    GUILD,
    OLD_THREAD,
    WorldServer,
    make_app,
)
from daimon.testing.discord_standin.app import ControlOut
from daimon.testing.world import WORLD

API = "/api/v10"
BOB = WORLD.people["bob"].discord_id
GENERAL, ACME, TAILSPIN = "202", "205", "208"


@asynccontextmanager
async def _client(server: WorldServer) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=make_app(server))
    headers = {"Authorization": "Bot made-up"}
    async with httpx.AsyncClient(
        transport=transport, base_url="http://standin", headers=headers
    ) as client:
        yield client


async def _control(client: httpx.AsyncClient, **body: object) -> ControlOut:
    got = await client.post("/control", content=json.dumps(body).encode())
    assert got.status_code == 200, got.text
    return ControlOut.model_validate_json(got.content)


async def _answer(client: httpx.AsyncClient, path: str) -> tuple[int, int | None]:
    """The status of a Discord route, and Discord's error code when it refused."""
    got = await client.get(f"{API}{path}")
    return got.status_code, None if got.is_success else got.json().get("code")


async def _listed(client: httpx.AsyncClient) -> set[str]:
    """The server's channel list, by id."""
    return {c["id"] for c in (await client.get(f"{API}/guilds/{GUILD}/channels")).json()}


async def test_each_control_changes_what_discord_answers() -> None:
    """A message added is the channel's next page; a deleted channel is Discord's 10003; a
    channel hidden from the bot answers its named refusal and leaves the server's channel
    list until shown again; a deleted thread
    answers what was named for it until that is cleared, then 10003; a role taken from a
    person is gone from their member; a global 429 armed is the next request's answer and
    every one's within its wait."""
    async with _client(WorldServer(days=2, per_day=1)) as client:
        head = (await client.get(f"{API}/channels/{GENERAL}")).json()["last_message_id"]
        new = {"channel": GENERAL, "content": "new words", "login": "carol"}
        added = (await _control(client, add=new)).added
        page = (await client.get(f"{API}/channels/{GENERAL}/messages?after={head}")).json()
        assert [(m["id"], m["content"]) for m in page] == [(added, "new words")]

        _ = await _control(client, delete_channel=ACME)
        assert await _answer(client, f"/channels/{ACME}") == (404, 10003)

        _ = await _control(client, hide={TAILSPIN: "missing_access"})
        assert await _answer(client, f"/channels/{TAILSPIN}/messages") == (403, 50001)
        assert TAILSPIN not in await _listed(client), "Discord lists only what the bot views"
        _ = await _control(client, show=[TAILSPIN])
        assert await _answer(client, f"/channels/{TAILSPIN}/messages") == (200, None)
        assert TAILSPIN in await _listed(client)

        _ = await _control(client, delete_channel=OLD_THREAD, answers={OLD_THREAD: "generic_403"})
        assert await _answer(client, f"/channels/{OLD_THREAD}") == (403, 0)
        _ = await _control(client, clear_answers=[OLD_THREAD])
        assert await _answer(client, f"/channels/{OLD_THREAD}") == (404, 10003)

        _ = await _control(client, remove_role={"login": "bob", "role": FINANCE_ROLE})
        member = (await client.get(f"{API}/guilds/{GUILD}/members/{BOB}")).json()
        assert FINANCE_ROLE not in member["roles"] and member["roles"]

        _ = await _control(client, global_429=60.0)
        for _ in range(2):
            got = await client.get(f"{API}/channels/{GENERAL}")
            assert (got.status_code, got.json()["global"]) == (429, True)


async def test_a_held_channel_answers_as_many_requests_as_let_then_each_waits_for_release() -> None:
    """A hold lets its first requests through; the next waits, and `/control` names its
    channel, until the hold is released; then it answers the page it was asked for."""
    async with _client(WorldServer(days=1, per_day=1)) as client:
        path = f"{API}/channels/{GENERAL}/messages"
        _ = await _control(client, hold={GENERAL: 1})
        assert (await client.get(path)).status_code == 200
        held = asyncio.create_task(client.get(path))
        async with asyncio.timeout(5):
            while (await _control(client)).waiting != [GENERAL]:
                await asyncio.sleep(0.01)
        assert not held.done()
        assert (await _control(client, release=[GENERAL])).waiting == []
        assert (await held).status_code == 200
        assert (await client.get(path)).status_code == 200, "a released hold holds nothing"


async def test_a_server_answers_only_for_its_own_id_and_keeps_every_id_asked() -> None:
    """A server with an id of its own keys its rooms by it. Every server route for another id
    answers Unknown Guild, and every id asked is kept, so a check can say that no request
    named a server. The forbidden word is in #finance alone. Asked, `/control` gives what the
    bot may read."""
    server = WorldServer(days=1, per_day=1, guild="700")
    expected = server.expected()
    assert all(key.startswith("discord:700:") for key in expected)
    holding = {key.split("@")[0] for key, day in expected.items() if FORBIDDEN_WORD in day}
    assert holding == {f"discord:700:{FINANCE}"}
    async with _client(server) as client:
        for route in ("", "/channels", "/threads/active", "/members?limit=5", f"/members/{BOB}"):
            assert await _answer(client, f"/guilds/{GUILD}{route}") == (404, 10004), route
            assert await _answer(client, f"/guilds/700{route}") == (200, None), route
        assert (await _control(client)).servers == [GUILD, "700"]
        assert (await _control(client, expected=True)).expected == expected
