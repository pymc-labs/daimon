"""One scripted conversation against a booted server, over HTTP.

For each turn it does what a chat adapter does: it records the turn's origin (who asked, from
which place, started by that person) and mints that session's signed credential. Then the
scripted model's calls go to the server like any model's, and each answer is checked against
the script. Exit status 0: every call held.

    DAIMON_DATABASE__URL     the main database (to record origins and register credentials)
    DAIMON_MCP__JWT_SECRET   the secret the server verifies credentials with
    DAIMON_DEMO__MCP_URL     the server, default http://127.0.0.1:8765/mcp
    DAIMON_DEMO__SCRIPT      the script, default `script.json` beside this module
"""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import re
import sys
import uuid
from collections.abc import Mapping
from pathlib import Path
from typing import Literal

from daimon.core.db import build_engine, build_session_factory
from daimon.core.errors import DaimonError
from daimon.core.ids import AccountId, RoomKey, TenantId
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.mcp_auth import mint_chat_mcp_token
from daimon.core.stores.domain import Role
from daimon.core.stores.identity import find_platform_principal
from daimon.core.turn_origin import turn_origin
from daimon.testing.demo.model import DEFAULT_SCRIPT, OWN_DM, Call, Script, Turn
from daimon.testing.demo.seeding import DIRECT_CHATS, GUILD
from daimon.testing.world import WORLD
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from mcp.types import TextContent
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = ["AGENT", "CallFailed", "converse", "main"]

AGENT = "agt_demo"
"""The agent the conversation's turns are answered by."""
_DEFAULT_URL = "http://127.0.0.1:8765/mcp"


class CallFailed(DaimonError, AssertionError):
    """A call's answer broke what the script says of it, or the script names a place or a
    person the demo does not have."""

    code: Literal["demo_call_failed"] = "demo_call_failed"


def _place(turn: Turn) -> RoomKey:
    """The room a turn is in: the person's own direct chat, or a room of the world by name."""
    if turn.place == OWN_DM:
        found = DIRECT_CHATS.get(turn.person)
    else:
        found = next((key for key, room in WORLD.rooms.items() if room.name == turn.place), None)
    if found is None:
        raise CallFailed(f"{turn.person} in {turn.place}: the demo has no such place")
    return found


async def _account(
    sessions: async_sessionmaker[AsyncSession], tenant_id: TenantId, person: str
) -> AccountId:
    async with sessions() as session:
        principal = await find_platform_principal(
            session,
            tenant_id=tenant_id,
            platform="discord",
            external_id=WORLD.people[person].discord_id,
        )
    if principal is None:
        raise CallFailed(f"{person} has no account in the demo's workspace: run the seed first")
    return AccountId(principal.account_id)


def _checked(call: Call, where: str, answer: str, saved: dict[str, str]) -> None:
    """Raise ``CallFailed`` when ``answer`` breaks the call's checks; keep what it saves."""
    for words in call.has:
        if words not in answer:
            raise CallFailed(f"{where}: expected {words!r} in:\n{answer}")
    for words in call.lacks:
        if words in answer:
            raise CallFailed(f"{where}: {words!r} must not be in:\n{answer}")
    for name, pattern in call.save.items():
        found = re.search(pattern, answer)
        if found is None:
            raise CallFailed(f"{where}: nothing to save as {name!r} in:\n{answer}")
        saved[name] = found[1]


async def _turn(
    sessions: async_sessionmaker[AsyncSession],
    turn: Turn,
    secret: str,
    url: str,
    saved: dict[str, str],
) -> list[str]:
    tenant_id = TenantId(derive_tenant_uuid(platform="discord", workspace_id=GUILD))
    account_id = await _account(sessions, tenant_id, turn.person)
    channel = _place(turn).rsplit(":", 1)[1]
    chat_session = f"demo-{uuid.uuid4()}"
    lines: list[str] = []
    async with turn_origin(
        sessions, tenant_id=tenant_id, account_id=account_id, platform="discord",
        parent_channel_id=channel, thread_id=channel, responder_ma_agent_id=AGENT,
        responder_name="daimon", role=Role.USER, chat_session_id=chat_session,
        sender_foreign=False, shared_channel=False,
        # No adapter admitted this turn: the driver stands in for the person who asked.
        started_by="person",
    ):  # fmt: skip
        async with sessions.begin() as session:
            token, _, _ = await mint_chat_mcp_token(
                session,
                account_id=account_id,
                agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=AGENT),
                secret=secret.encode(),
                now=dt.datetime.now(dt.UTC),
                chat_session_id=chat_session,
            )
        async with Client(StreamableHttpTransport(url, auth=token)) as client:
            for scripted in turn.calls:
                call = scripted.filled(saved)
                given = dict(call.args)
                proxied = {"name": call.tool, "arguments": given}
                result = await client.call_tool("call_tool", proxied, raise_on_error=False)
                answer = "\n".join(b.text for b in result.content if isinstance(b, TextContent))
                said = ", ".join(f"{name}={value!r}" for name, value in given.items())
                where = f"{turn.person} in {turn.place}: {call.tool}({said})"
                if result.is_error:
                    raise CallFailed(f"{where}: the server refused: {answer}")
                _checked(call, where, answer, saved)
                lines.append(f"ok  {where}")
    return lines


async def converse(script: Script, *, database_url: str, secret: str, url: str) -> list[str]:
    """Run every turn in order; one line per call that held. Raises ``CallFailed`` on the
    first that does not."""
    engine = build_engine(database_url)
    sessions = build_session_factory(engine)
    saved: dict[str, str] = {}
    lines: list[str] = []
    try:
        for turn in script.turns:
            lines += await _turn(sessions, turn, secret, url, saved)
    finally:
        await engine.dispose()
    return lines


def main(env: Mapping[str, str] = os.environ) -> int:
    try:
        lines = asyncio.run(
            converse(
                Script.load(Path(env.get("DAIMON_DEMO__SCRIPT", str(DEFAULT_SCRIPT)))),
                database_url=env["DAIMON_DATABASE__URL"],
                secret=env["DAIMON_MCP__JWT_SECRET"],
                url=env.get("DAIMON_DEMO__MCP_URL", _DEFAULT_URL),
            )
        )
    except CallFailed as failed:
        print(f"FAILED  {failed}", file=sys.stderr)
        return 1
    print("\n".join(lines))
    print(f"{len(lines)} calls held")
    return 0
