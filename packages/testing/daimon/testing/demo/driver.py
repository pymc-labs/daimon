"""One scripted conversation against booted servers, over HTTP, with the operator's commands
between its turns and its read receipts read back.

For each turn it does what a chat adapter does: it records the turn's origin (who asked, from
which place, started by that person) and mints that session's signed credential. Then the
scripted model's calls go to the turn's server like any model's, and each answer is checked
against the script. Every call the server answers leaves exactly one read receipt, made with
that turn's credential in that turn's workspace, and a call it refuses leaves none; the driver
reads them as the database's owner after each call. An operator step runs `daimon` itself
(`operator_steps`). Exit status 0: every step held.

    DAIMON_DATABASE__URL        the main database (origins, credentials, receipts; the commands)
    DAIMON_MCP__JWT_SECRET      the secret the servers verify credentials with
    DAIMON_DEMO__MCP_URL        the server with Demo chat on, default http://127.0.0.1:8765/mcp
    DAIMON_DEMO__MCP_OFF_URL    the second server, with it off, default http://127.0.0.1:8766/mcp
    DAIMON_DEMO__SCRIPT         the script, default `script.json` beside this module

The operator's commands run with the driver's own environment, which is the stack's.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import re
import sys
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from daimon.core.db import build_engine, build_session_factory
from daimon.core.ids import AccountId, RoomKey, TenantId
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_chat_mcp_token
from daimon.core.stores.domain import Role
from daimon.core.stores.identity import find_platform_principal
from daimon.core.turn_origin import turn_origin
from daimon.testing.data_world import StoredReceipt, stored_receipts
from daimon.testing.demo.checks import CallFailed, checked
from daimon.testing.demo.model import (
    DEFAULT_SCRIPT,
    Call,
    Offered,
    Operator,
    ReceiptCheck,
    Script,
    Server,
    Turn,
    WorkspaceName,
)
from daimon.testing.demo.operator_steps import run_operator
from daimon.testing.demo.seeding import WORKSPACES, DemoWorkspace
from daimon.testing.world import WORLD
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from mcp.types import TextContent
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

__all__ = ["AGENT", "Stack", "converse", "main"]

AGENT = "agt_demo"
"""The agent the conversation's turns are answered by."""
_FOUND = re.compile(r"^### (\S+)$", re.MULTILINE)
"""A tool the tool search found: its name heads its block."""
_SERVERS: Mapping[Server, tuple[str, str]] = {
    "on": ("DAIMON_DEMO__MCP_URL", "http://127.0.0.1:8765/mcp"),
    "off": ("DAIMON_DEMO__MCP_OFF_URL", "http://127.0.0.1:8766/mcp"),
}


@dataclass(frozen=True, slots=True)
class Stack:
    """Where the conversation runs: main's database (its owner's URL), the secret the servers
    verify credentials with, each server's MCP URL, and the operator's commands' environment."""

    database_url: str
    secret: str
    servers: Mapping[Server, str]
    env: Mapping[str, str]


@dataclass(frozen=True, slots=True)
class _Left:
    """A receipt a call left, and the turn it was asked in."""

    receipt: StoredReceipt
    turn: Turn


@dataclass(slots=True)
class _Run:
    stack: Stack
    folder: Path
    """Where the script is: the operator's commands run there, so its files are found."""
    owner: AsyncEngine
    sessions: async_sessionmaker[AsyncSession]
    saved: dict[str, str] = field(default_factory=dict[str, str])
    left: dict[str, _Left] = field(default_factory=dict[str, _Left])


def _where(turn: Turn) -> str:
    return f"{turn.person} in {turn.place} ({turn.workspace}, {turn.server})"


def _place(ws: DemoWorkspace, person: str, place: str) -> RoomKey:
    found = ws.place(person, place)
    if found is None:
        raise CallFailed(f"{person} in {place}: the demo has no such place")
    return found


async def _account(run: _Run, tenant_id: TenantId, person: str) -> AccountId:
    async with run.sessions() as session:
        principal = await find_platform_principal(
            session,
            tenant_id=tenant_id,
            platform="discord",
            external_id=WORLD.people[person].discord_id,
        )
    if principal is None:
        raise CallFailed(f"{person} has no account in that workspace: run the seed first")
    return AccountId(principal.account_id)


async def _receipts(run: _Run) -> dict[WorkspaceName, list[StoredReceipt]]:
    """Each workspace's receipts, in the order they were written."""
    return {name: await stored_receipts(run.owner, ws.tenant_id) for name, ws in WORKSPACES.items()}


async def _offers(client: Client[StreamableHttpTransport], listed: set[str], name: str) -> bool:
    """Whether the server offers ``name``: `tools/list` lists it, or the tool search, asked for
    its words, finds it."""
    if name in listed:
        return True
    found = await client.call_tool("search_tools", {"query": name.replace("_", " ")})
    text = "\n".join(b.text for b in found.content if isinstance(b, TextContent))
    return name in _FOUND.findall(text)


async def _offered(client: Client[StreamableHttpTransport], offered: Offered, where: str) -> None:
    listed = {tool.name for tool in await client.list_tools()}
    for name in offered.has:
        if not await _offers(client, listed, name):
            raise CallFailed(f"{where}: {name} is not offered")
    for name in offered.lacks:
        if await _offers(client, listed, name):
            raise CallFailed(f"{where}: {name} must not be offered")


async def _call(
    run: _Run, client: Client[StreamableHttpTransport], turn: Turn, scripted: Call, token: uuid.UUID
) -> str:
    call = scripted.filled(run.saved)
    given = dict(call.args)
    said = ", ".join(f"{name}={value!r}" for name, value in given.items())
    where = f"{_where(turn)}: {call.tool}({said})"
    before = await _receipts(run)
    proxied = {"name": call.tool, "arguments": given}
    result = await client.call_tool("call_tool", proxied, raise_on_error=False)
    answer = "\n".join(b.text for b in result.content if isinstance(b, TextContent))
    if result.is_error != call.refused:
        did = "did not refuse" if call.refused else "refused"
        raise CallFailed(f"{where}: the server {did}:\n{answer}")
    checked(call.has, call.lacks, call.save, where, answer, run.saved)
    after = await _receipts(run)
    new = {name: receipts[len(before[name]) :] for name, receipts in after.items()}
    own = [r for r in new[turn.workspace] if r.token_id == token]
    expected = 0 if call.refused else 1
    if sum(map(len, new.values())) != expected or len(own) != expected:
        raise CallFailed(f"{where}: it left {new}, not {expected} receipt of its own")
    if call.receipt is not None:
        run.left[call.receipt] = _Left(own[0], turn)
    return f"ok  {where}"


async def _turn(run: _Run, turn: Turn) -> list[str]:
    ws = WORKSPACES[turn.workspace]
    account_id = await _account(run, ws.tenant_id, turn.person)
    channel = _place(ws, turn.person, turn.place).rsplit(":", 1)[1]
    chat_session = f"demo-{uuid.uuid4()}"
    lines: list[str] = []
    async with turn_origin(
        run.sessions, tenant_id=ws.tenant_id, account_id=account_id, platform="discord",
        parent_channel_id=channel, thread_id=channel, responder_ma_agent_id=AGENT,
        responder_name="daimon", role=Role.USER, chat_session_id=chat_session,
        sender_foreign=False, shared_channel=False,
        # No adapter admitted this turn: the driver stands in for the person who asked.
        started_by="person",
    ):  # fmt: skip
        async with run.sessions.begin() as session:
            token, token_id, _ = await mint_chat_mcp_token(
                session,
                account_id=account_id,
                agent_id=derive_agent_uuid(tenant_id=ws.tenant_id, ma_agent_id=AGENT),
                secret=run.stack.secret.encode(),
                now=dt.datetime.now(dt.UTC),
                chat_session_id=chat_session,
            )
        transport = StreamableHttpTransport(run.stack.servers[turn.server], auth=token)
        async with Client(transport) as client:
            if turn.offered is not None:
                await _offered(client, turn.offered, _where(turn))
                lines.append(f"ok  {_where(turn)}: the tools offered")
            for scripted in turn.calls:
                lines.append(await _call(run, client, turn, scripted, token_id))
    return lines


async def _receipt(run: _Run, step: ReceiptCheck) -> str:
    left = run.left[step.after]
    receipt, turn = left.receipt, left.turn
    ws = WORKSPACES[turn.workspace]
    where = f"the receipt of {step.after}"
    expected = [
        (
            "owner" if item.owner else "label" if item.label else "expression",
            await _account(run, ws.tenant_id, item.owner) if item.owner else None,
            item.label,
        )
        for item in step.items
    ]
    held = [(i.why, i.owner_account_id, i.label) for i in receipt.items]
    if (receipt.outcome, held) != (step.outcome, expected):
        raise CallFailed(f"{where}: {receipt.outcome} {held}, not {step.outcome} {expected}")
    if step.revision is not None and receipt.file_revision != step.revision:
        raise CallFailed(f"{where}: revision {receipt.file_revision}, not {step.revision}")
    if step.place is not None and receipt.place != _place(ws, turn.person, step.place):
        raise CallFailed(f"{where}: place {receipt.place}, not {step.place}")
    checked((), step.lacks, {}, where, receipt.model_dump_json(), run.saved)
    return f"ok  {where}: {receipt.outcome}, {len(held)} items"


async def converse(path: Path, stack: Stack) -> list[str]:
    """Run every step of the script at ``path`` in order; one line per step or call that held.
    Raises ``CallFailed`` on the first that does not."""
    script = Script.load(path)
    engine = build_engine(stack.database_url)
    run = _Run(stack, path.parent, engine, build_session_factory(engine))
    workspaces: dict[WorkspaceName, tuple[str, str]] = {
        name: ("discord", ws.guild) for name, ws in WORKSPACES.items()
    }
    lines: list[str] = []
    try:
        for step in script.steps:
            match step:
                case Turn():
                    lines += await _turn(run, step)
                case Operator():
                    filled = step.filled(run.saved, workspaces)
                    lines.append(await run_operator(filled, run.folder, stack.env, run.saved))
                case ReceiptCheck():
                    lines.append(await _receipt(run, step))
    finally:
        await engine.dispose()
    return lines


def main(env: Mapping[str, str] = os.environ) -> int:
    stack = Stack(
        database_url=env["DAIMON_DATABASE__URL"],
        secret=env["DAIMON_MCP__JWT_SECRET"],
        servers={server: env.get(name, default) for server, (name, default) in _SERVERS.items()},
        env=env,
    )
    try:
        script = Path(env.get("DAIMON_DEMO__SCRIPT", str(DEFAULT_SCRIPT)))
        lines = asyncio.run(converse(script, stack))
    except CallFailed as failed:
        print(f"FAILED  {failed}", file=sys.stderr)
        return 1
    print("\n".join(lines))
    print(f"{len(lines)} steps held")
    return 0
