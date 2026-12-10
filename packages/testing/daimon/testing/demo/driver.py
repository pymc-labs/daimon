"""One script run against a booted stack: its turns over HTTP, its other steps on the stack, and
its read receipts read back.

For each turn it does what a chat adapter does: it records the turn's origin (who asked, in
which workspace, from which place and thread, started by that person) and mints that session's
signed credential. Then the scripted model's calls go to the turn's server like any model's,
and each answer is checked against the script. A call refused as not offered must get, whole,
the answer the same turn gets for a tool name the server does not have; one refused as turned
off, the capability gate's own answer for its tool and feature. Every call of a tool that the
server answers leaves exactly one read receipt, made with that turn's credential in that turn's
workspace, and a call it refuses, or one of its own tool search, leaves none; the driver reads
them as the database's owner after each call, and no new receipt may hold what the notes say.
An operator step runs the command with the stack's settings (`operator_steps`); the copy's
steps go to its side (`copy_side`). Exit status 0: every step held.

    python -m daimon.testing.demo converse   the demo's own script, in the `converse` container
    python -m daimon.testing.demo prove      the copy's proof, then the demo's own script, on
                                             the host beside `compose.demo.yml`'s stack

    DAIMON_DATABASE__URL        the main database (origins, credentials, receipts; the commands)
    DAIMON_MCP__JWT_SECRET      the secret the servers verify credentials with
    DAIMON_DEMO__MCP_URL        the server with Server history on, default http://127.0.0.1:8765/mcp
    DAIMON_DEMO__MCP_OFF_URL    the second server, with it off, default http://127.0.0.1:8766/mcp
    DAIMON_DEMO__SCRIPT         `converse`'s script, default `script.json` beside this module

`prove` reaches the stack the compose file publishes on 127.0.0.1, with its throwaway
settings, on the ports `DEMO_PG_PORT`, `DEMO_MCP_PORT`, `DEMO_MCP_OFF_PORT` and
`DEMO_STANDIN_PORT` name, and kills and starts its worker with `docker compose`.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import re
import sys
import uuid
from collections.abc import Mapping, Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from daimon.adapters.mcp.middleware.capability_gate import off_refusal
from daimon.core.db import build_engine, build_session_factory
from daimon.core.ids import AccountId, RoomKey, TenantId
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_chat_mcp_token
from daimon.core.stores.domain import Role
from daimon.core.stores.identity import find_platform_principal
from daimon.core.turn_origin import turn_origin
from daimon.testing.data_world import StoredReceipt, stored_receipts
from daimon.testing.demo.checks import CallFailed, checked, counted
from daimon.testing.demo.copy_side import (
    ComposeWorker,
    CopySide,
    CopySideFailed,
    WorkerControl,
    open_copy_side,
)
from daimon.testing.demo.model import (
    DEFAULT_SCRIPT,
    PROOF_SCRIPT,
    Absent,
    Call,
    CopyRun,
    Directory,
    Gateway,
    Offered,
    Operator,
    ReceiptCheck,
    Script,
    Server,
    Standin,
    Step,
    Stored,
    Turn,
    WorkspaceName,
)
from daimon.testing.demo.operator_steps import OPERATOR_SETTINGS, run_operator
from daimon.testing.demo.seeding import COPY_GUILD, WORKSPACES, DemoWorkspace, discord_id
from daimon.testing.discord_standin.app import ControlOut
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from mcp.types import CallToolResult, TextContent
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

__all__ = [
    "AGENT",
    "OPERATOR_SETTINGS",
    "CallFailed",
    "Conversation",
    "CopyStack",
    "Refusal",
    "Stack",
    "converse",
    "main",
]

AGENT = "agt_demo"
"""The agent the conversation's turns are answered by."""
_FOUND = re.compile(r"^### (\S+)$", re.MULTILINE)
"""A tool the tool search found: its name heads its block."""
_SERVERS: Mapping[Server, tuple[str, str]] = {
    "on": ("DAIMON_DEMO__MCP_URL", "http://127.0.0.1:8765/mcp"),
    "off": ("DAIMON_DEMO__MCP_OFF_URL", "http://127.0.0.1:8766/mcp"),
}
#: Tools a model calls by name; it reaches every other tool through `call_tool`.
_LISTED = frozenset({"search_tools", "call_tool"})


@dataclass(frozen=True, slots=True)
class CopyStack:
    """What a proof reaches beyond the server: the store as its login, the stand-in, and the
    copy worker's control."""

    store_url: str
    standin_url: str
    worker: WorkerControl


@dataclass(frozen=True, slots=True)
class Stack:
    """Where the conversation runs: main's database (its owner's URL), the secret the servers
    verify credentials with, each server's MCP URL, the stack's settings for the operator's
    commands (`OPERATOR_SETTINGS`), and what a proof reaches beyond the servers."""

    database_url: str
    secret: str
    servers: Mapping[Server, str]
    env: Mapping[str, str]
    copy: CopyStack | None = None


@dataclass(frozen=True, slots=True)
class Refusal:
    """A call the driver made that a server refused, with the whole text of its answer."""

    server: Server
    answer: str


@dataclass(frozen=True, slots=True)
class Conversation:
    """What a run of the scripts did: one line per step or call that held, and every call a
    server refused, the script's own and each tool name it does not have that a call not
    offered was compared with."""

    held: list[str]
    refused: list[Refusal]


@dataclass(frozen=True, slots=True)
class _Left:
    """A receipt a call left, and the turn it was asked in."""

    receipt: StoredReceipt
    turn: Turn


@dataclass(slots=True)
class _Run:
    stack: Stack
    owner: AsyncEngine
    sessions: async_sessionmaker[AsyncSession]
    folder: Path = Path()
    """Where the script is: the operator's commands run there, so its files are found."""
    in_no_receipt: tuple[str, ...] = ()
    saved: dict[str, str] = field(default_factory=dict[str, str])
    left: dict[str, _Left] = field(default_factory=dict[str, _Left])
    refused: list[Refusal] = field(default_factory=list[Refusal])


def _where(turn: Turn) -> str:
    at = turn.place + (f" thread {turn.thread}" if turn.thread else "")
    return f"{turn.person} in {at} ({turn.workspace}, {turn.server})"


def _place(ws: DemoWorkspace, person: str, place: str) -> RoomKey:
    found = ws.place(person, place)
    if found is None:
        raise CallFailed(f"{person} in {place}: the demo has no such place")
    return found


def _channel(ws: DemoWorkspace, turn: Turn) -> tuple[str, str]:
    """A turn's channel and thread: the thread it names, or the room's own, or the channel
    again when there is none."""
    channel, _, thread = _place(ws, turn.person, turn.place).rsplit(":", 1)[1].partition("/")
    return channel, turn.thread or thread or channel


async def _account(run: _Run, tenant_id: TenantId, person: str) -> AccountId:
    async with run.sessions() as session:
        principal = await find_platform_principal(
            session, tenant_id=tenant_id, platform="discord", external_id=discord_id(person)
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


async def _ask(
    run: _Run,
    client: Client[StreamableHttpTransport],
    turn: Turn,
    tool: str,
    args: Mapping[str, object],
) -> CallToolResult:
    """Call ``tool`` as the model does, through the server's `call_tool`; note a refusal."""
    if tool in _LISTED:
        result = await client.call_tool_mcp(tool, dict(args))
    else:
        result = await client.call_tool_mcp("call_tool", {"name": tool, "arguments": args})
    if result.isError:
        run.refused.append(Refusal(turn.server, _text(result)))
    return result


def _text(result: CallToolResult) -> str:
    return "\n".join(b.text for b in result.content if isinstance(b, TextContent))


async def _as_not_offered(
    run: _Run, client: Client[StreamableHttpTransport], turn: Turn, result: CallToolResult
) -> bool:
    """Whether ``result`` is, whole, the answer the server gives this turn for a tool name it
    does not have."""
    unknown = await _ask(run, client, turn, f"made_up_{uuid.uuid4().hex}", {})
    return (result.content, result.isError) == (unknown.content, unknown.isError)


def _as_turned_off(result: CallToolResult, tool: str, key: str) -> bool:
    """Whether ``result`` is, whole, the capability gate's answer to ``tool`` with feature
    ``key`` Off here."""
    return len(result.content) == 1 and _text(result) == off_refusal(tool, key)


async def _left(
    run: _Run,
    where: str,
    turn: Turn,
    token: uuid.UUID,
    before: Mapping[WorkspaceName, list[StoredReceipt]],
    expected: int,
) -> list[StoredReceipt]:
    """The receipts new since ``before``: none may hold the script's `in_no_receipt` words, and
    they must be this call's own, ``expected`` of them, made with its turn's credential in its
    turn's workspace."""
    after = await _receipts(run)
    new = {name: receipts[len(before[name]) :] for name, receipts in after.items()}
    for receipt in (receipt for receipts in new.values() for receipt in receipts):
        checked((), run.in_no_receipt, {}, f"{where}: a receipt", receipt.model_dump_json(), {})
    own = [r for r in new[turn.workspace] if r.token_id == token]
    if sum(map(len, new.values())) != expected or len(own) != expected:
        raise CallFailed(f"{where}: it left {new}, not {expected} receipt of its own")
    return own


async def _call(
    run: _Run, client: Client[StreamableHttpTransport], turn: Turn, scripted: Call, token: uuid.UUID
) -> str:
    call = scripted.filled(run.saved)
    said = ", ".join(f"{name}={value!r}" for name, value in call.args.items())
    where = f"{_where(turn)}: {call.tool}({said})"
    before = await _receipts(run)
    result = await _ask(run, client, turn, call.tool, call.args)
    answer = _text(result)
    if result.isError != bool(call.refused):
        did = "did not refuse" if call.refused else "refused"
        raise CallFailed(f"{where}: the server {did}:\n{answer}")
    if isinstance(call.refused, str) and answer != call.refused:
        raise CallFailed(f"{where}: refused, not with {call.refused!r}:\n{answer}")
    if call.not_offered and not await _as_not_offered(run, client, turn, result):
        raise CallFailed(f"{where}: refused otherwise than a tool it does not have:\n{answer}")
    if call.turned_off is not None and not _as_turned_off(result, call.tool, call.turned_off):
        raise CallFailed(f"{where}: refused otherwise than as {call.turned_off} Off:\n{answer}")
    checked(call.has, call.lacks, call.save, where, answer, run.saved)
    counted(call.times, where, answer)
    if call.equals is not None and answer != call.equals:
        raise CallFailed(f"{where}: expected exactly:\n{call.equals}\nnot:\n{answer}")
    # The server's own tool search reads nothing of the store, so it leaves no receipt.
    receipted = not call.refused and call.tool not in _LISTED
    own = await _left(run, where, turn, token, before, 1 if receipted else 0)
    if call.receipt is not None:
        run.left[call.receipt] = _Left(own[0], turn)
    return f"ok  {where}"


async def _turn(run: _Run, turn: Turn) -> list[str]:
    ws = WORKSPACES[turn.workspace]
    account_id = await _account(run, ws.tenant_id, turn.person)
    channel, thread = _channel(ws, turn)
    chat_session = f"demo-{uuid.uuid4()}"
    lines: list[str] = []
    async with turn_origin(
        run.sessions, tenant_id=ws.tenant_id, account_id=account_id, platform="discord",
        parent_channel_id=channel, thread_id=thread, public_thread=turn.public_thread,
        responder_ma_agent_id=AGENT, responder_name="daimon", role=Role.USER,
        chat_session_id=chat_session, sender_foreign=False, shared_channel=False,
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
    return f"ok  {where}: {receipt.outcome}, {len(held)} items"


async def _operator(run: _Run, step: Operator) -> str:
    workspaces = {name: ("discord", ws.guild) for name, ws in WORKSPACES.items()}
    copy = run.stack.copy
    places = {} if copy is None else {"store": copy.store_url, "standin": copy.standin_url}
    filled = step.filled(run.saved, workspaces, places)
    return await run_operator(filled, run.folder, run.stack.env, run.saved)


def _logged(step: Standin, seen: ControlOut, where: str) -> None:
    """Raise ``CallFailed`` when the stand-in's log or the servers it was asked about break
    the step's checks."""
    for status, count in step.answered.items():
        if (n := sum(s == status for _, _, s in seen.log)) != count:
            raise CallFailed(f"{where}: {n} answers of {status}, not {count}: {seen.log}")
    for route, count in step.asked.items():
        if (n := sum(r.startswith(route) for _, r, _ in seen.log)) != count:
            raise CallFailed(f"{where}: {n} requests of {route!r}, not {count}: {seen.log}")
    if step.servers is not None and tuple(seen.servers) != step.servers:
        raise CallFailed(f"{where}: requests named servers {seen.servers}, not {step.servers}")


async def _standin(step: Standin, side: CopySide, saved: dict[str, str]) -> str:
    answer = await side.control(step.body(saved))
    where = f"stand-in: {', '.join(step.control) or 'look'}"
    if step.wait_for is not None:
        await side.waiting(step.wait_for)
        answer = await side.control({})
        where += f", {step.wait_for} held"
    _logged(step, ControlOut.model_validate_json(answer), where)
    checked(step.has, step.lacks, step.save, where, answer, saved)
    return f"ok  {where}"


async def _copy_run(step: CopyRun, side: CopySide) -> str:
    match step.action:
        case "kill":
            await side.kill()
        case "start":
            await side.start()
        case "wait_idle":
            await side.wait_idle()
        case "due":
            await side.due(continuing=step.continuing)
    if step.matches:
        await side.matches()
    return f"ok  worker: {step.action}"


async def _stored(step: Stored, side: CopySide) -> str:
    where = f"store: server {step.stored}"
    if step.days:
        held = await side.days(step.stored)
        got = {channel: held.get(channel, 0) for channel in step.days}
        if got != step.days:
            raise CallFailed(f"{where}: days stored {got}, not {dict(step.days)}")
    if step.copied:
        ended = await side.copied(step.stored)
        copied = {room: ended.get(room) for room in step.copied}
        if copied != step.copied:
            raise CallFailed(f"{where}: copies ended {copied}, not {dict(step.copied)}")
    if step.same_as is not None:
        await side.same_as(step.stored, step.same_as, step.rooms)
    if step.keep is not None:
        await side.keep(step.stored, step.keep, step.rooms)
    return f"ok  {where}"


async def _directory(step: Directory, side: CopySide) -> str:
    if step.action == "reconcile":
        await side.reconcile(held=step.held)
    else:
        if step.member is None:
            raise CallFailed("a directory change names a member")
        await side.change(discord_id(step.member), held=step.held)
    held = " (its writes held)" if step.held else ""
    return f"ok  directory: {step.action} {step.member or ''}".rstrip() + held


async def _step(run: _Run, step: Step, side: CopySide | None) -> list[str]:
    match step:
        case Turn():
            return await _turn(run, step)
        case Absent():
            return [line for t in step.turns() for line in await _turn(run, t)]
        case Operator():
            return [await _operator(run, step)]
        case ReceiptCheck():
            return [await _receipt(run, step)]
        case _ if side is None:
            raise CallFailed(f"this stack copies no Discord server: {type(step).__name__}")
        case Standin():
            return [await _standin(step, side, run.saved)]
        case CopyRun():
            return [await _copy_run(step, side)]
        case Stored():
            return [await _stored(step, side)]
        case Directory():
            return [await _directory(step, side)]
        case Gateway():
            await side.gateway(step.event, step.payloads(run.saved), step.limit)
            return [f"ok  gateway: {step.event} x{len(step.data)}"]


async def converse(paths: Sequence[Path], stack: Stack) -> Conversation:
    """Run every step of each script at ``paths`` in order, the operator's commands in its
    folder. Raises ``CallFailed`` on the first step or call that does not hold."""
    engine = build_engine(stack.database_url)
    run = _Run(stack, engine, build_session_factory(engine))
    lines: list[str] = []
    try:
        async with AsyncExitStack() as stage:
            side = None
            if stack.copy is not None:
                side = await stage.enter_async_context(
                    open_copy_side(
                        guild=COPY_GUILD,
                        main_url=stack.database_url,
                        store_url=stack.copy.store_url,
                        standin_url=stack.copy.standin_url,
                        worker=stack.copy.worker,
                    )
                )
            for path in paths:
                script = Script.load(path)
                run.folder, run.in_no_receipt = path.parent, script.in_no_receipt
                for step in script.steps:
                    lines += await _step(run, step, side)
    finally:
        await engine.dispose()
    return Conversation(lines, run.refused)


def _host_stack(env: Mapping[str, str]) -> Stack:
    """`compose.demo.yml`'s stack from the host: its throwaway settings, on 127.0.0.1."""
    pg = f"127.0.0.1:{env.get('DEMO_PG_PORT', '55801')}"
    settings = {
        "DAIMON_DATABASE__URL": f"postgresql+asyncpg://daimon:demo-owner-pass@{pg}/daimon",
        "DAIMON_DATA_STORE__URL": f"postgresql+asyncpg://daimon_app_login:demo-app-pass@{pg}/daimon",
        "DAIMON_CRYPTO__KEYS": "ZGVtby1vbmx5LWtleS1kZW1vLW9ubHkta2V5LTAxMjM=",
        "DAIMON_FEATURES__SERVER_HISTORY": "on",
        "DAIMON_FEATURES__ADDON_TOOLS": "on",
    }
    copy = CopyStack(
        settings["DAIMON_DATA_STORE__URL"],
        f"http://127.0.0.1:{env.get('DEMO_STANDIN_PORT', '8780')}",
        ComposeWorker(env.get("DAIMON_DEMO__COMPOSE_FILE", "compose.demo.yml")),
    )
    servers: Mapping[Server, str] = {
        "on": f"http://127.0.0.1:{env.get('DEMO_MCP_PORT', '8765')}/mcp",
        "off": f"http://127.0.0.1:{env.get('DEMO_MCP_OFF_PORT', '8766')}/mcp",
    }
    return Stack(
        settings["DAIMON_DATABASE__URL"],
        "demo-only-secret-demo-only-secret-0123",
        servers,
        settings,
        copy,
    )


def main(command: Literal["converse", "prove"], env: Mapping[str, str] = os.environ) -> int:
    if command == "prove":
        stack = _host_stack(env)
        paths = [PROOF_SCRIPT, DEFAULT_SCRIPT]
    else:
        stack = Stack(
            database_url=env["DAIMON_DATABASE__URL"],
            secret=env["DAIMON_MCP__JWT_SECRET"],
            servers={server: env.get(name, url) for server, (name, url) in _SERVERS.items()},
            env=env,
        )
        paths = [Path(env.get("DAIMON_DEMO__SCRIPT", str(DEFAULT_SCRIPT)))]
    try:
        lines = asyncio.run(converse(paths, stack)).held
    except (CallFailed, CopySideFailed) as failed:
        print(f"FAILED  {failed}", file=sys.stderr)
        return 1
    print("\n".join(lines))
    print(f"{len(lines)} steps and calls held")
    return 0
