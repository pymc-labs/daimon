"""One script run against a booted stack: its turns over HTTP, its other steps on the stack.

For each turn it does what a chat adapter does: it records the turn's origin (who asked, in
which workspace, from which place and thread, started by that person) and mints that
session's signed credential. Then the scripted model's calls go to the server like any
model's, and each answer is checked against the script. An operator's step runs the command
with the stack's settings; the copy's steps go to its side (`copy_side`). Exit status 0: every
step held.

    python -m daimon.testing.demo converse   the demo's own script, in the `converse` container
    python -m daimon.testing.demo prove      the copy's proof, then the demo's own script, on
                                             the host beside `compose.demo.yml`'s stack

    DAIMON_DATABASE__URL     the main database (to record origins and register credentials)
    DAIMON_MCP__JWT_SECRET   the secret the server verifies credentials with
    DAIMON_DEMO__MCP_URL     the server, default http://127.0.0.1:8765/mcp
    DAIMON_DEMO__SCRIPT      `converse`'s script, default `script.json` beside this module

`prove` reaches the stack the compose file publishes on 127.0.0.1, with its throwaway
settings, on the ports `DEMO_PG_PORT`, `DEMO_MCP_PORT` and `DEMO_STANDIN_PORT` name, and kills
and starts its worker with `docker compose`.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import re
import sys
import tempfile
import uuid
from collections.abc import Mapping, Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final, Literal

from daimon.core.db import build_engine, build_session_factory
from daimon.core.errors import DaimonError
from daimon.core.ids import AccountId, TenantId
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.mcp_auth import mint_chat_mcp_token
from daimon.core.stores.domain import Role
from daimon.core.stores.identity import find_platform_principal
from daimon.core.turn_origin import turn_origin
from daimon.testing.demo.copy_side import (
    ComposeWorker,
    CopySide,
    CopySideFailed,
    WorkerControl,
    open_copy_side,
)
from daimon.testing.demo.model import (
    DEFAULT_SCRIPT,
    OWN_DM,
    PROOF_SCRIPT,
    Absent,
    Call,
    CopyRun,
    Directory,
    Gateway,
    Operator,
    Script,
    Standin,
    Step,
    Stored,
    Turn,
    fill,
)
from daimon.testing.demo.seeding import COPY_GUILD, PREFIX_ENV, WORKSPACES, discord_id
from daimon.testing.discord_standin.app import ControlOut
from daimon.testing.world import WORLD
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from mcp.types import TextContent
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = ["AGENT", "OPERATOR_SETTINGS", "CallFailed", "CopyStack", "Stack", "converse", "main"]

AGENT = "agt_demo"
"""The agent the conversation's turns are answered by."""
_DEFAULT_URL = "http://127.0.0.1:8765/mcp"
#: The settings an operator's command gets from the driver's environment, and nothing else:
#: never a bot token, and no `.env` (it runs in an empty folder).
OPERATOR_SETTINGS: Final = (
    "DAIMON_DATABASE__URL",
    "DAIMON_DATA_STORE__URL",
    "DAIMON_CRYPTO__KEYS",
    "DAIMON_FEATURES__DEMO_WORKSPACE",
    PREFIX_ENV,
)
#: The longest an operator's command may run.
_OPERATOR_S = 120.0
#: Tools a model calls by name; it reaches every other tool through `call_tool`.
_LISTED = frozenset({"search_tools", "call_tool"})


class CallFailed(DaimonError, AssertionError):
    """A step's outcome broke what the script says of it, or the script names a place, a
    person or a part of the stack the demo does not have."""

    code: Literal["demo_call_failed"] = "demo_call_failed"


@dataclass(frozen=True, slots=True)
class CopyStack:
    """What a proof reaches beyond the server: the store as its login, the stand-in, and the
    copy worker's control."""

    store_url: str
    standin_url: str
    worker: WorkerControl


@dataclass(frozen=True, slots=True)
class Stack:
    """The booted stack as the driver reaches it."""

    database_url: str
    secret: str
    mcp_url: str
    copy: CopyStack | None = None
    env: Mapping[str, str] = field(default_factory=dict[str, str])
    """The stack's settings, for an operator's command (`OPERATOR_SETTINGS`)."""


def _place(turn: Turn) -> tuple[str, str]:
    """A turn's channel and thread: the person's own direct chat, or a room of the world by
    name, and the thread it names, or the channel again when it names none."""
    if turn.place == OWN_DM:
        found = WORKSPACES[turn.workspace].direct_chats.get(turn.person)
    else:
        room = next((k for k, r in WORLD.rooms.items() if r.name == turn.place), None)
        found = None if room is None else room.rsplit(":", 1)[1]
    if found is None:
        raise CallFailed(f"{turn.person} in {turn.place}: the demo has no such place")
    channel, _, thread = found.partition("/")
    return channel, turn.thread or thread or channel


async def _account(
    sessions: async_sessionmaker[AsyncSession], tenant_id: TenantId, person: str
) -> AccountId:
    async with sessions() as session:
        principal = await find_platform_principal(
            session, tenant_id=tenant_id, platform="discord", external_id=discord_id(person)
        )
    if principal is None:
        raise CallFailed(f"{person} has no account in the demo's workspace: run the seed first")
    return AccountId(principal.account_id)


def _checked(
    step: Call | Operator | Standin, where: str, answer: str, saved: dict[str, str]
) -> None:
    """Raise ``CallFailed`` when ``answer`` breaks the step's checks; keep what it saves."""
    has, lacks, save = step.has, step.lacks, step.save
    for words in has:
        if words not in answer:
            raise CallFailed(f"{where}: expected {words!r} in:\n{answer}")
    for words in lacks:
        if words in answer:
            raise CallFailed(f"{where}: {words!r} must not be in:\n{answer}")
    times: Mapping[str, int] = step.times if isinstance(step, Call) else {}
    for words, count in times.items():
        if (seen := answer.count(words)) != count:
            raise CallFailed(f"{where}: {words!r} {seen} times, not {count}, in:\n{answer}")
    if isinstance(step, Call) and step.equals is not None and answer != step.equals:
        raise CallFailed(f"{where}: expected exactly:\n{step.equals}\nnot:\n{answer}")
    for name, pattern in save.items():
        found = re.search(pattern, answer)
        if found is None:
            raise CallFailed(f"{where}: nothing to save as {name!r} in:\n{answer}")
        saved[name] = found[1]


async def _call(client: Client[StreamableHttpTransport], call: Call) -> tuple[str, bool]:
    """The answer's text, and whether the server refused the call."""
    given = dict(call.args)
    if call.tool in _LISTED:
        result = await client.call_tool(call.tool, given, raise_on_error=False)
    else:
        proxied = {"name": call.tool, "arguments": given}
        result = await client.call_tool("call_tool", proxied, raise_on_error=False)
    answer = "\n".join(b.text for b in result.content if isinstance(b, TextContent))
    return answer, result.is_error


async def _turn(
    sessions: async_sessionmaker[AsyncSession], turn: Turn, stack: Stack, saved: dict[str, str]
) -> list[str]:
    guild = WORKSPACES[turn.workspace].guild
    tenant_id = TenantId(derive_tenant_uuid(platform="discord", workspace_id=guild))
    account_id = await _account(sessions, tenant_id, turn.person)
    channel, thread = _place(turn)
    chat_session = f"demo-{uuid.uuid4()}"
    at = turn.place + (f" thread {turn.thread}" if turn.thread else "")
    lines: list[str] = []
    async with turn_origin(
        sessions, tenant_id=tenant_id, account_id=account_id, platform="discord",
        parent_channel_id=channel, thread_id=thread, public_thread=turn.public_thread,
        responder_ma_agent_id=AGENT, responder_name="daimon", role=Role.USER,
        chat_session_id=chat_session, sender_foreign=False, shared_channel=False,
        # No adapter admitted this turn: the driver stands in for the person who asked.
        started_by="person",
    ):  # fmt: skip
        async with sessions.begin() as session:
            token, _, _ = await mint_chat_mcp_token(
                session,
                account_id=account_id,
                agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=AGENT),
                secret=stack.secret.encode(),
                now=dt.datetime.now(dt.UTC),
                chat_session_id=chat_session,
            )
        async with Client(StreamableHttpTransport(stack.mcp_url, auth=token)) as client:
            for scripted in turn.calls:
                call = scripted.filled(saved)
                answer, refused = await _call(client, call)
                said = ", ".join(f"{name}={value!r}" for name, value in call.args.items())
                where = f"{turn.person} in {at} ({turn.workspace}): {call.tool}({said})"
                if refused != (call.refused is not None):
                    verdict = "refused" if refused else "answered"
                    raise CallFailed(f"{where}: the server {verdict}: {answer}")
                if refused and answer != call.refused:
                    raise CallFailed(f"{where}: refused, not with {call.refused!r}: {answer}")
                _checked(call, where, answer, saved)
                lines.append(f"ok  {where}")
    return lines


def _operator_env(settings: Mapping[str, str]) -> dict[str, str]:
    """The stack's settings an operator's command may have, and where to find programs."""
    kept = {name: settings[name] for name in OPERATOR_SETTINGS if name in settings}
    return {**kept, "PATH": os.environ.get("PATH", ""), "HOME": os.environ.get("HOME", "")}


async def _operator(step: Operator, stack: Stack, saved: dict[str, str]) -> str:
    """Run the operator's command, with the stack's settings only, in an empty folder."""
    places = (
        {}
        if stack.copy is None
        else {"store": stack.copy.store_url, "standin": stack.copy.standin_url}
    )
    bin_dir = Path(sys.executable).parent
    program = {"daimon": str(bin_dir / "daimon"), "python": sys.executable}
    argv = [fill(arg, saved).format_map(places) for arg in step.run]
    argv[0] = program.get(argv[0], argv[0])
    where = f"operator: {' '.join(step.run)}"
    with tempfile.TemporaryDirectory() as empty:
        done = await asyncio.create_subprocess_exec(
            *argv, cwd=empty, env=_operator_env(stack.env),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
        )  # fmt: skip
        try:
            out, _ = await asyncio.wait_for(done.communicate(), _OPERATOR_S)
        except TimeoutError:
            done.kill()
            _ = await done.wait()
            raise CallFailed(f"{where}: still running after {_OPERATOR_S:.0f} seconds") from None
    answer = out.decode()
    if done.returncode != step.exit:
        raise CallFailed(f"{where}: exited {done.returncode}, not {step.exit}:\n{answer}")
    _checked(step, where, answer, saved)
    return f"ok  {where}"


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
    _checked(step, where, answer, saved)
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


async def _step(
    step: Step,
    sessions: async_sessionmaker[AsyncSession],
    stack: Stack,
    side: CopySide | None,
    saved: dict[str, str],
) -> list[str]:
    match step:
        case Turn():
            return await _turn(sessions, step, stack, saved)
        case Absent():
            return [line for t in step.turns() for line in await _turn(sessions, t, stack, saved)]
        case Operator():
            return [await _operator(step, stack, saved)]
        case _ if side is None:
            raise CallFailed(f"this stack copies no Discord server: {type(step).__name__}")
        case Standin():
            return [await _standin(step, side, saved)]
        case CopyRun():
            return [await _copy_run(step, side)]
        case Stored():
            return [await _stored(step, side)]
        case Directory():
            return [await _directory(step, side)]
        case Gateway():
            await side.gateway(step.event, step.payloads(saved), step.limit)
            return [f"ok  gateway: {step.event} x{len(step.data)}"]


async def converse(scripts: Sequence[Script], stack: Stack) -> list[str]:
    """Run every step of each script in order; one line per step or call that held. Raises
    ``CallFailed`` on the first that does not."""
    engine = build_engine(stack.database_url)
    sessions = build_session_factory(engine)
    saved: dict[str, str] = {}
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
            for script in scripts:
                for step in script.steps:
                    lines += await _step(step, sessions, stack, side, saved)
    finally:
        await engine.dispose()
    return lines


def _host_stack(env: Mapping[str, str]) -> Stack:
    """`compose.demo.yml`'s stack from the host: its throwaway settings, on 127.0.0.1."""
    pg = f"127.0.0.1:{env.get('DEMO_PG_PORT', '55801')}"
    settings = {
        "DAIMON_DATABASE__URL": f"postgresql+asyncpg://daimon:demo-owner-pass@{pg}/daimon",
        "DAIMON_DATA_STORE__URL": f"postgresql+asyncpg://daimon_app_login:demo-app-pass@{pg}/daimon",
        "DAIMON_CRYPTO__KEYS": "ZGVtby1vbmx5LWtleS1kZW1vLW9ubHkta2V5LTAxMjM=",
        "DAIMON_FEATURES__DEMO_WORKSPACE": "on",
    }
    copy = CopyStack(
        settings["DAIMON_DATA_STORE__URL"],
        f"http://127.0.0.1:{env.get('DEMO_STANDIN_PORT', '8780')}",
        ComposeWorker(env.get("DAIMON_DEMO__COMPOSE_FILE", "compose.demo.yml")),
    )
    return Stack(
        settings["DAIMON_DATABASE__URL"],
        "demo-only-secret-demo-only-secret-0123",
        f"http://127.0.0.1:{env.get('DEMO_MCP_PORT', '8765')}/mcp",
        copy,
        settings,
    )


def main(command: Literal["converse", "prove"], env: Mapping[str, str] = os.environ) -> int:
    if command == "prove":
        stack = _host_stack(env)
        scripts = [Script.load(PROOF_SCRIPT), Script.load()]
    else:
        stack = Stack(
            env["DAIMON_DATABASE__URL"],
            env["DAIMON_MCP__JWT_SECRET"],
            env.get("DAIMON_DEMO__MCP_URL", _DEFAULT_URL),
        )
        scripts = [Script.load(Path(env.get("DAIMON_DEMO__SCRIPT", str(DEFAULT_SCRIPT))))]
    try:
        lines = asyncio.run(converse(scripts, stack))
    except (CallFailed, CopySideFailed) as failed:
        print(f"FAILED  {failed}", file=sys.stderr)
        return 1
    print("\n".join(lines))
    print(f"{len(lines)} steps and calls held")
    return 0
