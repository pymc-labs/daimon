"""Turn context, workspace tools, and mounted Agent Skills."""

from __future__ import annotations

import asyncio
import json
import math
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from contextvars import ContextVar
from dataclasses import dataclass, field
from itertools import takewhile
from pathlib import Path
from typing import Literal, cast
from uuid import uuid4

from mux.drivers.selfhosted.wire import (
    TURN_SKILLS_MAX_BYTES,
    ActionRequest,
    EventType,
    InlineSkill,
    Limits,
    Part,
    TurnRequest,
)
from pydantic import JsonValue

from .credentials import redact
from .errors import HarnessError, ToolErrorResult
from .file_exec import FAILED, SEARCH_TIMEOUT, SEARCHES
from .isolation import can_switch_uid, tool_identity
from .journal import Parked, identifier

CLEANUP_WAIT_TIMEOUT = 2.0
COMMAND_S = 300  # how long one command may run when the turn does not say
VERIFY_WAIT_TIMEOUT = 9.0
DISK_MB = 10240  # a conversation's files when HARNESS_DISK_MB is unset
DISK_CHECK_S = 1.0  # command time between two counts of a conversation's files
DISK_COUNT_TIMEOUT = 120.0
FILE_MAX = 256 * 1024 * 1024  # the largest file a command writes
DISK_RESERVE = 1 << 30  # free disk below which a command that writes is stopped
DISK_WRITE_MIN = 1 << 20  # what a command writes in a second, under the reserve, to be stopped
# Shared scratch folders of the image: a single-session container lets tools write them.
SCRATCH = (Path("/tmp"), Path("/var/tmp"), Path("/run/lock"))
_uid_locks: dict[int, threading.Lock] = {}
_uid_locks_guard = threading.Lock()

Emit = Callable[[EventType, dict[str, JsonValue]], Awaitable[None]]
# The thread an event belongs to; None is the main thread. The supervisor's sink reads it.
current_thread: ContextVar[str | None] = ContextVar("current_thread", default=None)


def command_limits(limits: Limits, cpus: int) -> tuple[float, int]:
    """One command's wall-clock seconds and each of its processes' CPU seconds.

    A process busy on every CPU for the whole time still reaches the wall-clock stop first:
    the CPU limit adds a second for its start."""
    seconds = min(limits.command_s or COMMAND_S, limits.deadline_s)
    return seconds, (math.ceil(seconds) + 1) * cpus


def disk_limit(environ: Mapping[str, str] = os.environ) -> int:
    """`HARNESS_DISK_MB` in bytes: the most a conversation's files may take on disk."""
    value = environ.get("HARNESS_DISK_MB") or str(DISK_MB)
    if not value.isdecimal() or int(value) == 0:
        raise RuntimeError("HARNESS_DISK_MB must be a positive whole number")
    return int(value) << 20


def disk_note(used: float, limit: int) -> str:
    """What the model reads when a conversation's files are at or over their limit."""
    if math.isinf(used):
        return (
            "This conversation's files could not be counted (too many files, or folders "
            "nested too deep), so commands can read and delete files but not write them. "
            "Delete files or folders you do not need; writing works again once they are counted."
        )
    return (
        f"This conversation's files use {used / 2**20:,.0f} MiB of its {limit >> 20:,} MiB "
        "limit, so commands can read and delete files but not write them. "
        "Delete files to continue."
    )


def written_since(wrote: int, before: int | None) -> int:
    """What a process wrote since the last reading, all of it for a new one. One unread twice
    running (it made itself non-dumpable) counts as writing; once, as not, as a process is
    unreadable for a moment as it starts."""
    if wrote < 0:
        return DISK_WRITE_MIN + 1 if before is not None and before < 0 else 0
    return 0 if before is not None and before < 0 else max(0, wrote - (before or 0))


def disk_full_note(free: int) -> str:
    """What the model reads when its command wrote while the disk was almost full."""
    return (
        f"The disk has {free / 2**20:,.0f} MiB free, under the {DISK_RESERVE >> 20:,} MiB "
        "kept free, so commands stop while they, or processes left running in the background, "
        "write. Delete files you do not need to continue."
    )


def file_refusal(stdout: str | bytes) -> ToolErrorResult:
    """A failed file operation as the model reads it: `file_exec`'s fixed reason."""
    reason: object = None
    with suppress(ValueError, AttributeError):
        reason = json.loads(stdout).get("error")
    return ToolErrorResult(reason if isinstance(reason, str) else FAILED)


def tool_env() -> dict[str, str]:
    """Variables every tool-identity process gets, a clone included: in a pool container the
    egress proxy, its only way out; in an eval pod the agent's own environment."""
    return json.loads(os.environ.get("HARNESS_TOOL_ENV", "{}"))


async def discard_event(kind: EventType, data: dict[str, JsonValue]) -> None:
    """No-op event sink for standalone workspace probes."""


async def discard_input(input_id: str) -> None:
    """No-op delivery sink for contexts that take no steer inputs."""


async def discard_park(history: list[JsonValue], parked: Parked) -> None:
    """No-op park sink for contexts whose approvals never outlive the process."""


async def discard_name(request_id: str, generation_id: str) -> None:
    """No-op sink for contexts that keep no generation ids."""


def thread_emit(emit: Emit, thread_id: str | None) -> Emit:
    """`emit` for one thread (None: the main one): its events, and the relay's usage through
    it, carry `thread_id`."""

    async def scoped(kind: EventType, data: dict[str, JsonValue]) -> None:
        token = current_thread.set(thread_id)
        try:
            await emit(kind, data)
        finally:
            current_thread.reset(token)

    return scoped


@dataclass(frozen=True)
class PendingInput:
    """A steer input the supervisor queued; file parts are already a saved-path note."""

    input_id: str
    parts: list[Part]


def host_output(value: JsonValue) -> tuple[JsonValue, bool]:
    """A host tool's result as the model reads it: its text, and whether the call failed."""
    if isinstance(value, dict) and isinstance(content := value.get("content"), list):
        text = "".join(str(part.get("text", "")) for part in content if isinstance(part, dict))
        return text, value.get("is_error") is True
    return value, False


@dataclass(frozen=True)
class Video:
    """A clip bound to a turn, shown to its model with the message that holds its marker."""

    media_type: str
    data_b64: str
    size: int  # decoded bytes


SKILLS_HEADER = "Skills: before you use one, read its SKILL.md at the path given."
SKILL_DESCRIPTION_MAX = 1024  # the longest description the Agent Skills format allows


def skill_description(text: str) -> str:
    """What the prompt says of a skill: its front matter `description` (a folded or literal
    block too), else its first line of prose, bounded; never the body."""
    lines = text.splitlines()
    if lines[:1] == ["---"] and "---" in lines[1:]:
        end = lines.index("---", 1)
        front, lines = lines[1:end], lines[end + 1 :]
        for at, line in enumerate(front):
            if line.startswith("description:"):
                value = line.removeprefix("description:").strip()
                if value[:1] in (">", "|"):
                    block = takewhile(lambda rest: rest[:1] in (" ", "\t"), front[at + 1 :])
                    value = " ".join(rest.strip() for rest in block)
                if value := value.strip("\"'").strip():
                    return value[:SKILL_DESCRIPTION_MAX]
    prose = (line.strip() for line in lines if line.strip() and not line.startswith("#"))
    return next(prose, "")[:SKILL_DESCRIPTION_MAX]


@dataclass
class TurnContext:
    request: TurnRequest
    home: Path
    emit: Emit
    pending: dict[str, asyncio.Future[ActionRequest]] = field(
        default_factory=dict[str, asyncio.Future[ActionRequest]]
    )
    decisions: dict[str, ActionRequest] = field(default_factory=dict[str, ActionRequest])
    tool_calls: int = 0
    failed_calls: set[str] = field(default_factory=set[str], repr=False)
    unavailable: list[str] = field(default_factory=list[str])
    """The connectors that gave no tools for this turn."""
    credentials: dict[str, str] = field(default_factory=dict[str, str], repr=False)

    credential_bindings: dict[str, str] | None = None
    tool_uid: int = 10001
    state_dir: Path | None = None
    model_input: list[JsonValue] = field(default_factory=list[JsonValue], repr=False)
    process_groups: set[int] = field(default_factory=set[int], repr=False)
    workers: set[asyncio.Task[JsonValue]] = field(
        default_factory=set[asyncio.Task[JsonValue]], repr=False
    )
    spawns: set[asyncio.Task[asyncio.subprocess.Process]] = field(
        default_factory=set[asyncio.Task[asyncio.subprocess.Process]], repr=False
    )
    stopping: bool = False
    verifiers: set[asyncio.Task[None]] = field(default_factory=set[asyncio.Task[None]], repr=False)
    # Steer inputs for a loop that takes them mid-turn; `deliver` records one the model got.
    inputs: asyncio.Queue[PendingInput] = field(
        default_factory=asyncio.Queue[PendingInput], repr=False
    )
    deliver: Callable[[str], Awaitable[None]] = discard_input
    steered: bool = False  # the model got a steer input
    # Approvals that outlive the process: the loop's `on_ask(action_id, call_id)` parks one
    # through `park` and says whether it did; `resume` holds decisions taken after a restart.
    park: Callable[[list[JsonValue], Parked], Awaitable[None]] = discard_park
    on_ask: Callable[[str, str], Awaitable[bool]] | None = None
    resume: dict[str, ActionRequest] = field(default_factory=dict[str, ActionRequest])
    # Keeps a model request's generation id as soon as its answer names it (`relay.forward`).
    named: Callable[[str, str], Awaitable[None]] = discard_name
    resumed: Parked | None = None  # the parked call a continued turn runs first
    parked_call: str | None = None  # the parked call awaiting its decision
    suspended: str | None = None  # the parked call a shutdown stopped: it stays unanswered
    # The conversation's files: bytes at the last count (inf: they could not be counted), the
    # running count, when it started (loop time), and command seconds since then.
    disk_used: float | None = None
    disk_count: asyncio.Task[float] | None = field(default=None, repr=False)
    disk_counted_at: float = 0.0
    disk_unmeasured: float = 0.0
    # The model's output limit cut the turn's answer short: the turn fails once its history,
    # with what the model wrote, is saved.
    cut_short: bool = False
    # Clips the model watches this turn, by the marker their message holds: never journaled.
    videos: dict[str, Video] = field(default_factory=dict[str, Video], repr=False)

    async def verify_processes(self) -> None:
        # Shield the actual thread future: timeout/cancellation is not evidence
        # that the thread stopped signalling this UID.
        task = asyncio.create_task(asyncio.to_thread(self.stop_processes))
        self.verifiers.add(task)
        task.add_done_callback(self.verifiers.discard)
        task.add_done_callback(lambda done: None if done.cancelled() else done.exception())
        await asyncio.wait_for(asyncio.shield(task), timeout=VERIFY_WAIT_TIMEOUT)

    async def join_verifiers(self) -> None:
        while self.verifiers:
            # Not gather: on finished tasks it never yields, so their removal never runs.
            # A cancelled wait leaves the verifiers running.
            await asyncio.wait(self.verifiers)

    def __post_init__(self) -> None:
        tool_identity(self.home, self.tool_uid)

    def permission(self, name: str) -> Literal["auto", "ask", "deny"]:
        exact = self.request.tool_policy.get(name)
        if exact is None and name in {"glob", "grep"}:
            exact = self.request.tool_policy.get("read")  # Search follows read unless named.
        if exact is not None:
            return exact
        if "/" in name:
            return self.request.tool_policy.get(name.split("/", 1)[0] + "/*", "auto")
        return "auto"

    async def tool(
        self,
        call_id: str,
        name: str,
        arguments: dict[str, JsonValue],
        execute: Callable[[], Awaitable[JsonValue]],
        *,
        mcp: bool = False,
        host: bool = False,
    ) -> JsonValue:
        """Own SDK tool workers even if the SDK abandons its invocation task.

        A `host` tool never executes here: the host's `result` decision is its output."""
        if self.stopping:
            raise HarnessError("turn_stopped", "Turn no longer accepts tools")
        worker = asyncio.create_task(
            self._tool(call_id, name, arguments, execute, mcp=mcp, host=host)
        )
        self.workers.add(worker)

        def finished(task: asyncio.Task[JsonValue]) -> None:
            self.workers.discard(task)
            if not task.cancelled():
                task.exception()  # Retrieve failures even if the SDK abandoned its caller.

        worker.add_done_callback(finished)
        return await worker

    async def stop_workers(self) -> None:
        """Drain workers before publishing a terminal event or reusing a session."""
        self.stopping = True
        if self.disk_count is not None:
            self.disk_count.cancel()  # its helper is killed; a later turn counts afresh
        if self.spawns:
            _, spawning = await asyncio.wait(self.spawns, timeout=CLEANUP_WAIT_TIMEOUT)
            if spawning:
                raise HarnessError(
                    "workers_active", "Tool spawn incomplete; session remains sealed"
                )
        workers = set(self.workers)
        for worker in workers:
            worker.cancel()
        pending: set[asyncio.Task[JsonValue]]
        if workers:
            _, pending = await asyncio.wait(workers, timeout=CLEANUP_WAIT_TIMEOUT)
        else:
            pending = set()
        await self.verify_processes()
        if pending:
            _, pending = await asyncio.wait(pending, timeout=5)
        if pending:
            # Do not journal turn_ended: the durable active claim blocks reuse.
            raise HarnessError(
                "workers_active", "Tool cleanup did not finish; session remains sealed"
            )
        if workers:
            await asyncio.gather(*workers, return_exceptions=True)

    async def _tool(
        self,
        call_id: str,
        name: str,
        arguments: dict[str, JsonValue],
        execute: Callable[[], Awaitable[JsonValue]],
        *,
        mcp: bool,
        host: bool,
    ) -> JsonValue:
        """Observe and authorize tools before any side effect, including MCP calls.

        A call resumed after a restart was counted, observed and asked before it; it continues
        at its recorded decision."""
        resumed = self.resume.pop(call_id, None)
        if resumed is None:
            self.tool_calls += 1
        result_sent = False

        async def result(output: JsonValue, is_error: bool = False) -> JsonValue:
            nonlocal result_sent
            result_sent = True
            if is_error:
                self.failed_calls.add(call_id)
            output = redact(output, self.credentials)
            await self.emit(
                "tool_result", {"call_id": call_id, "output": output, "is_error": is_error}
            )
            return output

        if resumed is None:
            await self.emit(
                "tool_use",
                {
                    "call_id": call_id,
                    "name": name,
                    "input": arguments,
                    "executor": "host" if host else "mcp" if mcp else "agent",
                },
            )
            if self.tool_calls > self.request.limits.max_tool_calls:
                await result("Maximum tool calls exceeded", True)
                raise HarnessError("tool_limit", "Maximum tool calls exceeded")
            if self.permission(name) == "deny":
                return await result("Tool execution denied by policy", True)
        try:
            decision = resumed
            if decision is None and (host or self.permission(name) == "ask"):
                decision = await self.ask(call_id, name, arguments, host)
            if decision is not None:
                if decision.decision == "result" and host:
                    return await result(*host_output(decision.result))
                if decision.decision == "result":
                    return await result(decision.result)
                if host or decision.decision == "deny":
                    return await result(decision.message or "Tool execution denied", True)
            output = await execute()
        except asyncio.CancelledError:
            if not result_sent and call_id != self.suspended:
                await result("Tool interrupted; side effects may have occurred", True)
            raise
        except ToolErrorResult as exc:
            return await result(exc.output, True)
        except Exception as exc:
            return await result(f"Tool failed: {type(exc).__name__}", True)
        return await result(output)

    async def ask(
        self, call_id: str, name: str, arguments: dict[str, JsonValue], host: bool
    ) -> ActionRequest:
        """Announce the call with `requires_action` and wait for its decision; a loop that can
        park parks it first, so the wait survives a restart."""
        action_id = str(uuid4())
        future: asyncio.Future[ActionRequest] = asyncio.get_running_loop().create_future()
        self.pending[action_id] = future
        try:
            if self.on_ask is not None and await self.on_ask(action_id, call_id):
                self.parked_call = call_id
            await self.emit(
                "requires_action",
                {
                    "action_id": action_id,
                    "kind": "function_result" if host else "tool_confirmation",
                    "call_id": call_id,
                    "name": name,
                    "input": arguments,
                },
            )
            return await future
        finally:
            self.pending.pop(action_id, None)
            if self.parked_call == call_id:
                self.parked_call = None

    def suspend(self) -> None:
        """Before a shutdown cancels the turn: a turn parked on its approval stays waiting."""
        self.suspended = self.parked_call

    @property
    def work(self) -> Path:
        path = self.home / "work"
        path.mkdir(parents=True, exist_ok=True)
        return path

    def path(self, name: str) -> Path:
        path = (self.work / name).resolve()
        if not path.is_relative_to(self.work.resolve()):
            raise ValueError("path is outside workspace")
        return path

    def count_disk(self) -> asyncio.Task[float]:
        """The running count of the conversation's files, or a new one."""
        if self.disk_count is None or self.disk_count.done():
            self.disk_count = asyncio.create_task(self._count_disk())
            self.disk_counted_at = asyncio.get_running_loop().time()
            self.disk_unmeasured = 0.0
        return self.disk_count

    async def disk_usage(self, limit: int) -> float:
        """The conversation's files in bytes, by the last count. Commands running for
        `DISK_CHECK_S` since it began start a recount, as does any command when it left no room
        for a whole file. Only a first count, or one that may give that room back, is waited
        for: after a count that failed, commands run on, writing nothing, with `disk_note`."""
        used = self.disk_used
        short = used is not None and limit - used < FILE_MAX
        if used is None or self.disk_unmeasured >= DISK_CHECK_S or (short and self.disk_unmeasured):
            counting = self.count_disk()
            if used is None or (short and not math.isinf(used)):
                used = await asyncio.shield(counting)
        return used

    def disk_free(self) -> list[int]:
        """The free space of each filesystem the conversation's tools write to; 0 if unread."""
        free: list[int] = []
        for root in (self.home, *SCRATCH):
            try:
                stat = os.statvfs(root)
            except OSError:
                stat = None
            free.append(stat.f_bavail * stat.f_frsize if stat else 0)
        return free

    async def _count_disk(self) -> float:
        """The conversation's files in bytes; inf when they could not be counted in time."""
        roots = [self.home / "work", self.home / "tmp"]
        switched = tool_identity(self.home, self.tool_uid)[0] is not None
        if switched and os.environ.get("HARNESS_SESSION_MODE", "single") == "single":
            roots.extend(SCRATCH)  # multi-session startup refuses them writable
        counted = await self._disk_exec(*map(str, roots))
        self.disk_used = float(counted) if counted and counted.strip().isdecimal() else math.inf
        return self.disk_used

    async def disk_written(self) -> dict[int, tuple[int, int]] | None:
        """What each live process of the conversation wrote: its session and bytes, by pid;
        bytes below 0 for one whose writes cannot be read."""
        found = await self._disk_exec("--written", str(self.work))
        if found is None:
            return None
        rows = (map(int, line.split()) for line in found.splitlines())
        return {pid: (session, wrote) for pid, session, wrote in rows}

    async def _disk_exec(self, *args: str) -> str | None:
        """Run `disk_exec.py` with the tool's file access and its own signal identity: what it
        prints, or None when it fails or takes over `DISK_COUNT_TIMEOUT`."""
        uid, gid, groups = tool_identity(self.home, self.tool_uid)
        try:
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                "-I",
                "-m",
                "daimon_harness.disk_exec",
                str(os.getuid() if uid is None else uid),
                "0" if uid is None else "1",
                *args,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                user=None if uid is None else 0,
                group=None if gid is None else 0,
                extra_groups=groups,
                env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"},
            )
        except OSError:
            return None
        try:
            async with asyncio.timeout(DISK_COUNT_TIMEOUT):
                output, _ = await process.communicate()
            return output.decode() if process.returncode == 0 else None
        except TimeoutError:
            return None
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()

    async def watch_disk(self, start: float, limit: int, session: int) -> str:
        """Watch while a command runs in `session`; return why it stops: the conversation's
        files over `limit` and grown since `start`, or the disk under `DISK_RESERVE` free and
        filling as the command, or a process of the conversation no command holds, writes."""
        watches = [
            asyncio.create_task(self.watch_count(start, limit)),
            asyncio.create_task(self.watch_free(session)),
        ]
        try:
            done, _ = await asyncio.wait(watches, return_when=asyncio.FIRST_COMPLETED)
            return done.pop().result()
        finally:
            for watch in watches:
                watch.cancel()

    async def watch_count(self, start: float, limit: int) -> str:
        """Count, pausing at least as long as a count takes."""
        loop, pause = asyncio.get_running_loop(), DISK_CHECK_S
        while True:
            await asyncio.sleep(pause)
            began = loop.time()
            used = await asyncio.shield(self.count_disk())
            if used > limit and used > start:
                return disk_note(used, limit)
            pause = max(DISK_CHECK_S, loop.time() - began)

    async def watch_free(self, session: int) -> str:
        """Read free space each second: it sees files the count cannot, such as deleted ones a
        command still holds open. Under the reserve, a second in which free space fell and the
        conversation's processes wrote over `DISK_WRITE_MIN` stops the command when they are
        its own, or in no running command's session (one that started its own), which no one
        command can be told from. A process whose writes cannot be read (it made itself
        non-dumpable) counts as writing, for every command of the conversation, once unread
        twice running. A command that only reads runs on, whoever else fills the disk."""
        before, seen = self.disk_free(), None
        while True:
            await asyncio.sleep(DISK_CHECK_S)
            free = self.disk_free()
            pairs, before = list(zip(before, free, strict=True)), free
            if not any(0 < now < DISK_RESERVE for _, now in pairs):  # 0: unread
                seen = None  # counted again from the next second under the reserve
                continue
            found = await self.disk_written()
            filling = [now for was, now in pairs if 0 < now < min(was, DISK_RESERVE)]
            if filling and found is not None and seen is not None:
                grew = sum(
                    written_since(wrote, seen[pid][1] if pid in seen else None)
                    for pid, (group, wrote) in found.items()
                    if wrote < 0 or group == session or group not in self.process_groups
                )
                if grew > DISK_WRITE_MIN:
                    return disk_full_note(min(filling))
            seen = found

    async def bash(self, command: str) -> str:
        uid, gid, groups = tool_identity(self.home, self.tool_uid)
        seconds, cpu = command_limits(self.request.limits, os.cpu_count() or 1)
        limit = disk_limit()
        start = await self.disk_usage(limit)
        # A file grows to the limit at most; over it, a command can read and delete only.
        writable = int(min(FILE_MAX, max(0, limit - start)))
        spawn = asyncio.create_task(
            asyncio.create_subprocess_exec(
                sys.executable,
                "-I",
                str(Path(__file__).with_name("sandbox_exec.py")),
                str(cpu),
                str(4 * 1024 * 1024 * 1024),
                "1024" if uid is not None else "16384",
                str(writable),
                command,
                user=uid,
                group=gid,
                extra_groups=groups,
                cwd=self.home,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
                start_new_session=True,
                # Model and harness credentials must not be visible in child processes.
                # An eval pod passes the agent's own environment (case vars, CA, clock).
                env={
                    **tool_env(),
                    "HOME": str(self.work),
                    "TMPDIR": str(self.home / "tmp"),
                    "PYTHONUSERBASE": str(self.work / ".local"),
                    "PATH": f"{self.work}/.local/bin:{os.environ.get('PATH', '/usr/bin:/bin')}",
                    "LANG": "C.UTF-8",
                },
            )
        )
        self.spawns.add(spawn)
        spawn.add_done_callback(self.spawns.discard)
        process: asyncio.subprocess.Process | None = None
        reader: asyncio.Task[None] | None = None
        tail = bytearray()
        truncated = timed_out = False

        async def drain() -> None:
            nonlocal truncated
            assert process is not None and process.stdout is not None
            while chunk := await process.stdout.read(65_536):
                tail.extend(chunk)
                if len(tail) > 262_144:
                    truncated = True
                    del tail[:-262_144]

        async def cleanup() -> None:
            # Creation may already have launched children when cancellation is
            # delivered. Resolve the shielded spawn before killing the tool UID.
            child = await asyncio.wait_for(asyncio.shield(spawn), timeout=CLEANUP_WAIT_TIMEOUT)
            self.process_groups.add(child.pid)
            try:
                await self.verify_processes()
            finally:
                transport = cast(
                    asyncio.SubprocessTransport,
                    getattr(cast(object, child), "_transport"),  # noqa: B009 - absent from typeshed
                )
                try:
                    if reader is not None:
                        async with asyncio.timeout(CLEANUP_WAIT_TIMEOUT):
                            await reader
                except TimeoutError:
                    pass
                finally:
                    transport.close()
                    if reader is not None:
                        reader.cancel()
                        with suppress(asyncio.CancelledError, TimeoutError):
                            await asyncio.wait_for(
                                asyncio.shield(reader), timeout=CLEANUP_WAIT_TIMEOUT
                            )
                    with suppress(TimeoutError):
                        await asyncio.wait_for(child.communicate(), timeout=CLEANUP_WAIT_TIMEOUT)
                    self.process_groups.discard(child.pid)

        watch: asyncio.Task[str] | None = None
        began = asyncio.get_running_loop().time()
        stopped: str | None = None
        try:
            child = await asyncio.shield(spawn)
            process = child
            self.process_groups.add(child.pid)
            # The command's own processes share its session: their writes are what stops it.
            watch = asyncio.create_task(self.watch_disk(start, limit, child.pid))
            watch.add_done_callback(lambda done: None if done.cancelled() else done.exception())
            reader = asyncio.create_task(drain())
            try:
                async with asyncio.timeout(seconds):
                    # Process.wait() can also wait for inherited stdout pipes. The
                    # return code is set at SIGCHLD independently of pipe closure.
                    while child.returncode is None and not watch.done():
                        await asyncio.sleep(0.01)
            except TimeoutError:
                timed_out = True
            if watch.done():
                stopped = watch.result()
        finally:
            if watch is not None:
                watch.cancel()
            # Only what ran after the latest count began can be missing from it.
            loop_time = asyncio.get_running_loop().time()
            self.disk_unmeasured += loop_time - max(began, self.disk_counted_at)
            finalization = asyncio.create_task(cleanup())
            interrupted = False
            while not finalization.done():
                try:
                    await asyncio.shield(finalization)
                except asyncio.CancelledError:
                    interrupted = True
            await finalization
            if interrupted:
                raise asyncio.CancelledError
        assert process is not None
        marker = "[output truncated]\n" if truncated else ""
        output = f"{marker}{tail.decode(errors='replace')}"
        if stopped is not None:
            raise ToolErrorResult(f"The command was stopped. {stopped}\n{output}")
        note = f"{disk_note(start, limit)}\n" if start >= limit else ""
        if timed_out:
            raise ToolErrorResult(f"timed out after {seconds:g} s and was stopped\n{note}{output}")
        return f"{note}exit_code={process.returncode}\n{output}"

    def stop_processes(self) -> None:
        # Timed-out to_thread callers may still own a verifier. Serialize the
        # actual thread operation, not just its cancellable async caller.
        with _uid_locks_guard:
            lock = _uid_locks.setdefault(self.tool_uid, threading.Lock())
        if not lock.acquire(timeout=4):
            raise TimeoutError("tool UID cleanup busy")
        try:
            self._stop_processes()
        finally:
            lock.release()

    def _stop_processes(self) -> None:
        if can_switch_uid():
            # Trusted bootstrap drops all root UIDs/caps before broadcasting as
            # the session's real UID; protected effective UID prevents ptrace.
            # kill(-1) excludes the caller and reaches setsid descendants.
            subprocess.run(
                [
                    sys.executable,
                    "-I",
                    str(Path(__file__).with_name("kill_uid.py")),
                    str(self.tool_uid),
                ],
                user=0,
                group=0,
                extra_groups=[],
                env={},
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=4,
                check=True,
            )
        else:
            for pid in self.process_groups:
                with suppress(ProcessLookupError):
                    os.killpg(pid, signal.SIGKILL)

    async def async_file_operation(
        self,
        operation: str,
        path: str,
        *,
        content: str = "",
        old: str = "",
        new: str = "",
        options: dict[str, JsonValue] | None = None,
        images: list[tuple[str, str]] | None = None,
    ) -> str:
        """Use a cancellable helper process instead of an unkillable file thread.

        `images` collects the (media type, base64) pairs a read returns beside its text."""
        if self.stopping:
            raise HarnessError("turn_stopped", "Turn no longer accepts file operations")
        if operation in {"write", "edit"}:
            limit = disk_limit()
            if (used := await self.disk_usage(limit)) >= limit:
                raise ToolErrorResult(disk_note(used, limit))
        uid, gid, groups = tool_identity(self.home, self.tool_uid)
        spawn = asyncio.create_task(
            asyncio.create_subprocess_exec(
                sys.executable,
                "-I",
                str(Path(__file__).with_name("file_exec.py")),
                str(self.home),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                user=uid,
                group=gid,
                extra_groups=groups,
                cwd=self.home,
                start_new_session=True,
                env={
                    "PATH": "/usr/bin:/bin",
                    "HOME": str(self.work),
                    "TMPDIR": str(self.home / "tmp"),
                    "LANG": "C.UTF-8",
                },
            )
        )
        self.spawns.add(spawn)
        spawn.add_done_callback(self.spawns.discard)
        reader: asyncio.Task[tuple[bytes, bytes]] | None = None

        async def cleanup() -> None:
            child = await asyncio.wait_for(asyncio.shield(spawn), timeout=CLEANUP_WAIT_TIMEOUT)
            try:
                with suppress(ProcessLookupError):
                    os.killpg(child.pid, signal.SIGKILL)
                if reader is not None:
                    await asyncio.wait_for(asyncio.shield(reader), timeout=CLEANUP_WAIT_TIMEOUT)
                await asyncio.wait_for(child.wait(), timeout=CLEANUP_WAIT_TIMEOUT)
            finally:
                self.process_groups.discard(child.pid)

        try:
            child = await asyncio.shield(spawn)
            self.process_groups.add(child.pid)
            payload = json.dumps(
                {
                    "operation": operation,
                    "path": path,
                    "content": content,
                    "old": old,
                    "new": new,
                    **(options or {}),
                }
            ).encode()
            reader = asyncio.create_task(child.communicate(payload))
            seconds = SEARCH_TIMEOUT if operation in SEARCHES else 5
            try:
                async with asyncio.timeout(seconds):
                    output, _ = await asyncio.shield(reader)
            except TimeoutError:
                raise ToolErrorResult(f"timed out after {seconds} s") from None
            if child.returncode != 0:
                raise file_refusal(output)
            response = json.loads(output)
            value: object = response.get("output")
            if not isinstance(value, str):
                raise ValueError("Invalid file operation response")
            if images is not None:
                images.extend((str(media), str(data)) for media, data in response.get("images", []))
            return value
        finally:
            finalization = asyncio.create_task(cleanup())
            interrupted = False
            while not finalization.done():
                try:
                    await asyncio.shield(finalization)
                except asyncio.CancelledError:
                    interrupted = True
            await finalization
            if interrupted:
                raise asyncio.CancelledError

    def file_operation(
        self, operation: str, path: str, *, content: str = "", old: str = "", new: str = ""
    ) -> str:
        uid, gid, groups = tool_identity(self.home, self.tool_uid)
        result = subprocess.run(
            [sys.executable, "-I", str(Path(__file__).with_name("file_exec.py")), str(self.home)],
            input=json.dumps(
                {"operation": operation, "path": path, "content": content, "old": old, "new": new}
            ),
            text=True,
            capture_output=True,
            timeout=5,
            user=uid,
            group=gid,
            extra_groups=groups,
            cwd=self.home,
            env={
                "PATH": "/usr/bin:/bin",
                "HOME": str(self.work),
                "TMPDIR": str(self.home / "tmp"),
                "LANG": "C.UTF-8",
            },
        )
        if result.returncode != 0:
            raise file_refusal(result.stdout)
        output: object = json.loads(result.stdout).get("output")
        if not isinstance(output, str):
            raise ValueError("Invalid file operation response")
        return output

    def read(self, path: str) -> str:
        return self.file_operation("read", path)

    def write(self, path: str, content: str) -> str:
        return self.file_operation("write", path, content=content)

    def edit(self, path: str, old: str, new: str) -> str:
        return self.file_operation("edit", path, old=old, new=new)

    async def skills(self) -> str:
        descriptions: list[str] = []
        root = self.home / "skills"
        if root.is_symlink():
            raise ValueError("skills root must not be a symlink")
        root.mkdir(parents=True, exist_ok=True)
        total = 0
        for skill in self.request.skills:
            if isinstance(skill, InlineSkill):
                # Recheck decoded caps/digest at the materialisation boundary.
                bundle = InlineSkill.model_validate(skill.model_dump())
            else:
                raise ValueError("URL skills are not supported; send an inline bundle")
            files = bundle.decoded_files()
            total += sum(map(len, files.values()))
            if total > TURN_SKILLS_MAX_BYTES:
                raise ValueError(
                    f"turn skills exceed {TURN_SKILLS_MAX_BYTES // 2**20} MiB decoded bytes"
                )
            if "SKILL.md" not in files:
                raise ValueError("skill requires SKILL.md")
            instructions = files["SKILL.md"].decode("utf-8")
            directory = root / identifier(bundle.name)
            if directory.is_symlink():
                raise ValueError("skill directory must not be a symlink")
            cache = (self.state_dir or self.home / ".daimon") / "skills"
            if cache.is_symlink() or cache.parent.is_symlink():
                raise ValueError("skill cache must not be a symlink")
            cache.mkdir(parents=True, exist_ok=True)
            marker = cache / (bundle.name + ".sha256")
            if marker.is_symlink():
                raise ValueError("skill cache marker must not be a symlink")
            stored = marker.read_text() if marker.exists() else None
            if stored != bundle.sha256 or not directory.is_dir():
                # Stage a complete bundle before replacing it; stale files disappear.
                staged = Path(tempfile.mkdtemp(prefix=".skill-", dir=root))
                staged.chmod(0o755)
                try:
                    for name, content in files.items():
                        path = staged / name
                        path.parent.mkdir(parents=True, exist_ok=True)
                        path.write_bytes(content)
                    if directory.exists():
                        shutil.rmtree(directory)
                    staged.rename(directory)
                    temporary_marker = marker.with_suffix(".tmp")
                    if temporary_marker.is_symlink():
                        raise ValueError("skill cache marker must not be a symlink")
                    temporary_marker.write_text(bundle.sha256)
                    temporary_marker.replace(marker)
                finally:
                    if staged.exists():
                        shutil.rmtree(staged)
            descriptions.append(
                f"Skill {bundle.name}: {directory / 'SKILL.md'}\n{skill_description(instructions)}"
            )
        if not descriptions:
            return ""
        return "\n\n".join([SKILLS_HEADER, *descriptions])
