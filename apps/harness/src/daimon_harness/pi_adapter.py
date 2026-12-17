"""pi agent loop: the pinned release binary, its process directory and its RPC channel.

pi runs as `pi --mode rpc` with its own UID, no native tools, no key and nothing from the
harness environment. Its only outputs are model requests to the harness relay (the URL and
per-process capability in `agent/models.json`) and tool calls through `pi_bridge.js`.
"""

from __future__ import annotations

import asyncio
import json
import os
import secrets
import shutil
import signal
from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Literal, cast

from agents.tool import FunctionTool
from mux.drivers.selfhosted.wire import ModelEntry
from pydantic import JsonValue

from .catalog import DEFAULT_CONTEXT_WINDOW
from .errors import HarnessError
from .providers import ApiStyle, Provider, upstream_model

PI_VERSION = "1.10.0"
# Outside the tool range (10001-60000), next to the export UID and the proc GID.
PI_UID = 60003
BRIDGE = Path(__file__).with_name("pi_bridge.js")
LINE_LIMIT = 16 * 1024 * 1024
PI_API: Mapping[ApiStyle, str] = {
    "chat_completions": "openai-completions",
    "responses": "openai-responses",
    "messages": "anthropic-messages",
}
# No hidden or unmetered model calls: no cache warming, no retries, plain HTTP streams.
PI_SETTINGS: dict[str, JsonValue] = {
    "cacheWarming": "off",
    "retry": {"enabled": False, "provider": {"maxRetries": 0}},
    "transport": "sse",
    "compaction": {"enabled": True},
}

Effort = Literal["low", "medium", "high"]
Message = dict[str, JsonValue]


async def check_pi_version(binary: str = "pi") -> None:
    """Refuse to start unless `binary --version` prints exactly the pinned release."""
    try:
        process = await asyncio.create_subprocess_exec(
            binary,
            "--version",
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
            env={**os.environ, "PI_OFFLINE": "1"},
        )
        stdout, _ = await asyncio.wait_for(process.communicate(), timeout=10)
    except (OSError, TimeoutError) as error:
        raise HarnessError("pi_version", f"cannot run pi {PI_VERSION}: {error}") from error
    found = stdout.decode("utf-8", "replace").strip()
    if found != PI_VERSION:
        raise HarnessError("pi_version", f"pi {PI_VERSION} is required, found {found!r}")


def pi_argv(
    directory: Path, provider_id: str, upstream: str, effort: Effort | None, bridge: Path = BRIDGE
) -> list[str]:
    """pi's arguments: RPC mode, offline, one session file, every discovery off, one extension."""
    thinking = ["--thinking", effort] if effort is not None else []
    return [
        "--mode",
        "rpc",
        "--offline",
        "--session",
        str(directory / "session.jsonl"),
        "--provider",
        provider_id,
        "--model",
        upstream,
        *thinking,
        "--system-prompt",
        str(directory / "system.md"),
        "--no-builtin-tools",
        "--no-mcp",
        "--no-skills",
        "--no-context-files",
        "--no-prompt-templates",
        "--no-themes",
        "-ne",
        "-e",
        str(bridge),
    ]


def pi_env(directory: Path) -> dict[str, str]:
    """pi's whole environment; nothing is inherited from the harness."""
    return {
        "PATH": "/usr/bin:/bin",
        "HOME": str(directory),
        "TMPDIR": str(directory / "tmp"),
        "LANG": "C.UTF-8",
        "PI_OFFLINE": "1",
        "PI_CODING_AGENT_DIR": str(directory / "agent"),
        "DAIMON_BRIDGE_MANIFEST": str(directory / "bridge.json"),
    }


def pi_models(
    provider: Provider, entry: ModelEntry, base_url: str, capability: str
) -> dict[str, JsonValue]:
    """`agent/models.json`: one provider at the relay, keyed by the capability, one model.

    Prices are zero because the relay meters; pi's own cost figures are never used.
    """
    defaults = provider.defaults
    upstream = upstream_model(entry.id)
    model: dict[str, JsonValue] = {
        "id": upstream,
        "name": entry.name or upstream,
        "reasoning": "effort" in (entry.supports or defaults.supports or []),
        "input": ["text", "image"] if "image" in entry.input else ["text"],
        "contextWindow": entry.context_window or defaults.context_window or DEFAULT_CONTEXT_WINDOW,
        "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0},
    }
    if max_tokens := entry.max_output_tokens or defaults.max_output_tokens:
        model["maxTokens"] = max_tokens
    return {
        "providers": {
            provider.id: {
                "baseUrl": base_url,
                "apiKey": capability,
                "api": PI_API[provider.api],
                "models": [model],
            }
        }
    }


def bridge_manifest(cwd: Path, tools: Sequence[FunctionTool]) -> dict[str, JsonValue]:
    """`bridge.json`: the tool workspace pi names in its prompt, and the permitted tools."""
    return {
        "cwd": str(cwd),
        "tools": [
            {
                "name": tool.name,
                "description": tool.description,
                "parameters": tool.params_json_schema,
            }
            for tool in tools
        ],
    }


def pi_files(
    models: dict[str, JsonValue],
    manifest: dict[str, JsonValue],
    system: str,
    session: bytes | None,
) -> dict[str, bytes]:
    """The harness-written files of a process directory, by relative path."""
    files = {
        "agent/settings.json": json.dumps(PI_SETTINGS).encode(),
        "agent/models.json": json.dumps(models).encode(),
        "bridge.json": json.dumps(manifest).encode(),
        "system.md": system.encode(),
    }
    if session is not None:
        files["session.jsonl"] = session
    return files


@contextmanager
def process_directory(root: Path, files: Mapping[str, bytes], uid: int | None) -> Iterator[Path]:
    """One fresh directory per pi process, removed on exit.

    With a pi UID, the directories are setgid 2770 and the files 0660, owned by pi with the
    harness group, so pi (run with umask 007) and the harness can both read what the other
    writes. Without one (test mode, no UID switching) everything is the harness's, private.
    """
    root.mkdir(parents=True, exist_ok=True)
    root.chmod(0o711)  # pi may enter its own directory, and list none
    directory = root / secrets.token_hex(8)
    directory.mkdir(mode=0o700)
    try:
        paths = [directory / "agent", directory / "tmp"]
        for path in paths:
            path.mkdir(mode=0o700)
        for name, content in files.items():
            path = directory / name
            path.write_bytes(content)
            path.chmod(0o600)
            paths.append(path)
        if uid is not None:
            group = os.getegid()
            for path in (*paths, directory):
                # Mode first: the harness cannot chmod once pi owns the path.
                path.chmod(0o2770 if path.is_dir() else 0o660)
                os.chown(path, uid, group)
        yield directory
    finally:
        shutil.rmtree(directory, ignore_errors=True)


class PiProcess:
    """One `pi --mode rpc` process: commands answered by id, an event stream, dialog replies."""

    def __init__(self, process: asyncio.subprocess.Process) -> None:
        self.process = process
        self.pending: dict[str, asyncio.Future[Message]] = {}
        self.queue: asyncio.Queue[Message | None] = asyncio.Queue()
        self.ended: HarnessError | None = None
        self.next_id = 0
        self.reader = asyncio.create_task(self.read())

    @classmethod
    async def start(
        cls, binary: str, directory: Path, argv: list[str], uid: int | None
    ) -> PiProcess:
        """Spawn pi in `directory` with `pi_env` only, in a new session, as `uid` if given."""
        try:
            process = await asyncio.create_subprocess_exec(
                binary,
                *argv,
                cwd=directory,
                env=pi_env(directory),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                start_new_session=True,
                limit=LINE_LIMIT,
                umask=0o007,
                user=uid,
                group=uid,
                extra_groups=None if uid is None else [],
            )
        except OSError as error:
            raise HarnessError("pi_start", f"cannot start pi {PI_VERSION}: {error}") from error
        return cls(process)

    async def read(self) -> None:
        """Route responses to their command by id; queue everything else as an event."""
        assert self.process.stdout is not None
        try:
            while line := await self.process.stdout.readline():
                message = json.loads(line)
                if not isinstance(message, dict):
                    raise ValueError("not an object")
                message = cast(Message, message)
                future = (
                    self.pending.pop(str(message.get("id")), None)
                    if message.get("type") == "response"
                    else None
                )
                if future is None:
                    self.queue.put_nowait(message)
                elif not future.done():
                    future.set_result(message)
            self.ended = HarnessError("pi_exit", "pi closed its output")
        except ValueError:
            # Also an over-long line. The line itself is never quoted: it holds the conversation.
            self.ended = HarnessError("pi_protocol", "pi wrote a line that is not a JSON object")
        finally:
            ended = self.ended or HarnessError("pi_exit", "pi output reader stopped")
            for future in self.pending.values():
                if not future.done():
                    future.set_exception(ended)
            self.pending.clear()
            self.queue.put_nowait(None)

    async def send(self, payload: Message) -> None:
        assert self.process.stdin is not None
        try:
            self.process.stdin.write((json.dumps(payload) + "\n").encode())
            await self.process.stdin.drain()
        except (BrokenPipeError, ConnectionResetError) as error:
            raise HarnessError("pi_exit", "pi closed its input") from error

    async def command(self, payload: Message) -> Message:
        """Send one RPC command and wait for its response; a refusal is `pi_protocol`."""
        if self.reader.done():
            raise self.ended or HarnessError("pi_exit", "pi output reader stopped")
        self.next_id += 1
        command_id = str(self.next_id)
        future = asyncio.get_running_loop().create_future()
        self.pending[command_id] = future
        await self.send({**payload, "id": command_id})
        response = await future
        if response.get("success") is not True:
            raise HarnessError("pi_protocol", f"pi refused the {payload.get('type')} command")
        return response

    async def events(self) -> AsyncIterator[Message]:
        """Every message that is not a command response, until pi's output ends.

        Ends quietly at EOF; raises `pi_protocol` after an unreadable line.
        """
        while (event := await self.queue.get()) is not None:
            yield event
        self.queue.put_nowait(None)
        if self.ended is not None and self.ended.kind == "pi_protocol":
            raise self.ended

    async def reply(self, request_id: str, value: str | None) -> None:
        """Answer a dialog request; `None` cancels it."""
        answer: Message = {"type": "extension_ui_response", "id": request_id}
        answer.update({"cancelled": True} if value is None else {"value": value})
        await self.send(answer)

    def signal(self, number: int) -> None:
        with suppress(ProcessLookupError):
            os.killpg(self.process.pid, number)

    async def close(self, eof_wait: float = 5.0, term_wait: float = 2.0) -> int | None:
        """EOF on stdin, then SIGTERM to the process group, then SIGKILL; returns the exit code."""
        try:
            if self.process.stdin is not None and not self.process.stdin.is_closing():
                self.process.stdin.close()
            try:
                await asyncio.wait_for(self.process.wait(), eof_wait)
            except TimeoutError:
                self.signal(signal.SIGTERM)
                try:
                    await asyncio.wait_for(self.process.wait(), term_wait)
                except TimeoutError:
                    self.signal(signal.SIGKILL)
                    await self.process.wait()
        finally:
            # A helper that inherited the process group can outlive pi itself.
            self.signal(signal.SIGKILL)
            # With every writer gone the reader reaches EOF at once; never wait on it long.
            await asyncio.wait({self.reader}, timeout=1)
            self.reader.cancel()
        return self.process.returncode
