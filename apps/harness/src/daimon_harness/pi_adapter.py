"""pi agent loop: the pinned release binary, its process directory and its RPC channel.

pi runs as `pi --mode rpc` with its own UID, no native tools, no key and nothing from the
harness environment. Its only outputs are model requests to the harness relay (the URL and
per-process capability in `agent/models.json`) and tool calls through `pi_bridge.js`.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import secrets
import shutil
import signal
import tempfile
import time
from collections.abc import AsyncIterator, Iterable, Iterator, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager, suppress
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, cast

import httpx
from mux.drivers.selfhosted.wire import (
    THREAD_TOO_LONG,
    ImagePart,
    ModelEntry,
    Part,
    TextPart,
    TurnRequest,
)
from pydantic import JsonValue

from .catalog import DEFAULT_CONTEXT_WINDOW, Catalog, ModelsUnavailableError
from .errors import HarnessError, ToolErrorResult
from .journal import Parked
from .model_adapter import placeholder
from .pi_history import (
    ModelRef,
    append_message,
    from_jsonl,
    from_responses_items,
    is_pi_history,
    open_tool_calls,
    parse_line,
    to_jsonl,
)
from .providers import (
    ApiStyle,
    Provider,
    ProviderRegistry,
    Resolved,
    UnknownModelError,
    carried_input,
    upstream_model,
)
from .relay import ModelRelay, settle, upstream_transport
from .runtime import PendingInput, TurnContext, current_thread, thread_emit
from .tools import Args, HarnessTool, ToolOutput, delegate_tool, harness_tools, system_prompt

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
# No hidden or unmetered model calls: no cache warming, no retries, plain HTTP streams. No
# idle timeout: a reasoning model can be silent for minutes, and the turn's deadline bounds it.
PI_SETTINGS: dict[str, JsonValue] = {
    "cacheWarming": "off",
    "retry": {"enabled": False, "provider": {"maxRetries": 0}},
    "transport": "sse",
    "httpIdleTimeoutMs": 0,
}


def compaction(window: int) -> JsonValue:
    """When pi summarizes a conversation: once it fills half the window, all but the last eighth.

    The summary request carries the whole conversation plus room for the summary, and pi and
    some gateways guess its tokens from its characters, up to twice too many or too few."""
    keep = min(20_000, window // 8)
    return {"enabled": True, "reserveTokens": window - window // 2, "keepRecentTokens": keep}


# pi trims a request's output limit to the room its guess leaves, with 4096 tokens to spare. A
# guess too high left a summary one token, so no request asks for less than the spare.
MIN_OUTPUT_TOKENS = 4096
# A provider's refusal of a request that does not fit its model, as pi passes it on.
TOO_LONG = re.compile(
    r"context[_ ]?(length|window|size)|(prompt|input|request)[ _](is )?too[ _](long|large)"
    r"|(maximum|max) (prompt |input |allowed input )?length|input (token count|length)"
    r"|too many tokens|token limit|reduce the length|^\D{0,40}413\b",
    re.IGNORECASE,
)
FORGOTTEN = (
    "The earlier messages of this conversation are too long for you to read, so you do not see "
    "them. If the person refers to them, say so and ask for what you need."
)

# Dialog methods pi waits on; the others (notify, status, widgets, titles) need no answer.
DIALOGS = frozenset({"select", "confirm", "input", "editor"})

Effort = Literal["low", "medium", "high"]
Message = dict[str, JsonValue]
# The bridge calls running now, by the harness's id: pi's id and the arguments pi sent.
Bridged = dict[str, tuple[str, dict[str, JsonValue]]]


async def check_pi_version(binary: str = "pi") -> None:
    """Refuse to start unless `binary --version` prints exactly the pinned release.

    pi runs with a throwaway home and nothing from the harness environment."""
    try:
        with tempfile.TemporaryDirectory(prefix="pi-version-") as home:
            process = await asyncio.create_subprocess_exec(
                shutil.which(binary) or binary,
                "--version",
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                env={"PATH": "/usr/bin:/bin", "HOME": home, "TMPDIR": home, "PI_OFFLINE": "1"},
            )
            stdout, _ = await asyncio.wait_for(process.communicate(), timeout=10)
    except (OSError, TimeoutError) as error:
        raise HarnessError("pi_version", f"cannot run pi {PI_VERSION}: {error}") from error
    found = stdout.decode("utf-8", "replace").strip()
    if found != PI_VERSION:
        raise HarnessError("pi_version", f"pi {PI_VERSION} is required, found {found!r}")


def pi_argv(
    directory: Path,
    provider_id: str,
    upstream: str,
    effort: Effort | Literal["off"] | None,
    bridge: Path = BRIDGE,
) -> list[str]:
    """pi's arguments: RPC mode, offline, one session file, every discovery off, one extension.
    With no `effort`, pi asks for its own default, medium."""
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


def pi_env(directory: Path, told: int) -> dict[str, str]:
    """pi's whole environment; nothing is inherited from the harness. `told` is the pipe whose
    end says that `told_files` are written."""
    return {
        "PATH": "/usr/bin:/bin",
        "HOME": str(directory),
        "TMPDIR": str(directory / "tmp"),
        "LANG": "C.UTF-8",
        "PI_OFFLINE": "1",
        "PI_CODING_AGENT_DIR": str(directory / "agent"),
        "DAIMON_BRIDGE_MANIFEST": str(directory / "bridge.json"),
        "DAIMON_BRIDGE_TOLD": str(told),
    }


# The output limit pi asks for when a model lists none, (plain, reasoning): 8192 is accepted by
# the gpt-4o, Claude 3.5 and deepseek-chat class; 32000 is Claude Opus 4's own limit and is
# accepted by o-series, GPT-5, Claude 4, Gemini 2.5 and deepseek-reasoner. A model with less
# (gpt-4-turbo, gpt-3.5, claude-3-haiku: 4096) needs `max_output_tokens` in its provider entry.
UNKNOWN_OUTPUT_TOKENS = (8192, 32000)


def window_of(provider: Provider, entry: ModelEntry) -> int:
    return entry.context_window or provider.defaults.context_window or DEFAULT_CONTEXT_WINDOW


def reasons(provider: Provider, entry: ModelEntry) -> bool:
    return "effort" in (entry.supports or provider.defaults.supports or [])


def output_limit(provider: Provider, entry: ModelEntry) -> int:
    """The most output tokens pi asks for: the model's own limit, else a bound common gateways
    accept, at most a quarter of the window, which a summary of half of it leaves free."""
    known = entry.max_output_tokens or provider.defaults.max_output_tokens
    limit = known or UNKNOWN_OUTPUT_TOKENS[reasons(provider, entry)]
    return min(limit, window_of(provider, entry) // 4)


def pi_models(
    provider: Provider, entry: ModelEntry, base_url: str, capability: str
) -> dict[str, JsonValue]:
    """`agent/models.json`: one provider at the relay, keyed by the capability, one model.

    Prices are zero because the relay meters; pi's own cost figures are never used. pi
    always sends `maxTokens`, trimmed to the room the window has left, and cannot send no
    limit (see `output_limit`).
    """
    upstream = upstream_model(entry.id)
    model: dict[str, JsonValue] = {
        "id": upstream,
        "name": entry.name or upstream,
        "reasoning": reasons(provider, entry),
        "input": ["text", "image"] if "image" in entry.input else ["text"],
        "contextWindow": window_of(provider, entry),
        "maxTokens": output_limit(provider, entry),
        "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0},
        # Without it pi leaves the field out for some gateways, and the model may think.
        "thinkingLevelMap": {"off": "none"},
    }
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


def bridge_manifest(cwd: Path, tools: Iterable[HarnessTool], resume: str) -> dict[str, JsonValue]:
    """`bridge.json`: the tool workspace pi names in its prompt, the permitted tools, and the
    name of the command that continues after the tool results. pi runs a prompt that starts
    with a command's name as that command, so the name is one no member can type."""
    return {
        "cwd": str(cwd),
        "resume": resume,
        "tools": [
            {
                "name": tool.name,
                "description": tool.description,
                "parameters": dict(tool.input_schema),
            }
            for tool in tools
        ],
    }


def pi_files(
    models: dict[str, JsonValue], window: int = DEFAULT_CONTEXT_WINDOW
) -> dict[str, bytes]:
    """The files pi reads as it starts, by their path in the process directory."""
    return {
        "agent/settings.json": json.dumps(
            {**PI_SETTINGS, "compaction": compaction(window)}
        ).encode(),
        "agent/models.json": json.dumps(models).encode(),
    }


def told_files(manifest: dict[str, JsonValue], system: str) -> dict[str, bytes]:
    """The files pi waits for (`PiProcess.tell`), so it can start before they are known."""
    return {"bridge.json": json.dumps(manifest).encode(), "system.md": system.encode()}


def share(path: Path, uid: int | None) -> None:
    """Private to the harness, or with a pi UID owned by pi with the harness group, so both read
    what the other writes."""
    path.chmod(0o700 if path.is_dir() else 0o600)
    if uid is not None:
        # Mode first: the harness cannot chmod once pi owns the path.
        path.chmod(0o2770 if path.is_dir() else 0o660)
        os.chown(path, uid, os.getegid())


def write_files(directory: Path, files: Mapping[str, bytes], uid: int | None) -> None:
    for name, content in files.items():
        (directory / name).write_bytes(content)
        share(directory / name, uid)


@contextmanager
def process_directory(
    root: Path, files: Mapping[str, bytes], uid: int | None, history: list[JsonValue] | None = None
) -> Iterator[Path]:
    """One fresh directory per pi process, removed on exit.

    A non-empty `history` becomes `session.jsonl`, its header naming this directory (pi
    refuses a session whose directory is gone). Each path is as `share` leaves it.
    """
    root.mkdir(parents=True, exist_ok=True)
    root.chmod(0o711)  # pi may enter its own directory, and list none
    directory = root / secrets.token_hex(8)
    directory.mkdir(mode=0o700)
    if history:
        files = {**files, "session.jsonl": to_jsonl(history, str(directory))}
    try:
        for path in (directory / "agent", directory / "tmp"):
            path.mkdir()
        write_files(directory, files, uid)
        for path in (directory / "agent", directory / "tmp", directory):
            share(path, uid)
        yield directory
    finally:
        shutil.rmtree(directory, ignore_errors=True)


class PiProcess:
    """One `pi --mode rpc` process: commands answered by id, an event stream, dialog replies."""

    def __init__(
        self, process: asyncio.subprocess.Process, directory: Path, uid: int | None, told: int
    ) -> None:
        self.process, self.directory, self.uid = process, directory, uid
        self.told: int | None = told
        self.closed = False
        self.pending: dict[str, asyncio.Future[Message]] = {}
        self.queue: asyncio.Queue[Message | None] = asyncio.Queue()
        self.ended: HarnessError | None = None
        self.next_id = 0
        self.reader = asyncio.create_task(self.read())

    @classmethod
    async def start(
        cls, binary: str, directory: Path, argv: list[str], uid: int | None
    ) -> PiProcess:
        """Spawn pi in `directory` with `pi_env` only, in a new session, as `uid` if given. It
        loads itself, then waits for `tell`."""
        waits, told = os.pipe()
        try:
            process = await asyncio.create_subprocess_exec(
                binary,
                *argv,
                cwd=directory,
                env=pi_env(directory, waits),
                pass_fds=(waits,),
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
        except BaseException as error:
            os.close(told)
            if not isinstance(error, OSError):
                raise
            raise HarnessError("pi_start", f"cannot start pi {PI_VERSION}: {error}") from error
        finally:
            os.close(waits)
        return cls(process, directory, uid, told)

    def tell(self, files: Mapping[str, bytes]) -> None:
        """Write what pi waits for, and let it go on."""
        write_files(self.directory, files, self.uid)
        self.let_go()

    def let_go(self) -> None:
        if self.told is not None:
            os.close(self.told)
            self.told = None

    async def read(self) -> None:
        """Route responses to their command by id; queue everything else as an event."""
        assert self.process.stdout is not None
        try:
            while line := await self.process.stdout.readline():
                message = parse_line(line.decode())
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
        if self.closed:
            return self.process.returncode
        self.closed = True
        self.let_go()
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


def message_text(message: Message) -> str:
    content = message.get("content")
    blocks = content if isinstance(content, list) else []
    return "".join(
        str(block.get("text", ""))
        for block in blocks
        if isinstance(block, dict) and block.get("type") == "text"
    )


def pi_message(parts: Sequence[Part]) -> Message:
    """A user message in pi's command form: the texts as one message, images beside it."""
    images: list[JsonValue] = [
        {"type": "image", "data": part.data_b64, "mimeType": part.media_type}
        for part in parts
        if isinstance(part, ImagePart)
    ]
    message: Message = {"message": "\n".join(p.text for p in parts if isinstance(p, TextPart))}
    return {**message, "images": images} if images else message


def tool_content(output: ToolOutput) -> list[JsonValue]:
    """A tool's output as pi reads it: the text, then the images."""
    return [
        {"type": "text", "text": output.plain},
        *({"type": "image", "data": data, "mimeType": media} for media, data in output.images),
    ]


def started_as(text: str, sent: JsonValue) -> bool:
    """Whether pi's user message `text` is the one sent as `sent`. pi appends a note per image
    it resizes, converts or drops ("[Image: ...]") after a blank line."""
    return text == sent or text.startswith(f"{sent}\n\n[Image")


def take(sent: list[PendingInput], text: str) -> list[PendingInput]:
    """The first input sent as `text`, removed from `sent`; none when no text matches."""
    for item in sent:
        if started_as(text, pi_message(item.parts)["message"]):
            sent.remove(item)
            return [item]
    return []


async def stop(task: asyncio.Task[None]) -> None:
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task


def bridge_call(placeholder: JsonValue) -> tuple[str, str, dict[str, JsonValue]]:
    """The `(call_id, name, arguments)` the bridge sends; anything else is `pi_protocol`."""
    call: JsonValue = None
    with suppress(ValueError):
        call = json.loads(placeholder) if isinstance(placeholder, str) else None
    if isinstance(call, dict):
        call_id, name, arguments = call.get("call_id"), call.get("name"), call.get("arguments")
        if isinstance(call_id, str) and isinstance(name, str) and isinstance(arguments, dict):
            return call_id, name, cast(dict[str, JsonValue], arguments)
    raise HarnessError("pi_protocol", "pi sent a tool call the bridge does not make")


class PiModelAdapter:
    """The pi loop: one pi process per turn, its model requests metered by the relay and its
    tool calls answered through the harness gate. pi never sees a key or a tool."""

    def __init__(
        self,
        registry: ProviderRegistry,
        auth: Mapping[str, Mapping[str, str]],
        binary: str,
        root: Path,
        uid: int | None = PI_UID,
        abort_wait: float = 5.0,
    ) -> None:
        self.registry = registry
        self.auth = auth  # provider key headers, read before the environment is cleared
        # pi's PATH holds only system directories, so find the binary with the harness's.
        self.binary = shutil.which(binary) or binary
        self.root = root
        self.uid = uid
        self.abort_wait = abort_wait
        self.catalog: Catalog | None = None  # discovered model details, set by the service

    def placeholder(self, previous: list[JsonValue], request: TurnRequest) -> list[JsonValue]:
        """As `model_adapter.placeholder`, as a pi entry once the history is pi's."""
        if not is_pi_history(previous):
            return placeholder(previous, request)
        (item,) = placeholder([], request)
        text = cast(dict[str, JsonValue], item)["content"]
        return append_message(
            previous,
            {
                "role": "user",
                "content": [{"type": "text", "text": text}],
                "timestamp": int(time.time() * 1000),
            },
        )

    async def model_entry(self, resolved: Resolved) -> ModelEntry:
        """The model's listed or discovered details; an unknown model gets the defaults."""
        provider = resolved.provider
        entries = provider.models if isinstance(provider.models, tuple) else ()
        if not entries and self.catalog is not None:
            with suppress(ModelsUnavailableError):
                entries = tuple((await self.catalog.get()).models)
        found = (entry for entry in entries if entry.id == resolved.qualified_id)
        unknown = ModelEntry(
            id=resolved.qualified_id,
            provider=provider.id,
            name=resolved.upstream_id,
            input=carried_input(provider, provider.defaults.input or ["text"]) or ["text"],
        )
        return next(found, unknown)

    async def run(self, context: TurnContext, history: list[JsonValue]) -> list[JsonValue]:
        request = context.request
        try:
            resolved = self.registry.resolve(request.model)
        except UnknownModelError:
            raise HarnessError("unknown_model", "The model's provider is not configured") from None
        provider, upstream = resolved.provider, resolved.upstream_id
        entry = await self.model_entry(resolved)
        if (hosts := request.hosts) is not None:
            taken = hosts.model_dump(include={"context_window", "max_output_tokens"})
            entry = entry.model_copy(update={k: v for k, v in taken.items() if v is not None})
        # A model that can answer without thinking does, unless somebody asked for an effort.
        quiet = self.catalog.quiet_effort(resolved.qualified_id) if self.catalog else None
        effort = request.effort or ("off" if quiet == "none" else None)
        if history and not is_pi_history(history):
            model = ModelRef(PI_API[provider.api], provider.id, upstream)
            history = from_responses_items(history, request.session_id, model, datetime.now(UTC))
        async with AsyncExitStack() as stack:
            client = await stack.enter_async_context(
                httpx.AsyncClient(
                    transport=upstream_transport(),
                    timeout=httpx.Timeout(30, read=request.limits.deadline_s),
                    follow_redirects=False,
                )
            )
            relay = ModelRelay(client, self.auth)
            await stack.enter_async_context(relay.serve())

            @asynccontextmanager
            async def started(
                thread_id: str | None, history: list[JsonValue]
            ) -> AsyncIterator[tuple[PiProcess, str]]:
                """One pi process on the turn's model, with its own capability, good for this
                model and thread only."""
                capability = relay.grant(
                    provider,
                    upstream,
                    thread_emit(context.emit, thread_id),  # the relay runs in its own tasks
                    request.model,
                    web_search=request.web_search,
                    hosts=request.hosts,
                    conversation=request.session_id,
                    videos=context.videos if thread_id is None and "video" in entry.input else None,
                    named=context.named,
                    min_output=min(MIN_OUTPUT_TOKENS, output_limit(provider, entry)),
                )
                files = pi_files(
                    pi_models(provider, entry, relay.base_url(provider), capability),
                    window_of(provider, entry),
                )
                with process_directory(self.root, files, self.uid, history) as directory:
                    argv = pi_argv(directory, provider.id, upstream, effort)
                    pi = await PiProcess.start(self.binary, directory, argv, self.uid)
                    try:
                        yield pi, capability
                    finally:
                        await settle(self.close(pi))

            # pi loads itself while the tools are listed. A turn that goes on after an approval
            # first runs the parked calls, whose results its session file must hold.
            early = (
                await stack.enter_async_context(started(None, history))
                if context.resumed is None
                else None
            )
            tools = {tool.name: tool for tool in await harness_tools(context, stack)}
            system = await system_prompt(context)

            async def launch(
                thread_id: str | None,
                prompt: Message,
                granted: Mapping[str, HarnessTool],
                history: list[JsonValue],
                early: tuple[PiProcess, str] | None = None,
            ) -> tuple[Message, list[JsonValue]]:
                """One pi process, `early` if it runs already, on the turn's prompt with its own
                grant: its last message and, for the main thread, its session. Only the main
                thread's grant shows the turn's clips: a worker's task is text the model wrote."""
                nonlocal session
                async with AsyncExitStack() as own:
                    pi, capability = early or await own.enter_async_context(
                        started(thread_id, history)
                    )
                    directory = pi.directory
                    pi.tell(
                        told_files(bridge_manifest(context.work, granted.values(), resume), system)
                    )
                    if thread_id is None:
                        session = directory / "session.jsonl"
                    try:
                        last = await self.converse(
                            context,
                            pi,
                            granted,
                            prompt,
                            thread_id,
                            held if thread_id is None else [],
                            bridged,
                        )
                    except asyncio.CancelledError:
                        # Cancel or deadline: the turn ends interrupted, whatever the relay saw.
                        await settle(self.abort(pi))
                        raise
                    finally:
                        await settle(self.close(pi))
                    if relay.failure is not None:
                        raise relay.failure
                    if last.get("stopReason") == "error":
                        failure = relay.grants[capability].failure or HarnessError(
                            "model_failed", "The model answered with an error"
                        )
                        if failure.kind == "model_failed" and TOO_LONG.search(
                            str(last.get("errorMessage"))
                        ):
                            raise HarnessError(THREAD_TOO_LONG, "The model cannot read this much")
                        raise failure
                    if last.get("stopReason") == "aborted":
                        raise HarnessError("pi_protocol", "pi aborted a turn nobody stopped")
                    if thread_id is not None:
                        return last, []  # a worker's session is discarded
                    path = directory / "session.jsonl"
                    if not path.is_file():
                        raise HarnessError("pi_history", "pi wrote no session file")
                    return last, from_jsonl(path.read_bytes())

            if request.workers is not None and context.permission("delegate") != "deny":
                helpers = dict(tools)  # a worker gets every tool but `delegate`

                async def worker(thread_id: str, task: str) -> str:
                    try:
                        last, _ = await launch(thread_id, {"message": task}, helpers, [])
                    except HarnessError as error:
                        if relay.failure is not None:
                            raise  # an unmetered request fails the turn: stop every worker
                        raise ToolErrorResult(str(error)) from None
                    cut = last.get("stopReason") == "length"
                    return message_text(last) + ("\n[cut off at the output limit]" if cut else "")

                delegate = delegate_tool(context, request.workers.max_parallel, worker)

                async def delegated(call_id: str, arguments: Args) -> ToolOutput:
                    output = await delegate.invoke(call_id, arguments)
                    if relay.failure is not None:
                        raise relay.failure  # the gate made it a result; it ends the turn
                    return output

                tools["delegate"] = replace(delegate, invoke=delegated)
            resume = f"daimon-continue-{secrets.token_hex(8)}"
            # The history an approval parks with: in memory until pi runs, then pi's file.
            snapshot: list[JsonValue] = history
            session: Path | None = None
            bridged: Bridged = {}

            async def on_ask(action_id: str, call_id: str) -> bool:
                if current_thread.get() is not None or call_id not in bridged:
                    return False  # a worker's approval never outlives the process
                tool_call_id, arguments = bridged[call_id]
                try:
                    entries = from_jsonl(session.read_bytes()) if session else snapshot
                except (OSError, HarnessError):
                    return False
                # Continuing answers the first open call of pi's session with the parked one.
                if [str(call.get("id")) for call in open_tool_calls(entries)][:1] != [tool_call_id]:
                    return False
                await context.park(entries, Parked(action_id, call_id, tool_call_id, arguments))
                return True

            context.on_ask = on_ask
            initial = pi_message(request.input)
            held: list[PendingInput] = []
            if (parked := context.resumed) is not None:
                # The parked call first, as approved and by its recorded decision, then the
                # later ones through the gate; one that asks parks with the results so far.
                calls = open_tool_calls(history)
                if not calls or str(calls[0].get("id")) != parked.tool_call_id:
                    raise HarnessError("pi_history", "The parked history does not wait on it")
                for index, call in enumerate(calls):
                    answer = await self.answered(tools, bridged, call, None if index else parked)
                    history = snapshot = append_message(history, answer)
                while not context.inputs.empty():
                    held.append(context.inputs.get_nowait())
                parts = [part for item in held for part in item.parts]
                initial = pi_message(parts) if held else cast(Message, {"message": f"/{resume}"})
            try:
                last, entries = await launch(None, initial, tools, history, early)
            except HarnessError as error:
                # Older messages no summary could shorten must not fail every later one. A reply
                # that has done something already is never started over.
                acted = context.resumed or context.tool_calls or context.steered
                if error.kind != THREAD_TOO_LONG or not history or acted:
                    raise
                await context.emit(
                    "error",
                    {
                        "kind": "context_truncated",
                        "message": "Context limit reached; older history was removed",
                        "retryable": True,
                    },
                )
                system = f"{system}\n\n{FORGOTTEN}"
                last, entries = await launch(None, initial, tools, [])
            context.cut_short = last.get("stopReason") == "length"
            return entries
        raise AssertionError("unreachable")

    async def answered(
        self,
        tools: Mapping[str, HarnessTool],
        bridged: Bridged,
        call: Message,
        parked: Parked | None = None,
    ) -> Message:
        """Run a call of the parked history through the gate: its `toolResult` message. The
        `parked` call runs under its own id with the arguments its approval was given on."""
        tool_call_id, name = str(call.get("id")), str(call.get("name"))
        arguments = call.get("arguments") if parked is None else parked.arguments
        tool = tools.get(name)
        if tool is None or not isinstance(arguments, dict):
            raise HarnessError("pi_history", "The parked history calls a tool it was not given")
        call_id = None if parked is None else parked.call_id
        output = await self.bridge(tool, bridged, tool_call_id, arguments, call_id)
        return {
            "role": "toolResult",
            "toolCallId": tool_call_id,
            "toolName": name,
            "content": tool_content(output),
            "isError": output.is_error,
            "timestamp": int(time.time() * 1000),
        }

    async def converse(
        self,
        context: TurnContext,
        pi: PiProcess,
        tools: Mapping[str, HarnessTool],
        initial: Message,
        thread_id: str | None = None,
        held: Sequence[PendingInput] = (),
        bridged: Bridged | None = None,
    ) -> Message:
        """Prompt pi, map its events to harness events and answer its tool calls until it
        settles with no steer input left. Returns the last assistant message.

        Steer inputs reach the main thread's pi as they arrive; one is delivered when pi starts
        its user message. pi keeps a steer that came as it settled for a later prompt, so it is
        cleared and prompted again here; an input pi never took stays undelivered. A worker
        (`thread_id`) takes no steer input.
        """
        request = context.request
        steers = context.inputs if thread_id is None else asyncio.Queue[PendingInput]()
        await pi.command({"type": "prompt", **initial})
        # Each prompt sent and not yet started: its text and the inputs it delivers.
        prompts: list[tuple[JsonValue, list[PendingInput]]] = [(initial["message"], list(held))]
        sent: list[PendingInput] = []  # steers pi holds and has not started
        forwarder = asyncio.create_task(self.forward(steers, pi, sent))
        count, message_id, last = 0, "", cast(Message, {})
        bridged = {} if bridged is None else bridged
        try:
            async for event in pi.events():
                kind = str(event.get("type"))
                message = event.get("message")
                message = cast(Message, message) if isinstance(message, dict) else {}
                if kind == "agent_settled":
                    await stop(forwarder)
                    if not (again := await self.cleared(pi, sent)):
                        return last
                    retry = pi_message([part for item in again for part in item.parts])
                    prompts.append((retry["message"], again))
                    await pi.command({"type": "prompt", **retry})
                    forwarder = asyncio.create_task(self.forward(steers, pi, sent))
                elif kind == "message_start" and message.get("role") == "user":
                    text = message_text(message)
                    match = next(
                        (i for i, (t, _) in enumerate(prompts) if started_as(text, t)), None
                    )
                    started = take(sent, text) if match is None else prompts.pop(match)[1]
                    context.steered = context.steered or bool(started)
                    for item in started:
                        await context.deliver(item.input_id)
                elif kind == "message_start" and message.get("role") == "assistant":
                    count += 1
                    message_id = f"{request.turn_id}:{thread_id or 'main'}:{count}"
                elif kind == "message_update":
                    # Thinking deltas are dropped: the wire has no reasoning events.
                    update = event.get("assistantMessageEvent")
                    if isinstance(update, dict) and update.get("type") == "text_delta":
                        await context.emit(
                            "agent_message_delta",
                            {"message_id": message_id, "text": str(update.get("delta", ""))},
                        )
                elif kind == "message_end" and message.get("role") == "assistant":
                    last = message
                    if text := message_text(message):
                        await context.emit(
                            "agent_message",
                            {"message_id": message_id, "parts": [{"type": "text", "text": text}]},
                        )
                elif kind == "extension_ui_request" and event.get("method") in DIALOGS:
                    await self.answer(pi, tools, bridged, event)
                elif kind == "extension_error":
                    raise HarnessError("pi_extension", "The pi bridge extension failed")
                elif kind.startswith(("auto_retry", "summarization_retry")):
                    raise HarnessError("pi_protocol", "pi retried a model request")
        finally:
            await stop(forwarder)
        raise HarnessError("pi_exit", "pi stopped before the turn settled")

    async def forward(
        self, steers: asyncio.Queue[PendingInput], pi: PiProcess, sent: list[PendingInput]
    ) -> None:
        """Send each steer input to pi as it arrives; a refused one stays undelivered."""
        while True:
            item = await steers.get()
            sent.append(item)
            try:
                await pi.command({"type": "steer", **pi_message(item.parts)})
            except HarnessError:
                sent.remove(item)

    async def cleared(self, pi: PiProcess, sent: list[PendingInput]) -> list[PendingInput]:
        """The steers pi still held when it settled, taken out of its queue."""
        if not sent:
            return []
        data = (await pi.command({"type": "clear_queue"})).get("data")
        texts = data.get("steering") if isinstance(data, dict) else None
        texts = texts if isinstance(texts, list) else []
        again = [item for text in texts for item in take(sent, str(text))]
        sent.clear()  # sent, never started and no longer held: undelivered
        return again

    async def answer(
        self, pi: PiProcess, tools: Mapping[str, HarnessTool], bridged: Bridged, event: Message
    ) -> None:
        """Run one bridge call through the gate and give pi the result; refuse other dialogs."""
        request_id = str(event.get("id"))
        if event.get("method") != "input" or event.get("title") != "daimon.tool":
            await pi.reply(request_id, None)
            raise HarnessError("pi_protocol", "pi asked a question the harness does not answer")
        tool_call_id, name, arguments = bridge_call(event.get("placeholder"))
        tool = tools.get(name)
        if tool is None:
            raise HarnessError("pi_protocol", "pi called a tool it was not given")
        output = await self.bridge(tool, bridged, tool_call_id, arguments)
        await pi.reply(
            request_id,
            json.dumps({"content": tool_content(output), "is_error": output.is_error}),
        )

    async def bridge(
        self,
        tool: HarnessTool,
        bridged: Bridged,
        tool_call_id: str,
        arguments: dict[str, JsonValue],
        call_id: str | None = None,
    ) -> ToolOutput:
        """Run one of pi's calls through the gate under the harness's own id, never pi's,
        which a model can leave empty or repeat: a new one, or a parked call's own."""
        call_id = call_id or secrets.token_hex(16)
        bridged[call_id] = (tool_call_id, arguments)
        try:
            return await tool.invoke(call_id, arguments)
        finally:
            del bridged[call_id]

    async def abort(self, pi: PiProcess) -> None:
        """Ask pi to stop; it answers once settled. A pi that does not is closed anyway."""
        with suppress(HarnessError, TimeoutError):
            async with asyncio.timeout(self.abort_wait):
                await pi.command({"type": "abort"})

    async def close(self, pi: PiProcess) -> None:
        await pi.close()
