"""The tool seam: every loop gets its tools here, and every call passes `TurnContext.tool`."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from contextlib import AsyncExitStack
from dataclasses import dataclass
from functools import cache
from importlib.util import find_spec
from itertools import count
from typing import cast

import httpx2
from agents.mcp import MCPServerStreamableHttp
from mcp.shared.exceptions import MCPError
from mcp.types import CONNECTION_CLOSED, CallToolResult
from mcp.types import Tool as MCPTool
from mux.drivers.selfhosted.wire import CALL_META, DAIMON_UNREACHABLE, CallRef
from pydantic import JsonValue, TypeAdapter

from .credentials import RESERVED_SERVER, mcp_headers
from .errors import HarnessError, ToolErrorResult
from .outputs import outputs_note, own_paths
from .relay import settle
from .runtime import COMMAND_S, TurnContext, current_thread

JSON: TypeAdapter[JsonValue] = TypeAdapter(JsonValue)
logger = logging.getLogger("daimon_harness.tools")
# Names a host tool may not take; `delegate` is reserved for the workers capability.
RESERVED_TOOL_NAMES = frozenset({"bash", "read", "write", "edit", "glob", "grep", "delegate"})
MCP_OPEN_S = 30.0  # for a server to connect and list its tools, all at once
MCP_CLOSE_S = 5.0

Args = Mapping[str, JsonValue]


@dataclass(frozen=True)
class ToolOutput:
    text: str  # What the model reads; the journal holds its redacted form.
    images: tuple[tuple[str, str], ...] = ()  # (media_type, data_b64), for the loop only.
    is_error: bool = False

    @property
    def plain(self) -> str:
        """The output as a model should read it: a string as itself, anything else as JSON."""
        output: JsonValue = json.loads(self.text)
        return output if isinstance(output, str) else self.text


@dataclass(frozen=True)
class HarnessTool:
    name: str  # Model-facing: "bash", "glob", "server__tool".
    policy_name: str  # Gate key: "bash", "server/tool".
    description: str
    input_schema: Mapping[str, JsonValue]
    invoke: Callable[[str, Args], Awaitable[ToolOutput]]  # (call_id, arguments), always gated.
    strict: bool = False  # Whether the model API may enforce the schema as strict.


def bound_mcp_http_client(
    headers: dict[str, str] | None = None,
    timeout: httpx2.Timeout | None = None,
    auth: httpx2.Auth | None = None,
) -> httpx2.AsyncClient:
    # Redirects must never forward operator headers to an unbound origin.
    # The MCP SDK 2 client speaks httpx2 and refuses a client of any other kind.
    return httpx2.AsyncClient(
        headers=headers,
        timeout=timeout or httpx2.Timeout(30, read=300),
        auth=auth,
        follow_redirects=False,
    )


def noting_refusals(refused: list[int]) -> Callable[..., httpx2.AsyncClient]:
    """`bound_mcp_http_client`, plus each error status the server answers a tool call with
    added to `refused`. Only a POST of a `tools/call` counts: the probes at connect time, a
    stream the server will not open (405 to a GET) and a close (DELETE) say nothing about a call."""

    async def note(response: httpx2.Response) -> None:
        request = response.request
        if response.status_code < 400 or request.method != "POST":
            return
        try:
            message = json.loads(request.content)
        except ValueError:
            return
        if isinstance(message, dict) and message.get("method") == "tools/call":  # pyright: ignore[reportUnknownMemberType]
            refused.append(response.status_code)

    def make(
        headers: dict[str, str] | None = None,
        timeout: httpx2.Timeout | None = None,
        auth: httpx2.Auth | None = None,
    ) -> httpx2.AsyncClient:
        client = bound_mcp_http_client(headers=headers, timeout=timeout, auth=auth)
        client.event_hooks["response"].append(note)
        return client

    return make


async def gated(
    context: TurnContext,
    call_id: str,
    policy_name: str,
    args: Args,
    execute: Callable[[], Awaitable[JsonValue]],
    *,
    images: list[tuple[str, str]] | None = None,
    mcp: bool = False,
    host: bool = False,
) -> ToolOutput:
    """The only way a tool runs: policy, limits, approvals, events and redaction apply."""
    output = await context.tool(call_id, policy_name, dict(args), execute, mcp=mcp, host=host)
    failed = call_id in context.failed_calls
    context.failed_calls.discard(call_id)
    return ToolOutput(json.dumps(output), () if failed else tuple(images or ()), failed)


def properties(**fields: str) -> dict[str, JsonValue]:
    return {name: {"type": kind} for name, kind in fields.items()}


@cache
def libraries() -> str:
    """The image's document and data libraries, which a model otherwise does not look for."""
    names = {
        "pandas": "pandas",
        "matplotlib": "matplotlib",
        "pymc": "PyMC",
        "openpyxl": "openpyxl",
        "pypdf": "pypdf",
        "pdfplumber": "pdfplumber",
        "docx": "python-docx",
        "pptx": "python-pptx",
        "reportlab": "reportlab",
    }
    found = [label for name, label in names.items() if find_spec(name)]
    return f" Its Python has {', '.join(found)}; `pip install` adds more." if found else ""


def builtin_tools(context: TurnContext) -> list[HarnessTool]:
    def tool(
        name: str,
        description: str,
        fields: dict[str, JsonValue],
        required: list[str],
        run: Callable[[Args, list[tuple[str, str]]], Awaitable[JsonValue]],
    ) -> HarnessTool:
        async def invoke(call_id: str, args: Args) -> ToolOutput:
            images: list[tuple[str, str]] = []
            return await gated(
                context, call_id, name, args, lambda: run(args, images), images=images
            )

        return HarnessTool(
            name=name,
            policy_name=name,
            description=description,
            input_schema={
                "type": "object",
                "properties": fields,
                "required": cast(JsonValue, required),
                "additionalProperties": False,
            },
            invoke=invoke,
            # The original four ask for strict mode; the optional fields of the search tools can't.
            strict=len(required) == len(fields),
        )

    async def bash(args: Args, _: list[tuple[str, str]]) -> JsonValue:
        return await context.bash(str(args["command"]))

    async def file(operation: str, args: Args, images: list[tuple[str, str]]) -> JsonValue:
        return await context.async_file_operation(
            operation,
            str(args["path"]),
            content=str(args.get("content", "")),
            old=str(args.get("old", "")),
            new=str(args.get("new", "")),
            images=images,
        )

    async def read(args: Args, images: list[tuple[str, str]]) -> JsonValue:
        return await file("read", args, images)

    async def write(args: Args, images: list[tuple[str, str]]) -> JsonValue:
        return await file("write", args, images)

    async def edit(args: Args, images: list[tuple[str, str]]) -> JsonValue:
        return await file("edit", args, images)

    async def search(operation: str, args: Args) -> JsonValue:
        return await context.async_file_operation(
            operation,
            str(args.get("path") or "."),
            options={
                "pattern": str(args["pattern"]),
                "glob": str(args.get("glob", "")),
                "ignore_case": bool(args.get("ignore_case", False)),
                "context": int(cast(int, args.get("context", 0))),
            },
        )

    async def glob(args: Args, _: list[tuple[str, str]]) -> JsonValue:
        return await search("glob", args)

    async def grep(args: Args, _: list[tuple[str, str]]) -> JsonValue:
        return await search("grep", args)

    text = "in the persistent workspace"
    seconds = context.request.limits.command_s or COMMAND_S
    return [
        tool(
            "bash",
            f"Run a shell command {text}, for at most {seconds:g} seconds. Anything it leaves "
            f"running, in the background too, is stopped when it returns.{libraries()}",
            properties(command="string"),
            ["command"],
            bash,
        ),
        tool("read", f"read {text}", properties(path="string"), ["path"], read),
        tool(
            "write",
            f"write {text}",
            properties(path="string", content="string"),
            ["path", "content"],
            write,
        ),
        tool(
            "edit",
            f"edit {text}",
            properties(path="string", old="string", new="string"),
            ["path", "old", "new"],
            edit,
        ),
        tool(
            "glob",
            "List files in the workspace whose path matches a glob, sorted, at most 1000.",
            properties(pattern="string", path="string"),
            ["pattern"],
            glob,
        ),
        tool(
            "grep",
            "Search file contents in the workspace with a regular expression.",
            {
                **properties(pattern="string", path="string", glob="string"),
                "ignore_case": {"type": "boolean"},
                "context": {"type": "integer", "minimum": 0, "maximum": 10},
            },
            ["pattern"],
            grep,
        ),
    ]


def delegate_tool(
    context: TurnContext, max_parallel: int, run: Callable[[str, str], Awaitable[str]]
) -> HarnessTool:
    """`delegate`: each task runs as a worker thread (`w1`, `w2`, ... per turn), at most
    `max_parallel` at once; the result is each worker's last answer.

    `run(thread_id, task)` runs one worker with `current_thread` set, so its events carry the
    thread id. It raises `ToolErrorResult` when that task failed; any other exception stops
    every worker of the call."""
    numbers = count(1)
    limit = asyncio.Semaphore(max_parallel)

    async def worker(thread_id: str, task: str) -> tuple[str, bool]:
        async with limit:
            current_thread.set(thread_id)  # this task's own copy of the context
            title = task.strip().splitlines()[0][:80] if task.strip() else thread_id
            started: dict[str, JsonValue] = {"thread_id": thread_id, "title": title}
            outcome, answer, failed = "errored", "", True
            try:
                await context.emit("thread_started", started)
                answer, outcome, failed = await run(thread_id, task), "completed", False
            except ToolErrorResult as error:
                answer = str(error.output)
            except asyncio.CancelledError:
                outcome = "interrupted"
                raise
            finally:
                ended: dict[str, JsonValue] = {"thread_id": thread_id, "outcome": outcome}
                await settle(context.emit("thread_ended", ended))
            return answer, failed

    async def execute(tasks: list[str]) -> JsonValue:
        try:
            async with asyncio.TaskGroup() as group:
                jobs = [group.create_task(worker(f"w{next(numbers)}", task)) for task in tasks]
        except BaseExceptionGroup as error:
            raise error.exceptions[0] from None
        results = [job.result() for job in jobs]
        text = "\n\n".join(
            f"Task {index} {'failed' if failed else 'answer'}:\n{answer}"
            for index, (answer, failed) in enumerate(results, 1)
        )
        if any(failed for _, failed in results):
            raise ToolErrorResult(text)  # a failed worker never reads as success
        return text

    async def invoke(call_id: str, args: Args) -> ToolOutput:
        tasks = args.get("tasks")
        texts = [str(task) for task in tasks] if isinstance(tasks, list) else []

        async def checked() -> JsonValue:
            if not texts:
                raise ToolErrorResult("Give at least one task.")
            return await execute(texts)

        return await gated(context, call_id, "delegate", args, checked)

    return HarnessTool(
        name="delegate",
        policy_name="delegate",
        description=(
            "Hand tasks to helpers that work in parallel, each from an empty conversation with "
            "the same tools. Write each task so it stands alone. Returns each helper's answer."
        ),
        input_schema={
            "type": "object",
            "properties": {"tasks": {"type": "array", "items": {"type": "string"}, "minItems": 1}},
            "required": ["tasks"],
            "additionalProperties": False,
        },
        invoke=invoke,
    )


class Mounted:
    """One MCP server, held open in a task of its own: its client cancels the task that opened it
    when the server refuses or drops a request, which must not read as someone stopping the turn."""

    def __init__(self, server: MCPServerStreamableHttp, refused: list[int] | None = None) -> None:
        self.server = server
        # The error statuses the server's address answered a tool call with, for the call
        # that is running: it is emptied as each call starts.
        self.refused = refused if refused is not None else []
        self.name = server.name
        self.listed: asyncio.Future[list[MCPTool]] = asyncio.get_running_loop().create_future()
        self.closing = asyncio.Event()
        self.error = "refused"
        self.task = asyncio.create_task(self.hold())

    async def hold(self) -> None:
        try:
            async with self.server:
                self.listed.set_result(await self.server.list_tools())
                await self.closing.wait()
        except (Exception, BaseExceptionGroup) as error:
            self.error = type(error).__name__

    async def tools(self) -> list[MCPTool] | None:
        """The server's tools, or None when it gave none within `MCP_OPEN_S`."""
        await asyncio.wait(
            {self.listed, self.task}, timeout=MCP_OPEN_S, return_when=asyncio.FIRST_COMPLETED
        )
        if self.listed.done():
            return self.listed.result()
        if not self.task.done():
            self.error = "timeout"
            self.task.cancel()
        return None

    async def call(self, work: Coroutine[None, None, CallToolResult]) -> CallToolResult:
        """`work`, a call to this server, unless the server is lost first."""
        self.refused.clear()
        calling = asyncio.create_task(work)
        try:
            await asyncio.wait({calling, self.task}, return_when=asyncio.FIRST_COMPLETED)
            lost = not calling.done() or calling.cancelled()
            # The MCP client reports an error status as a bare protocol error and keeps the
            # connection, so the status is read off the response as it passes.
            failed = calling.done() and not calling.cancelled() and calling.exception()
            # The client closes its connection on some error statuses: later calls fail at once.
            closed = isinstance(failed, MCPError) and failed.code == CONNECTION_CLOSED
            if lost or (failed and (self.task.done() or closed)):
                raise ToolErrorResult(
                    f"{self.name} stopped answering. This call may still have happened. "
                    "Its tools cannot be used for the rest of this reply."
                )
            if failed and self.refused:
                raise ToolErrorResult(
                    f"{self.name} refused this call (HTTP {self.refused[-1]}); it may still "
                    "have happened. Its other calls may still work."
                )
            return calling.result()
        finally:
            calling.cancel()

    async def close(self) -> None:
        self.closing.set()
        try:
            await asyncio.wait({self.task}, timeout=MCP_CLOSE_S)
        finally:
            self.task.cancel()


async def harness_tools(
    context: TurnContext, stack: AsyncExitStack, *, include_denied: bool = False
) -> list[HarnessTool]:
    """Builtin, host and MCP tools, sharing the harness executors and credential boundary.

    A denied tool is left out unless `include_denied`, which a loop uses to refuse calls to it."""
    tools = [tool for tool in builtin_tools(context)]
    for spec in context.request.host_tools:
        if spec.name in RESERVED_TOOL_NAMES:
            raise HarnessError("reserved_tool_name", "Host tool uses a reserved name")

        def make_host(name: str, description: str, schema: Mapping[str, JsonValue]) -> HarnessTool:
            async def never_execute() -> JsonValue:
                raise AssertionError("a host tool runs on the host")

            async def invoke(call_id: str, args: Args) -> ToolOutput:
                return await gated(context, call_id, name, args, never_execute, host=True)

            return HarnessTool(name, name, description, schema, invoke)

        tools.append(
            make_host(
                spec.name, spec.description or "Host tool", spec.input_schema or {"type": "object"}
            )
        )
    names = {tool.name for tool in tools}
    if len(names) != len(tools):
        raise HarnessError("ambiguous_tool_name", "Host tool names collide")
    mounts: list[Mounted] = []
    for config in context.request.mcp_servers:
        headers = mcp_headers(
            config,
            context.credentials,
            context.credential_bindings,
            servers=context.request.mcp_servers,
        )
        # A call has no limit but the turn's: one cut short still happens on its server.
        limit = context.request.limits.deadline_s
        refused: list[int] = []
        mounts.append(
            Mounted(
                MCPServerStreamableHttp(
                    name=config.name,
                    params={
                        "url": config.url,
                        "headers": headers,
                        "timeout": 30,
                        "sse_read_timeout": limit,
                        "httpx_client_factory": noting_refusals(refused),
                    },
                    cache_tools_list=True,
                    client_session_timeout_seconds=limit,
                ),
                refused,
            )
        )
        stack.push_async_callback(mounts[-1].close)
    listings = await asyncio.gather(*(mount.tools() for mount in mounts))
    for mount, listed in zip(mounts, listings, strict=True):
        if listed is None:
            logger.warning("mcp.unavailable server=%s error=%s", mount.name, mount.error)
            if mount.name == RESERVED_SERVER:
                raise HarnessError(DAIMON_UNREACHABLE, "Daimon's own tools did not answer")
            # A connector down or signed out takes its own tools away, never the reply.
            context.unavailable.append(mount.name)
            continue
        for remote in listed:
            alias = f"{mount.name}__{remote.name}"
            if alias in names:
                raise HarnessError("ambiguous_tool_name", "MCP function aliases collide")
            names.add(alias)
            tools.append(
                mcp_tool(
                    context,
                    mount,
                    remote.name,
                    own_paths(remote.description or "", context.work),
                    remote.input_schema,
                )
            )
    return [
        tool for tool in tools if include_denied or context.permission(tool.policy_name) != "deny"
    ]


async def system_prompt(context: TurnContext) -> str:
    """The turn's instructions with what this computer adds; `harness_tools` comes first."""
    instructions = own_paths(context.request.instructions, context.work)
    parts = [instructions, outputs_note(context.work), await context.skills()]
    if context.unavailable:
        parts.append(
            "These connectors could not be used for this reply, so their tools are missing: "
            f"{', '.join(context.unavailable)}. If the request needs one, say it did not answer "
            "and may need signing in again."
        )
    return "\n\n".join(parts)


def mcp_tool(
    context: TurnContext,
    mount: Mounted,
    name: str,
    description: str | None,
    schema: dict[str, object],
) -> HarnessTool:
    async def invoke(call_id: str, args: Args) -> ToolOutput:
        images: list[tuple[str, str]] = []

        async def execute() -> JsonValue:
            # The call it runs, named the way its `tool_use` event names it, so Daimon checks
            # an approval against exactly this call.
            ref = CallRef(call_id=call_id, thread_id=current_thread.get())
            result = await mount.call(
                mount.server.call_tool(name, dict(args), meta={CALL_META: ref.model_dump()})
            )
            # Its content blocks repeat `structuredContent`; the model reads the result once.
            # Dumped by alias: the model reads the wire's names (`isError`, `mimeType`).
            kept = {"content" if result.content else "structured_content"}
            if result.is_error:
                kept.add("is_error")
            shown = result.model_dump(mode="json", include=kept, exclude_none=True, by_alias=True)
            content = without_images(JSON.validate_python(shown), images)
            if result.is_error:
                # The server's error text tells the model how to recover.
                raise ToolErrorResult(content)
            return content

        return await gated(
            context, call_id, f"{mount.name}/{name}", args, execute, images=images, mcp=True
        )

    return HarnessTool(
        name=f"{mount.name}__{name}",
        policy_name=f"{mount.name}/{name}",
        description=description or "MCP tool",
        input_schema=cast(Mapping[str, JsonValue], schema),
        invoke=invoke,
    )


def without_images(result: JsonValue, images: list[tuple[str, str]]) -> JsonValue:
    """Move an MCP result's image blocks to `images`; the journal keeps a marker for each."""
    blocks = result.get("content") if isinstance(result, dict) else None
    if not isinstance(result, dict) or not isinstance(blocks, list):
        return result
    kept: list[JsonValue] = []
    for block in blocks:
        data = block.get("data") if isinstance(block, dict) else None
        media = block.get("mimeType") if isinstance(block, dict) else None
        if isinstance(block, dict) and block.get("type") == "image" and isinstance(data, str):
            media = media if isinstance(media, str) else "application/octet-stream"
            images.append((media, data))
            size = len(data) * 3 // 4 - data[-2:].count("=")
            marker: JsonValue = {"type": "text", "text": f"[image {media} {size}]"}
            block = marker
        kept.append(block)
    return {**result, "content": kept}
