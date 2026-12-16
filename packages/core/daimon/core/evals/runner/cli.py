"""`CliTurns`: a CLI arm's turns, on Claude Code or Codex CLI. An item gets a pod running the
`cli` executor (`apps/eval-sandbox`), with the arm's context profile in its workspace. Each
turn posts the prompt to the pod's turn server, which runs the CLI once; the CLI's MCP traffic
to the item's live targets leaves through the gateway to the world, whose relay logs it. The
JSONL the CLI printed becomes the turn's state (the pure parsers below), and what it used is
recorded against the eval tenant (`eval_cli`) and added to the item's meter."""

from __future__ import annotations

import asyncio
import re
import secrets
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Final

import httpx
import structlog
from anthropic.types.beta.sessions import BetaManagedAgentsTextBlock
from daimon.core.evals.eval_tenant import eval_tenant, item_channel
from daimon.core.evals.format import Usage
from daimon.core.evals.runner.harness import PORT
from daimon.core.evals.runner.item import TurnRequest
from daimon.core.evals.runner.turns import PodSettings, start_pod
from daimon.core.evals.sandbox.runtime import PodHandle, SandboxError
from daimon.core.evals.world.dispatch import FakeWorld
from daimon.core.evals.world.http_app import TARGET_SUFFIX
from daimon.core.pricing import UsageTokens, cost_of_bucket, side_call_rates
from daimon.core.turn.state import ContentBlock, TextBlock, ToolUseBlock, TurnState
from daimon.core.usage_recording import record_auxiliary_usage
from mux.contracts.ids import Provider
from mux.profiles import CLI_PROVIDERS, CONTROL_PLANE_HOSTS
from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

"""Whose models each CLI calls, with the key in `cli_config`."""
KEYS: Final[Mapping[str, tuple[str, str, str]]] = {
    "claude_code": ("ANTHROPIC_API_KEY", "x-api-key", "{}"),
    "codex_cli": ("CODEX_API_KEY", "authorization", "Bearer {}"),
}
"""Each CLI's key variable, and the header the gateway sets it in on calls to its provider."""
PLACEHOLDER_KEY: Final = "set-by-the-eval-gateway"
_HOST_LABEL: Final = re.compile(r"[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?")
_CONNECT_TRIES: Final = 60
"""Seconds the pod's turn server may take to listen once the pod is ready."""
_GRACE_S: Final = 60
"""How long past the item's time limit a turn's request waits, while its watcher stops it."""


class CliError(RuntimeError):
    """The CLI's turn failed: its own error, or it exited without finishing."""


@dataclass(frozen=True)
class ModelUse:
    model: str
    input_tokens: int
    """Uncached input."""
    output_tokens: int
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0


@dataclass(frozen=True)
class CliTurn:
    state: TurnState
    session: str | None
    usage: list[ModelUse]
    error: str | None = None


def _result(text: str) -> list[BetaManagedAgentsTextBlock]:
    return [BetaManagedAgentsTextBlock(type="text", text=text)]


def _tool(id_: str, name: str, args: dict[str, object], server: str | None) -> ToolUseBlock:
    return ToolUseBlock(kind="tool_use", id=id_, name=name, input=args, mcp_server_name=server,
                        type="agent.mcp_tool_use" if server else "agent.tool_use")  # fmt: skip


def _done(block: ToolUseBlock, text: str, failed: bool) -> ToolUseBlock:
    return replace(block, status="failed" if failed else "complete", is_error=failed,
                   result_content=_result(text))  # fmt: skip


class _Part(BaseModel):
    type: str
    text: str | None = None


def _texts(content: str | list[_Part] | None) -> str:
    if isinstance(content, str):
        return content
    return "\n".join(p.text for p in content or () if p.text is not None)


class _ClaudeBlock(BaseModel):
    type: str
    text: str | None = None
    id: str = ""
    name: str = ""
    input: dict[str, JsonValue] = Field(default_factory=dict[str, JsonValue])
    tool_use_id: str = ""
    content: str | list[_Part] | None = None
    is_error: bool = False


class _ClaudeTokens(BaseModel):
    """Totals in `usage` (snake case) or per model in `modelUsage` (camel case)."""

    model_config = ConfigDict(populate_by_name=True)
    input_tokens: int = Field(0, validation_alias="inputTokens")
    output_tokens: int = Field(0, validation_alias="outputTokens")
    cache_read_input_tokens: int = Field(0, validation_alias="cacheReadInputTokens")
    cache_creation_input_tokens: int = Field(0, validation_alias="cacheCreationInputTokens")

    def use(self, model: str) -> ModelUse:
        return ModelUse(model, self.input_tokens, self.output_tokens,
                        self.cache_read_input_tokens, self.cache_creation_input_tokens)  # fmt: skip


class _ClaudeMessage(BaseModel):
    id: str = ""
    model: str = ""
    content: str | list[_ClaudeBlock] = ""
    usage: _ClaudeTokens | None = None


class _ClaudeEvent(BaseModel):
    type: str
    subtype: str | None = None
    session_id: str | None = None
    message: _ClaudeMessage | None = None
    is_error: bool = False
    result: str | None = None
    usage: _ClaudeTokens | None = None
    model_usage: dict[str, _ClaudeTokens] | None = Field(None, alias="modelUsage")


def parse_claude_code(stdout: str, model: str) -> CliTurn:
    """`claude -p --output-format stream-json`: assistant text and tool uses, the tool results
    that follow, and the final `result` with the session id and usage by model; without one
    (a stopped turn), the usage its messages reported. MCP tools are `mcp__<server>__<tool>`;
    built-in tools keep their name and input."""
    content: list[ContentBlock] = []
    at: dict[str, int] = {}
    reported: dict[str, ModelUse] = {}
    session: str | None = None
    final: _ClaudeEvent | None = None
    for line in stdout.splitlines():
        try:
            event = _ClaudeEvent.model_validate_json(line)
        except ValidationError:
            continue
        session = event.session_id or session
        blocks = event.message.content if event.message else ""
        if event.type == "assistant" and event.message and event.message.usage:
            # Each block of a message repeats its usage, so the latest one per message counts.
            reported[event.message.id] = event.message.usage.use(event.message.model or model)
        for block in blocks if isinstance(blocks, list) else ():
            if event.type == "assistant" and block.type == "text" and block.text:
                content.append(TextBlock("text", block.text))
            elif event.type == "assistant" and block.type == "tool_use":
                server, name = None, block.name
                if name.startswith("mcp__") and name.count("__") >= 2:
                    _, server, name = name.split("__", 2)
                at[block.id] = len(content)
                content.append(_tool(block.id, name, dict(block.input), server))
            elif block.type == "tool_result" and (n := at.get(block.tool_use_id)) is not None:
                used = content[n]
                assert isinstance(used, ToolUseBlock)
                content[n] = _done(used, _texts(block.content), block.is_error)
        if event.type == "result":
            final = event
    if final is None:
        error = "the CLI ended without a result"
        return CliTurn(TurnState(content=content), session, list(reported.values()), error)
    if final.model_usage:
        usage = [t.use(m) for m, t in final.model_usage.items()]
    else:
        usage = [final.usage.use(model)] if final.usage else []
    failed = final.is_error or final.subtype != "success"
    error = (final.result or final.subtype or "error") if failed else None
    return CliTurn(TurnState(content=content), session, usage, error)


class _CodexError(BaseModel):
    message: str = ""


class _CodexResult(BaseModel):
    content: list[_Part] = Field(default_factory=list[_Part])


class _CodexItem(BaseModel):
    model_config = ConfigDict(extra="allow")
    id: str = ""
    type: str
    text: str | None = None
    command: str | None = None
    aggregated_output: str | None = None
    exit_code: int | None = None
    server: str | None = None
    tool: str | None = None
    arguments: JsonValue = None
    result: _CodexResult | None = None
    error: _CodexError | None = None
    status: str | None = None


class _CodexTokens(BaseModel):
    input_tokens: int = 0
    """Includes the cached input."""
    cached_input_tokens: int = 0
    output_tokens: int = 0


class _CodexEvent(BaseModel):
    type: str
    thread_id: str | None = None
    item: _CodexItem | None = None
    usage: _CodexTokens | None = None
    error: _CodexError | None = None
    message: str | None = None


def _codex_block(item: _CodexItem) -> ContentBlock | None:
    match item.type:
        case "agent_message":
            return TextBlock("text", item.text or "")
        case "reasoning" | "todo_list":
            return None
        case "command_execution":
            block = _tool(item.id, "shell", {"command": item.command}, None)
            return _done(block, item.aggregated_output or "", item.exit_code != 0)
        case "mcp_tool_call":
            args = (
                item.arguments
                if isinstance(item.arguments, dict)
                else {"arguments": item.arguments}
            )
            block = _tool(item.id, item.tool or "", dict(args), item.server)
            text = item.error.message if item.error else _texts(item.result and item.result.content)
            return _done(block, text, item.error is not None or item.status == "failed")
        case _:
            shown = item.model_dump(
                mode="json", exclude={"id", "type", "status"}, exclude_none=True
            )
            return _done(_tool(item.id, item.type, shown, None), "", item.status == "failed")


def parse_codex(stdout: str, model: str) -> CliTurn:
    """`codex exec --json`: each finished item (messages, commands, MCP tool calls, other tools
    by type), the thread id, and the turn's usage; `turn.failed` or `error` fails it."""
    content: list[ContentBlock] = []
    session: str | None = None
    usage: list[ModelUse] = []
    error: str | None = "the CLI stopped before it finished"
    for line in stdout.splitlines():
        try:
            event = _CodexEvent.model_validate_json(line)
        except ValidationError:
            continue
        session = event.thread_id or session
        if event.type == "item.completed" and event.item is not None:
            if (block := _codex_block(event.item)) is not None:
                content.append(block)
        elif event.type == "turn.completed" and event.usage is not None:
            tokens = event.usage
            usage.append(ModelUse(model, tokens.input_tokens - tokens.cached_input_tokens,
                                  tokens.output_tokens, tokens.cached_input_tokens))  # fmt: skip
            error = None
        elif event.type in ("turn.failed", "error"):
            error = (event.error.message if event.error else event.message) or event.type
    return CliTurn(TurnState(content=content), session, usage, error)


PARSERS: Final[Mapping[str, Callable[[str, str], CliTurn]]] = {
    "claude_code": parse_claude_code, "codex_cli": parse_codex,
}  # fmt: skip


class _SoFar(BaseModel):
    stdout: str


class _Ran(_SoFar):
    exit_code: int
    stderr: str = ""


def live_usage(uses: list[ModelUse]) -> Usage:
    """What a running turn used so far, at base rates; no cost while a model has no price."""
    costs: list[float | None] = []
    for use in uses:
        try:
            rates = side_call_rates(use.model)
        except KeyError:
            rates = None
        tokens = UsageTokens(use.input_tokens, use.output_tokens, use.cache_write_tokens,
                             use.cache_read_tokens)  # fmt: skip
        costs.append(cost_of_bucket(tokens, rates, long_prompt=False))
    return Usage(
        input_tokens=sum(u.input_tokens for u in uses) or None,
        output_tokens=sum(u.output_tokens for u in uses) or None,
        cache_read_tokens=sum(u.cache_read_tokens for u in uses) or None,
        cache_write_tokens=sum(u.cache_write_tokens for u in uses) or None,
        cost_usd=None if None in costs else sum(c for c in costs if c is not None),
    )


@dataclass
class _Item:
    token: str
    pod: PodHandle | None = None
    session: str | None = None


class CliTurns:
    """`pods` names the CLI image; `config` holds the CLIs' provider keys (`cli_config`). The
    pod gets only the arm's own key, in its gateway: the CLI's variable holds a placeholder."""

    def __init__(
        self, sessions: async_sessionmaker[AsyncSession], world: FakeWorld, pods: PodSettings,
        config: Mapping[str, str], markup: Decimal = Decimal("1.0"),
        client: Callable[[], httpx.AsyncClient] = httpx.AsyncClient, poll_s: float = 5.0,
    ) -> None:  # fmt: skip
        self._sessions, self._world, self._pods, self._config = sessions, world, pods, config
        self._markup, self._client, self._poll_s = markup, client, poll_s
        self._items: dict[uuid.UUID, _Item] = {}

    async def turn(self, request: TurnRequest) -> None:
        live = request.arm.live
        assert live is not None and live.backend in PARSERS, "a CLI arm"
        parse, provider = PARSERS[live.backend], CLI_PROVIDERS[live.backend]
        item = self._items.get(request.item_id) or await self._open(request)
        limit = request.time_left.total_seconds() + _GRACE_S if request.time_left else None
        post = asyncio.create_task(self._post(item, request.text, limit))
        stop = asyncio.create_task(request.cancel.wait())
        follow = asyncio.create_task(
            self._follow(item, request, lambda out: parse(out, live.model))
        )
        try:
            await asyncio.wait({post, stop}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            stop.cancel()
            follow.cancel()
            request.meter.live = None
        failed = post.done() and post.exception() is not None
        if not post.done() or failed:
            # Stopped (cancel, time limit, cap) or lost: what the CLI printed so far is metered.
            post.cancel()
            await asyncio.gather(post, return_exceptions=True)
            used = parse(await self._call(item, "POST", "stop"), live.model).usage
            await self._meter(request, provider, used)
            request.meter.unpriced |= not used
            if failed:
                post.result()
            return
        ran = post.result()
        parsed = parse(ran.stdout, live.model)
        item.session = parsed.session or item.session
        await self._meter(request, provider, parsed.usage)
        if parsed.error is None and ran.exit_code == 0:
            await request.surface.on_terminal_success(parsed.state)
            return
        log.warning("eval_cli.turn_failed", item_id=str(request.item_id),
                    exit_code=ran.exit_code, stderr=ran.stderr[-500:])  # fmt: skip
        error = CliError(parsed.error or f"the CLI exited with {ran.exit_code}")
        await request.surface.on_terminal_failure(parsed.state, error)

    async def _follow(
        self, item: _Item, request: TurnRequest, parse: Callable[[str], CliTurn]
    ) -> None:
        """The running turn's spend, from its output so far, for the item's cap watcher."""
        latest = [Usage()]
        request.meter.live = lambda: latest[0]
        while True:
            await asyncio.sleep(self._poll_s)
            latest[0] = live_usage(parse(await self._call(item, "GET", "partial")).usage)

    async def _call(self, item: _Item, method: str, path: str) -> str:
        """The running turn's output so far (`partial`), or after ending it (`stop`)."""
        assert item.pod is not None
        try:
            async with self._client() as client:
                reply = await client.request(
                    method, f"http://{item.pod.address}:{PORT}/{path}", timeout=60,
                    headers={"authorization": f"Bearer {item.token}"},
                )  # fmt: skip
                reply.raise_for_status()
                return _SoFar.model_validate_json(reply.content).stdout
        except (httpx.HTTPError, ValidationError) as error:
            log.warning("eval_cli.call_failed", path=path, error=type(error).__name__)
            return ""

    async def close(self, item_id: uuid.UUID) -> None:
        item = self._items.pop(item_id, None)
        if item is not None and item.pod is not None:
            await self._pods.runtime.stop(item.pod)

    async def _open(self, request: TurnRequest) -> _Item:
        live, case = request.arm.live, request.case
        assert live is not None
        names = [t.name for t in case.world.targets or ()]
        if bad := [n for n in names if not _HOST_LABEL.fullmatch(n)]:
            raise ValueError(f"CLI arms reach targets by host name; not one: {bad}")
        variable, header, value = KEYS[live.backend]
        if variable not in self._config:
            raise ValueError(f"CLI arms on {live.backend} need {variable} in cli_config")
        item = self._items[request.item_id] = _Item(secrets.token_urlsafe(32))
        provider_hosts = CONTROL_PLANE_HOSTS[CLI_PROVIDERS[live.backend]]
        config = {variable: PLACEHOLDER_KEY, "CLI_KIND": live.backend, "CLI_MODEL": live.model,
                  "CLI_TOKEN": item.token, "CLI_TARGETS": ",".join(names)}  # fmt: skip
        item.pod = await start_pod(
            self._pods, self._world, request, "cli", config,
            control_plane=provider_hosts, exec_header_hosts=provider_hosts,
            targets=frozenset(f"{n}{TARGET_SUFFIX}" for n in names),
            exec_headers={header: value.format(self._config[variable])},
        )  # fmt: skip
        if item.pod.address is None:
            raise SandboxError(f"eval pod {item.pod.id} has no address for its turn server")
        return item

    async def _post(self, item: _Item, text: str, limit: float | None) -> _Ran:
        assert item.pod is not None
        url = f"http://{item.pod.address}:{PORT}/turn"
        headers = {"authorization": f"Bearer {item.token}"}
        async with self._client() as client:
            for _ in range(_CONNECT_TRIES):
                try:
                    reply = await client.post(url, json={"prompt": text, "session": item.session},
                                              headers=headers, timeout=limit)  # fmt: skip
                except httpx.ConnectError:
                    await asyncio.sleep(1)
                    continue
                reply.raise_for_status()
                return _Ran.model_validate_json(reply.content)
        raise SandboxError("the CLI's turn server never answered")

    async def _meter(self, request: TurnRequest, provider: Provider, usage: list[ModelUse]) -> None:
        tenant = await eval_tenant(self._sessions)
        for use in usage:
            try:
                cost = await record_auxiliary_usage(
                    purpose="eval_cli", provider=provider, sessionmaker=self._sessions,
                    tenant_id=tenant, platform_user_id=None, model_id=use.model,
                    input_tokens=use.input_tokens, output_tokens=use.output_tokens,
                    cache_read_input_tokens=use.cache_read_tokens,
                    cache_write_input_tokens=use.cache_write_tokens,
                    managed_session_id=f"eval-cli:{request.item_id}", summed=True,
                    channel_id=item_channel(request.item_id), markup=self._markup,
                )  # fmt: skip
            except KeyError:
                # No price: the item's agent cost counts at least its hold (`ItemMeter`).
                log.warning("eval_cli.unpriced_model", model=use.model)
                cost = None
            request.meter.add(Usage(
                input_tokens=use.input_tokens or None, output_tokens=use.output_tokens or None,
                cache_read_tokens=use.cache_read_tokens or None,
                cache_write_tokens=use.cache_write_tokens or None, cost_usd=cost,
            ))  # fmt: skip
