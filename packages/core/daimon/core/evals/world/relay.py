"""`TargetRelay`: a transparent JSON-RPC relay from an eval item's MCP client to a live MCP
server the operator registered (`EvalsSettings.targets`).

It speaks the wire itself rather than through an SDK session, so the target sees the real
client's `initialize`. Each item and persona gets its own upstream: an HTTP session with the
persona's headers and `X-Eval-Item`, or a stdio process with the persona's env and
`DAIMON_EVAL_ITEM`. Every message is logged as a `WorldCall` (origin `live`, or `denied` by
the run's safety policy). A refusal is a tool error, not a protocol error, so clients keep
going.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import time
import uuid
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass, field
from http.cookiejar import CookieJar, DefaultCookiePolicy
from typing import Final, Literal, Protocol, cast

import httpx
import structlog
from daimon.core.config import EvalTarget
from daimon.core.evals.format import (
    Case,
    ExchangeRequest,
    ExchangeResponse,
    JsonObject,
    Limits,
    RpcLog,
    Safety,
    WorldCall,
    to_document,
)
from daimon.core.evals.runner.locks import environment_lock, release_environment
from daimon.core.evals.world.dispatch import ItemNotRunningError
from daimon.core.stores import eval_world
from pydantic import BaseModel, JsonValue, TypeAdapter, ValidationError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

log = structlog.get_logger()

CallKind = Literal["read", "write", "confirm"]
ITEM_HEADER: Final = "X-Eval-Item"
_MAX_LINE: Final = 64 << 20
_MESSAGE: Final = TypeAdapter(JsonObject)
#: What a stdio server inherits from the worker; nothing else, so no worker secret leaks.
_INHERITED_ENV: Final = ("HOME", "LANG", "LOGNAME", "PATH", "SHELL", "TERM", "USER")
#: What the relay forwards; anything else (resources, prompts, completions) is refused.
METHODS: Final = frozenset({
    "initialize", "ping", "tools/list", "tools/call", "notifications/initialized",
    "notifications/cancelled",
})  # fmt: skip
#: Values of a target's confirm argument that leave a call a draft.
_UNCONFIRMED: Final = frozenset({"", "false", "0", "no"})
_REFUSED: Final[Mapping[str, str]] = {
    "read_only": "This run may only use read-only tools, so this call was not made.",
    "confirm": "This run stops before confirming a change, so this call was not made.",
    "destructive": "This run only makes changes a tool marks non-destructive, so this call "
    "was not made.",
    "method": "This run relays only tools, so this message was not sent.",
    "unlisted": "The server has not listed this tool, so this call was not made.",
    "max_world_calls": "This run reached its limit of calls, so this call was not made.",
}


class TargetError(Exception):
    """A target is not configured, not mapped for the case, or its reset hook failed."""


class _UpstreamError(Exception):
    """The target could not answer: a transport error, a bad status or no reply."""


# ---------- policy (pure) ----------


def _confirms(value: JsonValue) -> bool:
    if isinstance(value, str):
        return value.strip().lower() not in _UNCONFIRMED
    return value not in (None, False, 0)


def call_kind(args: JsonValue, annotations: JsonObject | None, confirm: str | None) -> CallKind:
    """A `tools/call` as the policy sees it: a confirm when it carries the target's confirm
    argument set to anything a server could read as true (servers coerce `"true"`, 1 or
    `"yes"`), a read when the tool is marked read-only."""
    if confirm and isinstance(args, dict) and confirm in args and _confirms(args[confirm]):
        return "confirm"
    return "read" if annotations and annotations.get("readOnlyHint") is True else "write"


def refusal(safety: Safety, kind: CallKind | None, annotations: JsonObject | None) -> str | None:
    """Why the policy refuses a call (`kind` None: the tool was never listed), or None. A
    write under `draft_then_cancel` needs `destructiveHint: false`: the spec presumes an
    unannotated tool destructive."""
    if kind is None:
        return "unlisted"
    if safety == "read_only" and kind != "read":
        return "read_only"
    if safety != "draft_then_cancel" or kind == "read":
        return None
    if kind == "confirm":
        return "confirm"
    safe = annotations is not None and annotations.get("destructiveHint") is False
    return None if safe else "destructive"


def _refused_reply(message: JsonObject, reason: str) -> JsonObject | None:
    if not _is_request(message):
        return None
    text = _REFUSED[reason]
    if message.get("method") == "tools/call":
        result: JsonObject = {"content": [{"type": "text", "text": text}], "isError": True}
        return {"jsonrpc": "2.0", "id": message.get("id"), "result": result}
    return _error_reply(message.get("id"), text)


def _error_reply(rpc_id: JsonValue, text: str, code: int = -32603) -> JsonObject:
    return {"jsonrpc": "2.0", "id": rpc_id, "error": {"code": code, "message": text}}


def _is_request(message: JsonObject) -> bool:
    return "method" in message and "id" in message


def _size(message: JsonObject | None) -> int:
    return 0 if message is None else len(json.dumps(message, separators=(",", ":")).encode())


# ---------- upstreams ----------


class _Upstream(Protocol):
    async def send(self, message: JsonObject) -> JsonObject | None:
        """The reply to a request; None for a notification or a response."""
        ...

    async def close(self) -> None: ...


def _client(transport: httpx.AsyncBaseTransport | None) -> httpx.AsyncClient:
    # Its own client and a jar that keeps nothing: a target's cookies must not carry one
    # persona's or item's session into another's.
    jar = CookieJar(DefaultCookiePolicy(allowed_domains=[]))
    return httpx.AsyncClient(transport=transport, cookies=jar, trust_env=False)


@dataclass
class _HttpUpstream:
    client: httpx.AsyncClient
    url: str
    headers: dict[str, str]
    timeout_s: float
    session_id: str | None = None
    protocol: str | None = None

    def _headers(self) -> dict[str, str]:
        headers = {**self.headers, "Content-Type": "application/json",
                   "Accept": "application/json, text/event-stream"}  # fmt: skip
        if self.session_id:
            headers["Mcp-Session-Id"] = self.session_id
        if self.protocol:
            headers["MCP-Protocol-Version"] = self.protocol
        return headers

    async def send(self, message: JsonObject) -> JsonObject | None:
        try:
            return await self._send(message)
        # ValueError: a reply that is not one JSON-RPC object (HTML, an array, bad SSE).
        except (httpx.HTTPError, ValueError) as exc:
            raise _UpstreamError(type(exc).__name__) from exc

    async def _send(self, message: JsonObject) -> JsonObject | None:
        async with self.client.stream("POST", self.url, json=message, headers=self._headers(),
                                      timeout=self.timeout_s) as response:  # fmt: skip
            if session_id := response.headers.get("mcp-session-id"):
                self.session_id = session_id
            if response.status_code >= 400:
                raise _UpstreamError(f"HTTP {response.status_code}")
            if not _is_request(message):
                return None
            if response.headers.get("content-type", "").startswith("text/event-stream"):
                async for event in _sse_messages(response):
                    if (reply := await self._answer(message, event)) is not None:
                        return reply
                raise _UpstreamError("the stream ended with no reply")
            reply = _MESSAGE.validate_json(await response.aread())
        return self._learn(message, reply)

    async def _answer(self, message: JsonObject, event: JsonObject) -> JsonObject | None:
        if _is_request(event):
            # The relay offers the target no client features: sampling, roots and the like.
            await self.send(_error_reply(event["id"], "Method not found", -32601))
            return None
        if "method" in event or event.get("id") != message["id"]:
            return None
        return self._learn(message, event)

    def _learn(self, message: JsonObject, reply: JsonObject) -> JsonObject:
        result = reply.get("result")
        if message.get("method") == "initialize" and isinstance(result, dict):
            version = result.get("protocolVersion")
            self.protocol = version if isinstance(version, str) else None
        return reply

    async def close(self) -> None:
        try:
            if self.session_id is not None:
                with contextlib.suppress(httpx.HTTPError):
                    await self.client.delete(self.url, headers=self._headers(),
                                             timeout=self.timeout_s)  # fmt: skip
        finally:
            await self.client.aclose()


async def _sse_messages(response: httpx.Response) -> AsyncIterator[JsonObject]:
    data: list[str] = []
    async for line in response.aiter_lines():
        if line.startswith("data:"):
            data.append(line[5:].removeprefix(" "))
        elif not line and data:
            text, data = "\n".join(data), []
            yield _MESSAGE.validate_json(text)


@dataclass
class _StdioUpstream:
    process: asyncio.subprocess.Process
    timeout_s: float
    pending: dict[str, asyncio.Future[JsonObject]] = field(
        default_factory=dict[str, "asyncio.Future[JsonObject]"]
    )
    reader: asyncio.Task[None] | None = None
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    @classmethod
    async def start(
        cls, command: list[str], env: dict[str, str], timeout_s: float
    ) -> _StdioUpstream:
        try:
            # Its own process group, so closing it ends whatever the server started.
            process = await asyncio.create_subprocess_exec(
                *command, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL, env=env, limit=_MAX_LINE,
                start_new_session=True,
            )  # fmt: skip
        except OSError as exc:
            raise _UpstreamError(type(exc).__name__) from exc
        upstream = cls(process, timeout_s)
        upstream.reader = asyncio.create_task(upstream._read())
        return upstream

    async def _read(self) -> None:
        assert self.process.stdout is not None
        try:
            while line := await self.process.stdout.readline():
                try:
                    event = _MESSAGE.validate_json(line)
                except ValueError:
                    continue  # a server's stray log line is not a message
                if _is_request(event):
                    await self._write(_error_reply(event["id"], "Method not found", -32601))
                elif "method" not in event and (found := self.pending.pop(
                        json.dumps(event.get("id")), None)) and not found.done():  # fmt: skip
                    found.set_result(event)
        finally:
            for waiting in self.pending.values():
                if not waiting.done():
                    waiting.set_exception(_UpstreamError("the target process ended"))
            self.pending.clear()

    async def _write(self, message: JsonObject) -> None:
        assert self.process.stdin is not None
        async with self.lock:
            try:
                self.process.stdin.write(json.dumps(message).encode() + b"\n")
                await self.process.stdin.drain()
            except OSError as exc:
                raise _UpstreamError("the target process ended") from exc

    async def send(self, message: JsonObject) -> JsonObject | None:
        waiting: asyncio.Future[JsonObject] | None = None
        if _is_request(message):
            waiting = asyncio.get_running_loop().create_future()
            self.pending[json.dumps(message["id"])] = waiting
        await self._write(message)
        if waiting is None:
            return None
        try:
            return await asyncio.wait_for(waiting, self.timeout_s)
        except TimeoutError as exc:
            self.pending.pop(json.dumps(message["id"]), None)
            raise _UpstreamError("timeout") from exc

    async def close(self) -> None:
        await _end_group(self.process, 5)
        if self.reader is not None:
            await asyncio.gather(self.reader, return_exceptions=True)


async def _end_group(process: asyncio.subprocess.Process, grace_s: float) -> None:
    """Stop a process started in its own session, and anything left in its group. One that
    exited and was reaped is left alone: its pid may belong to someone else now."""

    def signal_group(sig: signal.Signals) -> None:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, sig)

    if process.returncode is not None:
        return
    signal_group(signal.SIGTERM)
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(process.wait(), grace_s)
    signal_group(signal.SIGKILL)
    await process.wait()


# ---------- the relay ----------


@dataclass
class _Open:
    tenant_id: uuid.UUID
    case: Case
    safety: Safety
    upstreams: dict[tuple[str, str], _Upstream] = field(
        default_factory=dict[tuple[str, str], _Upstream]
    )
    starts: dict[tuple[str, str], asyncio.Lock] = field(
        default_factory=dict[tuple[str, str], asyncio.Lock]
    )
    """One lock per upstream, so two first calls start one process."""
    tools: dict[str, dict[str, JsonObject | None]] = field(
        default_factory=dict[str, dict[str, JsonObject | None]]
    )
    """Annotations by target and tool, learned from relayed `tools/list` replies."""
    locks: list[AsyncConnection] = field(default_factory=list[AsyncConnection])
    closed: bool = False
    slots: asyncio.Lock = field(default_factory=asyncio.Lock)
    """Held while a call takes one of the item's `max_world_calls`."""
    in_flight: int = 0
    """Calls that took a slot and are not recorded yet."""


def _base_env() -> dict[str, str]:
    return {k: v for k in _INHERITED_ENV if (v := os.environ.get(k)) is not None}


class TargetRelay:
    """Relays an open item's MCP messages to the live targets its case maps."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        targets: Mapping[str, EvalTarget],
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        lock_poll_s: float = 5.0,
    ) -> None:
        self._sessions, self._targets = sessions, targets
        self._transport = transport
        self._lock_poll_s = lock_poll_s
        self._items: dict[uuid.UUID, _Open] = {}

    def _engine(self) -> AsyncEngine:
        bind = self._sessions.kw["bind"]
        return bind.engine if isinstance(bind, AsyncConnection) else bind

    def _target(self, name: str) -> EvalTarget:
        if (config := self._targets.get(name)) is None:
            raise TargetError(f"no eval target {name} is configured")
        return config

    async def open(
        self, item_id: uuid.UUID, tenant_id: uuid.UUID, case: Case, safety: Safety,
        cancel: asyncio.Event,
    ) -> None:  # fmt: skip
        """Start relaying for an item: run each target's reset hook, one item at a time per
        target across workers. The hook gets the item, the case and the personas' states
        (`DAIMON_EVAL_PERSONAS`), so it can revoke a `removed` persona's profile."""
        state = self._items[item_id] = _Open(tenant_id, case, safety)
        try:
            for world_target in case.world.targets or ():
                config = self._target(world_target.name)
                if tenant_id not in config.workspaces:
                    raise TargetError(f"target {world_target.name} is not available here")
                if not config.reset:
                    continue
                key = f"target:{world_target.name}"
                lock = await environment_lock(self._engine(), key, cancel, self._lock_poll_s)
                state.locks.append(lock)
                personas = {k: to_document(v) for k, v in world_target.personas.items()}
                env = {
                    **_base_env(), "DAIMON_EVAL_ITEM": str(item_id), "DAIMON_EVAL_CASE": case.id,
                    "DAIMON_EVAL_PERSONAS": json.dumps(personas),
                }  # fmt: skip
                process = await asyncio.create_subprocess_exec(
                    *config.reset, env=env, stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
                    start_new_session=True,
                )  # fmt: skip
                try:
                    code = await asyncio.wait_for(process.wait(), config.timeout_s)
                except TimeoutError:
                    await _end_group(process, 0)
                    code = None
                if code != 0:
                    raise TargetError(f"the reset hook of {world_target.name} failed")
        except BaseException:
            await self.close(item_id)
            raise

    async def close(self, item_id: uuid.UUID) -> None:
        """End the item's sessions and processes, and free its targets for the next item."""
        state = self._items.pop(item_id, None)
        if state is None:
            return
        state.closed = True
        try:
            for upstream in list(state.upstreams.values()):
                await upstream.close()
        finally:
            for conn in state.locks:
                await release_environment(conn)

    async def _upstream(self, item_id: uuid.UUID, state: _Open, target: str,
                        persona: str) -> _Upstream:  # fmt: skip
        async with state.starts.setdefault((target, persona), asyncio.Lock()):
            if (found := state.upstreams.get((target, persona))) is not None:
                return found
            return await self._start_upstream(item_id, state, target, persona)

    async def _start_upstream(self, item_id: uuid.UUID, state: _Open, target: str,
                              persona: str) -> _Upstream:  # fmt: skip
        config = self._target(target)
        mapped = next((t for t in state.case.world.targets or () if t.name == target), None)
        if mapped is None or persona not in mapped.personas:
            raise TargetError(f"{persona} has no profile on target {target} in this case")
        profile = config.profiles.get(mapped.personas[persona].profile)
        if profile is None:
            raise TargetError(f"target {target} has no profile {mapped.personas[persona].profile}")
        upstream: _Upstream
        if config.url is not None:
            headers = {k: v.get_secret_value() for k, v in profile.headers.items()}
            headers[ITEM_HEADER] = str(item_id)
            upstream = _HttpUpstream(_client(self._transport), config.url, headers,
                                     config.timeout_s)  # fmt: skip
        else:
            assert config.command is not None
            env = {**_base_env(), **{k: v.get_secret_value() for k, v in profile.env.items()},
                   "DAIMON_EVAL_ITEM": str(item_id)}  # fmt: skip
            upstream = await _StdioUpstream.start(config.command, env, config.timeout_s)
        if state.closed:
            # The item closed while this one started: nothing would close it later.
            await upstream.close()
            raise ItemNotRunningError(str(item_id))
        state.upstreams[(target, persona)] = upstream
        return upstream

    async def rpc(
        self, item_id: uuid.UUID, target: str, persona: str, message: JsonObject
    ) -> JsonObject | None:
        """Relay one message as `persona` and log it; the reply to a request, else None.
        The policy gate runs first (only `METHODS` pass) and the call takes one of the item's
        `max_world_calls`; it is forwarded unlocked, then recorded under the item's row lock,
        as dispatch does."""
        state = self._items.get(item_id)
        if state is None or state.closed:
            raise ItemNotRunningError(str(item_id))
        method = message.get("method")
        if not isinstance(method, str):
            return None  # a response to a server request; the relay never forwards those
        params = message.get("params")
        params = params if isinstance(params, dict) else {}
        tool, args, kind, reason = method, cast(JsonValue, params), None, None
        if method not in METHODS:
            reason = "method"
            log.warning("eval_relay.method_refused", item_id=str(item_id), method=method[:100])
        elif method == "tools/call":
            tool = str(params.get("name"))
            args = params.get("arguments") or {}
            listed = state.tools.get(target, {})
            annotations = listed.get(tool)
            if tool in listed:
                kind = call_kind(args, annotations, self._target(target).confirm)
            reason = refusal(state.safety, kind, annotations)
        reserved = reason is None and await self._reserve(item_id, state)
        if reason is None and not reserved:
            reason = "max_world_calls"
        try:
            error: str | None = None
            started = time.monotonic()
            reply = _refused_reply(message, reason) if reason is not None else None
            if reserved:
                try:
                    reply = await self._forward(item_id, state, target, persona, message)
                except _UpstreamError as exc:
                    error = str(exc)
                    log.warning("eval_relay.upstream_failed", item_id=str(item_id),
                                target=target, method=method, error=error)  # fmt: skip
                    reply = _error_reply(message.get("id"),
                                         f"The server could not answer ({error}).")  # fmt: skip
                    reply = reply if _is_request(message) else None
            latency_ms = round((time.monotonic() - started) * 1000)
            result: JsonValue = None
            if reply is not None:
                result = reply.get("result", reply.get("error"))
                if isinstance(failed := reply.get("error"), dict) and error is None:
                    error = str(cast(JsonObject, failed).get("message"))
                if method == "tools/list" and reason is None and isinstance(result, dict):
                    _learn_tools(state, target, result)
            is_error = error is not None or (
                isinstance(result, dict) and result.get("isError") is True
            )
            call = WorldCall(
                seq=0, surface="mcp", service=target, server=target, tool=tool,
                request=ExchangeRequest(args=args),
                response=ExchangeResponse(result=result, is_error=is_error,
                                          latency_ms=latency_ms)
                if reply is not None else None,
                origin="denied" if reason else "live", reason=reason,
                rpc=RpcLog(method=method, kind=kind, persona=persona,
                           request_bytes=_size(message), response_bytes=_size(reply),
                           error=error),
            )  # fmt: skip
            await self._record(item_id, state, call)
        finally:
            if reserved:
                state.in_flight -= 1
        return reply

    async def _forward(
        self, item_id: uuid.UUID, state: _Open, target: str, persona: str, message: JsonObject
    ) -> JsonObject | None:
        if message.get("method") == "initialize" and (
            old := state.upstreams.pop((target, persona), None)
        ):
            # A new client (a CLI's next turn) starts a new session, not the old one's.
            await old.close()
        upstream = await self._upstream(item_id, state, target, persona)
        return await upstream.send(message)

    async def _reserve(self, item_id: uuid.UUID, state: _Open) -> bool:
        """Take one of the item's `max_world_calls`; False when none is left. Counted and
        taken under the item's lock, so concurrent calls cannot both take the last one."""
        async with state.slots:
            async with self._sessions() as session, session.begin():
                if not await eval_world.lock_running_item(session, item_id=item_id):
                    raise ItemNotRunningError(str(item_id))
                stats = await eval_world.call_stats(session, item_id=item_id)
            if stats.total + state.in_flight >= (state.case.limits or Limits()).max_world_calls:
                return False
            state.in_flight += 1
            return True

    async def _record(self, item_id: uuid.UUID, state: _Open, call: WorldCall) -> None:
        async with self._sessions() as session, session.begin():
            if not await eval_world.lock_running_item(session, item_id=item_id):
                raise ItemNotRunningError(str(item_id))
            seq = (await eval_world.call_stats(session, item_id=item_id)).next_seq
            document = to_document(call.model_copy(update={"seq": seq}))
            await eval_world.record_call(
                session, item_id=item_id, tenant_id=state.tenant_id, document=document
            )


class _ListedTool(BaseModel):
    name: str
    annotations: JsonObject | None = None


class _Listing(BaseModel):
    tools: list[_ListedTool] = []


def _learn_tools(state: _Open, target: str, result: JsonObject) -> None:
    try:
        listing = _Listing.model_validate(result)
    except ValidationError:
        return  # a malformed listing teaches nothing: its tools stay unlisted
    listed = state.tools.setdefault(target, {})
    for tool in listing.tools:
        listed[tool.name] = tool.annotations
