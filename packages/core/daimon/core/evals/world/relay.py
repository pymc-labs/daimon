"""`TargetRelay`: a transparent JSON-RPC relay from an eval item's MCP client to a suite's live
MCP server (`SuiteTarget`), a server the workspace's agents already connect.

It speaks the wire itself rather than through an SDK session, so the target sees the real
client's `initialize`. Each item and persona gets its own HTTP session through the pinned
client (public https only, no redirects), with the persona's login as a bearer token and
`X-Eval-Item`. Every message is logged as a `WorldCall` (origin `live`, or `denied` by the
run's safety policy). A refusal is a tool error, not a protocol error, so clients keep going.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
import uuid
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass, field
from http.cookiejar import CookieJar, DefaultCookiePolicy
from typing import Final, Literal, cast

import httpx
import structlog
from cryptography.fernet import MultiFernet
from daimon.core.evals.format import (
    Case,
    ExchangeRequest,
    ExchangeResponse,
    JsonObject,
    Limits,
    RpcLog,
    Safety,
    Suite,
    SuiteTarget,
    WorldCall,
    to_document,
)
from daimon.core.evals.runner.locks import environment_lock, release_environment
from daimon.core.evals.world.dispatch import ItemNotRunningError
from daimon.core.github_credentials import decrypt_token
from daimon.core.mcp_tool_call import Resolver, pinned_http_client, resolve_public_address
from daimon.core.stores import eval_target_logins, eval_world
from pydantic import BaseModel, JsonValue, TypeAdapter, ValidationError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

log = structlog.get_logger()

CallKind = Literal["read", "write", "confirm"]
ITEM_HEADER: Final = "X-Eval-Item"
TIMEOUT_S: Final = 30.0
"""Timeout of one relayed call, and of each step of a reset."""
_MESSAGE: Final = TypeAdapter(JsonObject)
#: What the relay says in its own `initialize`, for a reset call.
_HELLO: Final[JsonObject] = {
    "protocolVersion": "2025-06-18", "capabilities": {},
    "clientInfo": {"name": "daimon-evals", "version": "1"},
}  # fmt: skip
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
    """A target is not in the suite, a persona has no login, or the target's reset failed."""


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


def _client(transport: httpx.AsyncBaseTransport | None, resolve: Resolver) -> httpx.AsyncClient:
    # Its own client and a jar that keeps nothing: a target's cookies must not carry one
    # persona's or item's session into another's.
    client = pinned_http_client(resolve=resolve, transport=transport, timeout=TIMEOUT_S)
    client.cookies = httpx.Cookies(CookieJar(DefaultCookiePolicy(allowed_domains=[])))
    return client


@dataclass
class _HttpUpstream:
    client: httpx.AsyncClient
    url: str
    headers: dict[str, str]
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
        async with self.client.stream("POST", self.url, json=message,
                                      headers=self._headers()) as response:  # fmt: skip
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
                    await self.client.delete(self.url, headers=self._headers())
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


# ---------- the relay ----------


@dataclass
class _Open:
    tenant_id: uuid.UUID
    case: Case
    safety: Safety
    targets: dict[str, SuiteTarget]
    logins: dict[tuple[str, str], str] = field(default_factory=dict[tuple[str, str], str])
    """Token by target and profile, decrypted for this item only."""
    upstreams: dict[tuple[str, str], _HttpUpstream] = field(
        default_factory=dict[tuple[str, str], _HttpUpstream]
    )
    starts: dict[tuple[str, str], asyncio.Lock] = field(
        default_factory=dict[tuple[str, str], asyncio.Lock]
    )
    """One lock per upstream, so two first calls start one session."""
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


class TargetRelay:
    """Relays an open item's MCP messages to the live targets its case maps. `transport` and
    `resolve` are the wire and the name lookup under the pinned client, for tests."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        fernet: MultiFernet,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        resolve: Resolver = resolve_public_address,
        lock_poll_s: float = 5.0,
        lock_engine: AsyncEngine | None = None,
    ) -> None:
        self._sessions, self._fernet = sessions, fernet
        self._transport, self._resolve = transport, resolve
        self._lock_poll_s = lock_poll_s
        self._lock_engine = lock_engine
        self._items: dict[uuid.UUID, _Open] = {}

    def _engine(self) -> AsyncEngine:
        bind = self._sessions.kw["bind"]
        return bind.engine if isinstance(bind, AsyncConnection) else bind

    def _http(self, url: str, token: str, item_id: uuid.UUID) -> _HttpUpstream:
        headers = {"Authorization": f"Bearer {token}", ITEM_HEADER: str(item_id)}
        return _HttpUpstream(_client(self._transport, self._resolve), url, headers)

    async def open(
        self, item_id: uuid.UUID, tenant_id: uuid.UUID, suite_id: uuid.UUID, suite: Suite,
        case: Case, safety: Safety, cancel: asyncio.Event,
    ) -> None:  # fmt: skip
        """Start relaying for an item: load its personas' logins, then call each target's
        reset tool, one item at a time per target across workers."""
        targets = {t.name: t for t in suite.targets or ()}
        state = self._items[item_id] = _Open(tenant_id, case, safety, targets)
        locked: set[str] = set()
        try:
            for mapped in case.world.targets or ():
                if (target := targets.get(mapped.name)) is None:
                    raise TargetError(f"the suite has no target {mapped.name}")
                async with self._sessions() as session:
                    tokens = await eval_target_logins.list_tokens(
                        session, suite_id=suite_id, url=target.url
                    )
                wanted = {p.profile for p in mapped.personas.values()}
                wanted |= {target.reset.as_} if target.reset else set()
                for profile in sorted(wanted):
                    if profile not in tokens:
                        raise TargetError(f"target {target.name} has no login for {profile}")
                    state.logins[(target.name, profile)] = decrypt_token(
                        self._fernet, tokens[profile]
                    )
                if target.reset is None:
                    continue
                key = f"target:{tenant_id}:{target.url}"
                if key not in locked:
                    locked.add(key)
                    state.locks.append(
                        await environment_lock(
                            self._lock_engine or self._engine(), key, cancel, self._lock_poll_s
                        )
                    )
                removed = sorted({p.profile for p in mapped.personas.values()
                                  if p.state == "removed"})  # fmt: skip
                await self._reset(item_id, target, state.logins[(target.name, target.reset.as_)],
                                  removed)  # fmt: skip
        except BaseException:
            await self.close(item_id)
            raise

    async def _reset(
        self, item_id: uuid.UUID, target: SuiteTarget, token: str, removed: list[str]
    ) -> None:
        """Call the target's reset tool in a session of its own; any failure is TargetError."""
        assert target.reset is not None
        upstream = self._http(target.url, token, item_id)
        arguments: JsonObject = {"item": str(item_id), "removed": list(removed)}
        call: JsonObject = {"name": target.reset.tool, "arguments": arguments}
        try:
            await upstream.send({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                                 "params": _HELLO})  # fmt: skip
            await upstream.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
            reply = await upstream.send({"jsonrpc": "2.0", "id": 2, "method": "tools/call",
                                         "params": call})  # fmt: skip
        except _UpstreamError as exc:
            raise TargetError(f"the reset of target {target.name} failed ({exc})") from exc
        finally:
            await upstream.close()
        result = reply.get("result") if reply else None
        if not isinstance(result, dict) or result.get("isError") is True:
            raise TargetError(f"the reset of target {target.name} failed")

    async def close(self, item_id: uuid.UUID) -> None:
        """End the item's sessions, and free its targets for the next item."""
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
                        persona: str) -> _HttpUpstream:  # fmt: skip
        async with state.starts.setdefault((target, persona), asyncio.Lock()):
            if (found := state.upstreams.get((target, persona))) is not None:
                return found
            mapped = next((t for t in state.case.world.targets or () if t.name == target), None)
            if mapped is None or persona not in mapped.personas or target not in state.targets:
                raise TargetError(f"{persona} has no profile on target {target} in this case")
            token = state.logins[(target, mapped.personas[persona].profile)]
            upstream = self._http(state.targets[target].url, token, item_id)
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
                kind = call_kind(args, annotations, state.targets[target].confirm)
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
