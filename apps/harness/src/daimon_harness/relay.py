"""Loopback model relay: the only way the pi loop reaches a model provider, and the meter.

The loop holds a capability per thread, never a provider key. Each request is
recorded before any upstream I/O, sent upstream once with the provider's key,
returned to the loop byte for byte, and closed by exactly one usage outcome: a
`usage` event, a zero `usage` event when the provider refused the request, or a
`usage_unavailable` error. A provider that can say later what a request cost may
turn that error into a `usage` event, after the turn if need be (`report_late`).
`forward` and `meter` work without a turn.
"""

from __future__ import annotations

import asyncio
import hmac
import json
import logging
import os
import secrets
import socket
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager, suppress
from copy import deepcopy
from dataclasses import asdict, dataclass, replace
from decimal import Decimal, InvalidOperation
from typing import cast
from urllib.parse import urlsplit
from uuid import uuid4

import httpx
from aiohttp import web
from mux.drivers.selfhosted.wire import EventType
from pydantic import JsonValue

from .codex_relay import usage_data
from .errors import HarnessError
from .providers import ApiStyle, Provider, ProviderRegistry, auth_headers

logger = logging.getLogger("daimon_harness.relay")

Emit = Callable[[EventType, dict[str, JsonValue]], Awaitable[None]]

# The path each API style posts to, under the provider's base URL. Messages
# providers name their base URL without `/v1`, as the Anthropic SDK does.
ROUTES: dict[ApiStyle, str] = {
    "chat_completions": "chat/completions",
    "responses": "responses",
    "messages": "v1/messages",
}
# Headers the loop may pass upstream; its own auth headers never go.
LOOP_HEADERS = ("content-type", "accept", "anthropic-version", "anthropic-beta")
MAX_BODY_BYTES = 32 * 1024 * 1024
RESPONSES_TERMINAL = {"response.completed", "response.incomplete", "response.failed"}


@dataclass(frozen=True)
class Usage:
    """One request's usage under the wire's names (`UsageData` without its ids)."""

    input_tokens: int
    cached_input_tokens: int
    output_tokens: int
    reasoning_tokens: int
    cache_write_tokens: int | None = None  # None: not reported
    web_searches: int = 0
    cost_usd: str | None = None
    upstream_provider: str | None = None
    generation_id: str | None = None


# A refused request: the provider billed nothing.
REFUSED = Usage(0, 0, 0, 0, cache_write_tokens=0, cost_usd="0")


def fields(value: object) -> Mapping[str, object]:
    return cast(Mapping[str, object], value) if isinstance(value, dict) else {}


def text(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def count(value: object) -> int:
    """A token count that must be there: a whole number >= 0."""
    if type(value) is not int or value < 0:
        raise ValueError("invalid token count")
    return value


def count_or_zero(value: object) -> int:
    return 0 if value is None else count(value)


def count_or_none(value: object) -> int | None:
    """None when the provider does not report it."""
    return None if value is None else count(value)


def reported_cost(value: object) -> str | None:
    """The provider's USD cost as a decimal string, when it is a finite number >= 0."""
    if isinstance(value, bool) or not isinstance(value, int | Decimal | str):
        return None
    try:
        amount = Decimal(value)
    except InvalidOperation:
        return None
    return str(amount) if amount.is_finite() and amount >= 0 else None


def checked(usage: Usage) -> Usage:
    """Refuse counts the driver would reject: subsets larger than their total."""
    if (
        usage.cached_input_tokens > usage.input_tokens
        or (usage.cache_write_tokens or 0) > usage.input_tokens
        or usage.reasoning_tokens > usage.output_tokens
    ):
        raise ValueError("usage subset exceeds its total")
    return usage


class Meter(ABC):
    """Reads one response's usage from its parsed body or stream events, in order."""

    generation_id: str | None = None  # known before the usage, when the stream names it

    @abstractmethod
    def feed(self, event: Mapping[str, object]) -> None: ...

    @abstractmethod
    def measure(self) -> Usage | None: ...

    def result(self) -> Usage | None:
        """The usage, or None when the response reported none or reported it malformed."""
        try:
            return self.measure()
        except (ValueError, HarnessError):
            return None


class ChatCompletionsMeter(Meter):
    """`usage` may ride any chunk (the last wins); `id` and `provider` are top-level."""

    def __init__(self) -> None:
        self.usage: Mapping[str, object] | None = None
        self.provider: str | None = None
        self.generation_id: str | None = None

    def feed(self, event: Mapping[str, object]) -> None:
        self.provider = text(event.get("provider")) or self.provider
        self.generation_id = text(event.get("id")) or self.generation_id
        if isinstance(event.get("usage"), dict):
            self.usage = fields(event.get("usage"))

    def measure(self) -> Usage | None:
        if (usage := self.usage) is None:
            return None
        prompt = fields(usage.get("prompt_tokens_details"))
        cached = prompt.get("cached_tokens", usage.get("prompt_cache_hit_tokens"))
        return checked(
            Usage(
                input_tokens=count(usage.get("prompt_tokens")),
                cached_input_tokens=count_or_zero(cached),
                output_tokens=count(usage.get("completion_tokens")),
                reasoning_tokens=count_or_zero(
                    fields(usage.get("completion_tokens_details")).get("reasoning_tokens")
                ),
                cache_write_tokens=count_or_none(prompt.get("cache_write_tokens")),
                web_searches=count_or_zero(
                    fields(usage.get("server_tool_use_details")).get("web_search_requests")
                ),
                cost_usd=reported_cost(usage.get("cost")),
                upstream_provider=self.provider,
                generation_id=self.generation_id,
            )
        )


class ResponsesMeter(Meter):
    """Usage is on the terminal event's response, or on the response body itself."""

    def __init__(self) -> None:
        self.response: Mapping[str, object] | None = None

    def feed(self, event: Mapping[str, object]) -> None:
        if text(event.get("type")) in RESPONSES_TERMINAL:
            event = fields(event.get("response"))
        elif event.get("object") != "response":
            return
        if isinstance(event.get("usage"), dict):
            self.response = event

    def measure(self) -> Usage | None:
        if (response := self.response) is None:
            return None
        usage = fields(response.get("usage"))
        counts = usage_data(cast(dict[str, JsonValue], usage))
        output = response.get("output")
        items = cast(list[object], output) if isinstance(output, list) else []
        searches = sum(fields(item).get("type") == "web_search_call" for item in items)
        return checked(
            Usage(
                input_tokens=cast(int, counts["input_tokens"]),
                cached_input_tokens=cast(int, counts["cached_input_tokens"]),
                output_tokens=cast(int, counts["output_tokens"]),
                reasoning_tokens=cast(int, counts["reasoning_tokens"]),
                cache_write_tokens=count_or_none(
                    fields(usage.get("input_tokens_details")).get("cache_write_tokens")
                ),
                web_searches=searches,
                cost_usd=reported_cost(usage.get("cost")),
                upstream_provider=text(response.get("provider")),
                generation_id=text(response.get("id")),
            )
        )


class MessagesMeter(Meter):
    """`message_start` opens the usage and each `message_delta` overrides what it names.

    Anthropic puts input counts on `message_start`; a gateway may send zeros there
    and the real counts and cost on `message_delta`. A body is one whole message.
    """

    def __init__(self) -> None:
        self.usage: dict[str, object] = {}
        self.message: Mapping[str, object] = {}
        self.ended = False

    def feed(self, event: Mapping[str, object]) -> None:
        match event.get("type"):
            case "message_start":
                self.message = fields(event.get("message"))
                self.usage.update(fields(self.message.get("usage")))
            case "message_delta":
                self.usage.update(fields(event.get("usage")))
                self.ended = True
            case "message":
                self.message = event
                self.usage.update(fields(event.get("usage")))
                self.ended = True
            case _:
                pass

    def measure(self) -> Usage | None:
        if not self.ended:
            return None
        usage = self.usage
        read = count_or_zero(usage.get("cache_read_input_tokens"))
        written = count_or_none(usage.get("cache_creation_input_tokens"))
        fresh = count(usage.get("input_tokens"))
        return checked(
            Usage(
                input_tokens=fresh + read + (written or 0),
                cached_input_tokens=read,
                output_tokens=count(usage.get("output_tokens")),
                reasoning_tokens=0,
                cache_write_tokens=written,
                web_searches=count_or_zero(
                    fields(usage.get("server_tool_use")).get("web_search_requests")
                ),
                cost_usd=reported_cost(usage.get("cost")),
                upstream_provider=text(self.message.get("provider")),
                generation_id=text(self.message.get("id")),
            )
        )


METERS: dict[ApiStyle, type[Meter]] = {
    "chat_completions": ChatCompletionsMeter,
    "responses": ResponsesMeter,
    "messages": MessagesMeter,
}


def meter(style: ApiStyle) -> Meter:
    return METERS[style]()


def parse(payload: bytes) -> Mapping[str, object] | None:
    """One JSON object with exact decimals, or None for anything else."""
    try:
        value: object = json.loads(payload, parse_float=Decimal)
    except (ValueError, RecursionError):
        return None
    return cast(Mapping[str, object], value) if isinstance(value, dict) else None


class EventStream:
    """Splits server-sent event bytes into the `data` payload of each event."""

    def __init__(self) -> None:
        self.buffer = b""
        self.data: list[bytes] = []

    def feed(self, chunk: bytes) -> list[bytes]:
        *lines, self.buffer = (self.buffer + chunk).split(b"\n")
        payloads: list[bytes] = []
        for line in lines:
            line = line.removesuffix(b"\r")
            if not line and self.data:
                payloads.append(b"\n".join(self.data))
                self.data = []
            elif line.startswith(b"data:"):
                self.data.append(line[5:].removeprefix(b" "))
        return payloads


def error_body(raw: bytes) -> bytes:
    """Only the `error` object of an upstream error: the rest can name the operator's account."""
    try:
        error: object = fields(json.loads(raw)).get("error")
    except (ValueError, RecursionError):
        error = None
    if not isinstance(error, dict | str):
        error = {"message": "upstream request failed"}
    return json.dumps({"error": error}).encode()


class Reply:
    """The upstream answer to one request. Read `chunks()` to the end for its usage."""

    def __init__(self, upstream: httpx.Response, style: ApiStyle) -> None:
        self.upstream = upstream
        self.status = upstream.status_code
        self.refused = self.status >= 400
        self.content_type = (
            "application/json"
            if self.refused
            else upstream.headers.get("content-type", "application/json")
        )
        self.meter = meter(style)
        # A gateway that records generations names this one before the body: a request cut
        # before its first byte still has it, and a messages body names the upstream message.
        self.generation_id = text(upstream.headers.get("x-generation-id"))

    async def chunks(self) -> AsyncIterator[bytes]:
        if self.refused:
            yield error_body(await self.upstream.aread())
            return
        events = EventStream() if "text/event-stream" in self.content_type else None
        body = bytearray()
        async for chunk in self.upstream.aiter_bytes():
            if events is None:
                body += chunk
            else:
                self.feed(events.feed(chunk))
            yield chunk
        self.feed(events.feed(b"\n\n") if events is not None else [bytes(body)])

    def feed(self, payloads: list[bytes]) -> None:
        for payload in payloads:
            if (event := parse(payload)) is not None:
                self.meter.feed(event)

    def usage(self) -> Usage | None:
        if self.refused:
            return REFUSED
        usage = self.meter.result()
        if usage is None or self.generation_id is None:
            return usage
        return replace(usage, generation_id=self.generation_id)


async def settle(write: Awaitable[None]) -> None:
    """Finish a journal write even when cancelled meanwhile, then pass the cancellation on."""
    task = asyncio.ensure_future(write)
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    task.result()
    if cancelled:
        raise asyncio.CancelledError


# A cut stream carries no usage, but a gateway that records each generation can say later
# what it cost. OpenRouter answered 404 for the first seconds after a cut, then 200 (at 9 s).
LOOKUP_DELAYS_S = (3.0, 6.0, 12.0, 24.0)
LOOKUP_TIMEOUT_S = 10.0
# What a lookup reads of the gateway's record; the pool manager passes on nothing else.
LOOKUP_FIELDS = (
    "total_cost",
    "native_tokens_prompt",
    "native_tokens_cached",
    "native_tokens_completion",
    "native_tokens_reasoning",
    "provider_name",
)
lookups: set[asyncio.Task[None]] = set()  # running lookups, held until they end


def generation_usage(record: Mapping[str, object], generation_id: str) -> Usage | None:
    """A gateway's record of one generation as usage, or None when a count is missing."""
    try:
        return checked(
            Usage(
                input_tokens=count(record.get("native_tokens_prompt")),
                cached_input_tokens=count_or_zero(record.get("native_tokens_cached")),
                output_tokens=count(record.get("native_tokens_completion")),
                reasoning_tokens=count_or_zero(record.get("native_tokens_reasoning")),
                cost_usd=reported_cost(record.get("total_cost")),
                upstream_provider=text(record.get("provider_name")),
                generation_id=generation_id,
            )
        )
    except ValueError:
        return None


async def look_up(provider: Provider, auth: Mapping[str, str], generation_id: str) -> Usage | None:
    """Ask the provider what one request cost, a few times while it records it in full."""
    assert provider.usage_lookup is not None
    url = provider.base_url.rstrip("/") + "/" + provider.usage_lookup
    async with httpx.AsyncClient(
        transport=upstream_transport(), timeout=LOOKUP_TIMEOUT_S, follow_redirects=False
    ) as client:
        for delay in LOOKUP_DELAYS_S:
            await asyncio.sleep(delay)
            with suppress(httpx.HTTPError):
                found = await client.get(url, params={"id": generation_id}, headers=dict(auth))
                if found.status_code == 200:
                    record = fields((parse(found.content) or {}).get("data"))
                    if (usage := generation_usage(record, generation_id)) is not None:
                        return usage  # a record still being filled in is asked again
    return None


def usage_event(
    provider: Provider, request_id: str, model: str, usage: Usage
) -> dict[str, JsonValue]:
    if provider.price == "free":
        usage = replace(usage, cost_usd="0")
    return {"request_id": request_id, "model": model, **cast(dict[str, JsonValue], asdict(usage))}


async def report_late(
    provider: Provider,
    auth: Mapping[str, str],
    generation_id: str,
    emit: Emit,
    request_id: str,
    model: str,
) -> None:
    """The `usage` of a request already closed as `usage_unavailable`, when the provider
    reports it later. It may land after the turn ended; the host bills it then."""
    try:
        if (usage := await look_up(provider, auth, generation_id)) is not None:
            await emit("usage", usage_event(provider, request_id, model, usage))
    except Exception as exc:
        logger.warning("relay.lookup_failed request_id=%s error=%s", request_id, type(exc).__name__)


def check_extras(provider: Provider, routing: str | None, web_search: bool) -> None:
    """Refuse a preset the provider does not define and a search it has no tool for."""
    if routing is not None and routing not in provider.routing:
        raise HarnessError("unsupported_field", "Routing preset is not defined for this provider")
    if web_search and provider.web_search_tool is None:
        raise HarnessError("unsupported_field", "Web search is not available for this provider")


def merge_fragment(body: dict[str, JsonValue], fragment: Mapping[str, JsonValue]) -> None:
    """Merge `fragment` into `body` in place: objects join, anything else is replaced."""
    for name, value in fragment.items():
        current = body.get(name)
        if isinstance(current, dict) and isinstance(value, Mapping):
            merge_fragment(current, value)
        else:
            body[name] = deepcopy(value)


def with_extras(provider: Provider, body: bytes, routing: str | None, web_search: bool) -> bytes:
    """The request body with the provider's routing fragment merged in and its search tool
    appended to `tools` (once). Without either option the bytes come back as they are."""
    check_extras(provider, routing, web_search)
    if routing is None and not web_search:
        return body
    plain = json.loads(body)
    if not isinstance(plain, dict):
        raise HarnessError("model_failed", "Model request body is not a JSON object")
    request = cast(dict[str, JsonValue], plain)
    if routing is not None:
        merge_fragment(request, provider.routing[routing])
    if web_search and provider.web_search_tool is not None:
        tools = request.get("tools")
        tools = tools if isinstance(tools, list) else []
        if provider.web_search_tool not in tools:
            tools.append(dict(provider.web_search_tool))
        request["tools"] = tools
    return json.dumps(request).encode()


@asynccontextmanager
async def forward(
    client: httpx.AsyncClient,
    provider: Provider,
    auth: Mapping[str, str],
    model: str,
    body: bytes,
    emit: Emit,
    *,
    query: str = "",
    headers: Mapping[str, str] | None = None,
    routing: str | None = None,
    web_search: bool = False,
) -> AsyncIterator[Reply]:
    """Send one metered model request upstream, never retried.

    `auth` is the provider's key headers; `model` is the id events carry. `routing`
    and `web_search` add the provider's extras to the body (see `with_extras`); a
    refused option raises before anything is recorded. On exit exactly one usage
    outcome is emitted; `usage_unavailable` starts a lookup when the provider has one and
    the gateway named its generation. Transport failures raise `HarnessError` with a fixed
    message, so no URL or upstream text travels on.
    """
    body = with_extras(provider, body, routing, web_search)
    request_id = str(uuid4())
    await emit("model_request_started", {"request_id": request_id, "model": model})
    url = (
        provider.base_url.rstrip("/") + "/" + ROUTES[provider.api] + (f"?{query}" if query else "")
    )
    reply: Reply | None = None
    try:
        async with client.stream(
            "POST",
            url,
            content=body,
            headers={"content-type": "application/json", **(headers or {}), **auth},
        ) as upstream:
            reply = Reply(upstream, provider.api)
            yield reply
    except httpx.HTTPError:
        raise HarnessError("model_failed", "Model request failed") from None
    finally:
        usage = reply.usage() if reply is not None else None
        if usage is None:
            logger.warning("relay.usage_unavailable request_id=%s", request_id)
            try:
                await settle(
                    emit(
                        "error",
                        {
                            "kind": "usage_unavailable",
                            "request_id": request_id,
                            "message": "Model request ended without usage",
                            "retryable": False,
                        },
                    )
                )
            finally:
                generation_id = (
                    reply.generation_id or reply.meter.generation_id if reply is not None else None
                )
                if provider.usage_lookup is not None and generation_id is not None:
                    # Its own task: a stop does not wait for the lookup, nor cancel it.
                    task = asyncio.create_task(
                        report_late(provider, auth, generation_id, emit, request_id, model)
                    )
                    lookups.add(task)
                    task.add_done_callback(lookups.discard)
        else:
            await settle(emit("usage", usage_event(provider, request_id, model, usage)))


def upstream_transport() -> httpx.AsyncHTTPTransport | None:
    """In a pool container (`HARNESS_POOL_SOCKET` set) every model request goes to the
    manager's socket, which adds the key; the URL host `pool` is never resolved."""
    path = os.environ.get("HARNESS_POOL_SOCKET")
    return httpx.AsyncHTTPTransport(uds=path) if path else None


def provider_auth(
    registry: ProviderRegistry, environ: Mapping[str, str]
) -> dict[str, dict[str, str]]:
    """Each provider's key headers, read once at startup, before the keys leave the environment."""
    return {pid: auth_headers(provider, environ) for pid, provider in registry.providers.items()}


@dataclass(frozen=True)
class Grant:
    """What one capability may do: call this model of this provider, metered to `emit`.

    `emit` is the event sink of the thread the capability belongs to.
    """

    provider: Provider
    upstream_model: str
    model: str  # the id events carry: as the turn requested it
    emit: Emit
    routing: str | None = None  # the turn's routing preset
    web_search: bool = False  # the turn's search switch


class ModelRelay:
    """Serves one turn's loop on loopback. `failure` is set when a request could not be metered."""

    def __init__(self, client: httpx.AsyncClient, auth: Mapping[str, Mapping[str, str]]) -> None:
        self.client = client
        self.auth = auth
        self.grants: dict[str, Grant] = {}
        self.url: str | None = None
        self.failure: HarnessError | None = None
        self.handlers: set[asyncio.Task[object]] = set()

    def grant(
        self,
        provider: Provider,
        upstream_model: str,
        emit: Emit,
        model: str | None = None,
        *,
        routing: str | None = None,
        web_search: bool = False,
    ) -> str:
        """A new capability; the loop sends it as its API key.

        A routing preset or search the provider lacks raises `unsupported_field`."""
        check_extras(provider, routing, web_search)
        capability = secrets.token_urlsafe(32)
        self.grants[capability] = Grant(
            provider,
            upstream_model,
            model or f"{provider.id}/{upstream_model}",
            emit,
            routing,
            web_search,
        )
        return capability

    def base_url(self, provider: Provider) -> str:
        """The base URL the loop uses for `provider`: it names the upstream host and path,
        which the loop's per-provider compatibility checks match on."""
        assert self.url is not None, "base_url needs a serving relay"
        upstream = urlsplit(provider.base_url)
        return f"{self.url}/{provider.id}/{upstream.netloc}{upstream.path.rstrip('/')}"

    @asynccontextmanager
    async def serve(self) -> AsyncIterator[str]:
        app = web.Application(client_max_size=MAX_BODY_BYTES)
        app.router.add_post("/{provider}/{rest:.*}", self.handle)
        runner = web.AppRunner(app, access_log=None, shutdown_timeout=2)
        await runner.setup()
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        await web.SockSite(runner, listener).start()
        self.url = f"http://127.0.0.1:{listener.getsockname()[1]}"
        try:
            yield self.url
        finally:

            async def teardown() -> None:
                try:
                    for task in self.handlers:
                        task.cancel()
                    await asyncio.gather(*self.handlers, return_exceptions=True)
                finally:
                    try:
                        await runner.cleanup()
                    finally:
                        listener.close()

            await settle(teardown())

    def find(self, request: web.Request) -> Grant | None:
        presented = request.headers.get("x-api-key") or request.headers.get(
            "Authorization", ""
        ).removeprefix("Bearer ")
        given = presented.encode("utf-8", "replace")
        found: Grant | None = None
        for capability, grant in self.grants.items():
            if hmac.compare_digest(capability.encode(), given):
                found = grant
        return found

    async def handle(self, request: web.Request) -> web.StreamResponse:
        grant = self.find(request)
        if grant is None:
            raise web.HTTPUnauthorized()
        if self.failure is not None:
            raise web.HTTPServiceUnavailable()
        rest, route = request.match_info["rest"], ROUTES[grant.provider.api]
        if request.match_info["provider"] != grant.provider.id or not (
            rest == route or rest.endswith("/" + route)
        ):
            raise web.HTTPNotFound()
        raw = await request.read()
        body = parse(raw)
        if body is None:
            raise web.HTTPBadRequest()
        if body.get("model") != grant.upstream_model:
            raise web.HTTPForbidden()
        options = fields(body.get("stream_options"))
        if (
            grant.provider.api == "chat_completions"
            and body.get("stream") is True
            and options.get("include_usage") is not True
        ):
            # The one body change: a streamed chat answer reports usage only when asked.
            plain = cast(dict[str, JsonValue], json.loads(raw))
            plain["stream_options"] = cast(
                dict[str, JsonValue],
                {**fields(plain.get("stream_options")), "include_usage": True},
            )
            raw = json.dumps(plain).encode()
        task = cast(asyncio.Task[object], asyncio.current_task())
        self.handlers.add(task)
        try:
            return await self.relay(request, grant, raw)
        finally:
            self.handlers.discard(task)

    async def relay(self, request: web.Request, grant: Grant, body: bytes) -> web.StreamResponse:
        downstream: web.StreamResponse | None = None
        try:
            async with forward(
                self.client,
                grant.provider,
                self.auth.get(grant.provider.id, {}),
                grant.model,
                body,
                grant.emit,
                query=request.query_string,
                headers={
                    name: request.headers[name] for name in LOOP_HEADERS if name in request.headers
                },
                routing=grant.routing,
                web_search=grant.web_search,
            ) as reply:
                downstream = web.StreamResponse(
                    status=reply.status, headers={"Content-Type": reply.content_type}
                )
                await downstream.prepare(request)
                async for chunk in reply.chunks():
                    await downstream.write(chunk)
            if reply.usage() is None:
                raise HarnessError("usage_unavailable", "Model request ended without usage")
            # The answer is whole and metered; a loop may hang up before the closing chunk
            # (the OpenAI SDK does once it reads `[DONE]`).
            with suppress(ConnectionResetError):
                await downstream.write_eof()
            return downstream
        except (Exception, asyncio.CancelledError) as exc:
            self.failure = (
                exc
                if isinstance(exc, HarnessError)
                else HarnessError("model_failed", "Model request failed")
            )
            if isinstance(exc, asyncio.CancelledError):
                raise
            if downstream is None:
                raise web.HTTPBadGateway() from None
            # Mid-stream: drop the connection so the loop sees a failed request.
            raise self.failure from None
