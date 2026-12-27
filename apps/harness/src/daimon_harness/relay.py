"""Loopback model relay: the only way the pi loop reaches a model provider, and the meter.

The loop holds a capability per thread, never a provider key. Each request is
recorded before any upstream I/O, sent upstream once with the provider's key,
returned to the loop byte for byte, and closed by exactly one usage outcome: a
`usage` event, a zero `usage` event when the provider refused the request, or a
`usage_unavailable` error. A provider that can say later what a request cost may
turn that error into a `usage` event, after the turn if need be (`report_late`).
When that report is an estimate, the provider's record still replaces it if it appears within
about a day (`keep_looking`). `forward` and `meter` work without a turn.

pi carries no video, so a clip the person shared reaches the model here: the harness binds its
bytes to the turn under a marker with a fresh nonce, and the relay attaches the clip to the user
message holding that marker (`with_videos`). The bytes never enter pi or the journal.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import socket
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import asdict, dataclass, field, replace
from decimal import Decimal, InvalidOperation
from functools import partial
from typing import Literal, cast
from urllib.parse import urlsplit
from uuid import uuid4

import httpx
from aiohttp import web
from mux.drivers.selfhosted.wire import (
    MODEL_FORBIDDEN,
    MODEL_KEY_REFUSED,
    MODEL_NO_CREDIT,
    MODEL_OVERLOADED,
    MODEL_RATE_LIMITED,
    EventType,
    HostRule,
)
from openai import APIStatusError
from pydantic import JsonValue

from .errors import HarnessError
from .providers import ApiStyle, Provider, ProviderRegistry, auth_headers
from .runtime import Video

logger = logging.getLogger("daimon_harness.relay")

Emit = Callable[[EventType, dict[str, JsonValue]], Awaitable[None]]
# Keeps a request's generation id, by request id, as soon as its answer names it.
Named = Callable[[str, str], Awaitable[None]]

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
# The clips one turn shows its model, as Daimon sends at most (`daimon.core.media.video`), and
# what they add to a request once attached: their base64 and data-URL wrappers.
MAX_VIDEOS = 4
MAX_VIDEO_BYTES = 14_000_000
VIDEO_BODY_BYTES = 20 * 1024 * 1024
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
    estimated: bool = False  # the harness's estimate of a request never reported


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


def gateway_cost(usage: Mapping[str, object], cost: str = "cost") -> str | None:
    """The reported cost. With the operator's own provider key (`is_byok`) the gateway's
    cost is only its fee: the upstream's inference cost is added, or the cost is unknown."""
    reported = reported_cost(usage.get(cost))
    if reported is None or usage.get("is_byok") is not True:
        return reported
    details = fields(usage.get("cost_details")) or usage
    upstream = reported_cost(details.get("upstream_inference_cost"))
    return None if upstream is None else str(Decimal(reported) + Decimal(upstream))


def checked(usage: Usage, reported: bool) -> Usage:
    """Counts the driver takes. Some upstreams count more reasoning than output, which no price
    reads: it is cut to the output. More cached or cache-write input than input is refused, as
    any split of it would price wrong, unless the provider's own cost is the bill (`reported`):
    then that split is left out and the cost stands."""
    usage = replace(usage, reasoning_tokens=min(usage.reasoning_tokens, usage.output_tokens))
    if usage.cached_input_tokens + (usage.cache_write_tokens or 0) <= usage.input_tokens:
        return usage
    if not reported or usage.cost_usd is None:
        raise ValueError("cached input exceeds the input")
    return replace(usage, cached_input_tokens=0, cache_write_tokens=None)


class Meter(ABC):
    """Reads one response's usage from its parsed body or stream events, in order."""

    generation_id: str | None = None  # known before the usage, when the stream names it
    reported = False  # the provider's own cost is the bill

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
                cost_usd=gateway_cost(usage),
                upstream_provider=self.provider,
                generation_id=self.generation_id,
            ),
            self.reported,
        )


class ResponsesMeter(Meter):
    """Usage is on the terminal event's response, or on the response body itself."""

    def __init__(self) -> None:
        self.response: Mapping[str, object] | None = None
        self.generation_id: str | None = None

    def feed(self, event: Mapping[str, object]) -> None:
        if isinstance(event.get("response"), dict):  # `response.created` names it first
            self.generation_id = text(fields(event.get("response")).get("id")) or self.generation_id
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
                cost_usd=gateway_cost(usage),
                upstream_provider=text(response.get("provider")),
                generation_id=text(response.get("id")),
            ),
            self.reported,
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
                reasoning_tokens=count_or_zero(
                    fields(usage.get("output_tokens_details")).get("thinking_tokens")
                ),
                cache_write_tokens=written,
                web_searches=count_or_zero(
                    fields(usage.get("server_tool_use")).get("web_search_requests")
                ),
                cost_usd=gateway_cost(usage),
                upstream_provider=text(self.message.get("provider")),
                generation_id=text(self.message.get("id")),
            ),
            self.reported,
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
    """Splits server-sent event bytes into whole events: each one's raw bytes and its `data`
    payload (None for a comment-only block)."""

    def __init__(self) -> None:
        self.buffer = b""
        self.raw = b""
        self.data: list[bytes] = []

    def feed(self, chunk: bytes) -> list[tuple[bytes, bytes | None]]:
        *lines, self.buffer = (self.buffer + chunk).split(b"\n")
        found: list[tuple[bytes, bytes | None]] = []
        for line in lines:
            self.raw += line + b"\n"
            line = line.removesuffix(b"\r")
            if not line:
                found.append((self.raw, b"\n".join(self.data) if self.data else None))
                self.raw, self.data = b"", []
            elif line.startswith(b"data:"):
                self.data.append(line[5:].removeprefix(b" "))
        return found

    def rest(self) -> bytes:
        """The unfinished event's bytes, taken back to be fed again whole."""
        rest, self.raw, self.buffer, self.data = self.raw + self.buffer, b"", b"", []
        return rest


ERROR_FIELDS = ("code", "message", "type")


def upstream_error(error: object) -> dict[str, JsonValue] | str:
    """An upstream error's code, message and type only: its metadata can carry the upstream's
    raw text, which names the operator's account."""
    if isinstance(error, str):
        return error
    kept: dict[str, JsonValue] = {
        name: value
        for name in ERROR_FIELDS
        if isinstance(value := fields(error).get(name), str | int) and not isinstance(value, bool)
    }
    return kept or {"message": "upstream request failed"}


def error_body(raw: bytes) -> bytes:
    """An upstream refusal as `{"error": ...}`, nothing else of its body."""
    try:
        error: object = fields(json.loads(raw)).get("error")
    except (ValueError, RecursionError):
        error = None
    return json.dumps({"error": upstream_error(error)}).encode()


# The pool manager's mark on its 502 for a request it sent before the connection broke: the
# usage is unknown, not zero, so the container bills an estimate as a direct relay would.
USAGE_UNKNOWN = "x-harness-usage-unknown"


def error_code(error: object) -> str | int | None:
    """An upstream error's code when it is one word, so it can be logged."""
    found = fields(error).get("code")
    if isinstance(found, str):
        return found if re.fullmatch(r"[\w.-]{1,64}", found) else None
    return found if type(found) is int else None


def failed(event: Mapping[str, object]) -> bool:
    """A stream event that reports an upstream failure in place of the answer."""
    return event.get("type") in {"error", "response.failed"} or isinstance(event.get("error"), dict)


REFUSALS = {
    429: (MODEL_RATE_LIMITED, "The model provider is limiting requests"),
    402: (MODEL_NO_CREDIT, "The model provider's account has no credit"),
    401: (MODEL_KEY_REFUSED, "The model provider refused the key"),
    403: (MODEL_FORBIDDEN, "The model provider refused this request"),
    503: (MODEL_OVERLOADED, "The model provider is unavailable"),
    529: (MODEL_OVERLOADED, "The model provider is unavailable"),
}
# A refused request is sent again, twice at most, after these waits or the provider's own
# `Retry-After`; a longer one is not waited for.
RETRIED = frozenset({429, 502, 503, 529})
RETRY_WAITS_S = (1.0, 3.0)
RETRY_AFTER_MAX_S = 10.0


def finished(event: Mapping[str, object]) -> bool:
    """Whether this body or stream event ends its answer, so none of the answer is missing."""
    if event.get("type") in {"response.completed", "response.incomplete", "message_stop"}:
        return True
    choices = event.get("choices")
    return (
        event.get("type") == "message"
        or event.get("object") == "response"
        or (
            isinstance(choices, list)
            and any(fields(choice).get("finish_reason") for choice in cast(list[object], choices))
        )
    )


class Reply:
    """The upstream answer to one request. Read `chunks()` to the end for its usage."""

    def __init__(
        self,
        upstream: httpx.Response,
        provider: Provider,
        named: Callable[[str], Awaitable[None]] | None = None,
    ) -> None:
        self.upstream = upstream
        self.named = named
        self.status = upstream.status_code
        self.refused = self.status >= 400
        self.unknown = (  # trusted from the pool manager only
            self.refused
            and bool(os.environ.get("HARNESS_POOL_SOCKET"))
            and upstream.headers.get(USAGE_UNKNOWN) == "1"
        )
        self.content_type = (
            "application/json"
            if self.refused
            else upstream.headers.get("content-type", "application/json")
        )
        self.meter = meter(provider.api)
        self.meter.reported = provider.price == "reported"
        self.errored = False  # the stream reported a failure
        self.whole = False  # the answer reached its end, with no failure
        self.code: str | int | None = None  # what the provider called its failure
        self.output = 0  # characters of model output seen, for an estimate
        # A gateway that records generations names this one before the body: a request cut
        # before its first byte still has it, and a messages body names the upstream message.
        self.generation_id = text(upstream.headers.get("x-generation-id"))

    async def tell(self) -> None:
        """Pass the generation id to `named` once, as soon as the answer names it."""
        if self.named is not None and (found := self.generation_id or self.meter.generation_id):
            named, self.named = self.named, None
            await named(found)

    async def chunks(self) -> AsyncIterator[bytes]:
        """The answer as sent; a body or stream event that reports a failure keeps only its
        error's code, message and type."""
        if self.refused:
            scrubbed = error_body(await self.upstream.aread())
            self.code = error_code(json.loads(scrubbed).get("error"))
            yield scrubbed
            return
        if "text/event-stream" not in self.content_type:
            body = b"".join([chunk async for chunk in self.upstream.aiter_bytes()])
            scrubbed = self.read(body)
            await self.tell()
            yield scrubbed or body
            return
        events = EventStream()
        async for chunk in self.upstream.aiter_bytes():
            for raw, payload in events.feed(chunk):
                sent = self.event(raw, payload)
                await self.tell()
                yield sent
        if rest := events.rest():  # a last event the stream did not close
            for raw, payload in events.feed(rest + b"\n\n"):
                sent = self.event(raw, payload)
                await self.tell()
                yield sent

    def event(self, raw: bytes, payload: bytes | None) -> bytes:
        scrubbed = self.read(payload) if payload is not None else None
        if scrubbed is None:
            return raw
        kept = [line for line in raw.split(b"\n") if line.strip() and not line.startswith(b"data:")]
        return b"\n".join([*kept, b"data: " + scrubbed]) + b"\n\n"

    def read(self, payload: bytes) -> bytes | None:
        """Meter one event or body; a failure's scrubbed bytes, or None to pass it as sent."""
        if (event := parse(payload)) is None:
            self.whole = self.whole or (payload.strip() == b"[DONE]" and not self.errored)
            return None
        self.meter.feed(event)
        if not str(event.get("type", "")).endswith(".done"):  # a `.done` event repeats deltas
            self.output += generated(event)
        if not failed(event):
            self.whole = self.whole or (finished(event) and not self.errored)
            return None
        self.errored, self.whole = True, False
        self.code = error_code(event.get("error") or fields(event.get("response")).get("error"))
        scrubbed = {key: value for key, value in event.items() if key != "metadata"}
        if "error" in scrubbed:
            scrubbed["error"] = upstream_error(scrubbed["error"])
        if isinstance(scrubbed.get("response"), dict):
            inner = fields(scrubbed["response"])
            scrubbed["response"] = {**inner, "error": upstream_error(inner.get("error"))}
        return json.dumps(scrubbed, default=str).encode()

    @property
    def failure(self) -> HarnessError | None:
        """Why the provider gave no answer, once read; None when it answered."""
        if not (self.refused or self.errored):
            return None
        # A gateway sends an error it meets mid-answer with the status it stands for.
        status = self.status if self.refused else self.code
        if self.code == "insufficient_quota":  # OpenAI's 429 for an account with no credit
            status = 402
        return HarnessError(
            *REFUSALS.get(cast(int, status), ("model_failed", "The model provider failed"))
        )

    def retry_wait(self, tried: int) -> float | None:
        """Seconds before a refused request is sent again; None to pass the refusal on. A
        request the provider may have answered (`unknown`) is never sent twice."""
        if (
            self.status not in RETRIED
            or self.unknown
            or self.code == "insufficient_quota"
            or tried >= len(RETRY_WAITS_S)
        ):
            return None
        asked = self.upstream.headers.get("retry-after", "")
        seconds = re.fullmatch(r"\d+(\.\d+)?", asked)
        wait = float(asked) if seconds else RETRY_WAITS_S[tried]
        return wait if wait <= RETRY_AFTER_MAX_S else None

    def estimate(self, sent: int) -> Usage:
        """This request's usage estimated from the tokens sent and the output seen."""
        named = self.generation_id or self.meter.generation_id
        return Usage(sent, 0, tokens(self.output), 0, generation_id=named, estimated=True)

    def usage(self) -> Usage | None:
        if self.refused:
            return None if self.unknown else REFUSED
        usage = self.meter.result()
        if usage is None or self.generation_id is None:
            return usage
        return replace(usage, generation_id=self.generation_id)


async def settle(write: Awaitable[None]) -> None:
    """Finish `write` even when cancelled meanwhile, then pass the cancellation on."""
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
    "is_byok",
    "upstream_inference_cost",
    "native_tokens_prompt",
    "native_tokens_cached",
    "native_tokens_completion",
    "native_tokens_reasoning",
    "num_search_results",
    "provider_name",
)
# Requests closed as `usage_unavailable` whose usage is still to come, by request id.
lookups: dict[str, asyncio.Task[None]] = {}
# A request billed by its estimate is asked about again 1, 2, 4 ... 1024 minutes after it, and
# a day after it: the gateway's record replaces the estimate when it appears (`keep_looking`).
SETTLE_AT_S = (*(60.0 * 2**n for n in range(11)), 86_400.0)
# A harness that starts asks at once about each estimate up to this old, whatever the mark.
SETTLE_FOR_S = 2 * SETTLE_AT_S[-1]
# Those estimates still asked about, by request id. The journal keeps them (an estimated `usage`
# naming its generation), so a restart asks on; they never hold the harness busy.
settling: dict[str, asyncio.Task[None]] = {}

# An estimate counts about 4 bytes a token, and an image (a long base64 run) at a typical
# image's tokens rather than its bytes.
BYTES_PER_TOKEN = 4
IMAGE_TOKENS = 1600
BASE64_RUN = re.compile(rb"[A-Za-z0-9+/]{1024,}={0,2}")
# A clip (`with_videos`) counts by its length, read from its size: video models take about 300
# tokens a second (Gemini's documented rate at default resolution), and a shared clip runs at
# about 1 Mbit/s, 125,000 bytes a second.
VIDEO_TOKENS_PER_SECOND = 300
VIDEO_BYTES_PER_SECOND = 125_000
VIDEO_URL = re.compile(rb"data:video/[\w.+-]+;base64,([A-Za-z0-9+/]*={0,2})")
# The fields of a stream event that carry what the model generated.
GENERATED = frozenset(
    {
        "content",
        "text",
        "delta",
        "thinking",
        "reasoning",
        "reasoning_content",
        "arguments",
        "partial_json",
        "refusal",
    }
)


def usage_data(usage: dict[str, JsonValue]) -> dict[str, JsonValue]:
    """Require actual counts; optional detail fields have the Responses default 0."""
    values = {
        "input_tokens": usage.get("input_tokens"),
        "output_tokens": usage.get("output_tokens"),
    }
    for source, destination, name in (
        ("input_tokens_details", "cached_input_tokens", "cached_tokens"),
        ("output_tokens_details", "reasoning_tokens", "reasoning_tokens"),
    ):
        details = usage.get(source) or {}
        if not isinstance(details, dict):
            raise HarnessError("usage_missing", "Invalid provider usage details")
        values[destination] = details.get(name, 0)
    if any(type(value) is not int or value < 0 for value in values.values()):
        raise HarnessError("usage_missing", "Invalid provider usage counts")
    return values


def tokens(size: int) -> int:
    return -(-size // BYTES_PER_TOKEN)


def input_estimate(body: bytes) -> int:
    """The tokens a request body sends, estimated from its size."""
    clips = sum(len(m.group(1)) * 3 // 4 for m in VIDEO_URL.finditer(body))
    rest, images = BASE64_RUN.subn(b"", VIDEO_URL.sub(b"", body))
    watched = -(-VIDEO_TOKENS_PER_SECOND * clips // VIDEO_BYTES_PER_SECOND)
    return tokens(len(rest)) + images * IMAGE_TOKENS + watched


def generated(value: object, name: str = "") -> int:
    """The characters of model output in one stream event."""
    if isinstance(value, str):
        return len(value) if name in GENERATED else 0
    if isinstance(value, dict):
        items = cast(dict[str, object], value).items()
        return sum(generated(item, key) for key, item in items)
    if isinstance(value, list):
        return sum(generated(item, name) for item in cast(list[object], value))
    return 0


def unavailable(
    request_id: str, estimate: Usage, message: str = "Model request ended without usage"
) -> dict[str, JsonValue]:
    """The `usage_unavailable` error, with what a later report needs: the generation the
    gateway records and the estimate."""
    data: dict[str, JsonValue] = {
        "kind": "usage_unavailable",
        "request_id": request_id,
        "message": message,
        "retryable": False,
        "estimate": {
            "input_tokens": estimate.input_tokens,
            "output_tokens": estimate.output_tokens,
        },
    }
    if estimate.generation_id is not None:
        data["generation_id"] = estimate.generation_id
    return data


def recorded_estimate(error: Mapping[str, object]) -> Usage | None:
    """The estimate a `usage_unavailable` error recorded; None when it holds none."""
    counts = fields(error.get("estimate"))
    try:
        return Usage(
            count(counts.get("input_tokens")),
            0,
            count(counts.get("output_tokens")),
            0,
            generation_id=text(error.get("generation_id")),
            estimated=True,
        )
    except ValueError:
        return None


class UnusableRecord(ValueError):
    """A gateway's record is whole, but its counts can't bill: asking again changes nothing."""


def generation_usage(
    record: Mapping[str, object], generation_id: str, reported: bool
) -> Usage | None:
    """A gateway's record of one generation as usage, or None while a count is missing. It
    counts search results, not searches: any result is at least one search."""
    if None in (record.get("native_tokens_prompt"), record.get("native_tokens_completion")):
        return None
    results = record.get("num_search_results")
    try:
        return checked(
            Usage(
                input_tokens=count(record.get("native_tokens_prompt")),
                cached_input_tokens=count_or_zero(record.get("native_tokens_cached")),
                output_tokens=count(record.get("native_tokens_completion")),
                reasoning_tokens=count_or_zero(record.get("native_tokens_reasoning")),
                web_searches=int(type(results) is int and results > 0),
                cost_usd=gateway_cost(record, "total_cost"),
                upstream_provider=text(record.get("provider_name")),
                generation_id=generation_id,
            ),
            reported,
        )
    except ValueError as exc:
        raise UnusableRecord(str(exc)) from None


async def look_up(
    provider: Provider,
    auth: Mapping[str, str],
    generation_id: str,
    delays: Sequence[float] | None = None,
) -> Usage | None:
    """Ask the provider what one request cost, after each delay (`LOOKUP_DELAYS_S`) until it
    has recorded it in full. Raises `UnusableRecord` for a record that no later ask mends."""
    assert provider.usage_lookup is not None
    url = provider.base_url.rstrip("/") + "/" + provider.usage_lookup
    async with httpx.AsyncClient(
        transport=upstream_transport(), timeout=LOOKUP_TIMEOUT_S, follow_redirects=False
    ) as client:
        for delay in LOOKUP_DELAYS_S if delays is None else delays:
            await asyncio.sleep(delay)
            with suppress(httpx.HTTPError):
                found = await client.get(url, params={"id": generation_id}, headers=dict(auth))
                if found.status_code == 200:
                    record = fields((parse(found.content) or {}).get("data"))
                    usage = generation_usage(record, generation_id, provider.price == "reported")
                    if usage is not None:
                        return usage  # a record still being filled in is asked again
    return None


def usage_record(request_id: str, model: str, usage: Usage) -> dict[str, JsonValue]:
    """A `usage` event's data: `estimated` only when true."""
    data = cast(dict[str, JsonValue], asdict(usage))
    if not usage.estimated:
        del data["estimated"]
    return {"request_id": request_id, "model": model, **data}


def usage_event(
    provider: Provider, request_id: str, model: str, usage: Usage
) -> dict[str, JsonValue]:
    return usage_record(
        request_id, model, replace(usage, cost_usd="0") if provider.price == "free" else usage
    )


def unseen_ending(
    started: Mapping[str, JsonValue], message: str, *, later: bool = False
) -> list[tuple[Literal["error", "usage"], dict[str, JsonValue]]]:
    """How a request nobody saw end is closed, from its `model_request_started` data and the
    generation its answer named (`Journal.pending_starts`): `usage_unavailable`, then its
    estimate when the start recorded what it sent. `later` leaves the usage of a named
    generation to `report_late`, as for a request seen cut."""
    request_id, sent = str(started.get("request_id")), started.get("estimated_input_tokens")
    if type(sent) is not int:  # a loop whose relay records no estimate
        return [
            (
                "error",
                {
                    "kind": "usage_unavailable",
                    "request_id": request_id,
                    "message": message,
                    "retryable": False,
                },
            )
        ]
    named = text(started.get("generation_id"))
    estimate = Usage(sent, 0, 0, 0, generation_id=named, estimated=True)
    error = unavailable(request_id, estimate, message)
    if later and named is not None:
        return [("error", error)]
    return [
        ("error", error),
        ("usage", usage_record(request_id, str(started.get("model")), estimate)),
    ]


def failed_ending(
    started: Mapping[str, JsonValue], exc: BaseException, message: str
) -> list[tuple[Literal["error", "usage"], dict[str, JsonValue]]]:
    """How a request that raised is closed, as `forward` closes one: a zero `usage` when the
    provider refused it (an error status) or never received it (no connection), else as
    `unseen_ending` (a timeout, a cancel, a failure mid-answer)."""
    cause: BaseException | None = exc
    while cause is not None:
        if isinstance(
            cause,
            APIStatusError | httpx.HTTPStatusError | httpx.ConnectError | httpx.ConnectTimeout,
        ):
            request_id, model = str(started.get("request_id")), str(started.get("model"))
            return [("usage", usage_record(request_id, model, REFUSED))]
        cause = cause.__cause__
    return unseen_ending(started, message)


async def report_late(
    provider: Provider,
    auth: Mapping[str, str],
    emit: Emit,
    request_id: str,
    model: str,
    estimate: Usage,
) -> None:
    """The `usage` of a request already closed as `usage_unavailable`: the provider's record of
    it when the provider keeps one, else the estimate. It may land after the turn ended; the
    host bills it then. A lookup that fails reports the estimate, which names its generation
    unless the record is unusable, so nothing asks for it again. A cancelled report emits
    nothing: the journal still shows the request open, and the next start reports it
    (`Supervisor.report_unsettled`)."""
    found = None
    if provider.usage_lookup is not None and estimate.generation_id is not None:
        try:
            found = await look_up(provider, auth, estimate.generation_id)
        except Exception as exc:
            logger.warning(
                "relay.lookup_failed request_id=%s error=%s", request_id, type(exc).__name__
            )
            if isinstance(exc, UnusableRecord):
                estimate = replace(estimate, generation_id=None)
    try:
        await emit("usage", usage_event(provider, request_id, model, found or estimate))
    except Exception as exc:
        logger.warning("relay.report_failed request_id=%s error=%s", request_id, type(exc).__name__)


def report(
    provider: Provider,
    auth: Mapping[str, str],
    emit: Emit,
    request_id: str,
    model: str,
    estimate: Usage,
) -> asyncio.Task[None]:
    """Start `report_late` in its own task, once per request: a stop neither waits for it nor
    cancels it."""
    if (running := lookups.get(request_id)) is not None:
        return running
    task = asyncio.create_task(report_late(provider, auth, emit, request_id, model, estimate))
    lookups[request_id] = task
    task.add_done_callback(lambda _: lookups.pop(request_id, None))
    return task


def keep_looking(
    provider: Provider,
    auth: Mapping[str, str],
    emit: Emit,
    estimate: Mapping[str, JsonValue],
    age: float | None = None,
) -> None:
    """Ask again, at each `SETTLE_AT_S` mark since a request was billed by its `estimate` (that
    `usage` event's data), for the provider's record of the generation it names, and emit it as
    the request's usage when found. For an unusable record it emits the estimate naming no
    generation, so no later start asks for it either. A harness that
    starts gives the estimate's `age` in seconds: it asks at once, as it may stop before the
    next mark, then at the marks left. Once per request, in its own task; a provider with no
    lookup is never asked."""
    request_id, model = str(estimate["request_id"]), str(estimate["model"])
    if provider.usage_lookup is None or request_id in settling:
        return
    since = age or 0.0
    marks = [at for at in SETTLE_AT_S if at > since]
    delays = [mark - before for before, mark in zip((since, *marks), marks, strict=False)]
    if age is not None and age < SETTLE_FOR_S:
        delays.insert(0, 0.0)

    async def ask() -> None:
        try:
            try:
                found = await look_up(provider, auth, str(estimate["generation_id"]), delays)
            except UnusableRecord:
                await emit("usage", {**estimate, "generation_id": None})
                raise
            if found is not None:
                await emit("usage", usage_event(provider, request_id, model, found))
        except Exception as exc:
            logger.warning(
                "relay.settle_failed request_id=%s error=%s", request_id, type(exc).__name__
            )

    if delays:
        settling[request_id] = task = asyncio.create_task(ask())
        task.add_done_callback(lambda _: settling.pop(request_id, None))


def with_videos(body: bytes, videos: Mapping[str, Video]) -> bytes:
    """A chat request with each bound clip attached as `video_url` after the first user message
    whose text holds its marker. Assistant and tool messages never count, and a request with no
    such marker comes back byte for byte."""
    if not any(marker.encode() in body for marker in videos):
        return body
    plain = json.loads(body)
    messages = fields(plain).get("messages")
    attached: set[str] = set()
    for message in cast(list[object], messages) if isinstance(messages, list) else []:
        if fields(message).get("role") != "user":
            continue
        entry = cast(dict[str, JsonValue], message)
        content = entry.get("content")
        if not isinstance(content, str | list):
            continue
        parts: list[JsonValue] = (
            [{"type": "text", "text": content}] if isinstance(content, str) else content
        )
        said = "".join(
            str(fields(p).get("text", "")) for p in parts if fields(p).get("type") == "text"
        )
        found = [marker for marker in videos if marker in said and marker not in attached]
        clips: list[JsonValue] = [
            {"type": "video_url", "video_url": {"url": f"data:{v.media_type};base64,{v.data_b64}"}}
            for v in map(videos.__getitem__, found)
        ]
        if clips:
            entry["content"] = [*parts, *clips]
            attached.update(found)
    if not attached:
        return body
    return json.dumps(plain, ensure_ascii=False, separators=(",", ":")).encode()


def check_extras(provider: Provider, web_search: bool, hosts: HostRule | None = None) -> None:
    """Refuse a search the provider has no tool for, and hosts it can't be held to."""
    if web_search and provider.web_search_tool is None:
        raise HarnessError("unsupported_field", "Web search is not available for this provider")
    if hosts is not None and not provider.host_choice:
        raise HarnessError("unsupported_field", "This provider can't choose who runs the model")


def with_extras(
    provider: Provider, body: bytes, web_search: bool, hosts: HostRule | None = None
) -> bytes:
    """The request body with the provider's search tool appended to `tools` (once), held to
    `hosts`. With neither the bytes come back as they are."""
    check_extras(provider, web_search, hosts)
    if not web_search and hosts is None:
        return body
    plain = json.loads(body)
    if not isinstance(plain, dict):
        raise HarnessError("model_failed", "Model request body is not a JSON object")
    request = cast(dict[str, JsonValue], plain)
    if hosts is not None:
        rule: dict[str, JsonValue] = {"only": [*hosts.only]}
        if hosts.no_retention:
            rule["zdr"] = True
        request["provider"] = rule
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
    web_search: bool = False,
    hosts: HostRule | None = None,
    conversation: str | None = None,
    request_id: str | None = None,
    named: Named | None = None,
) -> AsyncIterator[Reply]:
    """Send one metered model request upstream, never retried.

    `auth` is the provider's key headers; `model` is the id events carry. `named` keeps the
    generation id as soon as the answer names it, so a restart can still look it up; with no
    usage lookup at the provider no record can come, so none is kept and no estimate names one.
    `web_search` adds the provider's search tool to the body and `hosts` holds it to them (see
    `with_extras`); a refused one raises before anything is recorded. `conversation` goes out only
    as a hash, so a gateway that picks hosts stays on the one whose cache holds it. On exit
    exactly one usage outcome is emitted: a request that never connected is a zero `usage`, a
    whole answer whose usage is missing or malformed is its estimate, and one cut before its end
    is `usage_unavailable`, followed by its usage from `report`. Transport failures raise
    `HarnessError` with a fixed message, so no URL or upstream text travels on.
    """
    body = with_extras(provider, body, web_search, hosts)
    sticky: dict[str, str] = {}
    if conversation is not None and provider.host_choice:
        sticky["x-session-id"] = hashlib.sha256(conversation.encode()).hexdigest()
    request_id = request_id or str(uuid4())
    sent = input_estimate(body)
    await emit(
        "model_request_started",
        {"request_id": request_id, "model": model, "estimated_input_tokens": sent},
    )
    url = (
        provider.base_url.rstrip("/") + "/" + ROUTES[provider.api] + (f"?{query}" if query else "")
    )
    reply: Reply | None = None
    unsent = False
    try:
        async with client.stream(
            "POST",
            url,
            content=body,
            headers={"content-type": "application/json", **(headers or {}), **sticky, **auth},
        ) as upstream:
            kept = named if provider.usage_lookup is not None else None
            reply = Reply(upstream, provider, kept and partial(kept, request_id))
            await reply.tell()  # a header names it before the body
            yield reply
            if reply.refused or reply.errored:
                logger.warning(
                    "relay.model_refused request_id=%s model=%r status=%s code=%s",
                    request_id,
                    model[:128],
                    reply.status,
                    reply.code,
                )
    except httpx.HTTPError as exc:
        unsent = reply is None and isinstance(exc, httpx.ConnectError | httpx.ConnectTimeout)
        raise HarnessError("model_failed", "Model request failed", sent=not unsent) from None
    finally:
        usage = REFUSED if unsent else reply.usage() if reply is not None else None
        if usage is None:
            estimate = (
                reply.estimate(sent) if reply is not None else Usage(sent, 0, 0, 0, estimated=True)
            )
            if provider.usage_lookup is None:
                estimate = replace(estimate, generation_id=None)
            if reply is not None and reply.whole:
                logger.warning("relay.usage_estimated request_id=%s", request_id)
                await settle(emit("usage", usage_event(provider, request_id, model, estimate)))
            else:
                logger.warning("relay.usage_unavailable request_id=%s", request_id)
                try:
                    await settle(emit("error", unavailable(request_id, estimate)))
                finally:
                    report(provider, auth, emit, request_id, model, estimate)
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


# What the three request styles call their limit on output tokens.
OUTPUT_LIMITS = ("max_completion_tokens", "max_output_tokens", "max_tokens")


@dataclass
class Grant:
    """What one capability may do: call this model of this provider, metered to `emit`.

    `emit` is the event sink of the thread the capability belongs to.
    """

    provider: Provider
    upstream_model: str
    model: str  # the id events carry: as the turn requested it
    emit: Emit
    web_search: bool = False  # the turn's search switch
    hosts: HostRule | None = None  # the only hosts that may run the turn's model
    conversation: str | None = None  # the harness session its requests belong to
    # The turn's bound clips, by marker: a live view, so a steer's clip counts once bound.
    videos: Mapping[str, Video] = field(default_factory=dict[str, Video])
    named: Named | None = None  # keeps each request's generation id (`forward`)
    min_output: int = 0  # a request that asks for fewer output tokens asks for this many
    failure: HarnessError | None = None  # why its last request got no answer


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
        web_search: bool = False,
        hosts: HostRule | None = None,
        conversation: str | None = None,
        videos: Mapping[str, Video] | None = None,
        named: Named | None = None,
        min_output: int = 0,
    ) -> str:
        """A new capability; the loop sends it as its API key.

        A search or a host choice the provider lacks raises `unsupported_field`."""
        check_extras(provider, web_search, hosts)
        capability = secrets.token_urlsafe(32)
        self.grants[capability] = Grant(
            provider,
            upstream_model,
            model or f"{provider.id}/{upstream_model}",
            emit,
            web_search,
            hosts,
            conversation,
            {} if videos is None else videos,
            named,
            min_output,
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
            # A streamed chat answer reports usage only when asked.
            plain = cast(dict[str, JsonValue], json.loads(raw))
            plain["stream_options"] = cast(
                dict[str, JsonValue],
                {**fields(plain.get("stream_options")), "include_usage": True},
            )
            raw = json.dumps(plain).encode()
        limit = next((name for name in OUTPUT_LIMITS if type(body.get(name)) is int), None)
        if limit is not None and cast(int, body[limit]) < grant.min_output:
            plain = cast(dict[str, JsonValue], json.loads(raw))
            raw = json.dumps({**plain, limit: grant.min_output}).encode()
        if grant.videos and grant.provider.api == "chat_completions":
            raw = with_videos(raw, grant.videos)
        task = cast(asyncio.Task[object], asyncio.current_task())
        self.handlers.add(task)
        try:
            return await self.relay(request, grant, raw)
        finally:
            self.handlers.discard(task)

    async def relay(self, request: web.Request, grant: Grant, body: bytes) -> web.StreamResponse:
        """Answer one of the loop's model requests. A refusal worth a second try is sent again
        before the loop sees anything of it, each try metered as a request of its own."""
        downstream: web.StreamResponse | None = None
        tried = 0
        try:
            while downstream is None:
                async with forward(
                    self.client,
                    grant.provider,
                    self.auth.get(grant.provider.id, {}),
                    grant.model,
                    body,
                    grant.emit,
                    query=request.query_string,
                    headers={
                        name: request.headers[name]
                        for name in LOOP_HEADERS
                        if name in request.headers
                    },
                    web_search=grant.web_search,
                    hosts=grant.hosts,
                    conversation=grant.conversation,
                    named=grant.named,
                ) as reply:
                    refusal = [chunk async for chunk in reply.chunks()] if reply.refused else []
                    wait = reply.retry_wait(tried) if reply.refused else None
                    if wait is None:
                        downstream = web.StreamResponse(
                            status=reply.status, headers={"Content-Type": reply.content_type}
                        )
                        await downstream.prepare(request)
                        for chunk in refusal:
                            await downstream.write(chunk)
                        if not reply.refused:
                            async for chunk in reply.chunks():
                                await downstream.write(chunk)
                grant.failure = reply.failure
                if wait is not None:
                    tried += 1
                    await asyncio.sleep(wait)
                elif reply.usage() is None and not reply.whole:
                    raise grant.failure or HarnessError(
                        "usage_unavailable", "Model request ended without usage"
                    )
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
