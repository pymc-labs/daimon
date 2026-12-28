"""The model relay: pass-through for three API styles, and exactly one usage outcome per request."""

from __future__ import annotations

import ast
import asyncio
import base64
import json
from collections.abc import AsyncIterator, Callable
from dataclasses import asdict, dataclass, replace
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from daimon_harness import relay as relay_module
from daimon_harness.errors import HarnessError
from daimon_harness.providers import ApiStyle, PriceSource, Provider, ProviderRegistry
from daimon_harness.relay import (
    REFUSED,
    USAGE_UNKNOWN,
    ModelRelay,
    Usage,
    fields,
    forward,
    input_estimate,
    meter,
    provider_auth,
    with_extras,
    with_videos,
)
from daimon_harness.runtime import Video
from hypothesis import given
from hypothesis import strategies as st
from mux.drivers.selfhosted.wire import HostRule, UsageData
from mux.testing.fake_model_server import FakeModelServer, say
from mux.testing.fake_model_server import Usage as FakeUsage
from pydantic import JsonValue

KEY = "sk-provider-key-0123456789"
ACCOUNT = "user_operator_account_42"
STYLES: tuple[ApiStyle, ...] = ("chat_completions", "responses", "messages")
LOOP_PATHS = {
    "chat_completions": "/chat/completions",
    "responses": "/responses",
    "messages": "/v1/messages?beta=true",
}


def provider(style: ApiStyle, price: PriceSource = "reported") -> Provider:
    return Provider(
        id="fake",
        api=style,
        base_url="http://upstream.test" + ("" if style == "messages" else "/v1"),
        key_env="FAKE_KEY",
        auth="x_api_key" if style == "messages" else "bearer",
        price=price,
    )


@dataclass
class Call:
    responses: list[httpx.Response | None]  # None: the relay dropped the connection
    events: list[tuple[str, dict[str, JsonValue]]]
    relay: ModelRelay
    capability: str

    @property
    def response(self) -> httpx.Response | None:
        return self.responses[-1]


async def call(
    upstream: httpx.AsyncBaseTransport,
    style: ApiStyle,
    body: dict[str, JsonValue] | None = None,
    *,
    price: PriceSource = "reported",
    capability: str | None = None,
    path: str | None = None,
    requests: int = 1,
    target: Provider | None = None,
    options: dict[str, str | bool | int | None] | None = None,
) -> Call:
    """Serve a relay for provider `fake` and post `requests` times as the loop would.

    `path` replaces the provider's loop path under the relay's own URL."""
    events: list[tuple[str, dict[str, JsonValue]]] = []

    async def emit(kind: str, data: dict[str, JsonValue]) -> None:
        events.append((kind, data))

    target = target or provider(style, price)
    async with httpx.AsyncClient(transport=upstream) as client:
        registry = ProviderRegistry({"fake": target}, None)
        relay = ModelRelay(client, provider_auth(registry, {"FAKE_KEY": KEY}))
        granted = relay.grant(target, "m", emit, **(options or {}))  # pyright: ignore[reportArgumentType]
        presented = granted if capability is None else capability
        auth = (
            {}
            if not presented
            else {"x-api-key": presented, "anthropic-version": "2023-06-01"}
            if style == "messages"
            else {"Authorization": f"Bearer {presented}"}
        )
        responses: list[httpx.Response | None] = []
        async with relay.serve() as served, httpx.AsyncClient() as loop:
            url = served + path if path else relay.base_url(target) + LOOP_PATHS[style]
            for _ in range(requests):
                try:
                    responses.append(
                        await loop.post(
                            url,
                            headers={**auth, "session-id": "loop-session"},
                            content=json.dumps(body or {"model": "m"}).encode(),
                        )
                    )
                except httpx.HTTPError:
                    responses.append(None)
        return Call(responses, events, relay, granted)


def assert_private(result: Call, caplog: pytest.LogCaptureFixture) -> None:
    """Neither the provider key nor the operator's account reaches the loop, events or logs."""
    response = result.response
    seen = " ".join(
        [
            repr(result.events),
            response.text if response is not None else "",
            repr(dict(response.headers)) if response is not None else "",
            caplog.text,
            repr(result.relay.failure),
            str(result.relay.failure),
        ]
    )
    assert KEY not in seen
    assert ACCOUNT not in seen


def reported(usage: Usage) -> dict[str, object]:
    """A measured usage as its event carries it: `estimated` only when true."""
    data = asdict(usage)
    del data["estimated"]
    return data


def usage_of(result: Call) -> Usage:
    (data,) = [data for kind, data in result.events if kind == "usage"]
    assert data.pop("model") == "fake/m"
    assert data.pop("request_id") == result.events[0][1]["request_id"]
    return Usage(**data)  # pyright: ignore[reportArgumentType]  # values checked by equality


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("style", STYLES)
async def test_each_style_relays_and_meters_the_fake_server(
    style: ApiStyle, stream: bool, caplog: pytest.LogCaptureFixture
) -> None:
    fake = FakeModelServer()
    counts = FakeUsage(input_tokens=10, cached_input_tokens=2, output_tokens=5, reasoning_tokens=1)
    fake.script([say("hello", usage=counts)])
    result = await call(httpx.ASGITransport(app=fake), style, {"model": "m", "stream": stream})

    assert result.response is not None and result.response.status_code == 200
    assert "hello" in result.response.text
    assert [kind for kind, _ in result.events] == ["model_request_started", "usage"]
    usage = usage_of(result)
    assert usage.generation_id
    assert asdict(usage) | {"generation_id": None} == asdict(
        Usage(10, 2, 5, 0, 0) if style == "messages" else Usage(10, 2, 5, 1)
    )
    (seen,) = fake.requests
    assert seen.body["model"] == "m"
    assert seen.path == "/v1" + LOOP_PATHS[style].removeprefix("/v1").split("?")[0]
    assert seen.query == ({"beta": "true"} if style == "messages" else {})
    assert seen.headers["x-api-key" if style == "messages" else "authorization"] == "<redacted>"
    assert "session-id" not in seen.headers
    if style == "chat_completions" and stream:
        assert seen.body["stream_options"] == {"include_usage": True}
    assert_private(result, caplog)


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("style", STYLES)
async def test_relay_reads_every_gateway_field_the_fake_server_reports(
    style: ApiStyle, stream: bool
) -> None:
    """The fake puts cost, cache writes, searches, upstream provider and id where a gateway does."""
    fake = FakeModelServer()
    counts = FakeUsage(
        input_tokens=100,
        cached_input_tokens=40,
        output_tokens=7,
        cost=Decimal("0.0001234567890123456789"),
        cache_write_tokens=None if style == "responses" else 20,
        web_search_requests=2,
        provider="Upstream Co",
        id="gen-abc",
    )
    fake.script([say("hello", usage=counts)])
    result = await call(httpx.ASGITransport(app=fake), style, {"model": "m", "stream": stream})
    assert usage_of(result) == Usage(
        100,
        40,
        7,
        0,
        cache_write_tokens=None if style == "responses" else 20,
        web_searches=2,
        cost_usd="0.0001234567890123456789",
        upstream_provider="Upstream Co",
        generation_id="gen-abc",
    )


async def test_request_is_recorded_first_and_bytes_pass_unchanged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    answer = b'{"object":"response",  "id":"gen-1","usage":{"input_tokens":3,"output_tokens":1}}'
    sent = {"model": "m", "input": "hi", "temperature": 0.7}
    seen: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, content=answer, headers={"content-type": "application/json"})

    result = await call(httpx.MockTransport(respond), "responses", sent)
    (request,) = seen
    assert str(request.url) == "http://upstream.test/v1/responses"
    assert request.headers["authorization"] == f"Bearer {KEY}"
    assert result.capability not in repr(request.headers.raw)
    assert "session-id" not in request.headers
    assert json.loads(request.content) == sent
    assert result.response is not None and result.response.content == answer
    assert usage_of(result) == Usage(3, 0, 1, 0, generation_id="gen-1")
    assert_private(result, caplog)


async def test_request_record_precedes_upstream_io() -> None:
    order: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        order.append("upstream")
        return httpx.Response(400, json={"error": {"message": "no"}})

    async def emit(kind: str, data: dict[str, JsonValue]) -> None:
        order.append(kind)

    async with (
        httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client,
        forward(client, provider("chat_completions"), {}, "fake/m", b"{}", emit) as reply,
    ):
        _ = [chunk async for chunk in reply.chunks()]
    assert order == ["model_request_started", "upstream", "usage"]


def sse(*events: object) -> bytes:
    return b"".join(f"data: {json.dumps(event)}\n\n".encode() for event in events)


CHAT_USAGE = {
    "prompt_tokens": 100,
    "completion_tokens": 20,
    "cost": 0.000123456789,
    "prompt_tokens_details": {"cached_tokens": 30, "cache_write_tokens": 10},
    "completion_tokens_details": {"reasoning_tokens": 5},
    "server_tool_use_details": {"web_search_requests": 2},
}
CHAT_EXPECTED = Usage(100, 30, 20, 5, 10, 2, "0.000123456789", "Prov", "gen-c")
RESPONSE = {
    "object": "response",
    "id": "gen-r",
    "status": "incomplete",
    "output": [{"type": "web_search_call"}, {"type": "message"}],
    "usage": {
        "input_tokens": 50,
        "output_tokens": 7,
        "cost": 0.5,
        "input_tokens_details": {"cached_tokens": 5, "cache_write_tokens": 3},
        "output_tokens_details": {"reasoning_tokens": 2},
    },
}
RESPONSES_EXPECTED = Usage(50, 5, 7, 2, 3, 1, "0.5", None, "gen-r")
MESSAGE_START = {"id": "gen-m", "provider": "Anthropic", "usage": {"input_tokens": 0}}
MESSAGE_USAGE = {
    "input_tokens": 40,
    "output_tokens": 9,
    "cache_creation_input_tokens": 6,
    "cache_read_input_tokens": 4,
    "cost": 0.01,
    "server_tool_use": {"web_search_requests": 1},
    "output_tokens_details": {"thinking_tokens": 3},
}
MESSAGES_EXPECTED = Usage(50, 4, 9, 3, 6, 1, "0.01", "Anthropic", "gen-m")


@pytest.mark.parametrize(
    "style,content_type,answer,expected",
    [
        pytest.param(
            "chat_completions",
            "text/event-stream",
            sse(
                {"id": "gen-c", "provider": "Prov", "choices": [{"delta": {"content": "x"}}]},
                {
                    "id": "gen-c",
                    "provider": "Prov",
                    "choices": [{"delta": {}}],
                    "usage": CHAT_USAGE,
                },
            )
            + b"data: [DONE]\n\n",
            CHAT_EXPECTED,
            id="chat-stream",
        ),
        pytest.param(
            "chat_completions",
            "application/json",
            json.dumps({"id": "gen-c", "provider": "Prov", "usage": CHAT_USAGE}).encode(),
            CHAT_EXPECTED,
            id="chat-body",
        ),
        pytest.param(
            "chat_completions",
            "application/json",
            json.dumps(
                {"usage": {**CHAT_USAGE, "cost": -1, "prompt_tokens_details": None}}
            ).encode(),
            Usage(100, 0, 20, 5, None, 2),
            id="chat-no-cost-no-cache",
        ),
        pytest.param(
            "chat_completions",
            "application/json",
            json.dumps(
                {
                    "usage": {
                        **CHAT_USAGE,
                        "is_byok": True,
                        "cost_details": {"upstream_inference_cost": 0.002},
                    }
                }
            ).encode(),
            replace(
                CHAT_EXPECTED, cost_usd="0.002123456789", upstream_provider=None, generation_id=None
            ),
            id="chat-own-key-adds-the-upstream-cost",
        ),
        pytest.param(  # DeepInfra behind OpenRouter counts more reasoning than output
            "chat_completions",
            "application/json",
            json.dumps(
                {
                    "id": "gen-c",
                    "provider": "DeepInfra",
                    "usage": {
                        "prompt_tokens": 1200,
                        "completion_tokens": 238,
                        "cost": 0.0002,
                        "prompt_tokens_details": {"cached_tokens": 900, "cache_write_tokens": 300},
                        "completion_tokens_details": {"reasoning_tokens": 274},
                    },
                }
            ).encode(),
            Usage(1200, 900, 238, 238, 300, 0, "0.0002", "DeepInfra", "gen-c"),
            id="chat-more-reasoning-than-output",
        ),
        pytest.param(
            "responses",
            "text/event-stream",
            sse(
                {"type": "response.created", "response": {"id": "gen-r"}},
                {"type": "response.incomplete", "response": RESPONSE},
            ),
            RESPONSES_EXPECTED,
            id="responses-stream",
        ),
        pytest.param(
            "responses",
            "application/json",
            json.dumps(RESPONSE).encode(),
            RESPONSES_EXPECTED,
            id="responses-body",
        ),
        pytest.param(
            "messages",
            "text/event-stream",
            b"event: message_start\r\n"
            + sse(
                {"type": "message_start", "message": MESSAGE_START},
                {"type": "content_block_delta", "delta": {"text": "x"}},
                {"type": "message_delta", "usage": MESSAGE_USAGE},
                {"type": "message_stop"},
            ),
            MESSAGES_EXPECTED,
            id="messages-stream",
        ),
        pytest.param(
            "messages",
            "application/json",
            json.dumps({"type": "message", **MESSAGE_START, "usage": MESSAGE_USAGE}).encode(),
            MESSAGES_EXPECTED,
            id="messages-body",
        ),
    ],
)
async def test_meters_read_gateway_usage(
    style: ApiStyle, content_type: str, answer: bytes, expected: Usage
) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=answer, headers={"content-type": content_type})

    result = await call(httpx.MockTransport(respond), style)
    assert result.response is not None and result.response.content == answer
    assert usage_of(result) == expected


@pytest.mark.parametrize("cached,written", [(101, 0), (0, 101), (60, 41)])
@pytest.mark.parametrize("price", ["table", "reported"])
@pytest.mark.parametrize("cost", ["0.5", None])
async def test_more_cached_input_than_input_bills_only_by_a_reported_cost(
    cached: int, written: int, price: PriceSource, cost: str | None
) -> None:
    """Such a split would price wrong, so the estimate stands in for it."""
    details: JsonValue = {"cached_tokens": cached, "cache_write_tokens": written}
    counts: JsonValue = {
        "prompt_tokens": 100,
        "completion_tokens": 20,
        "cost": cost,
        "prompt_tokens_details": details,
    }
    body = {"id": "gen-c", "choices": [{"finish_reason": "stop"}], "usage": counts}
    result = await call(
        httpx.MockTransport(lambda _: httpx.Response(200, json=body)),
        "chat_completions",
        price=price,
    )
    usage = usage_of(result)
    if price == "reported" and cost is not None:
        assert usage == Usage(100, 0, 20, 0, None, 0, cost, None, "gen-c")
    else:
        assert usage.estimated and (usage.input_tokens, usage.cost_usd) != (100, cost)


async def test_free_provider_reports_zero_cost() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"usage": {"prompt_tokens": 4, "completion_tokens": 2}})

    result = await call(httpx.MockTransport(respond), "chat_completions", price="free")
    assert usage_of(result).cost_usd == "0"


@pytest.mark.parametrize(
    "capability,path,body,status",
    [
        ("", None, {"model": "m"}, 401),
        ("not-the-capability", None, {"model": "m"}, 401),
        (None, "/other/upstream.test/v1/chat/completions", {"model": "m"}, 404),
        (None, "/fake/upstream.test/v1/embeddings", {"model": "m"}, 404),
        (None, "/fake/upstream.test/v1/responses", {"model": "m"}, 404),
        (None, "/fake/upstream.test/v1/xchat/completions", {"model": "m"}, 404),
        (None, None, {"model": "another-model"}, 403),
        (None, None, {"stream": True}, 403),
    ],
)
async def test_refused_requests_never_reach_upstream(
    capability: str | None, path: str | None, body: dict[str, JsonValue], status: int
) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        raise AssertionError("forwarded a refused request")

    result = await call(
        httpx.MockTransport(respond), "chat_completions", body, capability=capability, path=path
    )
    assert result.response is not None and result.response.status_code == status
    assert result.events == []


@pytest.mark.parametrize(
    "answer,forwarded",
    [
        (
            {"error": {"message": "bad model", "code": 400}, "user_id": ACCOUNT},
            {"error": {"message": "bad model", "code": 400}},
        ),
        ("upstream says no", {"error": {"message": "upstream request failed"}}),
        (
            {"error": {"message": "Provider returned error", "metadata": {"raw": ACCOUNT}}},
            {"error": {"message": "Provider returned error"}},
        ),
    ],
)
@pytest.mark.parametrize("stream", [False, True])
async def test_refused_upstream_records_zero_usage_and_forwards_only_the_error(
    answer: object, forwarded: dict[str, JsonValue], stream: bool, caplog: pytest.LogCaptureFixture
) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        content = json.dumps(answer) if isinstance(answer, dict) else answer
        return httpx.Response(400, content=content.encode())

    result = await call(
        httpx.MockTransport(respond), "chat_completions", {"model": "m", "stream": stream}
    )
    assert result.response is not None and result.response.status_code == 400
    assert result.response.json() == forwarded
    assert usage_of(result) == REFUSED
    assert result.relay.failure is None
    assert_private(result, caplog)


class Chunks(httpx.AsyncByteStream):
    def __init__(self, chunks: list[bytes], error: Exception | None = None) -> None:
        self.chunks = chunks
        self.error = error

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self.chunks:
            yield chunk
        if self.error is not None:
            raise self.error


FIRST_CHUNK = sse({"id": "gen-1", "choices": [{"delta": {"content": "partial"}}]})


@pytest.mark.parametrize(
    "respond,status",
    [
        pytest.param(
            lambda request: httpx.Response(
                200, headers={"content-type": "text/event-stream"}, stream=Chunks([FIRST_CHUNK])
            ),
            None,
            id="stream-ends-without-usage",
        ),
        pytest.param(
            lambda request: httpx.Response(
                200,
                headers={"content-type": "text/event-stream"},
                stream=Chunks([FIRST_CHUNK], httpx.ReadError(f"reset by {ACCOUNT}")),
            ),
            None,
            id="stream-breaks",
        ),
        pytest.param(
            lambda request: (_ for _ in ()).throw(httpx.ConnectError(f"refused for {ACCOUNT}")),
            502,
            id="connect-fails",
        ),
    ],
)
async def test_answer_without_usage_is_usage_unavailable_and_stops_the_relay(
    respond: Callable[[httpx.Request], httpx.Response],
    status: int | None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    result = await call(
        httpx.MockTransport(respond), "chat_completions", {"model": "m", "stream": True}, requests=2
    )
    await asyncio.gather(*relay_module.lookups.values())
    kinds = [(kind, data.get("kind"), data.get("estimated")) for kind, data in result.events]
    if status is None:
        assert kinds == [
            ("model_request_started", None, None),
            ("error", "usage_unavailable", None),
            ("usage", None, True),  # no lookup: the estimate at once
        ]
    else:  # nothing was sent, so nothing was paid
        assert kinds == [("model_request_started", None, None), ("usage", None, None)]
    assert {data["request_id"] for _, data in result.events} == {result.events[0][1]["request_id"]}
    assert result.relay.failure is not None
    # The second request is refused: nothing more goes upstream unmetered.
    first = result.responses[0]
    assert (first.status_code if first is not None else None) == status
    assert result.response is not None and result.response.status_code == 503
    assert_private(result, caplog)


SEARCH: dict[str, JsonValue] = {"type": "openrouter:web_search"}
READ: dict[str, JsonValue] = {"type": "function", "name": "read"}


def extras_provider(style: ApiStyle) -> Provider:
    return replace(provider(style), web_search_tool=SEARCH, host_choice=True)


async def sent_upstream(
    style: ApiStyle,
    body: dict[str, JsonValue],
    options: dict[str, HostRule | str | bool | int | None],
) -> dict[str, JsonValue]:
    """The body the fake model server received for `body` posted under a grant with `options`."""
    fake = FakeModelServer()
    fake.script([say("ok")])
    result = await call(
        httpx.ASGITransport(app=fake), style, body, target=extras_provider(style), options=options
    )
    assert result.response is not None and result.response.status_code == 200
    (seen,) = fake.requests
    return seen.body


@pytest.mark.parametrize("style", STYLES)
async def test_a_grant_with_search_appends_the_search_tool(style: ApiStyle) -> None:
    sent: dict[str, JsonValue] = {
        "model": "m",
        "temperature": 0.7,
        "provider": {"order": ["a"]},
        "tools": [READ],
    }
    got = await sent_upstream(style, sent, {"web_search": True})
    assert got == {**sent, "tools": [READ, SEARCH]}
    only = await sent_upstream(style, {"model": "m"}, {"web_search": True})
    assert only == {"model": "m", "tools": [SEARCH]}


@pytest.mark.parametrize("style", STYLES)
async def test_a_request_asks_for_at_least_the_grants_output(style: ApiStyle) -> None:
    """pi trims a limit by guessing tokens from characters; a guess too high left one token."""
    limit = {
        "chat_completions": "max_completion_tokens",
        "responses": "max_output_tokens",
        "messages": "max_tokens",
    }[style]
    for asked, sent in ((1, 4096), (8192, 8192)):
        got = await sent_upstream(style, {"model": "m", limit: asked}, {"min_output": 4096})
        assert got == {"model": "m", limit: sent}
    assert await sent_upstream(style, {"model": "m"}, {"min_output": 4096}) == {"model": "m"}


@pytest.mark.parametrize("style", STYLES)
async def test_defaults_forward_the_loops_bytes_unchanged(style: ApiStyle) -> None:
    raw = '{"model": "m",  "temperature": 0.70, "input": "hi"}'
    assert with_extras(extras_provider(style), raw.encode(), False) == raw.encode()
    fake = FakeModelServer()
    fake.script([say("ok")])
    seen: list[bytes] = []

    class Recording(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            seen.append(request.content)
            return await httpx.ASGITransport(app=fake).handle_async_request(request)

    result = await call(Recording(), style, json.loads(raw), target=extras_provider(style))
    assert result.response is not None and result.response.status_code == 200
    assert seen == [json.dumps(json.loads(raw)).encode()]


@pytest.mark.parametrize("style", STYLES)
async def test_a_grant_with_hosts_replaces_what_the_loop_said_about_them(style: ApiStyle) -> None:
    rule = HostRule(only=["acme", "zeta"])
    body: dict[str, JsonValue] = {"model": "m", "provider": {"order": ["other"], "only": ["other"]}}
    got = await sent_upstream(style, body, {"hosts": rule})
    assert got == {"model": "m", "provider": {"only": ["acme", "zeta"]}}
    private = rule.model_copy(update={"no_retention": True})
    got = await sent_upstream(style, body, {"hosts": private, "web_search": True})
    assert got["provider"] == {"only": ["acme", "zeta"], "zdr": True}
    assert got["tools"] == [SEARCH]


def test_every_model_request_the_harness_sends_names_its_hosts() -> None:
    """A caller of `forward` that leaves out `hosts` would send a held turn anywhere. The pool
    manager passes on a body its container's relay already held."""
    source = Path(relay_module.__file__).parent
    calls = {
        (path.name, any(k.arg == "hosts" for k in node.keywords))
        for path in source.glob("*.py")
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "forward"
    }
    assert calls == {("relay.py", True), ("completions.py", True), ("pool.py", False)}


async def test_search_tool_is_not_duplicated() -> None:
    sent: dict[str, JsonValue] = {"model": "m", "tools": [SEARCH]}
    got = await sent_upstream("chat_completions", sent, {"web_search": True})
    assert got["tools"] == [SEARCH]


async def test_options_the_provider_lacks_are_refused_when_granted() -> None:
    bare = provider("chat_completions")

    async def emit(kind: str, data: dict[str, JsonValue]) -> None:
        raise AssertionError("nothing is recorded for a refused grant")

    async with httpx.AsyncClient() as client:
        relay = ModelRelay(client, {})
        with pytest.raises(HarnessError) as refused:
            relay.grant(bare, "m", emit, web_search=True)
        assert refused.value.kind == "unsupported_field"
        with pytest.raises(HarnessError):
            relay.grant(bare, "m", emit, hosts=HostRule(only=["acme"]))
        assert relay.grants == {}
        with pytest.raises(HarnessError):  # forward takes the same option
            with_extras(bare, b"{}", True)


async def test_forward_meters_a_request_without_a_turn() -> None:
    fake = FakeModelServer()
    fake.script([say("a title")])
    events: list[tuple[str, dict[str, JsonValue]]] = []

    async def emit(kind: str, data: dict[str, JsonValue]) -> None:
        events.append((kind, data))

    body = json.dumps({"model": "m", "messages": [{"role": "user", "content": "hi"}]}).encode()
    async with (
        httpx.AsyncClient(transport=httpx.ASGITransport(app=fake)) as client,
        forward(client, provider("chat_completions"), {}, "fake/m", body, emit) as reply,
    ):
        answer = b"".join([chunk async for chunk in reply.chunks()])
    assert json.loads(answer)["choices"][0]["message"]["content"] == "a title"
    assert [kind for kind, _ in events] == ["model_request_started", "usage"]
    assert reply.usage() == Usage(10, 0, 5, 0, generation_id=json.loads(answer)["id"])


RECORD: dict[str, JsonValue] = {
    "total_cost": 0.000123,
    "native_tokens_prompt": 40,
    "native_tokens_cached": 8,
    "native_tokens_completion": 11,
    "native_tokens_reasoning": 3,
    "provider_name": "Upstream",
    "cancelled": True,
    "app_id": ACCOUNT,
}


@pytest.mark.parametrize(
    ("record", "expected"),
    [
        (RECORD, Usage(40, 8, 11, 3, None, 0, "0.000123", "Upstream", "gen-1")),
        (
            {**RECORD, "num_search_results": 5, "is_byok": True, "upstream_inference_cost": 0.01},
            Usage(40, 8, 11, 3, None, 1, "0.010123", "Upstream", "gen-1"),
        ),
        (
            {**RECORD, "native_tokens_completion": 150, "native_tokens_reasoning": 161},
            Usage(40, 8, 150, 150, None, 0, "0.000123", "Upstream", "gen-1"),
        ),
        ({**RECORD, "native_tokens_completion": None}, None),
    ],
)
async def test_a_cut_request_reports_the_usage_its_gateway_records_later(
    monkeypatch: pytest.MonkeyPatch, record: dict[str, JsonValue], expected: Usage | None
) -> None:
    """The cut closes the request as `usage_unavailable` at once; the lookup, in its own task,
    asks until the gateway knows the generation and then reports its usage."""
    cut = b'data: {"id":"gen-1","choices":[{"delta":{"content":"par"}}]}\n\n'
    lookups: list[httpx.Request] = []

    def upstream(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(200, content=cut, headers={"content-type": "text/event-stream"})
        lookups.append(request)
        known = len(lookups) > 1  # not yet recorded at the first ask
        return httpx.Response(200, json={"data": record}) if known else httpx.Response(404)

    transport = httpx.MockTransport(upstream)
    monkeypatch.setattr(relay_module, "upstream_transport", lambda: transport)
    monkeypatch.setattr(relay_module, "LOOKUP_DELAYS_S", (0, 0, 0))
    events: list[tuple[str, dict[str, JsonValue]]] = []

    async def emit(kind: str, data: dict[str, JsonValue]) -> None:
        events.append((kind, data))

    gateway = replace(provider("chat_completions"), usage_lookup="generation")
    body = json.dumps({"model": "m", "stream": True}).encode()
    auth = {"Authorization": f"Bearer {KEY}"}
    async with (
        httpx.AsyncClient(transport=transport) as client,
        forward(client, gateway, auth, "fake/m", body, emit) as reply,
    ):
        assert b"".join([chunk async for chunk in reply.chunks()]) == cut
    assert [data.get("kind") for _, data in events] == [None, "usage_unavailable"]
    await asyncio.gather(*relay_module.lookups.values())
    asks = 2 if expected else 3  # an incomplete record is asked again until the last delay
    assert [str(r.url) for r in lookups] == ["http://upstream.test/v1/generation?id=gen-1"] * asks
    assert all(r.headers["authorization"] == f"Bearer {KEY}" for r in lookups)
    late = [data for kind, data in events if kind == "usage"]
    request_id = events[0][1]["request_id"]
    assert events[1][1]["generation_id"] == "gen-1"
    if expected is None:  # never recorded in full: the estimate
        (estimate,) = late
        assert (estimate["estimated"], estimate["cost_usd"]) == (True, None)
    else:
        assert late == [{"request_id": request_id, "model": "fake/m", **reported(expected)}]
        UsageData.model_validate(late[0])
        assert ACCOUNT not in repr(late)


async def test_a_record_still_being_filled_in_is_asked_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    partial = {**RECORD, "native_tokens_completion": None}
    answers = iter([partial, partial, RECORD])
    asks: list[httpx.Request] = []

    def upstream(request: httpx.Request) -> httpx.Response:
        asks.append(request)
        return httpx.Response(200, json={"data": next(answers)})

    monkeypatch.setattr(relay_module, "upstream_transport", lambda: httpx.MockTransport(upstream))
    monkeypatch.setattr(relay_module, "LOOKUP_DELAYS_S", (0, 0, 0))
    gateway = replace(provider("chat_completions"), usage_lookup="generation")
    found = await relay_module.look_up(gateway, {}, "gen-1")
    assert found is not None and found.output_tokens == 11
    assert len(asks) == 3


@pytest.mark.parametrize("recorded", [True, False])
async def test_an_estimate_is_replaced_by_the_record_that_appears_later(
    monkeypatch: pytest.MonkeyPatch, recorded: bool
) -> None:
    """After the quick lookups gave up, the gateway is asked at each settle mark; a record found
    is the request's usage, and none found leaves the estimate standing."""
    asks: list[httpx.Request] = []

    def upstream(request: httpx.Request) -> httpx.Response:
        asks.append(request)
        known = recorded and len(asks) > 1
        return httpx.Response(200, json={"data": RECORD}) if known else httpx.Response(404)

    monkeypatch.setattr(relay_module, "upstream_transport", lambda: httpx.MockTransport(upstream))
    monkeypatch.setattr(relay_module, "SETTLE_AT_S", (0.001, 0.002, 0.003))
    events: list[dict[str, JsonValue]] = []

    async def emit(kind: str, data: dict[str, JsonValue]) -> None:
        events.append(data)

    gateway = replace(provider("chat_completions"), usage_lookup="generation")
    estimate = relay_module.usage_record(
        "r1", "m", Usage(50, 0, 9, 0, generation_id="gen-1", estimated=True)
    )
    relay_module.keep_looking(provider("chat_completions"), {}, emit, estimate)
    assert "r1" not in relay_module.settling, "a provider without a lookup is never asked"
    relay_module.keep_looking(gateway, {}, emit, estimate, age=0.0015)  # a start
    relay_module.keep_looking(gateway, {}, emit, estimate)  # once per request
    await relay_module.settling["r1"]
    assert "r1" not in relay_module.settling
    if recorded:
        assert len(asks) == 2
        assert events == [
            {
                "request_id": "r1",
                "model": "m",
                **reported(Usage(40, 8, 11, 3, None, 0, "0.000123", "Upstream", "gen-1")),
            }
        ]
    else:
        assert (len(asks), events) == (3, []), "at once, then at the marks past its age"


@pytest.mark.parametrize("bad", [{"native_tokens_reasoning": -1}, {"native_tokens_cached": 41}])
async def test_an_unusable_record_ends_the_asking_with_one_line(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, bad: dict[str, JsonValue]
) -> None:
    """A record that is whole but whose counts can't bill is not asked for again: not by the quick
    lookups, not at a settle mark, and its estimate names no generation to wait for."""
    asks: list[httpx.Request] = []

    def upstream(request: httpx.Request) -> httpx.Response:
        asks.append(request)
        return httpx.Response(200, json={"data": {**RECORD, **bad}})

    monkeypatch.setattr(relay_module, "upstream_transport", lambda: httpx.MockTransport(upstream))
    monkeypatch.setattr(relay_module, "LOOKUP_DELAYS_S", (0, 0, 0))
    monkeypatch.setattr(relay_module, "SETTLE_AT_S", (0.001, 0.002, 0.003))
    events: list[dict[str, JsonValue]] = []

    async def emit(kind: str, data: dict[str, JsonValue]) -> None:
        events.append(data)

    gateway = replace(provider("chat_completions", "table"), usage_lookup="generation")
    estimate = Usage(50, 0, 9, 0, generation_id="gen-1", estimated=True)
    await relay_module.report(gateway, {}, emit, "r1", "m", estimate)
    assert events == [relay_module.usage_record("r1", "m", replace(estimate, generation_id=None))]
    assert (len(asks), len(caplog.records)) == (1, 1)
    waiting = relay_module.usage_record("r2", "m", replace(estimate, generation_id="gen-2"))
    relay_module.keep_looking(gateway, {}, emit, waiting)
    await relay_module.settling["r2"]
    assert (len(asks), len(caplog.records)) == (2, 2)
    assert events[1:] == [{**waiting, "generation_id": None}], "so no later start asks again"


async def test_a_failed_lookup_still_reports_the_estimate(monkeypatch: pytest.MonkeyPatch) -> None:
    async def broken(*_: object, **__: object) -> Usage | None:
        raise RuntimeError("lookup broke")

    monkeypatch.setattr(relay_module, "look_up", broken)
    events: list[dict[str, JsonValue]] = []

    async def emit(kind: str, data: dict[str, JsonValue]) -> None:
        events.append(data)

    gateway = replace(provider("chat_completions"), usage_lookup="generation")
    estimate = Usage(50, 0, 7, 0, generation_id="gen-1", estimated=True)
    await relay_module.report_late(gateway, {}, emit, "r1", "m", estimate)
    assert [(each["output_tokens"], each["estimated"]) for each in events] == [(7, True)]


async def test_the_generation_is_kept_as_soon_as_the_answer_names_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cut = b'data: {"id":"gen-1","choices":[{"delta":{"content":"par"}}]}\n\n'
    transport = httpx.MockTransport(
        lambda _: httpx.Response(200, content=cut, headers={"content-type": "text/event-stream"})
    )
    monkeypatch.setattr(relay_module, "LOOKUP_DELAYS_S", ())
    named: list[tuple[str, str]] = []

    async def keep(request_id: str, generation_id: str) -> None:
        named.append((request_id, generation_id))

    async def emit(kind: str, data: dict[str, JsonValue]) -> None:
        pass

    body = json.dumps({"model": "m", "stream": True}).encode()
    gateway = replace(provider("chat_completions"), usage_lookup="generation")
    for each in (gateway, provider("chat_completions")):
        async with (
            httpx.AsyncClient(transport=transport) as client,
            forward(client, each, {}, "m", body, emit, request_id="r1", named=keep) as reply,
        ):
            async for _ in reply.chunks():
                assert named == [("r1", "gen-1")], "named before the loop reads on"
    assert named == [("r1", "gen-1")], "with no lookup at the provider no record can come"


@pytest.mark.parametrize("pooled", [True, False])
async def test_a_pool_502_for_a_request_sent_is_billed_its_estimate(
    monkeypatch: pytest.MonkeyPatch, pooled: bool
) -> None:
    """The pool manager marks its 502 for a request it sent before the connection broke: the
    container bills the estimate, as a direct relay does. Only the manager is trusted to mark."""
    if pooled:
        monkeypatch.setenv("HARNESS_POOL_SOCKET", "/unused")
    monkeypatch.setattr(relay_module, "LOOKUP_DELAYS_S", ())
    transport = httpx.MockTransport(
        lambda _: httpx.Response(502, json={"detail": "x"}, headers={USAGE_UNKNOWN: "1"})
    )
    events: list[tuple[str, dict[str, JsonValue]]] = []

    async def emit(kind: str, data: dict[str, JsonValue]) -> None:
        events.append((kind, data))

    async with (
        httpx.AsyncClient(transport=transport) as client,
        forward(client, provider("chat_completions"), {}, "fake/m", b"{}", emit) as reply,
    ):
        _ = [chunk async for chunk in reply.chunks()]
    await asyncio.gather(*relay_module.lookups.values())
    usage = [data for kind, data in events if kind == "usage"]
    assert [each.get("estimated", False) for each in usage] == [pooled]


@pytest.mark.parametrize(
    ("body", "search", "error", "sent"),
    [
        (b"{}", False, httpx.ConnectError("refused"), False),
        (b"{}", False, httpx.RemoteProtocolError("broken"), True),
        (b"[]", True, None, False),  # refused before anything was sent or emitted
    ],
)
async def test_a_failed_forward_says_whether_the_request_was_sent(
    body: bytes, search: bool, error: Exception | None, sent: bool
) -> None:
    """The pool bills a 502 from this flag, not from what was emitted."""
    events: list[str] = []

    async def emit(kind: str, data: dict[str, JsonValue]) -> None:
        events.append(kind)

    def fail(_: httpx.Request) -> httpx.Response:
        assert error is not None
        raise error

    web = replace(provider("chat_completions"), web_search_tool=SEARCH)
    with pytest.raises(HarnessError) as raised:
        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(fail)) as client,
            forward(client, web, {}, "fake/m", body, emit, web_search=search),
        ):
            pass
    assert raised.value.sent is sent
    assert (events == []) is (error is None)


GATEWAY_MESSAGES = (Path(__file__).parent / "fixtures" / "gateway_messages.sse").read_bytes()


@pytest.mark.parametrize(
    ("style", "answer"), [("messages", GATEWAY_MESSAGES), ("chat_completions", b"")]
)
async def test_the_gateway_header_names_the_generation(
    monkeypatch: pytest.MonkeyPatch, style: ApiStyle, answer: bytes
) -> None:
    """A gateway's messages body names the upstream message, and a request cut before its first
    byte names nothing: the response header names the generation the gateway records."""
    asks: list[httpx.Request] = []

    def upstream(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            asks.append(request)
            return httpx.Response(200, json={"data": RECORD})
        headers = {"content-type": "text/event-stream", "x-generation-id": "gen-h"}
        return httpx.Response(200, content=answer, headers=headers)

    monkeypatch.setattr(relay_module, "upstream_transport", lambda: httpx.MockTransport(upstream))
    monkeypatch.setattr(relay_module, "LOOKUP_DELAYS_S", (0,))
    events: list[tuple[str, dict[str, JsonValue]]] = []

    async def emit(kind: str, data: dict[str, JsonValue]) -> None:
        events.append((kind, data))

    gateway = replace(provider(style), usage_lookup="generation")
    async with (
        httpx.AsyncClient(transport=httpx.MockTransport(upstream)) as client,
        forward(client, gateway, {}, "fake/m", b"{}", emit) as reply,
    ):
        assert b"".join([chunk async for chunk in reply.chunks()]) == answer
    await asyncio.gather(*relay_module.lookups.values())
    usages = [data for kind, data in events if kind == "usage"]
    assert [u["generation_id"] for u in usages] == ["gen-h"]
    assert [r.url.params["id"] for r in asks] == ([] if answer else ["gen-h"])


STREAM_ERROR = {
    "id": "gen-1",
    "error": {"code": 502, "message": "Provider returned error", "metadata": {"raw": ACCOUNT}},
}


async def test_a_failure_inside_a_stream_reaches_the_loop_scrubbed_and_fails_as_the_model(
    caplog: pytest.LogCaptureFixture,
) -> None:
    answer = FIRST_CHUNK + b"event: error\n" + sse(STREAM_ERROR)

    def respond(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=answer)

    async def emit(kind: str, data: dict[str, JsonValue]) -> None:
        pass

    async with (
        httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client,
        forward(client, provider("chat_completions"), {}, "fake/m", b"{}", emit) as reply,
    ):
        seen = b"".join([chunk async for chunk in reply.chunks()])
    assert seen == FIRST_CHUNK + b"event: error\n" + sse(
        {"id": "gen-1", "error": {"code": 502, "message": "Provider returned error"}}
    )
    result = await call(httpx.MockTransport(respond), "chat_completions", {"model": "m"})
    assert result.relay.failure is not None and result.relay.failure.kind == "model_failed"
    assert_private(result, caplog)


async def test_a_cut_request_is_estimated_from_what_it_sent_and_received() -> None:
    """Without a lookup the estimate lands at once: input from the bytes sent, an image at an
    image's tokens, output from the text seen. It names no generation, though `response.created`
    does: no record of it can come."""
    created = {"type": "response.created", "response": {"id": "gen-r", "usage": None}}
    delta = {"type": "response.output_text.delta", "delta": "x" * 40}
    done = {"type": "response.output_text.done", "text": "x" * 40}
    cut = sse(created, delta, done)

    def respond(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=cut)

    events: list[tuple[str, dict[str, JsonValue]]] = []

    async def emit(kind: str, data: dict[str, JsonValue]) -> None:
        events.append((kind, data))

    image = "data:image/png;base64," + "A" * 400_000
    body = json.dumps({"model": "m", "input": [{"type": "input_image", "image_url": image}]})
    async with (
        httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client,
        forward(client, provider("responses"), {}, "fake/m", body.encode(), emit) as reply,
    ):
        _ = [chunk async for chunk in reply.chunks()]
    await asyncio.gather(*relay_module.lookups.values())
    sent = -(-(len(body) - 400_000) // 4) + relay_module.IMAGE_TOKENS
    assert events[0][1]["estimated_input_tokens"] == sent
    assert events[1][1]["estimate"] == {"input_tokens": sent, "output_tokens": 10}
    assert "generation_id" not in events[1][1]
    estimate = UsageData.model_validate(events[2][1])
    assert (estimate.estimated, estimate.cost_usd, estimate.generation_id) == (True, None, None)
    assert (estimate.input_tokens, estimate.output_tokens) == (sent, 10)


NAMES = st.sampled_from(
    [
        "type",
        "usage",
        "message",
        "response",
        "object",
        "id",
        "provider",
        "output",
        "cost",
        "prompt_tokens",
        "completion_tokens",
        "prompt_tokens_details",
        "cached_tokens",
        "cache_write_tokens",
        "completion_tokens_details",
        "reasoning_tokens",
        "input_tokens",
        "output_tokens",
        "input_tokens_details",
        "output_tokens_details",
        "cache_read_input_tokens",
        "cache_creation_input_tokens",
        "server_tool_use",
        "server_tool_use_details",
        "web_search_requests",
        "prompt_cache_hit_tokens",
    ]
)
SCALARS = (
    st.none()
    | st.booleans()
    | st.integers(min_value=-3, max_value=10**6)
    | st.decimals(allow_nan=True, allow_infinity=True)
    | st.text(max_size=4)
    | st.sampled_from(
        [
            "message_start",
            "message_delta",
            "message",
            "response",
            "response.completed",
            "web_search_call",
            "1e-3",
            "NaN",
        ]
    )
)
VALUES = st.recursive(
    SCALARS,
    lambda inner: st.lists(inner, max_size=3) | st.dictionaries(NAMES, inner, max_size=6),
    max_leaves=40,
)


@given(st.sampled_from(STYLES), st.lists(st.dictionaries(NAMES, VALUES, max_size=6), max_size=5))
def test_meters_never_raise_and_only_report_valid_usage(
    style: ApiStyle, events: list[dict[str, object]]
) -> None:
    measured = meter(style)
    for event in events:
        measured.feed(event)
    usage = measured.result()
    if usage is not None:
        data = UsageData.model_validate({"request_id": "r", "model": "m", **asdict(usage)})
        assert data.cached_input_tokens <= data.input_tokens
        assert (data.cache_write_tokens or 0) <= data.input_tokens
        assert data.reasoning_tokens <= data.output_tokens


CLIP = Video("video/mp4", "AAAAGGZ0eXBpc29t", 12)
MARKER = "[video clip.mp4 #0123456789ab]"


async def test_a_bound_clip_goes_with_the_first_user_message_holding_its_marker() -> None:
    """Once per request, after that message's text; the model's own words never attach one."""
    sent: dict[str, JsonValue] = {
        "model": "m",
        "messages": [
            {"role": "system", "content": f"{MARKER} in a system prompt"},
            {"role": "user", "content": f"{MARKER}\nwhat happens here?"},
            {"role": "assistant", "content": f"I watched {MARKER}"},
            {"role": "tool", "tool_call_id": "c", "content": MARKER},
            {"role": "user", "content": [{"type": "text", "text": f"again {MARKER}"}]},
        ],
    }
    got = await sent_upstream("chat_completions", sent, {"videos": {MARKER: CLIP}})  # pyright: ignore[reportArgumentType]
    messages = list(sent["messages"])  # pyright: ignore[reportArgumentType]
    messages[1] = {
        "role": "user",
        "content": [
            {"type": "text", "text": f"{MARKER}\nwhat happens here?"},
            {"type": "video_url", "video_url": {"url": "data:video/mp4;base64,AAAAGGZ0eXBpc29t"}},
        ],
    }
    assert got == {**sent, "messages": messages}


@pytest.mark.parametrize(
    "said",
    [
        [{"role": "user", "content": "[video clip.mp4 #ffffffffffff] made up"}],
        [{"role": "assistant", "content": f"{MARKER} quoted by the model"}],
    ],
)
def test_a_request_without_a_bound_marker_from_the_person_keeps_its_bytes(
    said: list[JsonValue],
) -> None:
    raw = json.dumps({"model": "m", "messages": said}, indent=1).encode()
    assert with_videos(raw, {MARKER: CLIP}) is raw


@pytest.mark.parametrize("style", ["responses", "messages"])
async def test_only_a_chat_request_carries_a_clip(style: ApiStyle) -> None:
    sent: dict[str, JsonValue] = {"model": "m", "input": [{"role": "user", "content": MARKER}]}
    assert await sent_upstream(style, sent, {"videos": {MARKER: CLIP}}) == sent  # pyright: ignore[reportArgumentType]


def test_an_attached_clip_is_estimated_by_its_length_not_as_an_image() -> None:
    """Ten seconds of a 1 Mbit/s clip at about 300 tokens a second, beside the text."""
    clip = Video("video/mp4", base64.b64encode(b"\x01" * 1_250_000).decode(), 1_250_000)
    body = json.dumps({"messages": [{"role": "user", "content": f"see {MARKER}"}]}).encode()
    sent = with_videos(body, {MARKER: clip})
    assert input_estimate(sent) - input_estimate(body) in range(3000, 3030), (
        "3000 and the parts around it"
    )


@pytest.mark.parametrize("status", [429, 502, 503, 529])
async def test_a_refused_request_is_sent_again_and_each_try_is_metered(
    status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The loop sees only the answer. A wait the provider names replaces the relay's own."""
    monkeypatch.setattr(relay_module, "RETRY_WAITS_S", (0, 60))
    answers = [
        httpx.Response(status, json={"error": {"code": status}}),
        httpx.Response(status, headers={"retry-after": "0"}),
        httpx.Response(200, json={"usage": {"prompt_tokens": 5, "completion_tokens": 1}}),
    ]
    result = await call(httpx.MockTransport(lambda _: answers.pop(0)), "chat_completions")
    assert result.response is not None and result.response.status_code == 200
    starts = [d["request_id"] for kind, d in result.events if kind == "model_request_started"]
    usages = [d for kind, d in result.events if kind == "usage"]
    assert len(set(starts)) == 3 and [d["request_id"] for d in usages] == starts
    assert [d["input_tokens"] for d in usages] == [0, 0, 5]
    assert result.relay.grants[result.capability].failure is None


@pytest.mark.parametrize(
    ("status", "headers", "body", "tries", "kind"),
    [
        pytest.param(429, {}, {"error": {"code": 429}}, 3, "model_rate_limited", id="busy"),
        pytest.param(429, {"retry-after": "60"}, {}, 1, "model_rate_limited", id="busy-for-long"),
        pytest.param(
            429,
            {},
            {"error": {"code": "insufficient_quota"}},
            1,
            "model_no_credit",
            id="no-credit-as-429",
        ),
        pytest.param(402, {}, {"error": {"code": 402}}, 1, "model_no_credit", id="no-credit"),
        pytest.param(401, {}, {"error": {"code": 401}}, 1, "model_key_refused", id="bad-key"),
        pytest.param(403, {}, {"error": {"code": 403}}, 1, "model_forbidden", id="not-allowed"),
        pytest.param(503, {}, {}, 3, "model_overloaded", id="down"),
        pytest.param(529, {}, {}, 3, "model_overloaded", id="overloaded"),
        pytest.param(500, {}, {}, 1, "model_failed", id="other"),
        pytest.param(200, {}, {"error": {"code": 429}}, 1, "model_rate_limited", id="in-answer"),
    ],
)
async def test_why_a_provider_refused_is_kept_and_logged_without_its_words(
    status: int,
    headers: dict[str, str],
    body: dict[str, JsonValue],
    tries: int,
    kind: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(relay_module, "RETRY_WAITS_S", (0, 0))
    seen: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        error = {"message": f"no money left for {ACCOUNT}", **fields(body.get("error"))}
        return httpx.Response(status, headers=headers, json={"error": error})

    result = await call(httpx.MockTransport(respond), "chat_completions")
    failure = result.relay.grants[result.capability].failure
    assert failure is not None and failure.kind == kind
    assert len(seen) == tries
    assert caplog.text.count("relay.model_refused") == tries
    assert f"status={status}" in caplog.text
    assert ACCOUNT not in caplog.text and ACCOUNT not in str(failure)


def ending(style: ApiStyle, usage: dict[str, JsonValue] | None) -> list[JsonValue]:
    """A whole streamed answer's events in one API style, with `usage` where it belongs."""
    match style:
        case "chat_completions":
            return [
                {"id": "gen-1", "choices": [{"delta": {"content": "Hi"}}]},
                {"id": "gen-1", "choices": [{"delta": {}, "finish_reason": "stop"}]},
                {"id": "gen-1", "choices": [], "usage": usage},
            ]
        case "responses":
            response: dict[str, JsonValue] = {"id": "gen-1", "status": "completed", "usage": usage}
            return [
                {"type": "response.output_text.delta", "delta": "Hi"},
                {"type": "response.completed", "response": response},
            ]
        case "messages":
            return [
                {"type": "message_start", "message": {"id": "gen-1"}},
                {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "Hi"}},
                {"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": usage},
                {"type": "message_stop"},
            ]


@pytest.mark.parametrize("style", LOOP_PATHS)
@pytest.mark.parametrize("odd", [False, True])
async def test_a_whole_answer_whose_usage_is_missing_or_odd_is_billed_its_estimate(
    style: ApiStyle, odd: bool
) -> None:
    """A negative count is no usage to bill by; the answer still reaches the loop."""
    counts: dict[str, JsonValue] = {
        "prompt_tokens": 9,
        "completion_tokens": 1,
        "completion_tokens_details": {"reasoning_tokens": -1},
        "input_tokens": 9,
        "output_tokens": 1,
        "output_tokens_details": {"reasoning_tokens": -1, "thinking_tokens": -1},
    }
    answer = b"".join(sse(event) for event in ending(style, counts if odd else None))
    stream = {"content-type": "text/event-stream"}
    result = await call(
        httpx.MockTransport(lambda _: httpx.Response(200, headers=stream, content=answer)), style
    )
    assert result.response is not None and result.response.content == answer
    assert result.relay.failure is None and relay_module.lookups == {}
    assert [kind for kind, _ in result.events] == ["model_request_started", "usage"]
    usage = result.events[1][1]
    assert usage["estimated"] is True
    assert (usage["input_tokens"], usage["output_tokens"]) == (len(b'{"model": "m"}') // 4 + 1, 1)


@pytest.mark.parametrize("chooses", [True, False])
@pytest.mark.parametrize("style", STYLES)
async def test_a_conversation_goes_out_as_one_hash_where_a_gateway_picks_the_host(
    style: ApiStyle, chooses: bool
) -> None:
    fake = FakeModelServer()
    fake.script([say("ok"), say("ok")])
    seen: list[str | None] = []

    class Recording(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            assert b"sh_session_1" not in request.content + str(request.headers).encode()
            seen.append(request.headers.get("x-session-id"))
            return await httpx.ASGITransport(app=fake).handle_async_request(request)

    target = replace(extras_provider(style), host_choice=chooses)
    hosts = HostRule(only=["acme"]) if chooses else None
    options = {"conversation": "sh_session_1", "hosts": hosts}
    for _ in range(2):
        await call(Recording(), style, {"model": "m"}, target=target, options=options)
    assert len(seen) == 2 and seen[0] == seen[1], "one value for the whole conversation"
    assert (seen[0] is not None) is chooses, "sent beside a host rule, only to such a gateway"
