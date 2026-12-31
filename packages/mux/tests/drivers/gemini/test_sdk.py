"""Exercise the pinned SDK over HTTPX; every response is synthetic and offline."""

import contextlib
import json
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import httpx
import pytest
from google import genai
from google.genai.types import HttpOptions, HttpRetryOptions
from mux.contracts.ids import Scope
from mux.drivers.gemini.completions import GeminiCompletions
from mux.drivers.gemini.transport import (
    API_REVISION,
    MAX_LISTED_FILES,
    MAX_LISTING_PAGE_BYTES,
    MAX_LISTING_PAGES,
    PATH_NOT_FOUND,
    EnvironmentEntry,
    EnvironmentListing,
    Object,
    SDKTransport,
    close_iterator,
)
from mux.errors import ContainmentRefused, ProviderError
from pydantic import JsonValue


async def test_plain_generation_request_sends_no_tool_or_agent() -> None:
    sent: list[dict[str, JsonValue]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(json.loads(request.content))
        return httpx.Response(
            200,
            json={
                "candidates": [{"content": {"role": "model", "parts": [{"text": "Read it."}]}}],
                "usageMetadata": {"promptTokenCount": 10, "candidatesTokenCount": 3},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(
                httpx_async_client=http, retry_options=HttpRetryOptions(attempts=1)
            ),
        )
        result = await GeminiCompletions(client).complete(
            Scope.platform(reason="test"), "gemini-4-neon", "", "Changed code as text", 500
        )
        await client.aio.aclose()
    assert result.text == "Read it."
    assert len(sent) == 1
    assert not {"tools", "toolConfig", "agent", "environment"} & set(sent[0])
    config = sent[0].get("generationConfig")
    assert not isinstance(config, dict) or "tools" not in config


@pytest.mark.asyncio
async def test_sdk_submits_documented_antigravity_extra_body_and_reads_steps() -> None:
    captured: list[httpx.Request] = []
    stamp = datetime.now(UTC).isoformat()

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(
            200,
            json={
                "id": "i1",
                "created": stamp,
                "updated": stamp,
                "status": "completed",
                "steps": [],
                "environment_id": "e1",
                "usage": {"total_output_tokens": 5},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(
                httpx_async_client=http, retry_options=HttpRetryOptions(attempts=1)
            ),
        )
        transport = SDKTransport(client)
        response = await transport.create(
            {
                "agent": "antigravity-preview-05-2026",
                "agent_config": {"type": "antigravity", "model": "gemini-3.8-flash"},
                "input": [{"type": "text", "text": "hello"}],
                "environment": "remote",
                "background": True,
                "store": True,
            }
        )
        assert response["id"] == "i1" and response["steps"] == []
        assert captured[0].content == (
            b'{"input":[{"type":"text","text":"hello"}],"background":true,"store":true,'
            b'"agent":"antigravity-preview-05-2026",'
            b'"agent_config":{"type":"antigravity","model":"gemini-3.8-flash"},'
            b'"environment":"remote","tools":[]}'
        )
        posted = json.loads(captured[0].content)
        assert posted["tools"] == []
        assert posted["agent_config"]["type"] == "antigravity"
        assert posted["input"][0]["text"] == "hello"
        assert captured[0].headers["Api-Revision"] == "2026-05-20"
        assert (await transport.get("i1"))["id"] == "i1"
        await transport.cancel("i1")
        assert captured[1].url.path.endswith("/interactions/i1")
        assert captured[2].url.path.endswith("/interactions/i1/cancel") or captured[
            2
        ].url.path.endswith("/interactions/i1:cancel")
        await client.aio.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "category"),
    [
        (400, "invalid_request"),
        (401, "auth"),
        (403, "permission"),
        (404, "not_found"),
        (409, "conflict"),
        (429, "rate_limited"),
        (503, "overloaded"),
    ],
)
async def test_sdk_errors_are_owned_and_do_not_echo_provider_secrets(
    status: int, category: str
) -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(
            status, json={"error": {"message": "SECRET echoed upstream", "code": status}}
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(
                httpx_async_client=http, retry_options=HttpRetryOptions(attempts=1)
            ),
        )
        with pytest.raises(ProviderError) as exc:
            await SDKTransport(client).create(
                {"agent": "antigravity-preview-05-2026", "input": "hello"}
            )
        assert exc.value.category == category
        assert exc.value.native_code == ("503" if status == 503 else None)
        assert "SECRET" not in str(exc.value)
        assert exc.value.__cause__ is None
        assert len(calls) == 1
        await client.aio.aclose()


@pytest.mark.asyncio
async def test_sdk_open_stream_closes_http_response_without_iteration() -> None:
    class TrackedStream(httpx.AsyncByteStream):
        closed = False

        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield b'data: {"event_type":"step.delta","index":0,"delta":{"type":"text","text":"hi"}}\n\n'

        async def aclose(self) -> None:
            self.closed = True

    body = TrackedStream()

    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=body)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(
                httpx_async_client=http, retry_options=HttpRetryOptions(attempts=1)
            ),
        )
        opened = await SDKTransport(client).open_stream("i1")
        assert not body.closed
        await close_iterator(opened)
        assert body.closed
        await client.aio.aclose()


# Observed on a live environment, 2026-12-25: a folder, a file, an empty file (a type but no
# size), and a link (neither).
_ENTRIES = [
    {"name": "outputs", "path": "workspace/outputs", "type": "DIRECTORY"},
    {
        "name": "chart.png",
        "path": "workspace/outputs/chart.png",
        "type": "FILE",
        "size_bytes": "22596",
        "mime_type": "image/png",
        "created": "2026-12-25T13:56:45Z",
        "modified": "2026-12-25T13:56:45Z",
    },
    {
        "name": "empty.txt",
        "path": "workspace/empty.txt",
        "type": "FILE",
        "mime_type": "text/plain; charset=utf-8",
        "created": "2026-12-25T13:56:45Z",
        "modified": "2026-12-25T13:56:45Z",
    },
    {
        "name": "latest",
        "path": "workspace/latest",
        "type": "FILE",
        "created": "2026-12-25T13:56:45Z",
        "modified": "2026-12-25T13:56:45Z",
    },
]
_FILES = "/v1beta/environments/e1/files"


@asynccontextmanager
async def _sdk(
    handler: Callable[[httpx.Request], httpx.Response],
) -> AsyncIterator[SDKTransport]:
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(
                httpx_async_client=http, retry_options=HttpRetryOptions(attempts=1)
            ),
        )
        yield SDKTransport(client)
        await client.aio.aclose()


async def test_sdk_lists_a_folder_page_by_page_with_sizes_and_stamps() -> None:
    asked: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        asked.append(request)
        if "page_token" in request.url.params:
            return httpx.Response(200, json={"files": _ENTRIES[2:]})
        return httpx.Response(200, json={"files": _ENTRIES[:2], "next_page_token": "p2"})

    async with _sdk(handler) as transport:
        listing = await transport.list_files("e1", "workspace")
    assert listing == EnvironmentListing(
        (
            EnvironmentEntry("outputs", True, None, ""),
            EnvironmentEntry("outputs/chart.png", False, 22596, "2026-12-25T13:56:45Z"),
            EnvironmentEntry("empty.txt", False, 0, "2026-12-25T13:56:45Z"),
            EnvironmentEntry("latest", False, None, "2026-12-25T13:56:45Z"),
        )
    )
    assert [r.url.path for r in asked] == [f"{_FILES}/workspace"] * 2
    assert dict(asked[1].url.params) == {
        "recursive": "true",
        "page_size": "1000",
        "page_token": "p2",
    }
    assert all(r.headers["api-revision"] == API_REVISION for r in asked)


@pytest.mark.parametrize("size", [-1, "-1", True, "many", 1.5, {}])
async def test_sdk_refuses_a_size_that_is_none(size: JsonValue) -> None:
    entry = {"path": "workspace/a.csv", "type": "FILE", "size_bytes": size}
    async with _sdk(lambda _: httpx.Response(200, json={"files": [entry]})) as transport:
        with pytest.raises(ProviderError, match="malformed_file_list"):
            await transport.list_files("e1", "workspace")


async def test_sdk_strips_only_a_leading_folder_and_leaves_out_the_folder_itself() -> None:
    paths = [
        "workspace/outputs",
        "workspace/outputs/x/workspace/outputs/a",
        "b/workspace/outputs/c",
    ]
    entries = [{"path": path, "type": "FILE", "size_bytes": "1"} for path in paths]
    async with _sdk(lambda _: httpx.Response(200, json={"files": entries})) as transport:
        listing = await transport.list_files("e1", "workspace/outputs")
    assert list(listing.sizes) == ["x/workspace/outputs/a", "b/workspace/outputs/c"]


@pytest.mark.parametrize("size", [400, 1], ids=["too many files", "too many pages"])
async def test_sdk_listing_stops_at_a_bound_and_says_so(size: int) -> None:
    pages = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal pages
        pages += 1
        entry = {"type": "FILE", "size_bytes": "1"}
        files = [{**entry, "path": f"workspace/{pages}-{n}.txt"} for n in range(size + 1)]
        return httpx.Response(200, json={"files": files, "next_page_token": str(pages)})

    async with _sdk(handler) as transport:
        listing = await transport.list_files("e1", "workspace")
    assert listing.stopped and pages <= MAX_LISTING_PAGES
    assert len(listing.entries) == min(MAX_LISTED_FILES, (size + 1) * MAX_LISTING_PAGES)


async def test_sdk_listing_never_holds_a_page_past_its_cap() -> None:
    """An API that ignores `page_size` could answer with every file of an install at once."""
    taken = 0

    async def endless() -> AsyncIterator[bytes]:
        nonlocal taken
        yield b'{"files": ['
        while taken < 4 * MAX_LISTING_PAGE_BYTES:
            taken += 65536
            yield b" " * 65536

    def handler(request: httpx.Request) -> httpx.Response:
        if "page_token" in request.url.params:
            return httpx.Response(200, content=endless())
        return httpx.Response(200, json={"files": _ENTRIES[:2], "next_page_token": "p2"})

    async with _sdk(handler) as transport:
        listing = await transport.list_files("e1", "workspace")
    assert listing.stopped and list(listing.sizes) == ["outputs/chart.png"]
    assert taken <= MAX_LISTING_PAGE_BYTES + 65536


async def test_sdk_listing_of_folders_alone_is_bounded_too() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        page = request.url.params.get("page_token", "0")
        files = [{"path": f"workspace/{page}-{n}", "type": "DIRECTORY"} for n in range(2000)]
        return httpx.Response(200, json={"files": files, "next_page_token": str(int(page) + 1)})

    async with _sdk(handler) as transport:
        listing = await transport.list_files("e1", "workspace")
    assert listing.stopped and len(listing.entries) == 2 * MAX_LISTED_FILES


@pytest.mark.parametrize(
    "path",
    ["workspace/../../e2/files/a", "../escape", "/absolute", "a/../b", "a\\b", "workspace/.."],
)
async def test_sdk_never_asks_for_a_path_that_leaves_the_folder(path: str) -> None:
    asked: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        asked.append(request)
        return httpx.Response(200, json={"files": []})

    async with _sdk(handler) as transport:
        with pytest.raises(ValueError, match="without traversal"):
            await transport.open_file("e1", path)
        with pytest.raises(ValueError, match="without traversal"):
            await transport.list_files("e1", path)
    assert not asked


@pytest.mark.parametrize("gone", [False, True], ids=["no such path", "no such environment"])
@pytest.mark.parametrize("read", ["list", "open"])
async def test_sdk_tells_a_missing_path_from_a_missing_environment(gone: bool, read: str) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == _FILES and not gone:
            return httpx.Response(200, json={})  # observed, for an agent that used no tool
        message = "Path 'workspace' not found in environment 'SECRET'."  # observed
        return httpx.Response(404, json={"error": {"message": message, "code": "not_found"}})

    async with _sdk(handler) as transport:
        with pytest.raises(ProviderError) as refused:
            if read == "list":
                await transport.list_files("e1", "workspace")
            else:
                await transport.open_file("e1", "workspace/a.csv")
    assert refused.value.category == "not_found" and "SECRET" not in str(refused.value)
    assert refused.value.native_code == (None if gone else PATH_NOT_FOUND)


@pytest.mark.parametrize("status", [403, 429, 503])
async def test_sdk_file_refusals_are_typed_and_asked_once(status: int) -> None:
    asked: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        asked.append(request)
        return httpx.Response(status, json={"error": {"message": "SECRET echo", "code": status}})

    async with _sdk(handler) as transport:
        with pytest.raises(ProviderError) as refused:
            await transport.open_file("e1", "workspace/a.csv")
    expected = {403: "permission", 429: "rate_limited", 503: "overloaded"}
    assert refused.value.category == expected[status] and len(asked) == 1
    assert "SECRET" not in str(refused.value) and refused.value.__cause__ is None


class _Body(httpx.AsyncByteStream):
    """A megabyte that counts what was taken, and may break off."""

    def __init__(self, breaks: bool) -> None:
        self.taken, self.closed, self._breaks = 0, False, breaks

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for _ in range(16):
            self.taken += 65536
            yield bytes(65536)
            if self._breaks:
                raise httpx.ReadError("SECRET echoed in failed body")

    async def aclose(self) -> None:
        self.closed = True


async def test_sdk_streams_a_file_and_stops_when_its_reader_does() -> None:
    body = _Body(breaks=False)
    asked: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        asked.append(request)
        return httpx.Response(200, stream=body)

    async with _sdk(handler) as transport:
        source = await transport.open_file("e1", "workspace/outputs/a b%?#.csv")
        assert body.taken == 0, "nothing is read before the reader asks"
        assert len(await anext(source)) == 65536
        await close_iterator(source)
        assert body.closed and body.taken < 1024 * 1024
    [request] = asked
    assert (
        request.url.raw_path == f"{_FILES}/workspace/outputs/a%20b%25%3F%23.csv?alt=media".encode()
    )


async def test_sdk_interrupted_file_body_is_typed_and_connection_is_closed() -> None:
    body = _Body(breaks=True)
    async with _sdk(lambda _: httpx.Response(200, stream=body)) as transport:
        with pytest.raises(ProviderError) as broken:
            _ = [part async for part in await transport.open_file("e1", "workspace/a.csv")]
        assert body.closed
    assert broken.value.category == "transient_network"
    assert "SECRET" not in str(broken.value) and broken.value.__cause__ is None


@pytest.mark.parametrize("configured", [False, True])
async def test_every_create_wire_body_has_exact_tools_on_continuation_and_fallback(
    configured: bool,
) -> None:
    captured: list[httpx.Request] = []
    tools = [{"type": "code_execution"}] if configured else []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        if len(captured) == 2:
            return httpx.Response(503, json={"error": {"code": 503, "message": "overloaded"}})
        return httpx.Response(200, json={"id": "next", "status": "completed", "steps": []})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(
                httpx_async_client=http, retry_options=HttpRetryOptions(attempts=1)
            ),
        )
        source = SDKTransport(client)
        base: Object = {
            "agent": "antigravity-preview-05-2026",
            "agent_config": {"type": "antigravity", "model": "gemini-3.8-flash"},
            "input": [{"type": "text", "text": "hello"}],
            "environment": "remote",
        }
        if configured:
            base["tools"] = [{"type": "code_execution"}]
        await source.create(base)
        continuation: Object = {**base, "previous_interaction_id": "next", "environment": "e1"}
        with pytest.raises(ProviderError, match="overloaded"):
            await source.create(continuation)
        # A caller's explicitly selected 503 fallback traverses the same SDK boundary.
        await source.create(
            {
                **continuation,
                "agent_config": {"type": "antigravity", "model": "gemini-flash-latest"},
            }
        )
        posted = [json.loads(request.content) for request in captured]
        assert len(posted) == 3  # No hidden SDK retry.
        assert [body["tools"] for body in posted] == [tools, tools, tools]
        assert [body.get("previous_interaction_id") for body in posted] == [None, "next", "next"]
        assert posted[-1]["agent_config"]["model"] == "gemini-flash-latest"
        assert ("tools" in base) == configured  # The caller's stored request is not mutated.
        await client.aio.aclose()


@pytest.mark.parametrize("tools", [None, "defaults", {"type": "google_search"}])
async def test_non_list_tools_are_refused_before_native_io(tools: JsonValue) -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(200, json={"id": "unexpected", "status": "completed"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = genai.Client(
            api_key="offline-fixture", http_options=HttpOptions(httpx_async_client=http)
        )
        with pytest.raises(ProviderError) as error:
            await SDKTransport(client).create(
                {"agent": "antigravity-preview-05-2026", "tools": tools}
            )
        assert error.value.native_code == "explicit_tools_required"
        assert captured == []
        await client.aio.aclose()


@pytest.mark.parametrize("defect", (None, "missing", "null", "bool", "mixed_agent", "tools"))
async def test_sdk_model_output_cap_is_verified_in_actual_request_bytes(defect: str | None) -> None:
    from contextlib import AsyncExitStack

    from mux.contracts.ids import ModelRef
    from mux.contracts.resources import AgentSpec
    from mux.drivers.gemini.core import compile_agent
    from mux.errors import UnsupportedCapability
    from mux.testing.isolated_sdk import build_gemini_client

    captured: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(200, json={"id": "capped", "status": "completed", "steps": []})

    body = compile_agent(
        AgentSpec(
            name="chat", model=ModelRef(provider="gemini", id="gemini-3.8-flash"), system="Kept"
        ),
        max_output_tokens=4096,
    )
    body.update(input=[{"type": "text", "text": "question"}], background=True, store=True)
    if defect == "missing":
        body.pop("generation_config")
    elif defect in ("null", "bool"):
        body["generation_config"] = {"max_output_tokens": None if defect == "null" else False}
    elif defect == "mixed_agent":
        body["agent"] = "managed"
    elif defect == "tools":
        body["tools"] = [{"type": "code_execution"}]
    async with AsyncExitStack() as stack:
        client = build_gemini_client(transport=httpx.MockTransport(handle), api_key="offline")
        stack.callback(client.close)
        stack.push_async_callback(client.aio.aclose)
        transport = SDKTransport(client)
        if defect is None:
            await transport.create(body)
        else:
            with pytest.raises(UnsupportedCapability, match="capped_model_request"):
                await transport.create(body)
    if defect is not None:
        assert captured == []
    else:
        assert len(captured) == 1
        assert captured[0].method == "POST" and captured[0].url.path == "/v1beta/interactions"
        assert json.loads(captured[0].content) == body
        assert b'"max_output_tokens"' in captured[0].content


@pytest.mark.parametrize("failure", (400, 503))
async def test_sdk_output_cap_never_downgrades_on_refusal_or_fallback(failure: int) -> None:
    from contextlib import AsyncExitStack

    from mux.drivers.gemini.flash import FLASH_MODELS, FlashTransport
    from mux.testing.drivers.gemini.accounting import Accounting
    from mux.testing.isolated_sdk import build_gemini_client

    captured: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        if failure == 400 or len(captured) < 3:
            return httpx.Response(failure, json={"error": {"message": "refused"}})
        return httpx.Response(200, json={"id": "fallback", "status": "completed", "steps": []})

    accounting = Accounting()
    async with AsyncExitStack() as stack:
        client = build_gemini_client(transport=httpx.MockTransport(handle), api_key="offline")
        stack.callback(client.close)
        stack.push_async_callback(client.aio.aclose)
        transport = FlashTransport(SDKTransport(client), accounting)
        body: dict[str, JsonValue] = {
            "model": FLASH_MODELS[0],
            "generation_config": {"max_output_tokens": 4096},
            "tools": [],
            "input": [{"type": "text", "text": "question"}],
        }
        if failure == 400:
            with pytest.raises(ProviderError) as refused:
                await transport.create(body)
            assert refused.value.category == "invalid_request"
            assert len(captured) == len(accounting.held) == 1
        else:
            await transport.create(body)
            assert len(captured) == len(accounting.held) == 3
            assert [json.loads(call.content)["model"] for call in captured] == list(FLASH_MODELS)
    for call in captured:
        sent = json.loads(call.content)
        assert sent["generation_config"] == {"max_output_tokens": 4096}
        assert sent["tools"] == [] and not {"agent", "agent_config", "environment"} & sent.keys()


HIGH_DEMAND = {
    "error": {
        "code": "api_error",
        "message": "The model is currently experiencing high demand. Please try again later.",
    }
}


@pytest.mark.parametrize(
    ("status", "body", "category", "native_code"),
    [
        (500, HIGH_DEMAND, "overloaded", "high_demand"),
        (500, {"error": {"code": 500, "message": "internal"}}, "upstream", None),
        (500, {"error": {"code": "api_error", "message": "internal"}}, "upstream", None),
        (503, HIGH_DEMAND, "overloaded", "503"),
        (400, HIGH_DEMAND, "invalid_request", None),
    ],
)
async def test_sdk_interaction_read_classifies_high_demand_without_retrying(
    status: int, body: dict[str, JsonValue], category: str, native_code: str | None
) -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(status, json=body)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(
                httpx_async_client=http, retry_options=HttpRetryOptions(attempts=1)
            ),
        )
        with pytest.raises(ProviderError) as exc:
            await SDKTransport(client).get("i1")
        assert (exc.value.category, exc.value.native_code) == (category, native_code)
        assert exc.value.retryable == (status >= 500)
        assert len(calls) == 1 and calls[0].method == "GET"
        await client.aio.aclose()


async def test_sdk_high_demand_create_never_falls_back_to_another_model() -> None:
    from contextlib import AsyncExitStack

    from mux.drivers.gemini.flash import FLASH_MODELS, FlashTransport
    from mux.testing.isolated_sdk import build_gemini_client

    from .test_flash import Accounting

    captured: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(500, json=HIGH_DEMAND)

    async with AsyncExitStack() as stack:
        client = build_gemini_client(transport=httpx.MockTransport(handle), api_key="offline")
        stack.callback(client.close)
        stack.push_async_callback(client.aio.aclose)
        transport = FlashTransport(SDKTransport(client), Accounting())
        with pytest.raises(ProviderError) as exc:
            await transport.create(
                {
                    "model": FLASH_MODELS[0],
                    "generation_config": {"max_output_tokens": 4096},
                    "tools": [],
                    "input": [{"type": "text", "text": "question"}],
                }
            )
    assert (exc.value.category, exc.value.native_code) == ("overloaded", "high_demand")
    assert len(captured) == 1


@pytest.mark.parametrize(
    ("status", "category"),
    [(500, "upstream"), (408, "upstream"), (503, "overloaded"), (400, "invalid_request")],
)
async def test_sdk_errors_record_the_http_status_for_logs(status: int, category: str) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json={"error": {"message": "SECRET", "code": status}})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(
                httpx_async_client=http, retry_options=HttpRetryOptions(attempts=1)
            ),
        )
        with pytest.raises(ProviderError) as exc:
            await SDKTransport(client).get("i1")
        assert exc.value.category == category
        assert exc.value.native_error_code == f"http_{status}"
        assert "SECRET" not in str(exc.value)
        await client.aio.aclose()


REFUSED_REOPEN = {
    "error": {
        "code": 400,
        "status": "INVALID_ARGUMENT",
        "message": "Invalid value at 'last_event_id', \"user prompt text\" with key"
        " AIzaSyFAKEFAKEFAKEFAKEFAKEFAKE00, see https://example.invalid/errors",
    }
}


@pytest.mark.parametrize(
    ("status", "body", "reason"),
    [
        (
            400,
            REFUSED_REOPEN,
            "INVALID_ARGUMENT: Invalid value at 'last_event_id', \"[redacted]\" with key"
            " [redacted], see [redacted URL]",
        ),
        (404, {"error": {"code": 404, "message": "not\nfound"}}, "not found"),
        (400, {"error": {"code": 400, "message": "x" * 1000}}, "x" * 300),
        (400, {"error": {"code": 400}}, None),
        (500, REFUSED_REOPEN, None),  # only a refusal (4xx) carries its reason
    ],
)
async def test_a_refused_stream_open_keeps_a_redacted_capped_reason(
    status: int, body: dict[str, JsonValue], reason: str | None
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json=body)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(
                httpx_async_client=http, retry_options=HttpRetryOptions(attempts=1)
            ),
        )
        with pytest.raises(ProviderError) as exc:
            await SDKTransport(client).open_stream("i1", after="7")
        assert exc.value.native_error_code == f"http_{status}"
        assert exc.value.native_message == reason
        # The exception text, which reaches user-facing paths, never carries it.
        assert str(exc.value) == f"provider error: {exc.value.category}"
        await client.aio.aclose()


@pytest.mark.parametrize("call", ["create", "get"])
async def test_a_refused_request_with_a_body_or_a_plain_read_keeps_no_reason(call: str) -> None:
    # Only a stream open keeps the reason: a create's refusal can echo its prompt.
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, json=REFUSED_REOPEN)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(
                httpx_async_client=http, retry_options=HttpRetryOptions(attempts=1)
            ),
        )
        with pytest.raises(ProviderError) as exc:
            if call == "create":
                await SDKTransport(client).create(
                    {"agent": "antigravity-preview-05-2026", "input": "user prompt text"}
                )
            else:
                await SDKTransport(client).get("i1")
        assert exc.value.native_error_code == "http_400"
        assert exc.value.native_message is None
        await client.aio.aclose()


@pytest.mark.parametrize("body", [REFUSED_REOPEN, {"error": {"code": 503}}, None])
async def test_a_503_create_labels_an_error_body_without_echoing_it(
    body: dict[str, JsonValue] | None,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, json=body) if body is not None else httpx.Response(503)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(
                httpx_async_client=http, retry_options=HttpRetryOptions(attempts=1)
            ),
        )
        with pytest.raises(ProviderError) as exc:
            await SDKTransport(client).create(
                {"agent": "antigravity-preview-05-2026", "input": "unquoted private prompt"}
            )
        assert exc.value.native_message is None
        assert exc.value.native_param == ("error_body" if body is not None else None)
        await client.aio.aclose()


@pytest.mark.parametrize(
    ("response", "explicit"),
    [
        (httpx.Response(503, json={"error": {"code": 503}}), True),
        (httpx.Response(503), False),
        (httpx.Response(503, text="<html>503</html>"), False),
        (httpx.Response(503, json={}), False),
    ],
)
async def test_plain_completion_labels_only_an_explicit_json_503_error(
    response: httpx.Response, explicit: bool
) -> None:
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: response)) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(
                httpx_async_client=http, retry_options=HttpRetryOptions(attempts=1)
            ),
        )
        with pytest.raises(ProviderError) as raised:
            await GeminiCompletions(client).complete(
                Scope.platform(reason="test"), "gemini-4-neon", "", "private prompt", 500
            )
        assert raised.value.native_param == ("error_body" if explicit else None)
        assert raised.value.native_message is None
        await client.aio.aclose()


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(400, text="raw body echoing user prompt text"),
        httpx.Response(400, json=[{"error": {"message": "user prompt text"}}]),
    ],
)
async def test_a_refused_stream_open_without_a_json_error_object_keeps_no_reason(
    response: httpx.Response,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return response

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(
                httpx_async_client=http, retry_options=HttpRetryOptions(attempts=1)
            ),
        )
        with pytest.raises(ProviderError) as exc:
            await SDKTransport(client).open_stream("i1", after="7")
        assert exc.value.native_error_code == "http_400"
        assert exc.value.native_message is None
        await client.aio.aclose()


def _quota_body(
    limit: int,
    model: str = "gemini-4-argon",
    *,
    line_end: str = ", ",
    also: str | None = None,
    window: str = "Day",
) -> dict[str, JsonValue]:
    """Google's 429 shape (smoke 2026-10-23), trimmed to the fields read.

    `line_end` ends the "limit: N" line; `also` names a second model's violation
    (one 429 can name several, and then no single model is named on the card);
    `window` is the quota's period in its id ("Day" as captured, or "Minute").
    """
    quota = "free_tier_requests"
    models = [model, *([also] if also else [])]
    return {
        "error": {
            "code": 429,
            "status": "RESOURCE_EXHAUSTED",
            "message": (
                "You exceeded your current quota.\n* Quota exceeded for metric: "
                f"generativelanguage.googleapis.com/generate_content_{quota}, "
                f"limit: {limit}{line_end}model: {model}\nPlease retry in 17h26m16s."
            ),
            "details": [
                {
                    "@type": "type.googleapis.com/google.rpc.QuotaFailure",
                    "violations": [
                        {
                            "quotaMetric": f"generativelanguage.googleapis.com/generate_content_{quota}",
                            "quotaId": f"GenerateRequestsPer{window}PerProjectPerModel-FreeTier",
                            "quotaDimensions": {"location": "global", "model": named},
                        }
                        for named in models
                    ],
                },
                {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "62776s"},
            ],
        }
    }


@pytest.mark.parametrize(
    ("body", "native_code", "retryable", "model", "wait"),
    [
        (_quota_body(0), "quota_zero", False, "gemini-4-argon", None),
        # RetryInfo asks for 62776 s; the wait is capped at 10 minutes.
        (_quota_body(10), "quota_daily", False, "gemini-4-argon", 600.0),
        (_quota_body(10, window="Minute"), "quota_exhausted", True, "gemini-4-argon", 600.0),
        (_quota_body(0, line_end="\n"), "quota_zero", False, "gemini-4-argon", None),
        (_quota_body(100), "quota_daily", False, "gemini-4-argon", 600.0),
        (_quota_body(0, also="gemini-3.8-flash"), "quota_zero", False, None, None),
        ({"error": {"code": 429, "message": "slow down"}}, None, True, None, 30.0),
        (
            {
                "error": {
                    "code": 429,
                    "details": [
                        {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "7.5s"}
                    ],
                }
            },
            None,
            True,
            None,
            7.5,
        ),
    ],
)
async def test_a_429_names_a_zero_quota_apart_from_a_rate_limit(
    body: dict[str, JsonValue],
    native_code: str | None,
    retryable: bool,
    model: str | None,
    wait: float | None,
) -> None:
    """A model the plan gives no quota is never retried, nor is a spent daily one; a
    per-minute quota refills.

    A 429 other than a zero quota carries its wait: Google's hint, else 30 s, at most 10 minutes.
    """
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(429, json=body)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(
                httpx_async_client=http, retry_options=HttpRetryOptions(attempts=1)
            ),
        )
        with pytest.raises(ProviderError) as exc:
            await SDKTransport(client).get("i1")
        error = exc.value
        assert (error.category, error.native_code) == ("rate_limited", native_code)
        assert error.retryable is retryable
        assert error.native_param == model
        assert error.native_error_code == "http_429"
        assert error.retry_after_s == wait, "the 429 carries its bounded wait"
        assert len(calls) == 1
        await client.aio.aclose()


async def test_sdk_effort_when_a_model_interaction_then_rides_generation_config() -> None:
    """google-genai 2.7 sends a model interaction's thinking level in generation_config."""
    from contextlib import AsyncExitStack

    from mux.contracts.ids import ModelRef
    from mux.contracts.resources import AgentSpec
    from mux.drivers.gemini.core import compile_agent
    from mux.testing.isolated_sdk import build_gemini_client

    captured: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(200, json={"id": "i1", "status": "completed", "steps": []})

    body = compile_agent(
        AgentSpec(name="chat", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        max_output_tokens=4096,
        thinking_level="low",
    )
    body.update(input=[{"type": "text", "text": "question"}], background=True, store=True)
    async with AsyncExitStack() as stack:
        client = build_gemini_client(transport=httpx.MockTransport(handle), api_key="offline")
        stack.callback(client.close)
        stack.push_async_callback(client.aio.aclose)
        await SDKTransport(client).create(body)
    assert captured[0].content == (
        b'{"input":[{"type":"text","text":"question"}],"model":"gemini-3.8-flash",'
        b'"background":true,"store":true,'
        b'"generation_config":{"max_output_tokens":4096,"thinking_level":"low"},"tools":[]}'
    )
    posted = json.loads(captured[0].content)
    assert posted["generation_config"]["thinking_level"] == "low", (
        "a model interaction sends effort in generation_config"
    )
    assert "agent_config" not in posted, "a model interaction sends no agent_config"


async def test_an_event_stream_waits_twenty_minutes_between_bytes_a_plain_read_does_not() -> None:
    """Google's long-decode guidance: a stream's HTTP read timeout is 15-20 minutes."""
    timeouts: dict[str, dict[str, float | None]] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        kind = "stream" if request.url.params.get("stream") == "true" else "get"
        timeouts[kind] = request.extensions["timeout"]
        if kind == "stream":
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=b"")
        return httpx.Response(200, json={"id": "i1", "status": "in_progress"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler), timeout=60) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(
                httpx_async_client=http, retry_options=HttpRetryOptions(attempts=1)
            ),
        )
        transport = SDKTransport(client)
        stream = await transport.open_stream("i1")
        async for _ in stream:
            pass
        with contextlib.suppress(ProviderError, ValueError, KeyError):
            await transport.get("i1")
        await client.aio.aclose()
    assert timeouts["stream"]["read"] == 1200.0
    assert timeouts["stream"]["connect"] == 60.0
    # The SDK sends no timeout of its own, so without this a stream had no read bound.
    assert timeouts["get"] == {"connect": None, "read": None, "write": None, "pool": None}, (
        "a plain read is unchanged"
    )


async def test_dispatch_check_precedes_environment_post() -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(200, json={"id": "workspace"})

    class Check:
        async def session(self, session_id: str) -> None:
            pytest.fail("unexpected session")

        async def request(self, final: Mapping[str, JsonValue]) -> None:
            pytest.fail("unexpected interaction")

        async def environment(self, config: Mapping[str, JsonValue]) -> None:
            assert config == {"network": {"mode": "disabled"}}
            raise ContainmentRefused("session", "environment")

        async def upload(self, environment_id: str, path: str, archive: bytes) -> None:
            pytest.fail("unexpected upload")

        async def made(self, kind: str, provider_id: str, key_digest: str) -> None:
            pytest.fail("unexpected accepted object")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(httpx_async_client=http),
        )
        try:
            with pytest.raises(ContainmentRefused):
                await SDKTransport(client, dispatch_check=Check()).create_environment(
                    {"network": {"mode": "disabled"}}
                )
        finally:
            await client.aio.aclose()
    assert captured == []
