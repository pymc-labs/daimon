"""The workspace copy extension runs only under the operator's move authorization."""

import json

import httpx
import pytest
from mux.contracts.ids import Scope
from mux.drivers.anthropic.resources.workspace_copy import AnthropicWorkspaceCopy
from mux.errors import ScopeViolation
from mux.testing.drivers.anthropic.ma import MARouter
from mux.testing.drivers.anthropic.ma_transport import ScriptedTransport

MOVE = Scope.platform(reason="test move", authorization_id="workspace-move")


async def test_workspace_copy_refuses_any_other_authorization() -> None:
    transport = ScriptedTransport(router=MARouter())
    copy = AnthropicWorkspaceCopy(transport.client())
    export = Scope.platform(reason="test export", authorization_id="platform-export")

    with pytest.raises(ScopeViolation):
        await copy.archive_agent(export, "agent_1")

    assert transport.requests == [], "nothing reaches the provider"


async def test_workspace_copy_sends_the_payload_it_is_given() -> None:
    sent: list[dict[str, object]] = []

    def update(request: httpx.Request, _match: object) -> httpx.Response:
        sent.append(json.loads(request.content))
        return httpx.Response(200, json={"id": "agent_1", "version": 3})

    router = MARouter()
    router.add("POST", r"/v1/agents/agent_1", update)
    copy = AnthropicWorkspaceCopy(ScriptedTransport(router=router).client())

    result = await copy.update_agent(
        MOVE, "agent_1", {"version": 2, "metadata": {"daimon_move_bump": None}}
    )

    assert sent == [{"version": 2, "metadata": {"daimon_move_bump": None}}], (
        "a null metadata value reaches the API, so the key is removed"
    )
    assert result["version"] == 3, "the provider's JSON comes back as is"


def _reply(body: object, *, status: int = 200) -> httpx.Response:
    if status == 204:
        return httpx.Response(204)
    if body == "text":
        return httpx.Response(status, text="gateway trouble")
    return httpx.Response(
        status,
        content=body if isinstance(body, bytes) else json.dumps(body),
        headers={"Content-Type": "application/json"},
    )


async def test_memory_listing_walks_through_empty_middle_page() -> None:
    from mux.testing.drivers.anthropic.ma import build_fake_anthropic

    first = {"id": "memstore_1", "type": "memory_store"}
    third = {"id": "memstore_3", "type": "memory_store"}
    pages: dict[str | None, object] = {
        None: {"data": [first], "next_page": "a"},
        "a": {"data": [], "next_page": "b"},
        "b": {"data": [third]},
    }
    requests: list[tuple[str, str | None, str | None, str | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        cursor = request.url.params.get("page")
        requests.append(
            (
                request.method,
                cursor,
                request.url.params.get("limit"),
                request.url.params.get("include_archived"),
            )
        )
        return _reply(pages[cursor])

    async with build_fake_anthropic(handler) as client:
        assert await AnthropicWorkspaceCopy(client).list_memory_stores(
            MOVE, include_archived=True
        ) == (first, third)
    assert requests == [
        ("GET", None, "100", "true"),
        ("GET", "a", "100", "true"),
        ("GET", "b", "100", "true"),
    ]


_INVALID_PAGES: list[object] = [
    ([{}], 1),
    ([{"data": None}], 1),
    ([{"error": "x"}], 1),
    ([None], 1),
    ([[]], 1),
    (["text"], 1),
    (["204"], 1),
    (
        [
            {"data": [{"type": "memory_store", "id": "memstore_1"}], "next_page": "a"},
            {"error": "x"},
        ],
        2,
    ),
    ([{"data": [{"type": "memory_store"}]}], 1),
    ([{"data": [{"type": "memory_store_deleted", "id": "memstore_1"}]}], 1),
    ([{"data": [], "next_page": ""}], 1),
    ([{"data": [], "next_page": " a"}], 1),
    ([{"data": [], "next_page": "a"}, {"data": [], "next_page": "a"}], 2),
    ([{"data": [], "has_more": True}], 1),
    (["503"], 1),
    (["429"], 1),
    (["timeout"], 1),
    pytest.param(["redirect"], 1, id="redirect"),
]


@pytest.mark.parametrize(("pages", "expected_requests"), _INVALID_PAGES)
async def test_memory_listing_returns_no_evidence_for_any_invalid_page(
    pages: list[object],
    expected_requests: int,
) -> None:
    from mux.testing.drivers.anthropic.ma import build_fake_anthropic

    requests: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request.url.path)
        if request.url.path == "/empty":
            return _reply({"data": []})
        body = pages[len(requests) - 1]
        if body == "timeout":
            raise httpx.ReadTimeout("synthetic read timeout", request=request)
        if body == "redirect":
            return httpx.Response(307, headers={"Location": "/empty"})
        if isinstance(body, str) and body.isdecimal():
            return _reply({}, status=int(body))
        return _reply(body)

    async with (
        build_fake_anthropic(handler) as base,
        httpx.AsyncClient(transport=httpx.MockTransport(handler), follow_redirects=True) as http,
    ):
        copy = AnthropicWorkspaceCopy(base.with_options(http_client=http))
        assert await copy.list_memory_stores(MOVE, include_archived=True) is None
    assert len(requests) == expected_requests
    assert "/empty" not in requests


async def test_retrieve_redirect_control_and_evidence_request() -> None:
    from anthropic import NotFoundError
    from mux.testing.drivers.anthropic.ma import build_fake_anthropic

    requests: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request.url.path)
        if request.url.path == "/away":
            return _reply({}, status=404)
        return httpx.Response(307, headers={"Location": "/away"})

    async with (
        build_fake_anthropic(handler) as base,
        httpx.AsyncClient(transport=httpx.MockTransport(handler), follow_redirects=True) as http,
    ):
        client = base.with_options(http_client=http)
        with pytest.raises(NotFoundError):
            await client.beta.memory_stores.retrieve("memstore_1")
        assert requests == ["/v1/memory_stores/memstore_1", "/away"]
        requests.clear()
        evidence = await AnthropicWorkspaceCopy(client).read_memory_store(MOVE, "memstore_1")
        assert evidence.state == "unknown"
        assert requests == ["/v1/memory_stores/memstore_1"]


@pytest.mark.parametrize(
    ("status", "body", "state", "wrong_id", "store"),
    [
        (404, {}, "unknown", False, None),
        (
            200,
            {"type": "memory_store", "id": "memstore_1"},
            "found",
            False,
            {"type": "memory_store", "id": "memstore_1"},
        ),
        (200, {"type": "memory_store", "id": "memstore_2"}, "unknown", True, None),
        (200, None, "unknown", False, None),
        (200, [], "unknown", False, None),
        (200, "text", "unknown", False, None),
        (200, {}, "unknown", False, None),
        (204, None, "unknown", False, None),
        (200, {"type": "memory_store_deleted", "id": "memstore_1"}, "unknown", False, None),
        (503, {}, "unknown", False, None),
        (429, {}, "unknown", False, None),
        (0, None, "unknown", False, None),
    ],
)
async def test_exact_memory_read_reports_only_valid_evidence(
    status: int,
    body: object,
    state: str,
    wrong_id: bool,
    store: object,
) -> None:
    from mux.testing.drivers.anthropic.ma import build_fake_anthropic

    def handler(request: httpx.Request) -> httpx.Response:
        if status == 0:
            raise httpx.ReadTimeout("synthetic read timeout", request=request)
        return _reply(body, status=status)

    async with build_fake_anthropic(handler) as client:
        result = await AnthropicWorkspaceCopy(client).read_memory_store(MOVE, "memstore_1")
    assert (result.state, result.wrong_id, result.store) == (state, wrong_id, store)


@pytest.mark.parametrize("operation", ["read", "list", "delete"])
async def test_each_memory_evidence_method_attempts_503_once(operation: str) -> None:
    from mux.testing.drivers.anthropic.ma import build_fake_anthropic

    requests: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request.method)
        return _reply({}, status=503)

    async with build_fake_anthropic(handler) as base:
        copy = AnthropicWorkspaceCopy(base.with_options(max_retries=2))
        if operation == "read":
            assert (await copy.read_memory_store(MOVE, "memstore_1")).state == "unknown"
            assert requests == ["GET"]
        elif operation == "list":
            assert await copy.list_memory_stores(MOVE, include_archived=True) is None
            assert requests == ["GET"]
        else:
            assert (await copy.delete_memory_store(MOVE, "memstore_1")).confirmed is False
            assert requests == ["DELETE"]


async def test_delete_runtime_error_supplies_no_transmission_evidence() -> None:
    from typing import Any

    from anthropic import AsyncCallNext, Middleware
    from anthropic._request import APIRequest
    from anthropic._response import AsyncAPIResponse
    from mux.testing.drivers.anthropic.ma import build_fake_anthropic

    reached: list[str] = []

    class BrokenSDKCall(Middleware):
        async def handle_async(
            self,
            request: APIRequest,
            call_next: AsyncCallNext,
        ) -> AsyncAPIResponse[Any]:
            reached.append("sdk call")
            raise RuntimeError("synthetic SDK call failure")

    async with build_fake_anthropic(lambda _: _reply({}, status=503)) as client:
        attempt = await AnthropicWorkspaceCopy(
            client.with_middleware(BrokenSDKCall())
        ).delete_memory_store(MOVE, "memstore_1")
    assert reached == ["sdk call"]
    assert attempt.confirmed is False
    assert attempt.transmission_confirmed is False


_EMPTY_DATA: list[object] = []
_EVIDENCE_STORE = {"id": "memstore_1", "type": "memory_store"}
_EVIDENCE_STORE_TWO = {"id": "memstore_2", "type": "memory_store"}


@pytest.mark.parametrize(
    ("pages", "expected", "requests"),
    [
        pytest.param(
            [{"type": "error", "error": {"message": "unavailable"}, "data": _EMPTY_DATA}],
            None,
            [None],
            id="error-envelope",
        ),
        ([{"data": _EMPTY_DATA, "has_more": "true"}], None, [None]),
        ([{"data": _EMPTY_DATA, "has_more": True}], None, [None]),
        ([{"data": _EMPTY_DATA, "has_more": False, "next_page": "c1"}], None, [None]),
        ([{"data": _EMPTY_DATA}], (), [None]),
        ([{"data": _EMPTY_DATA, "next_page": None}], (), [None]),
        ([{"data": _EMPTY_DATA, "next_page": ""}], None, [None]),
        ([{"data": _EMPTY_DATA, "has_more": False}], (), [None]),
        (
            [{"data": [_EVIDENCE_STORE], "next_page": "c1"}, {"data": [_EVIDENCE_STORE_TWO]}],
            (
                {"id": "memstore_1", "type": "memory_store"},
                {"id": "memstore_2", "type": "memory_store"},
            ),
            [None, "c1"],
        ),
        ([{"data": [{**_EVIDENCE_STORE, "metadata": "invalid"}]}], None, [None]),
        ([{"data": [{**_EVIDENCE_STORE, "archived_at": False}]}], None, [None]),
        ([{"data": [{**_EVIDENCE_STORE, "archived_at": "yesterday"}]}], None, [None]),
        (
            [b'{"data":[{"id":"memstore_1","type":"memory_store"}],"data":[]}'],
            None,
            [None],
        ),
        (
            [
                b'{"data":[{"id":"memstore_1","type":"memory_store",'
                b'"archived_at":null,"archived_at":"2026-12-01T10:00:00Z"}]}'
            ],
            None,
            [None],
        ),
        ([b'{"data":[],"x":NaN}'], None, [None]),
        (
            [{"data": [{**_EVIDENCE_STORE, "archived_at": "2026-01-01T10:00:00+00:99"}]}],
            None,
            [None],
        ),
        ([{"data": [{**_EVIDENCE_STORE, "archived_at": "2026-01-01X10Z"}]}], None, [None]),
        ([{"data": [{**_EVIDENCE_STORE, "archived_at": "2026-02-30T10:00:00Z"}]}], None, [None]),
        (
            [{"data": [{**_EVIDENCE_STORE, "archived_at": "2026-12-01T10:00:00.123456Z"}]}],
            (
                {
                    "id": "memstore_1",
                    "type": "memory_store",
                    "archived_at": "2026-12-01T10:00:00.123456Z",
                },
            ),
            [None],
        ),
        (
            [{"data": [{**_EVIDENCE_STORE, "new_field": 1}]}],
            ({"id": "memstore_1", "type": "memory_store", "new_field": 1},),
            [None],
        ),
    ],
)
async def test_memory_listing_requires_checked_page_and_store_shapes(
    pages: list[object], expected: object, requests: list[str | None]
) -> None:
    from mux.testing.drivers.anthropic.ma import build_fake_anthropic

    seen: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        cursor = request.url.params.get("page")
        seen.append(cursor)
        return _reply(pages[0 if cursor is None else -1])

    async with build_fake_anthropic(handler) as client:
        assert (
            await AnthropicWorkspaceCopy(client).list_memory_stores(MOVE, include_archived=True)
            == expected
        )
    assert seen == requests


_INVALID_REQUEST = {"type": "error", "error": {"type": "invalid_request_error", "message": "x"}}


@pytest.mark.parametrize(
    ("status", "body", "expected"),
    [
        pytest.param(
            200, {**_EVIDENCE_STORE, "archived_at": False}, "unknown", id="false-archived"
        ),
        (200, {**_EVIDENCE_STORE, "archived_at": "2026-12-01"}, "unknown"),
        (200, {**_EVIDENCE_STORE, "archived_at": "2026-12-01T10:00:00.123456Z"}, "found"),
        (200, {**_EVIDENCE_STORE, "metadata": "invalid"}, "unknown"),
        (200, {**_EVIDENCE_STORE, "error": {}}, "unknown"),
        (200, {**_EVIDENCE_STORE, "archived_at": "2026-12-01T10:00:00Z"}, "found"),
        (200, {**_EVIDENCE_STORE, "archived_at": None}, "found"),
        (
            200,
            b'{"id":"memstore_1","type":"memory_store",'
            b'"archived_at":null,"archived_at":"2026-12-01T10:00:00Z"}',
            "unknown",
        ),
        pytest.param(
            200,
            {**_EVIDENCE_STORE, "archived_at": "2026-01-01T10:00:00+00:99"},
            "unknown",
            id="invalid-offset",
        ),
        (200, {**_EVIDENCE_STORE, "archived_at": "2026-01-01X10Z"}, "unknown"),
        (
            404,
            b'{"type":"error","type":"error","error":{"type":"not_found_error","message":"x"}}',
            "unknown",
        ),
        (404, "<html>", "unknown"),
        (404, _INVALID_REQUEST, "unknown"),
        (400, _INVALID_REQUEST, "unknown"),
        (
            404,
            {
                "type": "error",
                "error": {"type": "not_found_error", "message": "x"},
                "request_id": "r",
            },
            "absent",
        ),
    ],
)
async def test_memory_read_requires_checked_store_or_not_found(
    status: int, body: object, expected: str
) -> None:
    from mux.testing.drivers.anthropic.ma import build_fake_anthropic

    def handler(_request: httpx.Request) -> httpx.Response:
        if body == "<html>":
            return httpx.Response(status, text="<html>", headers={"Content-Type": "text/html"})
        return _reply(body, status=status)

    async with build_fake_anthropic(handler) as client:
        result = await AnthropicWorkspaceCopy(client).read_memory_store(MOVE, "memstore_1")
    assert result.state == expected


_EXACT_DELETE = {"id": "memstore_1", "type": "memory_store_deleted"}


@pytest.mark.parametrize(
    ("status", "body", "confirmed", "transmitted"),
    [
        pytest.param(202, _EXACT_DELETE, False, True, id="accepted"),
        (206, _EXACT_DELETE, False, True),
        (200, {**_EXACT_DELETE, "id": "memstore_2"}, False, True),
        (200, {**_EXACT_DELETE, "error": {}}, False, True),
        (200, _EXACT_DELETE, True, True),
        pytest.param(
            200,
            b'{"id":"memstore_other","id":"memstore_1","type":"memory_store_deleted"}',
            False,
            True,
            id="repeated-delete-id",
        ),
        (200, b'{"id":"memstore_1","type":"x","type":"memory_store_deleted"}', False, True),
        (200, b'{"id":"memstore_1","type":"memory_store_deleted"} x', False, True),
    ],
)
async def test_memory_delete_requires_exact_raw_confirmation(
    status: int, body: object, confirmed: bool, transmitted: bool
) -> None:
    from mux.testing.drivers.anthropic.ma import build_fake_anthropic

    async with build_fake_anthropic(lambda _: _reply(body, status=status)) as client:
        result = await AnthropicWorkspaceCopy(client).delete_memory_store(MOVE, "memstore_1")
    assert result.confirmed is confirmed
    assert result.transmission_confirmed is transmitted


@pytest.mark.parametrize("conflicting", [False, True])
async def test_memory_listing_checks_repeated_store_across_pages(conflicting: bool) -> None:
    from mux.testing.drivers.anthropic.ma import build_fake_anthropic

    pages: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        cursor = request.url.params.get("page")
        pages.append(cursor)
        store = {
            "id": "memstore_1",
            "type": "memory_store",
            "metadata": {"owner": "second" if conflicting and cursor else "first"},
        }
        if cursor is None:
            return _reply({"data": [store], "next_page": "second"})
        return _reply({"data": [store]})

    async with build_fake_anthropic(handler) as client:
        result = await AnthropicWorkspaceCopy(client).list_memory_stores(
            MOVE, include_archived=True
        )
    assert pages == [None, "second"]
    if conflicting:
        assert result is None
    else:
        assert result is not None
        assert len(result) == 1
        assert result[0] == {
            "id": "memstore_1",
            "type": "memory_store",
            "metadata": {"owner": "first"},
        }


async def test_memory_delete_ignores_overflowing_retry_dates() -> None:
    from mux.drivers.anthropic import MemoryStoreDeleteAttempt, retry_after_from_headers
    from mux.state.mutation_retry import MutationFailure
    from mux.testing.drivers.anthropic.ma import build_fake_anthropic

    malformed = "Wed, 01 Jan 3000000000 08:00:00 GMT"
    expected = MemoryStoreDeleteAttempt(
        confirmed=False,
        transmission_confirmed=True,
        failure=MutationFailure("rejected", retryable=False, reason="http_409"),
        retry_after_s=None,
        in_use=False,
    )
    for headers in ({}, {"Date": malformed}):
        async with build_fake_anthropic(
            lambda _, headers=headers: httpx.Response(
                409, headers=headers, json={"type": "error", "error": {"type": "conflict_error"}}
            )
        ) as client:
            assert (
                await AnthropicWorkspaceCopy(client).delete_memory_store(MOVE, "memstore_1")
                == expected
            )
    assert retry_after_from_headers(httpx.Headers({"Date": malformed})) is None
    assert retry_after_from_headers(httpx.Headers({"Retry-After": malformed})) is None
