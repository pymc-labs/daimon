"""Kit internals, with no harness: SSE parsing, the tiny MCP server, reporting and verdicts."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import httpx
import pytest
from mux.drivers.selfhosted.wire import SteerRequest, TextPart
from mux.testing.fake_model_server import FakeModelServer
from mux.testing.harness_conformance import (
    CASES,
    Case,
    CaseResult,
    HarnessTarget,
    SkipCase,
    format_report,
    parse_sse,
    run_conformance,
)
from mux.testing.harness_conformance.mcp_server import TinyMCPServer

EVENT = {
    "seq": 4,
    "session_id": "s",
    "turn_id": "t",
    "at": "2026-01-01T00:00:00Z",
    "type": "status_running",
    "data": {},
}


def frame(event: dict[str, Any], *, event_id: str | None = None, name: str | None = None) -> str:
    return f"id: {event_id or event['seq']}\nevent: {name or event['type']}\ndata: {json.dumps(event)}\n\n"


def test_parse_sse_reads_validated_events_and_skips_comments() -> None:
    later = {**EVENT, "seq": 5}
    events = parse_sse(": keepalive\n\n" + frame(EVENT) + frame(later))
    assert [event.seq for event in events] == [4, 5]


@pytest.mark.parametrize(
    "body", [frame(EVENT, event_id="9"), frame(EVENT, name="usage")], ids=["id", "name"]
)
def test_parse_sse_rejects_inconsistent_framing(body: str) -> None:
    with pytest.raises(AssertionError):
        parse_sse(body)


async def rpc(client: httpx.AsyncClient, method: str, params: dict[str, Any] | None = None) -> Any:
    response = await client.post(
        "/mcp", json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    )
    assert response.headers["content-type"] == "application/json"
    return response.json()["result"]


async def test_tiny_mcp_server_speaks_enough_streamable_http() -> None:
    server = TinyMCPServer()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=server), base_url="http://mcp"
    ) as client:
        init = await rpc(client, "initialize", {"protocolVersion": "2025-06-18"})
        assert init["protocolVersion"] == "2025-06-18"
        notified = await client.post(
            "/mcp", json={"jsonrpc": "2.0", "method": "notifications/initialized"}
        )
        assert notified.status_code == 202
        assert [tool["name"] for tool in (await rpc(client, "tools/list"))["tools"]] == ["echo"]
        called = await rpc(client, "tools/call", {"name": "echo", "arguments": {"text": "hi"}})
        assert called == {"content": [{"type": "text", "text": "hi"}], "isError": False}
        assert (await client.get("/mcp")).status_code == 405
    assert [call["arguments"] for call in server.calls] == [{"text": "hi"}]


Handler = Callable[[httpx.Request], httpx.Response]


def transport_for(handler: Handler) -> httpx.MockTransport:
    return httpx.MockTransport(handler)


def target_with(handler: Handler, **overrides: Any) -> HarnessTarget:
    return HarnessTarget(
        base_url="http://harness",
        token="secret",
        model=FakeModelServer(),
        http_transport=transport_for(handler),
        **overrides,
    )


def health_handler(*, enforce_auth: bool) -> Handler:
    def handle(request: httpx.Request) -> httpx.Response:
        authorized = request.headers.get("authorization") == "Bearer secret"
        if enforce_auth and not authorized:
            return httpx.Response(401)
        return httpx.Response(
            200, json={"ok": True, "protocol": "daimon-harness/0", "version": "t"}
        )

    return handle


async def test_health_case_passes_a_compliant_target_and_fails_a_lax_one() -> None:
    [good] = await run_conformance(
        target_with(health_handler(enforce_auth=True)), only=["health_and_auth"]
    )
    [lax] = await run_conformance(
        target_with(health_handler(enforce_auth=False)), only=["health_and_auth"]
    )
    assert good.status == "pass"
    assert lax.status == "fail" and "unauthenticated" in lax.detail


async def test_restart_case_is_skipped_with_a_reason_when_no_hook_is_given() -> None:
    def unreachable(request: httpx.Request) -> httpx.Response:
        raise AssertionError("a skipped case must not call the harness")

    [result] = await run_conformance(target_with(unreachable), only=["restart_without_rerun"])
    assert result.status == "skip" and "restart hook" in result.detail


async def test_runner_reports_pass_skip_and_fail_and_keeps_going() -> None:
    async def passes(ctx: object) -> None:
        return None

    async def skips(ctx: object) -> None:
        raise SkipCase("not offered")

    async def fails(ctx: object) -> None:
        raise AssertionError("broken")

    async def crashes(ctx: object) -> None:
        raise RuntimeError("unexpected")

    cases = [
        Case(name, run)  # type: ignore[arg-type]
        for name, run in [("a", passes), ("b", skips), ("c", fails), ("d", crashes), ("e", passes)]
    ]
    results = await run_conformance(target_with(health_handler(enforce_auth=True)), cases=cases)
    assert [(r.name, r.status) for r in results] == [
        ("a", "pass"),
        ("b", "skip"),
        ("c", "fail"),
        ("d", "fail"),
        ("e", "pass"),
    ]
    assert results[1].detail == "not offered" and results[3].detail == "RuntimeError: unexpected"


async def test_unknown_case_name_is_an_error() -> None:
    with pytest.raises(ValueError, match="nope"):
        await run_conformance(target_with(health_handler(enforce_auth=True)), only=["nope"])


def test_report_lists_every_case_with_its_verdict() -> None:
    report = format_report(
        [
            CaseResult("a", "pass"),
            CaseResult("b", "skip", "no hook"),
            CaseResult("c", "fail", "why"),
        ]
    )
    assert report.splitlines() == [
        "PASS  a",
        "SKIP  b  (no hook)",
        "FAIL  c  (why)",
        "1 passed, 1 skipped, 1 failed",
    ]


def test_case_names_are_unique() -> None:
    names = [case.name for case in CASES]
    assert len(names) == len(set(names))


async def test_target_maps_builtin_and_mcp_tool_names() -> None:
    from mux.testing.harness_conformance.target import CaseContext

    target = target_with(
        health_handler(enforce_auth=True), tool_name=lambda name: f"harness_{name}"
    )
    context = CaseContext(target, None, "x")  # type: ignore[arg-type]
    assert context.tool("write") == "harness_write"
    assert target.mcp_tool_name("srv", "echo") == "srv__echo"


def listing_handler(*capabilities: str) -> Handler:
    def handle(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v0/healthz", f"a skipped case called {request.url.path}"
        return httpx.Response(
            200,
            json={
                "ok": True,
                "protocol": "daimon-harness/0",
                "version": "t",
                "capabilities": sorted(capabilities),
            },
        )

    return handle


async def test_a_listed_capability_whose_probe_errors_fails_the_case() -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v0/healthz":
            return listing_handler("keys_file")(request)
        if request.url.path == "/v0/turns" and b"keys_file" in request.content:
            return httpx.Response(500, json={"detail": "internal"})
        return httpx.Response(422, json={"detail": "unsupported_capability"})

    (result,) = await run_conformance(target_with(handle), only=["capabilities"])
    assert result.status == "fail", "a listed field the harness fails on is not served"
    assert "keys_file is listed" in result.detail


async def test_cases_skip_with_the_missing_capability_and_never_call_the_harness() -> None:
    gated = [case for case in CASES if case.needs]
    results = await run_conformance(target_with(listing_handler()), cases=gated)
    for case, result in zip(gated, results, strict=True):
        assert result.status == "skip", case.name
        assert case.needs[0] in result.detail, case.name


async def test_provider_cases_skip_when_the_target_names_no_provider() -> None:
    everything = ("complete", "cost_limit", "effort", "providers", "web_search")
    names = ["qualified_model", "usage_cost", "effort", "web_search", "budget"]
    names += ["complete", "complete_restart", "models_stale"]
    results = await run_conformance(target_with(listing_handler(*everything)), only=names)
    assert [r.status for r in results] == ["skip"] * len(names)
    assert all(r.detail for r in results)


def test_every_gated_case_needs_only_capabilities_the_wire_defines() -> None:
    from mux.drivers.selfhosted.wire import CAPABILITIES

    assert {name for case in CASES for name in case.needs} <= set(CAPABILITIES)


def test_png_bytes_is_a_valid_image() -> None:
    import struct
    import zlib

    from mux.testing.harness_conformance.cases_input import png_bytes

    data = png_bytes()
    assert data.startswith(b"\x89PNG\r\n\x1a\n")
    offset, kinds = 8, []
    while offset < len(data):
        length = struct.unpack(">I", data[offset : offset + 4])[0]
        kind, body = data[offset + 4 : offset + 8], data[offset + 8 : offset + 8 + length]
        crc = struct.unpack(">I", data[offset + 8 + length : offset + 12 + length])[0]
        assert crc == zlib.crc32(kind + body)
        kinds.append(kind)
        offset += 12 + length
    assert kinds == [b"IHDR", b"IDAT", b"IEND"]


async def test_run_turn_waits_on_the_session_the_request_names() -> None:
    from mux.testing.harness_conformance.client import HarnessClient
    from mux.testing.harness_conformance.target import CaseContext

    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(202)
        if request.url.path != "/v0/sessions/other/events":
            return httpx.Response(200, json={"events": [], "complete": False})
        ended = {
            **EVENT,
            "session_id": "other",
            "type": "turn_ended",
            "data": {"outcome": "completed"},
        }
        return httpx.Response(200, json={"events": [{**ended, "turn_id": turn}], "complete": True})

    target = target_with(handle, session_id="own")
    context = CaseContext(
        target, HarnessClient("http://h", "t", transport=target.http_transport), "x"
    )
    request = context.turn_request(session_id="other")
    turn = request.turn_id
    run = await context.run_turn(request)
    assert run.types == ["turn_ended"]


async def test_a_call_about_a_turn_names_its_session_as_the_driver_does() -> None:
    from mux.testing.harness_conformance.client import HarnessClient
    from mux.testing.harness_conformance.target import CaseContext

    seen: list[httpx.URL] = []

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request.url)
        return httpx.Response(202, json={})

    target = target_with(handle, session_id="own")
    client = HarnessClient("http://h", "t", transport=target.http_transport)
    request = CaseContext(target, client, "x").turn_request(session_id="other")
    steer = SteerRequest(input_id="i", input=[TextPart(text="x")])
    await client.submit(request, after_seq=3)
    await client.steer(request.turn_id, steer)
    await client.cancel(request.turn_id)
    await client.steer("unknown", steer, session_id="own")
    assert [url.params.get("session_id") for url in seen] == ["other", "other", "other", "own"]
    assert seen[0].params["after_seq"] == "3"


def test_a_scripted_call_is_found_under_the_id_the_harness_gave_it() -> None:
    from mux.drivers.selfhosted.wire import Event
    from mux.testing.fake_model_server import call_tool
    from mux.testing.harness_conformance.client import HarnessClient
    from mux.testing.harness_conformance.target import CaseContext

    target = target_with(lambda _: httpx.Response(200))
    ctx = CaseContext(target, HarnessClient("http://h", "t"), "x")
    ctx.script(call_tool("bash", {"command": "a"}, call_id="a"), call_tool("bash", call_id="b"))
    calls = [("h1", {"command": "a"}), ("h2", {})]
    events = [
        Event.model_validate({**EVENT, "type": kind, "data": data})
        for call_id, arguments in calls
        for kind, data in (
            (
                "tool_use",
                {"call_id": call_id, "name": "bash", "input": arguments, "executor": "agent"},
            ),
            ("tool_result", {"call_id": call_id, "output": call_id, "is_error": False}),
        )
    ]
    assert [ctx.tool_result(events, call).data["output"] for call in "ab"] == ["h1", "h2"]


async def test_a_failed_case_cancels_the_turn_it_left_running() -> None:
    from mux.testing.harness_conformance.target import CaseContext

    paths: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        return httpx.Response(202 if request.url.path == "/v0/turns" else 200, json={})

    async def fails(ctx: CaseContext) -> None:
        await ctx.start(ctx.turn_request())
        raise AssertionError("broken")

    [result] = await run_conformance(target_with(handle), cases=[Case("c", fails)])
    assert result.status == "fail"
    [submitted, cancelled] = paths
    assert submitted == "/v0/turns"
    assert cancelled.startswith("/v0/turns/turn-conf-c-") and cancelled.endswith("-1/cancel")
