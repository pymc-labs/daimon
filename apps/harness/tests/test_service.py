from __future__ import annotations

import asyncio
import hashlib
import json
import subprocess
import sys
from pathlib import Path
from typing import cast

import httpx
import pytest
from daimon.testing.hang_limit import hang_limit
from daimon_harness import relay as relay_module
from daimon_harness import service
from daimon_harness.codex_adapter import CodexModelAdapter
from daimon_harness.journal import Journal
from daimon_harness.pi_adapter import PiModelAdapter
from daimon_harness.providers import ProviderRegistry, azure, openrouter
from daimon_harness.relay import SETTLE_AT_S, Usage, lookups, settling, unavailable, usage_record
from daimon_harness.service import capabilities, create_app, loop_adapter
from mux.drivers.selfhosted.wire import Event, TurnRequest, required_capabilities
from pydantic import JsonValue

from .conftest import FakeModelAdapter, serve_harness, turn


def stream_events(response: httpx.Response) -> list[Event]:
    response.raise_for_status()
    assert response.headers["content-type"].startswith("text/event-stream")
    return [
        Event.model_validate_json(line[6:])
        for line in response.text.splitlines()
        if line.startswith("data: ")
    ]


def test_info_lines_reach_the_log_once() -> None:
    """In a process of its own: pytest's handlers would hide a missing one."""
    code = """
import contextlib, logging
from daimon_harness.__main__ import main
from daimon_harness.service import audit_logger
with contextlib.suppress(SystemExit):
    main(["unknown"])
logging.getLogger("daimon_harness.pool").info("pool.model_request key=%s", "k")
audit_logger.info("audit")
"""
    shown = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert shown.stderr.splitlines() == ["pool.model_request key=k", "audit"]


async def test_health_and_auth(harness: tuple[httpx.AsyncClient, FakeModelAdapter, Path]) -> None:
    client, _, _ = harness
    assert (await client.get("/v0/healthz")).json()["protocol"] == "daimon-harness/0"
    assert (
        await client.get("/v0/healthz", headers={"Authorization": "Bearer wrong"})
    ).status_code == 401
    assert (await client.post("/v0/turns", json={"bad": True})).status_code == 422


async def test_health_lists_only_working_capabilities(
    harness: tuple[httpx.AsyncClient, FakeModelAdapter, Path],
) -> None:
    client, _, _ = harness
    assert (await client.get("/v0/healthz")).json()["capabilities"] == [
        "command_limit",
        "deny_message",
        "events_wait",
        "file_parts",
        "keys_file",
        "open_events",
        "repositories",
        "search_tools",
        "workspace",
    ]


async def test_search_tool_policy_is_accepted_because_the_capability_is_listed(
    harness: tuple[httpx.AsyncClient, FakeModelAdapter, Path],
) -> None:
    client, model, _ = harness
    request = {**turn(), "tool_policy": {"glob": "deny", "grep": "ask"}}
    assert required_capabilities(TurnRequest.model_validate(request)) == {"search_tools"}
    response = await client.post("/v0/turns", json=request)
    assert response.status_code == 200
    assert model.calls == 1


async def test_request_needing_an_unlisted_capability_is_422_and_not_run(
    harness: tuple[httpx.AsyncClient, FakeModelAdapter, Path],
) -> None:
    client, model, _ = harness
    for extra in ({"effort": "low"}, {"model": "fake/m"}, {"workers": {"max_parallel": 2}}):
        response = await client.post("/v0/turns", json={**turn(), **extra})
        assert response.status_code == 422, extra
        assert response.json()["detail"] == "unsupported_capability"
    assert model.calls == 0, "a refused request never reaches the loop"


async def test_a_refused_turn_is_logged_with_its_reason_and_none_of_its_words(
    harness: tuple[httpx.AsyncClient, FakeModelAdapter, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    client, _, _ = harness
    logged: list[str] = []
    monkeypatch.setattr(service.audit_logger, "warning", logged.append)
    server = {
        "name": "crm",
        "url": "https://crm.example/mcp",
        "headers_env": {"Authorization": "HARNESS_MCP_CRED_CRM"},
    }
    words = {"private words": "sk-secret"}
    details: list[object] = []
    for extra in ({"mcp_servers": [server]}, {"input": [words]}):
        response = await client.post("/v0/turns", json={**turn("private words"), **extra})
        assert response.status_code == 422
        details.append(response.json()["detail"])

    unbound, malformed = map(json.loads, logged)
    assert unbound == {
        "event": "harness.turn_refused",
        "turn_id": "turn-1",
        "reason": "MCP credential is unbound or bound to a different origin",
    }
    assert details[0] == unbound["reason"], "Daimon logs it from the answer"
    quoted = ValueError("invalid literal for int() with base 10: 'private words'")
    assert service.reason_of(quoted) == "ValueError"
    assert malformed["event"] == "harness.request_refused"
    assert all(field.startswith("body.input: ") for field in malformed["fields"])
    assert "private words" not in "".join(logged) and "sk-secret" not in "".join(logged)


async def test_worker_events_only_reach_a_turn_that_asked_for_them(
    harness: tuple[httpx.AsyncClient, FakeModelAdapter, Path],
) -> None:
    client, _, _ = harness
    plain = stream_events(await client.post("/v0/turns", json=turn("worker")))
    asked = stream_events(
        await client.post(
            "/v0/turns",
            json={**turn("worker", turn_id="turn-2", key="key-2"), "open_events": True},
        )
    )
    assert "thread_started" not in {e.type for e in plain}
    assert [e.type for e in asked if e.type.startswith("thread_")] == [
        "thread_started",
        "thread_ended",
    ]


async def test_tool_stream_replay_history_and_conflicts(
    harness: tuple[httpx.AsyncClient, FakeModelAdapter, Path],
) -> None:
    client, model, home = harness
    first = stream_events(await client.post("/v0/turns", json=turn("tool")))
    assert [e.type for e in first] == [
        "status_running",
        "model_request_started",
        "usage",
        "tool_use",
        "tool_result",
        "agent_message_delta",
        "agent_message",
        "turn_ended",
    ]
    assert (
        home / "sessions" / hashlib.sha256(b"session-1").hexdigest()[:32] / "work/result.txt"
    ).read_text() == "durable"
    assert len([e for e in first if e.type == "usage"]) == 1
    replay = stream_events(await client.post("/v0/turns", json=turn("tool")))
    assert replay == first
    assert model.calls == 1
    assert (await client.post("/v0/turns", json=turn("different"))).status_code == 409
    assert (await client.post("/v0/turns", json=turn("tool", key="different"))).status_code == 409
    second = stream_events(await client.post("/v0/turns", json=turn(turn_id="turn-2", key="key-2")))
    assert model.histories[1] == [
        {"role": "user", "content": "tool"},
        {"role": "assistant", "content": "done"},
    ]
    assert second[0].seq > first[-1].seq
    reconciled = (
        await client.get(f"/v0/sessions/session-1/events?after_seq={first[2].seq}")
    ).json()
    assert reconciled["complete"] is True
    assert [e["seq"] for e in reconciled["events"]] == list(
        range(first[2].seq + 1, second[-1].seq + 1)
    )


async def test_cancel_and_active_session_conflict(
    harness: tuple[httpx.AsyncClient, FakeModelAdapter, Path],
) -> None:
    client, model, _ = harness
    stream = asyncio.create_task(client.post("/v0/turns", json=turn("wait")))
    await asyncio.wait_for(model.started.wait(), 5)
    assert (
        await client.post("/v0/turns", json=turn(turn_id="turn-2", key="key-2"))
    ).status_code == 409
    assert (await client.get("/v0/sessions/session-1/events")).json()["complete"] is False
    assert (await client.post("/v0/turns/turn-1/cancel")).json() == {"cancelled": True}
    events = stream_events(await stream)
    assert events[-1].data["outcome"] == "interrupted"
    assert sum(e.type == "turn_ended" for e in events) == 1
    assert (await client.post("/v0/turns/turn-1/cancel")).json() == {"cancelled": False}


async def test_a_held_events_read_answers_at_the_next_event(
    harness: tuple[httpx.AsyncClient, FakeModelAdapter, Path],
) -> None:
    client, model, _ = harness
    path = "/v0/sessions/session-1/events"
    async with hang_limit("the held reads"):
        stream = asyncio.create_task(client.post("/v0/turns", json=turn("wait")))
        await model.started.wait()
        last = (await client.get(path)).json()["events"][-1]["seq"]
        held = [
            asyncio.create_task(client.get(path, params={"after_seq": last, "wait_s": 5}))
            for _ in range(2)
        ]
        assert not (await asyncio.wait(held, timeout=0.1))[0]  # sleep-ok: held, not answered
        await client.post("/v0/turns/turn-1/cancel")
        for read in await asyncio.gather(*held):
            assert read.json()["events"], "woken by the event, not by the end of the wait"
        end = stream_events(await stream)[-1].seq
        done = await client.get(path, params={"after_seq": end, "wait_s": 5})
    assert done.json() == {"events": [], "complete": True}


@pytest.mark.parametrize(
    "decision,result",
    [("allow", None), ("deny", None), ("result", {"external": "result"}), ("result", None)],
)
async def test_approval(
    harness: tuple[httpx.AsyncClient, FakeModelAdapter, Path],
    monkeypatch: pytest.MonkeyPatch,
    decision: str,
    result: object,
) -> None:
    client, _, home = harness
    body = turn("approval")
    body["tool_policy"] = {"write": "ask"}
    stream = asyncio.create_task(client.post("/v0/turns", json=body))
    async with asyncio.timeout(5):
        while True:
            response = (await client.get("/v0/sessions/session-1/events")).json()
            pending = [e for e in response["events"] if e["type"] == "requires_action"]
            if pending:
                break
            await asyncio.sleep(0.01)
    assert not (
        home / "sessions" / hashlib.sha256(b"session-1").hexdigest()[:32] / "work/result.txt"
    ).exists()
    body = {"action_id": pending[0]["data"]["action_id"], "decision": decision}
    if decision == "result":
        body["result"] = result
    assert (await client.post("/v0/turns/turn-1/actions", json=body)).status_code == 200
    events = stream_events(await stream)
    assert events[-1].data["outcome"] == "completed"
    assert (
        home / "sessions" / hashlib.sha256(b"session-1").hexdigest()[:32] / "work/result.txt"
    ).exists() == (decision == "allow" and result is None)
    tool_result = next(e for e in events if e.type == "tool_result")
    assert tool_result.data["is_error"] == (decision == "deny")
    if decision == "result":
        assert tool_result.data["output"] == result


@pytest.mark.parametrize("mode", ["error", "unmetered"])
async def test_failure_never_claims_completion(
    harness: tuple[httpx.AsyncClient, FakeModelAdapter, Path], mode: str
) -> None:
    client, _, _ = harness
    response = await client.post("/v0/turns", json=turn(mode))
    events = stream_events(response)
    assert events[-1].data["outcome"] == "errored"
    assert "secret provider message" not in response.text
    if mode == "unmetered":
        assert events[-1].data["error"]["kind"] == "usage_missing"
        unavailable = [
            event
            for event in events
            if event.type == "error" and event.data["kind"] == "usage_unavailable"
        ]
        assert len(unavailable) == 1
        assert unavailable[0].data["request_id"] == "req-1"


@pytest.mark.parametrize("sent", [None, 120])
async def test_restart_durability_and_no_rerun(tmp_path: Path, sent: int | None) -> None:
    journal = Journal(tmp_path)
    request = TurnRequest.model_validate(turn())
    assert journal.claim(request)
    journal.append(request, "status_running", {})
    started: dict[str, JsonValue] = {"request_id": "pending-request", "model": "gpt-6-luna"}
    if sent is not None:
        started["estimated_input_tokens"] = sent
    journal.append(request, "model_request_started", started)
    journal.save_history(request.session_id, [{"role": "user", "content": "persisted"}])
    journal.close()
    model = FakeModelAdapter()
    app = create_app(home=tmp_path, token="test", adapter=model)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": "Bearer test"},
        ) as client,
    ):
        events = stream_events(await client.post("/v0/turns", json=turn()))
        assert events[-1].data["outcome"] == "interrupted"
        assert model.calls == 0
        journal2 = Journal(tmp_path)
        assert journal2.history("session-1") == [{"role": "user", "content": "persisted"}]
        closed = [
            e
            for e in journal2.events("session-1")
            if e.type == "usage" or e.data.get("kind") == "usage_unavailable"
        ]
        journal2.close()
    # A request the restart cut is closed once, with its estimate when the start recorded one.
    assert closed[0].data["kind"] == "usage_unavailable"
    if sent is None:
        assert len(closed) == 1
    else:
        assert closed[0].data["estimate"] == {"input_tokens": 120, "output_tokens": 0}
        assert closed[1].data["estimated"] is True
        assert closed[1].data["input_tokens"] == 120


async def test_a_lookup_cut_by_a_stop_is_taken_up_again_at_start(tmp_path: Path) -> None:
    journal = Journal(tmp_path)
    request = TurnRequest.model_validate(turn())
    assert journal.claim(request)
    journal.append(request, "status_running", {})
    journal.append(
        request,
        "model_request_started",
        {"request_id": "cut", "model": "gpt-6-luna", "estimated_input_tokens": 50},
    )
    journal.append(request, "error", unavailable("cut", Usage(50, 0, 7, 0, generation_id="gen-1")))
    journal.append(request, "turn_ended", {"outcome": "interrupted"})
    journal.close()
    app = create_app(home=tmp_path, token="test", adapter=FakeModelAdapter())
    async with app.router.lifespan_context(app):
        await asyncio.gather(*lookups.values())
        journal2 = Journal(tmp_path)
        usage = [e for e in journal2.events("session-1") if e.type == "usage"]
        journal2.close()
        # A lookup still running never holds the worker busy, and a stop cancels it.
        lookups["slow"] = pending = asyncio.create_task(asyncio.Event().wait())
        assert not app.state.supervisor.busy()
    assert pending.cancelled()
    lookups.pop("slow", None)
    # No provider serves the model any more, so the recorded estimate is what is reported.
    assert [(e.data["output_tokens"], e.data["estimated"]) for e in usage] == [(7, True)]


RECORDED = Usage(50, 0, 9, 0, cost_usd="0.0002", generation_id="gen-1")


@pytest.fixture
def gateway(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, list[float] | None]]:
    """The pi loop on the gateway preset, whose lookup finds `RECORDED`: each ask's generation
    and the waits it was given."""
    monkeypatch.setenv("HARNESS_LOOP", "pi")
    monkeypatch.setenv("OPENROUTER_API_KEY", "k")
    asks: list[tuple[str, list[float] | None]] = []

    async def look_up(_p: object, _a: object, generation_id: str, delays=None) -> Usage:
        asks.append((generation_id, None if delays is None else list(delays)))
        return RECORDED

    monkeypatch.setattr(relay_module, "look_up", look_up)
    return asks


def usages(home: Path) -> list[tuple[int, bool]]:
    journal = Journal(home)
    try:
        found = [e.data for e in journal.events("session-1") if e.type == "usage"]
    finally:
        journal.close()
    return [
        (int(cast(int, each["output_tokens"])), each.get("estimated") is True) for each in found
    ]


async def test_a_restart_looks_up_a_request_whose_answer_named_its_generation(
    tmp_path: Path, gateway: list[tuple[str, list[float] | None]]
) -> None:
    journal = Journal(tmp_path)
    request = TurnRequest.model_validate(turn())
    assert journal.claim(request)
    journal.append(request, "status_running", {})
    started = {"request_id": "cut", "model": "openrouter/m", "estimated_input_tokens": 50}
    journal.append(request, "model_request_started", cast(dict[str, JsonValue], started))
    journal.name_generation(request, "cut", "gen-1")
    journal.close()
    app = create_app(home=tmp_path, token="test", adapter=FakeModelAdapter())
    async with app.router.lifespan_context(app):
        await asyncio.gather(*lookups.values())
    assert gateway == [("gen-1", None)]
    assert usages(tmp_path) == [(9, False)], "the record, never the estimate first"


async def test_a_restart_between_an_estimate_and_its_record_asks_on(
    tmp_path: Path, gateway: list[tuple[str, list[float] | None]]
) -> None:
    journal = Journal(tmp_path)
    request = TurnRequest.model_validate(turn())
    assert journal.claim(request)
    journal.append(request, "status_running", {})
    estimate = Usage(50, 0, 0, 0, generation_id="gen-1", estimated=True)
    journal.append(request, "model_request_started", {"request_id": "cut", "model": "openrouter/m"})
    journal.append(request, "error", unavailable("cut", estimate))
    journal.append(request, "usage", usage_record("cut", "openrouter/m", estimate))
    journal.append(request, "turn_ended", {"outcome": "interrupted"})
    journal.close()
    app = create_app(home=tmp_path, token="test", adapter=FakeModelAdapter())
    async with app.router.lifespan_context(app):
        assert not app.state.supervisor.busy(), "a request settling never holds the worker"
        await asyncio.gather(*settling.values())
    ((generation, delays),) = gateway
    assert generation == "gen-1" and delays is not None
    assert delays[0] == 0, "asked at once: the container may stop before the next mark"
    assert len(delays) == 1 + len(SETTLE_AT_S) and 0 < sum(delays) <= SETTLE_AT_S[-1]
    assert usages(tmp_path) == [(0, True), (9, False)]


async def test_invocation_json_accept_poll_cancel_and_validation(
    harness: tuple[httpx.AsyncClient, FakeModelAdapter, Path],
) -> None:
    client, model, _ = harness
    accepted = await client.post(
        "/invocations",
        headers={"Accept": "application/json"},
        json={"c3": {"method": "POST", "path": "/v0/turns", "query": {}, "body": turn("wait")}},
    )
    assert accepted.status_code == 202
    assert accepted.json() == {"accepted": True, "turn_id": "turn-1"}
    await asyncio.wait_for(model.started.wait(), 5)
    replay = await client.post(
        "/invocations",
        json={
            "c3": {
                "method": "GET",
                "path": "/v0/sessions/session-1/events",
                "query": {"after_seq": 0},
                "body": None,
            }
        },
    )
    assert replay.json()["complete"] is False
    assert any(e["type"] == "usage" for e in replay.json()["events"])
    cancelled = await client.post(
        "/invocations",
        json={"c3": {"method": "POST", "path": "/v0/turns/turn-1/cancel", "body": None}},
    )
    assert cancelled.json() == {"cancelled": True}
    final = (await client.get("/v0/sessions/session-1/events")).json()
    assert final["complete"] is True
    assert final["events"][-1]["data"]["outcome"] == "interrupted"
    for bad in [
        {"method": "GET", "path": "/v0/sessions/session-1/events", "query": {"after_seq": -1}},
        {"method": "GET", "path": "/v0/healthz", "body": {}},
        {"method": "GET", "path": "/v0/healthz", "query": {"unexpected": 1}},
        {"method": "POST", "path": "/v0/turns", "body": {"bad": True}},
    ]:
        assert (await client.post("/invocations", json={"c3": bad})).status_code == 422
    assert (
        await client.post("/invocations", json={"c3": {"method": "POST", "path": "/invocations"}})
    ).status_code == 404
    assert (await client.get("/readiness", headers={"Authorization": ""})).json() == {
        "ready": True,
        "busy": False,
    }


async def test_invocation_sse_and_direct_json_acceptance(
    harness: tuple[httpx.AsyncClient, FakeModelAdapter, Path],
) -> None:
    client, model, _ = harness
    events = stream_events(
        await client.post(
            "/invocations", json={"c3": {"method": "POST", "path": "/v0/turns", "body": turn()}}
        )
    )
    assert events[-1].data["outcome"] == "completed"
    response = await client.post("/v0/turns", headers={"Accept": "application/json"}, json=turn())
    assert response.status_code == 202
    assert model.calls == 1


async def test_deadline_interrupts_background_turn(
    harness: tuple[httpx.AsyncClient, FakeModelAdapter, Path],
) -> None:
    client, _, _ = harness
    body = turn("wait")
    body["limits"] = {"max_tool_calls": 1, "deadline_s": 0.05}
    response = await client.post("/v0/turns", json=body, headers={"Accept": "application/json"})
    assert response.status_code == 202
    async with asyncio.timeout(5):
        while True:
            replay = (await client.get("/v0/sessions/session-1/events")).json()
            if replay["complete"]:
                break
            await asyncio.sleep(0.01)
    assert replay["events"][-1]["data"]["outcome"] == "interrupted"


def test_gateway_mode_refuses_startup_even_with_platform_headers(tmp_path, monkeypatch):
    monkeypatch.setenv("HARNESS_AUTH_MODE", "foundry_gateway")
    monkeypatch.setenv("HARNESS_ALLOWED_CALLERS", "host-identity")
    for name in ("FOUNDRY_PROJECT_ENDPOINT", "FOUNDRY_AGENT_NAME", "FOUNDRY_AGENT_SESSION_ID"):
        monkeypatch.setenv(name, "platform-value")
    with pytest.raises(ValueError, match="disabled"):
        create_app(home=tmp_path, adapter=FakeModelAdapter())


def test_production_refuses_same_uid_tools(tmp_path, monkeypatch):
    from daimon_harness import service

    monkeypatch.delenv("HARNESS_TEST_MODE")
    monkeypatch.setattr(service, "can_switch_uid", lambda: False)
    with pytest.raises(RuntimeError, match="separate service and tool UIDs"):
        create_app(home=tmp_path, token="test", adapter=FakeModelAdapter())


def test_test_mode_requires_fake_adapter_and_refuses_credentials(tmp_path, monkeypatch):
    with pytest.raises(RuntimeError, match="fake adapter"):
        create_app(home=tmp_path, token="test")
    monkeypatch.setenv("AZURE_OPENAI_API_KEY", "synthetic-forbidden-value")
    with pytest.raises(RuntimeError, match="no configured credentials"):
        create_app(home=tmp_path, token="test", adapter=FakeModelAdapter())


async def test_single_session_binds_on_first_poll_and_rejects_other_turns(harness):
    client, model, _ = harness
    assert (await client.get("/v0/sessions/session-1/events")).status_code == 200
    assert (await client.get("/v0/sessions/other/events")).json() == {"detail": "session_bound"}
    request = turn()
    request["session_id"] = "other"
    rejected = await client.post("/v0/turns", json=request)
    assert rejected.status_code == 409
    assert rejected.json() == {"detail": "session_bound"}
    wrapped = await client.post(
        "/invocations",
        json={"c3": {"method": "GET", "path": "/v0/sessions/other/events"}},
    )
    assert wrapped.status_code == 409
    assert model.calls == 0
    assert (await client.post("/v0/turns", json=turn())).status_code == 200
    assert model.calls == 1


async def test_single_session_binding_survives_restart(tmp_path):
    for session_id, expected in (("first", 200), ("second", 409), ("first", 200)):
        app = create_app(home=tmp_path, token="test", adapter=FakeModelAdapter())
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://test",
                headers={"Authorization": "Bearer test"},
            ) as client,
        ):
            response = await client.get(f"/v0/sessions/{session_id}/events")
            assert response.status_code == expected
            if expected == 409:
                assert response.json() == {"detail": "session_bound"}


async def test_multi_session_fake_mode_accepts_two_sessions(tmp_path, monkeypatch):
    monkeypatch.setenv("HARNESS_SESSION_MODE", "multi")
    app = create_app(home=tmp_path, token="test", adapter=FakeModelAdapter())
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": "Bearer test"},
        ) as client,
    ):
        for name in ("first", "second"):
            request = turn(turn_id=name, key=name)
            request["session_id"] = name
            response = await client.post("/v0/turns", json=request)
            assert stream_events(response)[-1].data["outcome"] == "completed"
    # Unsafe multi-session state cannot later masquerade as a single sandbox.
    monkeypatch.setenv("HARNESS_SESSION_MODE", "single")
    with pytest.raises(RuntimeError, match="multi-session state"):
        create_app(home=tmp_path, token="test", adapter=FakeModelAdapter())


def models_client(*, failing: bool = False) -> httpx.AsyncClient:
    def answer(_request: httpx.Request) -> httpx.Response:
        if failing:
            return httpx.Response(500)
        return httpx.Response(200, json={"data": [{"id": "m1"}]})

    return httpx.AsyncClient(transport=httpx.MockTransport(answer))


async def test_models_are_served_and_providers_listed_only_with_a_provider(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with serve_harness(tmp_path / "none", FakeModelAdapter()) as (client, _, _):
        assert (await client.get("/v0/healthz")).json()["capabilities"] == [
            "command_limit",
            "deny_message",
            "events_wait",
            "file_parts",
            "keys_file",
            "open_events",
            "repositories",
            "search_tools",
            "workspace",
        ]
        assert (await client.get("/v0/models")).status_code == 404

    monkeypatch.setenv("OPENROUTER_API_KEY", "k")
    async with serve_harness(tmp_path / "other", FakeModelAdapter()) as (client, _, _):
        assert "providers" not in (await client.get("/v0/healthz")).json()["capabilities"], (
            "the agents_sdk loop cannot reach OpenRouter"
        )
        assert (await client.get("/v0/models")).status_code == 404

    monkeypatch.setenv("HARNESS_LOOP", "pi")
    async with serve_harness(tmp_path / "one", FakeModelAdapter(), models_client()) as (
        client,
        _,
        _,
    ):
        assert "providers" in (await client.get("/v0/healthz")).json()["capabilities"]
        listed = await client.get("/v0/models")
        assert [m["id"] for m in listed.json()["models"]] == ["openrouter/m1"]
        assert listed.json()["stale"] is False
        assert (await client.get("/v0/models", headers={"Authorization": "x"})).status_code == 401
        envelope = {"c3": {"method": "GET", "path": "/v0/models", "query": {}, "body": None}}
        assert (await client.post("/invocations", json=envelope)).json() == listed.json()


async def test_models_unavailable_when_nothing_was_ever_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OPENROUTER_API_KEY", "k")
    monkeypatch.setenv("HARNESS_LOOP", "pi")
    async with serve_harness(tmp_path, FakeModelAdapter(), models_client(failing=True)) as (
        client,
        _,
        _,
    ):
        response = await client.get("/v0/models")

    assert (response.status_code, response.json()["detail"]) == (503, "models_unavailable")


async def test_qualified_turn_ids_reach_azure_only_on_these_loops(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    file = tmp_path / "providers.toml"
    file.write_text(
        '[[provider]]\nid = "azure"\napi = "responses"\nbase_url = "http://azure.example/v1"\n'
        '[[provider]]\nid = "other"\napi = "responses"\nbase_url = "http://other.example/v1"\n'
    )
    monkeypatch.setenv("HARNESS_PROVIDERS_FILE", str(file))
    async with serve_harness(tmp_path / "home", FakeModelAdapter()) as (client, model, _):
        refused = [
            await client.post("/v0/turns", json={**turn(), "model": name})
            for name in ("other/m", "nowhere/m")
        ]
        accepted = await client.post("/v0/turns", json={**turn(), "model": "azure/gpt-x"})

        assert [r.status_code for r in refused] == [422, 422]
        assert {r.json()["detail"] for r in refused} == {"unknown_model"}
        assert {e.data.get("model") for e in stream_events(accepted) if e.type == "usage"} == {
            "azure/gpt-x"
        }, "events carry the id as requested"
        assert model.calls == 1


def test_capabilities_are_decided_per_loop_and_registry() -> None:
    """pi serves every provider and offers effort, search, steering and workers; the
    other loops reach Azure only. Every loop's Bash takes a turn's command limit."""
    both = ProviderRegistry({"azure": azure("http://a"), "openrouter": openrouter()}, None)
    only_openrouter = ProviderRegistry({"openrouter": openrouter()}, None)
    base = {"command_limit", "file_parts", "keys_file", "open_events", "repositories"}
    base |= {"deny_message", "events_wait", "search_tools", "workspace"}
    pi = base | {
        "cost_limit",
        "effort",
        "steer",
        "video",
        "web_search",
        "workers",
        "providers",
        "complete",
    }
    assert capabilities("pi", only_openrouter) == pi | {"hosts"}, "it takes chosen hosts"
    assert capabilities("pi", ProviderRegistry({}, None)) == pi - {"providers", "complete"}
    for loop in ("agents_sdk", "codex"):
        assert capabilities(loop, both) == base | {"providers", "complete"}
        assert capabilities(loop, only_openrouter) == base


def test_pi_loop_selects_the_pi_adapter_with_its_provider_keys(tmp_path: Path) -> None:
    served = ProviderRegistry({"openrouter": openrouter()}, None)
    adapter = loop_adapter("pi", served, {"OPENROUTER_API_KEY": "k"}, "pi", tmp_path)
    assert isinstance(adapter, PiModelAdapter)
    assert (adapter.registry, adapter.root) == (served, tmp_path / "pi")
    assert adapter.auth == {"openrouter": {"Authorization": "Bearer k"}}, "read at startup"


def test_codex_loop_refuses_an_image_without_the_codex_binary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("AZURE_OPENAI_API_KEY", "k")
    served = ProviderRegistry({}, None)
    missing = {"HARNESS_CODEX_BINARY": str(tmp_path / "no-codex")}
    with pytest.raises(RuntimeError, match="lacks"):
        loop_adapter("codex", served, missing, "pi", tmp_path)
    present = tmp_path / "codex"
    present.write_text("#!/bin/sh\n")
    present.chmod(0o755)
    adapter = loop_adapter("codex", served, {"HARNESS_CODEX_BINARY": str(present)}, "pi", tmp_path)
    assert isinstance(adapter, CodexModelAdapter)
