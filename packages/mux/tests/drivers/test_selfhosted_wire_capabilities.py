"""Additive wire fields: old bytes at defaults, negotiated capabilities, new event data."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest
from mux.contracts.ids import ResourceRef
from mux.drivers.selfhosted import normalize
from mux.drivers.selfhosted.wire import (
    CompleteRequest,
    CompleteResponse,
    Event,
    FilePart,
    ModelsResponse,
    SteerRequest,
    TurnRequest,
    required_capabilities,
)
from mux.errors import ProviderError
from pydantic import ValidationError

BASE = {
    "session_id": "s",
    "turn_id": "t",
    "idempotency_key": "k",
    "model": "gpt-6-luna",
    "instructions": "help",
    "input": [{"type": "text", "text": "hi"}],
    "mcp_servers": [],
    "skills": [],
    "limits": {"max_tool_calls": 5, "deadline_s": 60},
    "tool_policy": {"bash": "auto"},
}
FILE = {"type": "file", "media_type": "application/pdf", "filename": "a b.pdf", "data_b64": "AA=="}
FULL = {
    **BASE,
    "model": "fake/m",
    "input": [*BASE["input"], FILE],
    "limits": {**BASE["limits"], "max_cost_usd": "1.50", "command_s": 3600},
    "tool_policy": {"bash": "auto", "glob": "auto", "grep": "deny", "delegate": "ask"},
    "effort": "high",
    "repositories": [{"url": "https://git.example.com/o/n.git", "path": "o/n", "ref": "main"}],
    "secrets": {
        "keys_file": "A=1\n",
        "repository_tokens": {"https://git.example.com/o/n.git": "token"},
    },
    "web_search": True,
    "workers": {"max_parallel": 2},
    "open_events": True,
}


def event(kind: str, data: dict[str, object], **extra: object) -> Event:
    return Event.model_validate(
        {
            "seq": 1,
            "session_id": "s",
            "turn_id": "t",
            "at": "2026-10-20T00:00:00Z",
            "type": kind,
            "data": data,
            **extra,
        }
    )


def test_request_bytes_at_defaults_are_those_of_a_harness_without_the_additions() -> None:
    dumped = TurnRequest.model_validate(BASE).model_dump(mode="json")
    assert set(dumped) == {*BASE, "idempotency_key"} - set(), "no new key at its default"
    assert dumped["limits"] == BASE["limits"], "no cost or command limit key"


def test_full_request_round_trips_and_needs_every_request_capability() -> None:
    request = TurnRequest.model_validate(FULL)
    assert TurnRequest.model_validate_json(request.model_dump_json()) == request
    assert required_capabilities(request) == {
        "providers",
        "file_parts",
        "cost_limit",
        "command_limit",
        "search_tools",
        "workers",
        "effort",
        "repositories",
        "keys_file",
        "web_search",
        "open_events",
    }
    assert "token" not in repr(request), "secrets stay out of tracebacks and logs"


@pytest.mark.parametrize(
    "change,needed",
    [
        ({}, set()),
        ({"model": "gpt-6-luna"}, set()),
        ({"model": "p/m"}, {"providers"}),
        ({"effort": "low"}, {"effort"}),
        ({"tool_policy": {"glob": "deny"}}, {"search_tools"}),
        ({"tool_policy": {"delegate": "auto"}}, {"workers"}),
        ({"open_events": True}, {"open_events"}),
        ({"secrets": {"keys_file": "A=1"}}, {"keys_file"}),
        ({"limits": {**BASE["limits"], "max_cost_usd": "0"}}, {"cost_limit"}),
        ({"limits": {**BASE["limits"], "command_s": 0.5}}, {"command_limit"}),
    ],
)
def test_capabilities_a_request_needs(change: dict[str, object], needed: set[str]) -> None:
    assert required_capabilities(TurnRequest.model_validate({**BASE, **change})) == needed


def test_steer_and_complete_requests_name_their_capabilities() -> None:
    steer = SteerRequest.model_validate({"input_id": "i-1", "input": [FILE]})
    assert required_capabilities(steer) == {"steer", "file_parts"}
    complete = CompleteRequest.model_validate(
        {"request_id": "r", "model": "p/m", "prompt": "hi", "max_tokens": 5, "effort": "low"}
    )
    assert required_capabilities(complete) == {"complete", "providers", "effort"}
    assert required_capabilities(complete.model_copy(update={"effort": "none", "model": "m"})) == {
        "complete"
    }


@pytest.mark.parametrize(
    "change",
    [
        {"repositories": [{"url": "http://git.example.com/o/n", "path": "n"}]},
        {"repositories": [{"url": "https://u:p@git.example.com/o/n", "path": "n"}]},
        {"repositories": [{"url": "https://git.example.com/o/..", "path": "n"}]},
        {"repositories": [{"url": "https://git.example.com/o/n", "path": "../n"}]},
        {"repositories": [{"url": "https://git.example.com/o/n", "path": "/n"}]},
        {"repositories": [{"url": "https://git.example.com/o/n", "path": "n", "ref": "-x"}]},
        {"secrets": {"repository_tokens": {"https://git.example.com/o/n": "t"}}},
        {"limits": {**BASE["limits"], "max_cost_usd": "-1"}},
        {"limits": {**BASE["limits"], "max_cost_usd": "NaN"}},
        {"limits": {**BASE["limits"], "command_s": 0}},
        {"limits": {**BASE["limits"], "command_s": "inf"}},
        {"workers": {"max_parallel": 9}},
        {"effort": "max"},
        {"input": [{**FILE, "filename": ".hidden"}]},
        {"input": [{**FILE, "filename": "a/b"}]},
        {"secrets": {"keys_file": "x" * (64 * 1024 + 1)}},
    ],
)
def test_invalid_additions_are_rejected(change: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        TurnRequest.model_validate({**BASE, **change})


def test_file_part_decodes_strictly_and_is_bounded() -> None:
    assert FilePart.model_validate(FILE).decoded() == b"\x00"
    with pytest.raises(ValueError, match="base64"):
        FilePart.model_validate({**FILE, "data_b64": "not base64!"}).decoded()
    with pytest.raises(ValidationError):
        FilePart.model_validate({**FILE, "data_b64": "A" * (43 * 1024 * 1024)})
    big = {**FILE, "data_b64": "A" * (30 * 1024 * 1024)}  # 22.5 MiB decoded each
    with pytest.raises(ValidationError, match="64 MiB"):
        SteerRequest.model_validate({"input_id": "i", "input": [big, big, big]})


def test_usage_and_turn_ended_additions_round_trip_and_old_data_still_reads() -> None:
    old = {
        "request_id": "r",
        "model": "p/m",
        "input_tokens": 5,
        "cached_input_tokens": 0,
        "output_tokens": 2,
        "reasoning_tokens": 1,
    }
    assert event("usage", old).typed_data().model_dump()["cost_usd"] is None
    new = {
        **old,
        "cache_write_tokens": 3,
        "web_searches": 2,
        "cost_usd": "0.000012",
        "upstream_provider": "Acme",
        "generation_id": "gen-1",
    }
    # A harness marks an estimated request; one that says nothing reported its usage.
    assert event("usage", new).typed_data().model_dump() == {**old, **new, "estimated": False}
    with pytest.raises(ValidationError):
        event("usage", {**old, "cost_usd": "free"})
    ended = event("turn_ended", {"outcome": "interrupted", "reason": "budget"})
    assert ended.typed_data().model_dump()["undelivered_inputs"] == []
    with_inputs = event("turn_ended", {"outcome": "interrupted", "undelivered_inputs": ["a"]})
    assert with_inputs.typed_data().model_dump()["undelivered_inputs"] == ["a"]


def test_envelope_thread_id_and_open_events() -> None:
    plain = event("status_running", {})
    assert "thread_id" not in plain.model_dump_json(), "event bytes are unchanged without a thread"
    started = event(
        "thread_started",
        {"thread_id": "w1", "parent_thread_id": None, "title": "helper"},
        thread_id="w1",
    )
    assert Event.model_validate_json(started.model_dump_json()) == started
    assert started.thread_id == "w1"
    assert event("user_input", {"input_id": "i"}).typed_data().model_dump() == {"input_id": "i"}
    assert event("thread_ended", {"thread_id": "w1", "outcome": "completed"}).type == "thread_ended"
    unknown = event("from_the_future", {"anything": 1})
    assert unknown.type == "from_the_future", "an unknown type reads instead of failing"


def test_values_a_newer_harness_adds_read_as_a_known_one() -> None:
    """One new value must not fail its page of events, and so every later read of the
    session, nor the whole model list."""
    ended = event("turn_ended", {"outcome": "handed_off"})
    payload = normalize.normalize(ended, SESSION).payload
    assert (payload["outcome"], payload["native_reason"]) == ("errored", "handed_off")
    thread = event("thread_ended", {"thread_id": "w1", "outcome": "paused"})
    assert thread.typed_data().model_dump()["outcome"] == "errored"
    tool = {"call_id": "c", "name": "n", "input": {}, "executor": "worker"}
    assert event("tool_use", tool).typed_data().model_dump()["executor"] == "agent"
    action = {"action_id": "a", "kind": "form", "call_id": "c", "name": "n", "input": {}}
    assert event("requires_action", action).typed_data().model_dump()["kind"] == (
        "tool_confirmation"
    )
    gap = event("history_gap", {"from_seq": 1, "to_seq": 2, "reason": "compacted"})
    assert normalize.normalize(gap, SESSION).type == "session.history_gap"
    assert CompleteResponse.model_validate({"request_id": "r", "state": "new"}).state == "running"


def test_models_and_complete_round_trip() -> None:
    raw = {
        "models": [
            {
                "id": "p/m",
                "provider": "p",
                "name": "M",
                "context_window": 1000,
                "input": ["text", "image"],
                "supports": ["tools", "future_flag"],
                "price": {
                    "input": "1.25",
                    "output": "10",
                    "web_search": "0.01",
                    "long_context": {
                        "above_input_tokens": 200000,
                        "input_multiplier": "2",
                        "output_multiplier": "1.5",
                    },
                    "source": "reported",
                    "as_of": "2026-10-20T00:00:00Z",
                    "future": 1,
                },
            }
        ],
        "fetched_at": "2026-10-20T00:00:00Z",
        "stale": False,
    }
    models = ModelsResponse.model_validate(raw)
    assert ModelsResponse.model_validate_json(models.model_dump_json()) == models
    price = models.models[0].price
    assert price is not None and price.long_context is not None
    assert price.long_context.above_input_tokens == 200000
    for bad in ("0.5", "-2", "x"):
        broken = {
            **raw["models"][0]["price"],
            "long_context": {  # type: ignore[index]
                "above_input_tokens": 1,
                "input_multiplier": bad,
                "output_multiplier": "1",
            },
        }
        read = ModelsResponse.model_validate(
            {**raw, "models": [{**raw["models"][0], "price": broken}]}  # type: ignore[dict-item]
        )
        assert read.models[0].price is None, "an unreadable price offers that model alone no price"
    unknown = {**raw["models"][0]["price"], "source": "estimated"}  # type: ignore[dict-item]
    read = ModelsResponse.model_validate(
        {**raw, "models": [{**raw["models"][0], "price": unknown}]}
    )
    assert read.models[0].price is None, "a new price source fails only its own model"
    done = CompleteResponse.model_validate({"request_id": "r", "state": "lost"})
    assert done.usage is None and done.text == ""
    with pytest.raises(ValidationError):
        CompleteRequest.model_validate(
            {"request_id": "r", "model": "m", "prompt": "p", "max_tokens": 0}
        )


SESSION = ResourceRef(
    id="s", kind="session", provider="selfhosted", account_scope_id="a", tenant_id="t"
)


def test_usage_reaches_the_observation_with_reported_cost() -> None:
    raw = event(
        "usage",
        {
            "request_id": "r",
            "model": "p/m",
            "input_tokens": 10,
            "cached_input_tokens": 4,
            "output_tokens": 2,
            "reasoning_tokens": 0,
            "cache_write_tokens": 3,
            "web_searches": 2,
            "cost_usd": "0.000012",
            "upstream_provider": "Acme",
        },
        thread_id="w1",
    )
    observation = normalize.usage(raw, SESSION)
    assert observation.reported_cost_usd == Decimal("0.000012")
    assert (observation.input_cache_write_tokens, observation.web_searches) == (3, 2)
    assert observation.thread_id == "w1"
    assert observation.native_meter["upstream_provider"] == "Acme"
    assert normalize.normalize(raw, SESSION).thread_id == "w1"
    free = event(
        "usage",
        {**raw.data, "cost_usd": "0", "cache_write_tokens": None, "web_searches": 0},
    )
    unreported = normalize.usage(
        event("usage", {k: v for k, v in raw.data.items() if k != "cost_usd"}), SESSION
    )
    assert normalize.usage(free, SESSION).reported_cost_usd == 0
    assert unreported.reported_cost_usd is None
    assert "reported_cost_usd" not in unreported.model_dump(mode="json"), "old observation bytes"
    estimate = normalize.usage(event("usage", {**raw.data, "estimated": True}), SESSION)
    assert (estimate.estimated, estimate.reported_cost_usd) == (True, None)
    assert estimate.revision < observation.revision, "the exact report replaces the estimate"
    assert "estimated" not in observation.model_dump(mode="json"), "old observation bytes"
    too_many = event("usage", {**raw.data, "cache_write_tokens": 11})
    with pytest.raises(ProviderError):
        normalize.usage(too_many, SESSION)


def test_turn_end_reason_and_open_types_reach_the_mux_event() -> None:
    ended = normalize.normalize(
        event("turn_ended", {"outcome": "interrupted", "reason": "budget"}), SESSION
    )
    assert ended.payload["native_reason"] == "budget"
    opened = normalize.normalize(event("user_input", {"input_id": "i"}), SESSION)
    assert opened.type == "user.message", "a delivered steer reads as other drivers emit it"
    assert opened.payload == {"input_id": "i", "content": [], "mode": "steer"}
    data = {"thread_id": "w1", "parent_thread_id": None, "title": "t"}
    worker = normalize.normalize(event("thread_started", data, thread_id="w1"), SESSION)
    assert (worker.type, worker.thread_id) == ("agent.thread.started", "w1"), "a subagent thread"
    assert worker.payload == data
    ended = event("thread_ended", {"thread_id": "w1", "outcome": "errored"})
    assert normalize.normalize(ended, SESSION).type == "agent.thread.ended"
    future = normalize.normalize(event("from_the_future", {}), SESSION)
    assert future.type == "native.selfhosted.from_the_future"
    assert datetime.now(UTC) >= opened.observed_at


def test_a_pending_approval_is_cleared_only_by_its_own_threads_call() -> None:
    """Providers number calls per process, so the reply and its workers share call ids."""
    from mux.drivers.selfhosted.events import SelfHostedEvents

    def ask(seq: int, action: str, thread: str | None) -> Event:
        data = {"action_id": action, "kind": "tool_confirmation", "call_id": "tool_0_write"}
        data |= {"name": "write", "input": {}}
        return event("requires_action", data, seq=seq, thread_id=thread)

    result = {"call_id": "tool_0_write", "output": "ok", "is_error": False}
    raw = [ask(1, "main", None), ask(2, "one", "w1"), ask(3, "two", "w2")]
    raw.append(event("tool_result", result, seq=4, thread_id="w1"))
    events = [normalize.normalize(value, SESSION) for value in raw]
    pending = SelfHostedEvents.projection(SESSION, events, False).required_actions
    assert [(a.id, a.payload.get("thread_id")) for a in pending] == [("main", None), ("two", "w2")]


def test_call_and_thread_ids_are_escaped_so_a_threads_call_has_one_name() -> None:
    use = {"call_id": "w1/a%b", "name": "write", "input": {}, "executor": "agent"}
    main = normalize.normalize(event("tool_use", use), SESSION)
    worker = normalize.normalize(event("tool_use", use, thread_id="x/y"), SESSION)
    assert main.payload["call_id"] == "w1%2Fa%25b" and main.thread_id is None
    assert worker.thread_id == "x%2Fy"
