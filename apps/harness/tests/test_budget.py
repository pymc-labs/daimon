"""The cost limit and why a turn was interrupted (`turn_ended.reason`)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from daimon_harness.budget import spent, usage_cost
from daimon_harness.journal import Journal
from daimon_harness.relay import failed_ending
from daimon_harness.runtime import TurnContext, thread_emit
from daimon_harness.service import create_app
from mux.drivers.selfhosted.wire import ModelPrice, TurnRequest
from pydantic import JsonValue

from .conftest import turn
from .test_service import stream_events

PROVIDERS = """
[[provider]]
id = "rep"
api = "chat_completions"
base_url = "http://127.0.0.1:9/v1"
key_env = "REP_KEY"
price = "reported"
[[provider.model]]
id = "m"
[[provider]]
id = "tab"
api = "chat_completions"
base_url = "http://127.0.0.1:9/v1"
key_env = "REP_KEY"
[[provider.model]]
id = "m"
price = { input = "10", output = "0", as_of = "2026-12-01" }
[[provider.model]]
id = "unpriced"
"""


class Spender:
    """A loop that makes one model request per entry of `costs`: a reported cost, or None to
    leave the price to the harness (100k input tokens). `worker` puts the first on thread w1."""

    def __init__(self, costs: list[str | None], *, worker: bool = False) -> None:
        self.costs, self.worker, self.started, self.calls = costs, worker, 0, 0

    async def run(self, context: TurnContext, history: list[JsonValue]) -> list[JsonValue]:
        self.calls += 1
        if context.request.input[0].type == "text" and context.request.input[0].text == "wait":
            await asyncio.Event().wait()
        for index, cost in enumerate(self.costs):
            emit = thread_emit(context.emit, "w1") if self.worker and index == 0 else context.emit
            request_id = f"req-{index}"
            await emit("model_request_started", {"request_id": request_id, "model": "m"})
            self.started += 1
            usage: dict[str, JsonValue] = {
                "request_id": request_id,
                "model": "m",
                "input_tokens": 100_000,
                "cached_input_tokens": 0,
                "output_tokens": 0,
                "reasoning_tokens": 0,
            }
            if cost is not None:
                usage["cost_usd"] = cost
            await emit("usage", usage)
        return history


@asynccontextmanager
async def serving(
    home: Path, monkeypatch: pytest.MonkeyPatch, model: object
) -> AsyncIterator[httpx.AsyncClient]:
    providers = home.parent / "providers.toml"
    providers.write_text(PROVIDERS)
    for name, value in (("HARNESS_PROVIDERS_FILE", str(providers)), ("HARNESS_LOOP", "pi")):
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("REP_KEY", "key-value-5d1e8b4a")
    app = create_app(home=home, token="test", adapter=model)  # type: ignore[arg-type]
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": "Bearer test"},
        ) as client,
    ):
        yield client


def limited(limit: str | None, model: str = "rep/m", **limits: object) -> dict[str, object]:
    body = turn()
    body["model"] = model
    body["limits"] = {
        "max_tool_calls": 3,
        "deadline_s": 30,
        **limits,
        **({} if limit is None else {"max_cost_usd": limit}),
    }
    return body


async def run(client: httpx.AsyncClient, body: dict[str, object]) -> list:
    return stream_events(await client.post("/v0/turns", json=body))


def ended(events: list) -> dict[str, JsonValue]:
    (end,) = [event.data for event in events if event.type == "turn_ended"]
    return end


def requests(events: list) -> int:
    return sum(event.type == "model_request_started" for event in events)


@pytest.mark.parametrize(
    ("limit", "costs", "worker", "made", "stopped"),
    [
        ("1", ["0.4", "0.6", "0.1"], False, 2, True),  # at the limit: the third never starts
        ("1", ["0.4", "0.5", "0.1"], False, 3, False),  # under it
        (None, ["5", "5", "5"], False, 3, False),  # no limit
        ("1", ["0.4", "0.6", "0.1"], True, 2, True),  # a worker's spend counts
        ("0", ["0.1"], False, 0, True),  # a limit of zero allows nothing
        ("1.5", [None, None, None], False, 2, True),  # priced from the listed price ($1 each)
    ],
)
async def test_a_turn_never_starts_a_request_at_its_limit(
    tmp_path, monkeypatch, limit, costs, worker, made, stopped
):
    model = Spender(costs, worker=worker)
    name = "tab/m" if costs[0] is None else "rep/m"
    async with serving(tmp_path / "home", monkeypatch, model) as client:
        events = await run(client, limited(limit, name))
    end = ended(events)
    assert (requests(events), model.started) == (made, made)
    assert sum(event.type == "usage" for event in events) == made, "one usage each"
    assert not [event for event in events if event.type == "error"], "a stop is not a failure"
    if stopped:
        assert end == {"outcome": "interrupted", "reason": "budget"}
    else:
        assert end == {"outcome": "completed"}


async def test_the_limit_is_kept_after_a_restart_and_by_a_replay(tmp_path, monkeypatch):
    model = Spender(["0.6", "0.6", "0.6"])
    body = limited("1")
    async with serving(tmp_path / "home", monkeypatch, model) as client:
        first = await run(client, body)
        raised = await client.post("/v0/turns", json=limited("100"))
    assert raised.status_code == 409, "a replay cannot raise the limit"
    again = Spender(["0.6"])
    async with serving(tmp_path / "home", monkeypatch, again) as client:
        replayed = await run(client, body)
        raised = await client.post("/v0/turns", json=limited("100"))
    assert again.calls == 0 and raised.status_code == 409
    assert ended(replayed) == ended(first) == {"outcome": "interrupted", "reason": "budget"}
    request = TurnRequest.model_validate(body)
    journal = Journal(tmp_path / "home")
    assert sum(Decimal(str(u["cost_usd"])) for u in journal.usages(request)) == Decimal("1.2")
    journal.close()


async def test_a_restart_ends_a_turn_with_its_reason(tmp_path, monkeypatch):
    request = TurnRequest.model_validate(limited("1"))
    journal = Journal(tmp_path / "home")
    assert journal.claim(request)
    journal.append(request, "model_request_started", {"request_id": "r", "model": "m"})
    journal.close()
    model = Spender(["0.1"])
    async with serving(tmp_path / "home", monkeypatch, model) as client:
        events = await run(client, limited("1"))
    assert model.calls == 0
    assert ended(events)["reason"] == "restart"


async def test_deadline_and_cancel_say_why(tmp_path, monkeypatch):
    model = Spender([])
    async with serving(tmp_path / "home", monkeypatch, model) as client:
        late = limited(None, deadline_s=0.3)
        late["input"] = [{"type": "text", "text": "wait"}]
        deadline = ended(await run(client, late))
        slow = {**limited(None, "rep/m"), "turn_id": "turn-2", "idempotency_key": "key-2"}
        slow["input"] = [{"type": "text", "text": "wait"}]
        submitted = await client.post(
            "/v0/turns", json=slow, headers={"Accept": "application/json"}
        )
        assert submitted.status_code == 202, "a long job is submitted and left running"
        await asyncio.sleep(0.2)
        assert (await client.post("/v0/turns/turn-2/cancel")).json() == {"cancelled": True}
        cancelled = ended(stream_events(await client.post("/v0/turns", json=slow)))
    assert deadline == {"outcome": "interrupted", "reason": "deadline"}
    assert cancelled == {"outcome": "interrupted", "reason": "cancelled"}


async def test_a_limit_nothing_can_measure_is_refused(tmp_path, monkeypatch):
    async with serving(tmp_path / "home", monkeypatch, Spender([])) as client:
        unpriced = await client.post("/v0/turns", json=limited("1", "tab/unpriced"))
        reported = await client.post("/v0/turns", json=limited("1", "rep/other"))
    assert (unpriced.status_code, unpriced.json()["detail"]) == (422, "unpriced_model")
    assert reported.status_code == 200, "a reported cost measures it"


async def test_a_reported_cost_that_never_comes_stops_the_turn(tmp_path, monkeypatch):
    model = Spender([None, None])
    async with serving(tmp_path / "home", monkeypatch, model) as client:
        events = await run(client, limited("1", "rep/other"))
    assert model.started == 1, "nothing measures the first, so no second starts"
    assert ended(events) == {"outcome": "interrupted", "reason": "budget"}


class Ending:
    """A loop whose first request ends as `first` (`relay.failed_ending`), then one costed."""

    def __init__(self, first: str) -> None:
        self.first, self.started = first, 0

    async def run(self, context: TurnContext, history: list[JsonValue]) -> list[JsonValue]:
        sent = httpx.Request("POST", "http://127.0.0.1:9/v1/chat/completions")
        failure = {
            "refused": httpx.HTTPStatusError("429", request=sent, response=httpx.Response(429)),
            "cut": httpx.ReadTimeout("cut", request=sent),
        }[self.first]
        started: dict[str, JsonValue] = {
            "request_id": "req-0",
            "model": "m",
            "estimated_input_tokens": 1000,
        }
        await context.emit("model_request_started", started)
        self.started += 1
        for kind, data in failed_ending(started, failure, "cut"):
            await context.emit(kind, data)
        await context.emit("model_request_started", {"request_id": "req-1", "model": "m"})
        self.started += 1
        usage = {"input_tokens": 1, "cached_input_tokens": 0, "output_tokens": 1}
        await context.emit(
            "usage",
            {
                "request_id": "req-1",
                "model": "m",
                **usage,
                "reasoning_tokens": 0,
                "cost_usd": "0.1",
            },
        )
        return history


@pytest.mark.parametrize(("first", "made"), [("cut", 1), ("refused", 2)])
async def test_an_estimate_stops_an_unpriced_cost_limited_turn_and_a_refusal_does_not(
    tmp_path, monkeypatch, first, made
):
    model = Ending(first)
    async with serving(tmp_path / "home", monkeypatch, model) as client:
        events = await run(client, limited("1", "rep/other"))
    assert model.started == made, "nothing measures an estimate, so no request follows it"
    stopped = {"outcome": "interrupted", "reason": "budget"}
    assert ended(events) == (stopped if made == 1 else {"outcome": "completed"})


async def test_cost_limit_is_listed_for_pi_only(tmp_path, monkeypatch, harness):
    async with serving(tmp_path / "home", monkeypatch, Spender([])) as client:
        pi = (await client.get("/v0/healthz")).json()["capabilities"]
    plain_client, _, _ = harness
    plain = (await plain_client.get("/v0/healthz")).json()["capabilities"]
    refused = await plain_client.post("/v0/turns", json=limited("1", "gpt-6-luna"))
    assert "cost_limit" in pi and "cost_limit" not in plain
    assert (refused.status_code, refused.json()["detail"]) == (422, "unsupported_capability")


def test_prices_from_the_table():
    price = ModelPrice.model_validate(
        {
            "input": "10",
            "output": "20",
            "cache_read": "1",
            "web_search": "0.01",
            "request": "0.5",
            "long_context": {
                "above_input_tokens": 200_000,
                "input_multiplier": "2",
                "output_multiplier": "1.5",
            },
            "source": "table",
            "as_of": "2026-12-01T00:00:00Z",
        }
    )
    usage: dict[str, JsonValue] = {
        "input_tokens": 100_000,
        "cached_input_tokens": 50_000,
        "output_tokens": 10_000,
        "web_searches": 2,
    }
    # 50k at 10 + 50k cached at 1 + 10k out at 20 per M, two searches, one request fee.
    assert usage_cost(usage, price) == Decimal("0.5") + Decimal("0.05") + Decimal("0.2") + Decimal(
        "0.02"
    ) + Decimal("0.5")
    assert usage_cost({**usage, "cost_usd": "0.07"}, price) == Decimal("0.07"), "reported wins"
    assert usage_cost(usage, None) == 0
    assert usage_cost({**usage, "input_tokens": 300_000}, price) > usage_cost(usage, price) * 2
    free_reads = price.model_copy(update={"cache_read": "0", "long_context": None})
    assert usage_cost(usage, free_reads) == Decimal("1.22"), (
        "a listed 0 is free, not the input rate"
    )


def test_a_request_not_yet_measured_is_held_at_the_dearest_measured(tmp_path: Path) -> None:
    journal = Journal(tmp_path)
    request = TurnRequest.model_validate(turn())
    assert journal.claim(request)
    for request_id in ("a", "b", "c", "d"):
        journal.append(request, "model_request_started", {"request_id": request_id, "model": "m"})
    for request_id, cost in (("a", "0.01"), ("b", "0.03")):
        counts = dict.fromkeys(
            ("input_tokens", "cached_input_tokens", "output_tokens", "reasoning_tokens"), 1
        )
        journal.append(
            request, "usage", {"request_id": request_id, "model": "m", "cost_usd": cost} | counts
        )
    unmeasured = journal.unmeasured(request)
    # Two measured (0.04) and two running, each held at the dearest (0.03).
    assert spent(journal.usages(request), None, unmeasured) == Decimal("0.10")
    assert spent([], None, unmeasured) == 0, "nothing measured holds nothing"
    journal.close()
