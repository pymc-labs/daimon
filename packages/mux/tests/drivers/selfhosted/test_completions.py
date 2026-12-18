"""Side calls over `POST /v0/complete`: refused unless listed, one new request id per call."""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Any

import httpx
import pytest
from mux.contracts.ids import Scope
from mux.drivers.selfhosted import SelfHostedCompletions, wire
from mux.drivers.selfhosted.transport import DirectTransport
from mux.errors import ProviderError, UnsupportedCapability

SCOPE = Scope.legacy_host_authorized(call_site="test")


class Harness:
    def __init__(self, capabilities: list[str], state: str = "completed") -> None:
        self.capabilities, self.state = capabilities, state
        self.health_reads, self.requests = 0, list[dict[str, Any]]()

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v0/healthz":
            self.health_reads += 1
            health = {"protocol": wire.PROTOCOL, "version": "t", "capabilities": self.capabilities}
            return httpx.Response(200, json=health)
        assert request.url.path == "/v0/complete"
        body = json.loads(request.content)
        self.requests.append(body)
        usage = {
            "request_id": f"gen-{len(self.requests)}",
            "model": body["model"],
            "input_tokens": 100,
            "cached_input_tokens": 30,
            "cache_write_tokens": 20,
            "output_tokens": 7,
            "reasoning_tokens": 0,
            "cost_usd": "0.0012",
        }
        lost = self.state == "lost"
        answer = {
            "request_id": body["request_id"],
            "state": self.state,
            "text": "" if lost else "Hi",
        }
        return httpx.Response(200, json=answer | ({} if lost else {"usage": usage}))


async def _calls(harness: Harness, n: int = 1) -> list[Any]:
    async with httpx.AsyncClient(transport=httpx.MockTransport(harness.handle)) as client:
        completions = SelfHostedCompletions(
            DirectTransport(client, base_url="https://h", token="t")
        )
        return [await completions.complete(SCOPE, "m/x", "sys", "hi", 64) for _ in range(n)]


async def test_a_harness_without_complete_is_refused_before_any_call() -> None:
    harness = Harness(["providers"])
    with pytest.raises(UnsupportedCapability):
        await _calls(harness)
    assert harness.requests == []


async def test_each_call_is_a_new_request_with_its_usage_split_into_subsets() -> None:
    harness = Harness(["complete", "providers"])
    first, second = await _calls(harness, 2)
    assert harness.health_reads == 1, "the capability list is read once per client"
    ids = {r["request_id"] for r in harness.requests}
    assert len(ids) == 2, "a retry is a new request, never a replay of the last id"
    assert harness.requests[0]["effort"] == "none"
    usage = first.usage
    assert (usage.input_tokens, usage.cache_read_input_tokens) == (50, 30)
    assert (usage.cache_write_input_tokens, usage.output_tokens) == (20, 7)
    assert (usage.cost_usd, usage.request_id) == (Decimal("0.0012"), "gen-1")
    assert second.usage.request_id == "gen-2"


async def test_a_lost_call_is_an_error_with_nothing_to_bill() -> None:
    with pytest.raises(ProviderError) as raised:
        await _calls(Harness(["complete", "providers"], state="lost"))
    assert raised.value.native_code == "complete_lost"
