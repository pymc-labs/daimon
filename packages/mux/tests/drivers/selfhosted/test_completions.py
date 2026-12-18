"""Side calls over `POST /v0/complete`: refused unless listed, one new request id per call."""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Any

import httpx
import pytest
from mux.contracts.ids import Scope
from mux.drivers.selfhosted import SelfHostedCompletions, completions, wire
from mux.drivers.selfhosted.transport import DirectTransport
from mux.errors import ProviderError, UnsupportedCapability

SCOPE = Scope.legacy_host_authorized(call_site="test")


class Harness:
    def __init__(
        self,
        capabilities: list[str],
        state: str = "completed",
        cut: str = "",
        running: int = 0,
        text: str = "Hi",
    ) -> None:
        self.capabilities, self.state, self.text = capabilities, state, text
        self.health_reads, self.requests = 0, list[dict[str, Any]]()
        # `cut` drops the send "before" or "after" the harness took it; the first `running`
        # reads of a call's state find it still running.
        self.cut, self.running, self.answers = cut, running, dict[str, dict[str, Any]]()

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v0/healthz":
            self.health_reads += 1
            health = {"protocol": wire.PROTOCOL, "version": "t", "capabilities": self.capabilities}
            return httpx.Response(200, json=health)
        if request.method == "GET":
            call = request.url.path.removeprefix("/v0/complete/")
            if call not in self.answers:
                return httpx.Response(404, json={"detail": "unknown_request"})
            if self.running:
                self.running -= 1
                return httpx.Response(200, json={"request_id": call, "state": "running"})
            return httpx.Response(200, json=self.answers[call])
        assert request.url.path == "/v0/complete"
        if self.cut == "before":
            raise httpx.ConnectError("unreachable")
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
            "text": "" if lost else self.text,
        }
        self.answers[body["request_id"]] = answer | ({} if lost else {"usage": usage})
        if self.cut == "after":
            raise httpx.ReadTimeout("the answer never came back")
        if self.running:
            return httpx.Response(200, json={"request_id": body["request_id"], "state": "running"})
        return httpx.Response(200, json=self.answers[body["request_id"]])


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


async def test_a_call_that_failed_after_it_was_sent_is_billed_with_no_text() -> None:
    """The harness answers such a call `completed` with no text and the usage it spent."""
    (result,) = await _calls(Harness(["complete", "providers"], text=""))
    assert result.text == ""
    assert (result.usage.request_id, result.usage.cost_usd) == ("gen-1", Decimal("0.0012"))
    assert (result.usage.input_tokens, result.usage.output_tokens) == (50, 7)


@pytest.fixture
def quick_follow_up(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(completions, "POLL_SECONDS", (0.001, 0.001))


@pytest.mark.usefixtures("quick_follow_up")
@pytest.mark.parametrize(("cut", "running"), [("after", 0), ("after", 2), ("", 2)])
async def test_a_call_cut_off_or_still_running_is_read_back_and_billed(
    cut: str, running: int
) -> None:
    harness = Harness(["complete", "providers"], cut=cut, running=running)
    (result,) = await _calls(harness)
    assert (result.text, result.usage.request_id) == ("Hi", "gen-1"), "the paid call is billed"
    assert len(harness.requests) == 1, "the call is read back, never sent again"


@pytest.mark.usefixtures("quick_follow_up")
async def test_a_send_the_harness_never_took_keeps_its_own_error() -> None:
    with pytest.raises(ProviderError) as raised:
        await _calls(Harness(["complete", "providers"], cut="before"))
    assert (raised.value.category, raised.value.retryable) == ("transient_network", True)


@pytest.mark.usefixtures("quick_follow_up")
async def test_a_call_that_never_ends_is_not_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(completions, "FOLLOW_UP_SECONDS", 0.01)
    with pytest.raises(ProviderError) as raised:
        await _calls(Harness(["complete", "providers"], cut="after", running=10**6))
    assert (raised.value.native_code, raised.value.retryable) == ("complete_running", False)


async def test_an_effort_the_harness_does_not_take_is_dropped_as_on_a_turn() -> None:
    sent = []
    for listed in (["complete", "providers"], ["complete", "providers", "effort"]):
        harness = Harness(listed)
        async with httpx.AsyncClient(transport=httpx.MockTransport(harness.handle)) as client:
            calls = SelfHostedCompletions(DirectTransport(client, base_url="https://h", token="t"))
            await calls.complete(SCOPE, "m/x", "sys", "hi", 64, effort="high")
        sent.append(harness.requests[0]["effort"])
    assert sent == ["none", "high"]
