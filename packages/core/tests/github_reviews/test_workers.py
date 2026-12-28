"""What the worker sends and records, with the provider's shared stand-in."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Mapping
from contextlib import suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from daimon.core.config import AnthropicSettings, DatabaseSettings, Settings
from daimon.core.github_reviews import workers
from daimon.core.github_reviews.client import RepoFile, pack
from daimon.core.github_reviews.workers import PACKAGE_SITES, NeonWorker, NotStarted, Order
from daimon.core.pricing import provider_price_on
from daimon.core.stores.github_asks import Step
from daimon.testing.eventually import eventually
from daimon.testing.factories import make_tenant
from daimon.testing.hang_limit import hang_limit
from daimon.testing.stopped_clock import stopped_clock
from mux.contracts.completions import CompletionResult, CompletionUsage
from mux.errors import ProviderError
from mux.testing.drivers.gemini.fake import FakeCompletions, FakeTransport
from pydantic import JsonValue, PostgresDsn, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

type Sessions = async_sessionmaker[AsyncSession]


async def _hang[T](action: Awaitable[T], what: str) -> T:
    async with hang_limit(what):
        return await action


SETTINGS = Settings(
    database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
    anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
)
FILES = pack([RepoFile("repo/a.py", b"1")])


async def order(sm: Sessions, *, files: bytes | None = FILES, max_usd: str = "5") -> Order:
    async with sm.begin() as db:
        tenant = await make_tenant(db)
    return Order(
        ask_id=uuid.uuid4(),
        tenant_id=tenant.id,
        step="review",
        prompt="Review it.",
        files=files,
        max_usd=Decimal(max_usd),
        deadline=datetime.now(UTC) + timedelta(minutes=5),
        stop=asyncio.Event(),
    )


async def ledger(sm: Sessions) -> list[tuple[str, Decimal]]:
    async with sm() as db:
        rows = await db.execute(text("SELECT reason, delta_usd FROM tenant_ledger"))
        return [(row.reason, row.delta_usd) for row in rows]


def run(status: str, **more: Any) -> dict[str, Any]:
    return {"id": "run-1", "status": status, **more}


def terminal_cancel(google: FakeTransport) -> None:
    """Script a provider that reports a terminal status after accepting cancel."""
    original = google.cancel

    async def cancel(run_id: str) -> dict[str, JsonValue]:
        google.saved[run_id] = run("cancelled", usage=USAGE)
        return await original(run_id)

    google.cancel = cancel  # type: ignore[method-assign]


def test_worker_keeps_only_inputs_it_reads() -> None:
    assert "sm" not in NeonWorker.__dataclass_fields__
    assert "settings" not in NeonWorker.__dataclass_fields__


async def test_unknown_create_keeps_sandbox_for_grace(committing_sessionmaker: Sessions) -> None:
    class LostAnswer(FakeTransport):
        async def create(self, request: Mapping[str, JsonValue]) -> dict[str, JsonValue]:
            self.requests.append(request)
            raise TimeoutError("create answer lost")

    google = LostAnswer()
    with pytest.raises(TimeoutError):
        await NeonWorker(google, poll_s=0.001).run(await order(committing_sessionmaker))
    assert "environment-1" in google.environment_files
    assert not google.deleted_environments


# The counts are synthetic; their names and places are observed (probes/manual).
USAGE: dict[str, JsonValue] = {
    "total_input_tokens": 100_000,
    "total_cached_tokens": 60_000,
    "total_output_tokens": 2_000,
}
SAID = [{"type": "model_output", "content": [{"type": "text", "text": "Because."}]}]


@pytest.mark.parametrize("step", ["review", "answer"])
async def test_a_run_answers_and_reports_its_cost_for_settlement(
    committing_sessionmaker: Sessions, step: Step
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress")]
    google.reads["run-1"] = [
        run("in_progress"),
        run("completed", usage={**USAGE, "total_thought_tokens": 1_000}, steps=SAID),
    ]
    answer = await NeonWorker(google, poll_s=0.01).run(replace(await order(sm), step=step))
    assert (answer.outcome, answer.text) == ("done", "Because."), "the last message is the answer"
    # 40,000 new at $3, 60,000 cached at $0.15 and 3,000 out at $15, per million.
    assert answer.cost.cost_usd == Decimal("0.174"), "thinking is output, cached input is cheaper"
    assert await ledger(sm) == [], "the runner settles the reported cost with the ask"
    assert google.environments["environment-1"]["network"] == {
        "allowlist": [{"domain": site} for site in PACKAGE_SITES]
    }, "package sites only"
    assert google.deleted_environments == ["environment-1"], "the copy of the code is deleted"


async def attached(google: FakeTransport) -> None:
    """Until the worker reads the run's stream."""

    async def has_stream() -> bool:
        return "run-1" in google.attached

    assert await eventually(has_stream)


@pytest.mark.parametrize(
    ("max_usd", "stop", "outcome"), [("0.10", False, "over_budget"), ("5", True, "stopped")]
)
async def test_neon_is_cancelled_with_its_stream_closed(
    committing_sessionmaker: Sessions, max_usd: str, stop: bool, outcome: str
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress")]
    terminal_cancel(google)
    google.held_streams.add("run-1")
    google.streams["run-1"] = [{"event_id": "1", "interaction": {"usage": USAGE}}]
    given = await order(sm, max_usd=max_usd)
    work = asyncio.create_task(NeonWorker(google, poll_s=0.01).run(given))
    if stop:
        await attached(google)
        assert not work.done(), "it runs until it is stopped"
        given.stop.set()
    answer = await _hang(work, "test_neon_is_cancelled_with_its_stream_closed")
    assert answer.outcome == outcome, "the run ends early and says why"
    assert google.cancelled == ["run-1"], "Google was told once, with no stream attached"
    assert answer.cost.cost_usd == Decimal("0.159"), (
        "a sampled stop can exceed $0.10 by $0.059 before the next usage event"
    )


async def test_plain_read_stops_a_run_when_its_stream_has_no_usage(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress", usage=USAGE)]
    terminal_cancel(google)
    google.held_streams.add("run-1")
    worker = NeonWorker(google, poll_s=0.01, usage_gap_s=0.01)
    answer = await _hang(
        worker.run(await order(sm, max_usd="0.10")),
        "test_plain_read_stops_a_run_when_its_stream_has_no_usage",
    )
    assert answer.outcome == "over_budget" and google.cancelled == ["run-1"]
    agent_config = google.requests[0]["agent_config"]
    assert isinstance(agent_config, dict) and agent_config["max_total_tokens"] == 33333


async def test_a_completed_run_over_the_limit_is_reported_as_over_budget(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress")]
    google.reads["run-1"] = [run("completed", usage=USAGE, steps=SAID)]
    answer = await NeonWorker(google, poll_s=0.01).run(await order(sm, max_usd="0.10"))
    assert answer.outcome == "over_budget"


async def test_provider_budget_status_is_an_over_budget_result(
    committing_sessionmaker: Sessions,
) -> None:
    google = FakeTransport()
    google.responses = [run("budget_exceeded", usage=USAGE)]
    answer = await NeonWorker(google, poll_s=0.001).run(await order(committing_sessionmaker))
    assert answer.outcome == "over_budget"
    assert answer.cost.cost_usd == Decimal("0.159")


async def test_provider_budget_status_confirms_cancel(
    committing_sessionmaker: Sessions,
) -> None:
    google = FakeTransport()
    google.responses = [run("in_progress")]
    google.reads["run-1"] = [run("budget_exceeded", usage=USAGE)]
    given = await order(committing_sessionmaker)
    given.stop.set()
    answer = await NeonWorker(google, poll_s=0.001).run(given)
    assert answer.outcome == "stopped" and google.cancelled == ["run-1"]
    assert google.deleted_environments == ["environment-1"]


async def test_provider_budget_status_allows_cleanup() -> None:
    google = FakeTransport()
    google.saved["run-1"] = run("budget_exceeded", usage=USAGE)
    google.environment_files["environment-1"] = {}
    assert await NeonWorker(google, poll_s=0.001).clear("environment-1", "run-1")
    assert not google.cancelled
    assert google.deleted_environments == ["environment-1"]


async def test_a_neon_run_survives_its_worker_for_reattachment(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress")]
    google.held_streams.add("run-1")
    work = asyncio.create_task(NeonWorker(google, poll_s=0.01).run(await order(sm)))
    await attached(google)
    work.cancel()
    await _hang(asyncio.wait({work}), "cancelled worker")
    assert work.cancelled() and not google.cancelled, "the provider run stays available"
    assert not google.deleted_environments, "its environment stays until the resumed run ends"


async def test_a_neon_worker_reattaches_without_creating_a_second_run(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    google.reads["run-1"] = [
        run("in_progress"),
        run("completed", usage=USAGE, steps=SAID),
    ]
    answer = await NeonWorker(google, poll_s=0.01).resume(await order(sm), "environment-1", "run-1")
    assert (answer.outcome, answer.text, answer.cost.native_id) == ("done", "Because.", "run-1")
    assert not google.requests, "the existing provider run supplied the answer"


@pytest.mark.parametrize("past_deadline", [False, True])
async def test_resumed_completed_run_keeps_its_result_across_deadline(
    committing_sessionmaker: Sessions, past_deadline: bool
) -> None:
    google = FakeTransport()
    google.saved["run-1"] = run("completed", usage=USAGE, steps=SAID)
    google.environment_files["environment-1"] = {}
    given = await order(committing_sessionmaker)
    given = replace(
        given,
        deadline=datetime.now(UTC) + timedelta(seconds=-1 if past_deadline else 60),
    )
    with stopped_clock() as clock:
        task = asyncio.create_task(
            NeonWorker(google, poll_s=0.005).resume(given, "environment-1", "run-1")
        )
        for _ in range(10):
            await clock.advance(0.01)
            if task.done():
                break
        answer = await clock.finish(task)
    assert (answer.outcome, answer.text) == ("done", "Because.")
    assert not google.cancelled and not google.requests


async def test_a_retryable_first_resume_read_keeps_the_live_run(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    google.reads["run-1"] = [
        ProviderError("overloaded", retryable=True),
        run("completed", usage=USAGE, steps=SAID),
    ]
    answer = await NeonWorker(google, poll_s=0.01).resume(await order(sm), "environment-1", "run-1")
    assert answer.confirmed == "completed" and answer.outcome == "done"
    assert not google.cancelled and not google.requests


async def test_a_timed_out_first_resume_read_keeps_the_live_run(
    committing_sessionmaker: Sessions,
) -> None:
    class TimedOut(FakeTransport):
        async def get(self, interaction_id: str) -> dict[str, Any]:
            if not self.read_requests:
                self.read_requests.append(interaction_id)
                raise TimeoutError
            return await super().get(interaction_id)

    google = TimedOut()
    google.saved["run-1"] = run("completed", usage=USAGE, steps=SAID)
    answer = await NeonWorker(google, poll_s=0.01).resume(
        await order(committing_sessionmaker), "environment-1", "run-1"
    )
    assert answer.confirmed == "completed" and answer.outcome == "done"
    assert not google.cancelled


async def test_a_retryable_followup_read_recovers_the_completed_run(
    committing_sessionmaker: Sessions,
) -> None:
    google = FakeTransport()
    google.reads["run-1"] = [
        run("in_progress"),
        ProviderError("overloaded", retryable=True),
        run("completed", usage=USAGE, steps=SAID),
    ]
    answer = await NeonWorker(google, poll_s=0.01).resume(
        await order(committing_sessionmaker), "environment-1", "run-1"
    )
    assert answer.confirmed == "completed" and answer.outcome == "done"
    assert not google.cancelled


async def test_unreadable_cost_deadline_survives_failed_resume_status(
    committing_sessionmaker: Sessions,
) -> None:
    google = FakeTransport()
    google.reads["run-1"] = [ProviderError("overloaded", retryable=True)] * 4
    google.saved["run-1"] = run("in_progress")
    terminal_cancel(google)
    given = replace(
        await order(committing_sessionmaker),
        last_usage_at=datetime.now(UTC) - timedelta(seconds=1),
    )
    worker = NeonWorker(google, poll_s=0.01, usage_gap_s=0.01, unreadable_s=0.02)
    answer = await _hang(
        worker.resume(given, "environment-1", "run-1"),
        "test_unreadable_cost_deadline_survives_failed_resume_status",
    )
    assert answer.outcome == "over_budget" and "run-1" in google.cancelled


async def test_saved_cost_stops_a_resumed_run_without_a_new_read(
    committing_sessionmaker: Sessions,
) -> None:
    google = FakeTransport()
    google.saved["run-1"] = run("in_progress")
    google.reads["run-1"] = [
        run("in_progress"),
        run("completed", usage=USAGE, steps=SAID),
    ]
    terminal_cancel(google)
    given = replace(await order(committing_sessionmaker, max_usd="0.01"), last_usage=dict(USAGE))
    answer = await _hang(
        NeonWorker(google, poll_s=0.01, usage_gap_s=0.01, unreadable_s=0.1).resume(
            given, "environment-1", "run-1"
        ),
        "saved cost stops resumed run",
    )
    assert answer.outcome == "over_budget" and "run-1" in google.cancelled
    assert answer.cost.cost_usd > given.max_usd and not answer.cost.cost_estimated


async def test_unreadable_stop_delivers_a_completed_run_under_limit(
    committing_sessionmaker: Sessions,
) -> None:
    google = FakeTransport()
    google.reads["run-1"] = [ProviderError("overloaded", retryable=True)]
    google.saved["run-1"] = run("completed", usage=USAGE, steps=SAID)
    given = replace(
        await order(committing_sessionmaker),
        last_usage_at=datetime.now(UTC) - timedelta(seconds=1),
    )
    answer = await _hang(
        NeonWorker(google, poll_s=0.01, usage_gap_s=0.01, unreadable_s=0.02).resume(
            given, "environment-1", "run-1"
        ),
        "unreadable stop completed run",
    )
    assert answer.outcome == "done" and answer.text == "Because."


async def test_unchanged_usage_on_resume_keeps_the_existing_cost_deadline(
    committing_sessionmaker: Sessions,
) -> None:
    google = FakeTransport()
    google.saved["run-1"] = run("in_progress", usage=USAGE)
    terminal_cancel(google)
    observed: list[str] = []

    async def usage_seen(run_id: str, _at: datetime, _usage: Mapping[str, JsonValue]) -> None:
        observed.append(run_id)

    given = replace(
        await order(committing_sessionmaker),
        last_usage_at=datetime.now(UTC) - timedelta(seconds=1),
        last_usage=dict(USAGE),
        usage_seen=usage_seen,
    )
    worker = NeonWorker(google, poll_s=0.01, usage_gap_s=0.01, unreadable_s=0.02)
    answer = await _hang(
        worker.resume(given, "environment-1", "run-1"),
        "test_unchanged_usage_on_resume_keeps_the_existing_cost_deadline",
    )
    assert answer.outcome == "over_budget" and "run-1" in google.cancelled
    assert observed == [], "the same usage is not a new cost reading"


async def test_usage_observation_waits_for_the_saved_run_id(
    committing_sessionmaker: Sessions,
) -> None:
    google = FakeTransport()
    google.responses = [run("in_progress")]
    google.streams["run-1"] = [{"event_id": "1", "usage": USAGE}]
    google.held_streams.add("run-1")
    release = asyncio.Event()
    seen = asyncio.Event()

    async def holds(_environment: str, run_id: str | None) -> None:
        if run_id is not None:
            await release.wait()

    async def usage_seen(_run_id: str, _at: datetime, _usage: Mapping[str, JsonValue]) -> None:
        seen.set()

    given = replace(await order(committing_sessionmaker), holds=holds, usage_seen=usage_seen)
    work = asyncio.create_task(NeonWorker(google, poll_s=0.01).run(given))
    try:
        await attached(google)
        assert not seen.is_set(), "usage cannot be recorded before its run identifier"
        release.set()
        await _hang(seen.wait(), "usage after run id save")
    finally:
        work.cancel()
        await asyncio.gather(work, return_exceptions=True)


async def test_a_gone_provider_run_is_estimated_without_starting_another(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    answer = await NeonWorker(google, poll_s=0.01).resume(await order(sm), "environment-1", "gone")
    assert (answer.outcome, answer.cost.cost_usd, answer.cost.cost_estimated) == (
        "failed",
        Decimal(5),
        True,
    )
    assert not google.requests


async def test_unreadable_usage_cancels_a_run_before_its_time_limit(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress")]
    terminal_cancel(google)
    given = replace(
        await order(sm),
        deadline=datetime.now(UTC) + timedelta(milliseconds=200),
    )
    worker = NeonWorker(google, poll_s=0.01)
    worker.usage_gap_s = 0.01
    worker.unreadable_s = 0.02
    answer = await _hang(
        worker.run(given), "test_unreadable_usage_cancels_a_run_before_its_time_limit"
    )
    assert answer.outcome == "over_budget" and google.cancelled == ["run-1"]


async def test_outsider_text_uses_plain_model_with_no_agent_or_sandbox(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    plain = FakeCompletions(
        [
            CompletionResult(
                text='{"summary":"Read it.","findings":[]}',
                usage=CompletionUsage(input_tokens=100, output_tokens=20),
            )
        ]
    )
    plain.release = asyncio.Event()
    given = await order(sm, files=None)
    work = asyncio.create_task(NeonWorker(google, completions=plain, poll_s=0.01).run(given))
    await _hang(
        plain.entered.wait(), "test_outsider_text_uses_plain_model_with_no_agent_or_sandbox"
    )
    assert not google.environments and not google.requests and not google.uploads
    plain.release.set()
    answer = await _hang(work, "test_outsider_text_uses_plain_model_with_no_agent_or_sandbox")
    assert not google.environments and not google.requests and not google.uploads
    assert len(plain.calls) == 1
    scope, model, system, prompt, max_tokens, effort = plain.calls[0]
    assert scope.tenant_id == str(given.tenant_id)
    assert model == workers.MODEL and system == "" and prompt == given.prompt
    assert max_tokens > 0 and effort is None
    assert answer.outcome == "done" and answer.text.startswith('{"summary"')
    assert answer.cost.cost_usd > 0 and answer.cost.cost_usd < given.max_usd


async def test_each_plain_call_has_its_own_cost_identity(committing_sessionmaker: Sessions) -> None:
    given = await order(committing_sessionmaker, files=None)
    plain = FakeCompletions(
        [CompletionResult(text="ok", usage=CompletionUsage(input_tokens=10, output_tokens=2))] * 2
    )
    worker = NeonWorker(FakeTransport(), plain)
    first = await worker.run(given)
    second = await worker.run(given)
    assert first.cost.native_id != second.cost.native_id


async def test_plain_prompt_over_its_limit_is_not_dispatched(
    committing_sessionmaker: Sessions,
) -> None:
    plain = FakeCompletions([])
    given = replace(
        await order(committing_sessionmaker, files=None, max_usd="0.10"),
        prompt="x" * 100_000,
    )
    answer = await NeonWorker(FakeTransport(), plain).run(given)
    assert answer.outcome == "over_budget" and answer.cost.cost_usd == 0
    assert plain.calls == []


async def test_plain_output_cap_uses_only_the_budget_left_after_input(
    committing_sessionmaker: Sessions,
) -> None:
    plain = FakeCompletions(
        [CompletionResult(text="okay", usage=CompletionUsage(input_tokens=10, output_tokens=1))]
    )
    given = await order(committing_sessionmaker, files=None, max_usd="0.10")
    answer = await NeonWorker(FakeTransport(), plain).run(given)
    price = provider_price_on(workers.MODEL, datetime.now(UTC).date())
    assert price is not None and given.prompt is not None
    input_cost = Decimal(len(given.prompt.encode("utf-8"))) * price.input / 1_000_000
    expected = int((given.max_usd - input_cost) * 1_000_000 / price.output)
    assert plain.calls[0][4] == expected
    assert answer.outcome == "done"


@pytest.mark.parametrize("reason", ["stop", "deadline"])
async def test_plain_call_already_ended_returns_a_free_answer(
    committing_sessionmaker: Sessions, reason: str
) -> None:
    given = await order(committing_sessionmaker, files=None)
    if reason == "stop":
        given.stop.set()
    else:
        given = replace(given, deadline=datetime.now(UTC) - timedelta(seconds=1))
    plain = FakeCompletions([])
    answer = await NeonWorker(FakeTransport(), plain).run(given)
    assert answer.outcome == ("stopped" if reason == "stop" else "timed_out")
    assert answer.cost.cost_usd == 0 and not answer.cost.cost_estimated
    assert plain.calls == []


async def test_cancelling_plain_worker_cancels_the_provider_call(
    committing_sessionmaker: Sessions,
) -> None:
    given = await order(committing_sessionmaker, files=None)
    plain = FakeCompletions(
        [CompletionResult(text="late", usage=CompletionUsage(input_tokens=10, output_tokens=1))]
    )
    plain.release = asyncio.Event()
    work = asyncio.create_task(NeonWorker(FakeTransport(), plain).run(given))
    await _hang(plain.entered.wait(), "test_cancelling_plain_worker_cancels_the_provider_call")
    work.cancel()
    with pytest.raises(asyncio.CancelledError):
        await work
    plain.release.set()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert len(plain.results) == 1, "the provider call did not keep running"


async def test_plain_call_uses_the_ask_deadline_instead_of_control_timeout(
    committing_sessionmaker: Sessions, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(workers, "PROVIDER_CALL_TIMEOUT_S", 0.01)
    given = replace(
        await order(committing_sessionmaker, files=None),
        deadline=datetime.now(UTC) + timedelta(seconds=1),
    )
    plain = FakeCompletions(
        [CompletionResult(text="okay", usage=CompletionUsage(input_tokens=10, output_tokens=1))]
    )
    plain.release = asyncio.Event()
    work = asyncio.create_task(NeonWorker(FakeTransport(), plain).run(given))
    await _hang(
        plain.entered.wait(), "test_plain_call_uses_the_ask_deadline_instead_of_control_timeout"
    )
    with stopped_clock() as clock:
        await clock.advance(0.03)
    plain.release.set()
    answer = await _hang(work, "test_plain_call_uses_the_ask_deadline_instead_of_control_timeout")
    assert answer.outcome == "done" and answer.text == "okay"


@pytest.mark.parametrize("reason", ["stop", "deadline"])
async def test_plain_model_call_stops_with_its_reserve_and_no_sandbox(
    committing_sessionmaker: Sessions, reason: str
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    plain = FakeCompletions(
        [CompletionResult(text="late", usage=CompletionUsage(input_tokens=10, output_tokens=1))]
    )
    plain.release = asyncio.Event()
    given = await order(sm, files=None)
    if reason == "deadline":
        given = replace(given, deadline=datetime.now(UTC) + timedelta(milliseconds=40))
    work = asyncio.create_task(NeonWorker(google, plain).run(given))
    await _hang(plain.entered.wait(), "test_plain_model_call_stops_with_its_reserve_and_no_sandbox")
    if reason == "stop":
        given.stop.set()
    answer = await _hang(work, "test_plain_model_call_stops_with_its_reserve_and_no_sandbox")
    assert answer.outcome == ("stopped" if reason == "stop" else "timed_out")
    assert answer.cost.cost_usd == given.max_usd and answer.cost.cost_estimated
    assert not google.environments and not google.requests


@pytest.mark.parametrize(
    ("usage", "refused", "outcome"),
    [
        (CompletionUsage(input_tokens=2_000_000, output_tokens=1_000_000), False, "over_budget"),
        (CompletionUsage(input_tokens=100, output_tokens=10), True, "failed"),
        (CompletionUsage(input_tokens=0, output_tokens=0), False, "done"),
    ],
)
async def test_plain_result_obeys_limit_and_accounts_for_missing_usage(
    committing_sessionmaker: Sessions,
    usage: CompletionUsage,
    refused: bool,
    outcome: str,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    plain = FakeCompletions([CompletionResult(text="answer", usage=usage, refused=refused)])
    given = await order(sm, files=None)
    answer = await NeonWorker(google, plain).run(given)
    assert answer.outcome == outcome
    assert answer.cost.cost_usd >= 0
    if not any((usage.input_tokens, usage.output_tokens, usage.cache_read_input_tokens)):
        assert answer.cost.cost_usd == given.max_usd and answer.cost.cost_estimated


@pytest.mark.parametrize(
    ("at", "error", "later"),
    [
        ("upload", ProviderError("overloaded", retryable=True), True),
        ("upload", ProviderError("invalid_request", retryable=False), False),
        ("create", ProviderError("rate_limited", retryable=True), True),
        (
            "create",
            ProviderError(
                "overloaded",
                retryable=True,
                native_error_code="http_503",
                native_param="error_body",
            ),
            True,
        ),
    ],
)
async def test_a_run_google_refuses_before_the_model_starts_is_free(
    committing_sessionmaker: Sessions, at: str, error: ProviderError, later: bool
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    if at == "upload":
        google.upload_errors = [error]
    else:
        google.responses = [error]
    with pytest.raises(NotStarted) as raised:
        await NeonWorker(google).run(await order(sm))
    assert raised.value.later is later, "a busy provider is tried again"
    assert await ledger(sm) == [], "no model ran, nothing is charged"
    assert google.deleted_environments == ["environment-1"], "the sandbox is deleted"


async def test_a_start_google_may_have_taken_is_not_free(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [ProviderError("transient_network", retryable=True)]
    with pytest.raises(ProviderError):
        await NeonWorker(google).run(await order(sm))
    assert google.deleted_environments == [], "the unknown run may still be using the sandbox"


@pytest.mark.parametrize(
    ("error", "uncertain"),
    [
        (ProviderError("invalid_request", retryable=False, native_error_code="http_400"), False),
        (ProviderError("rate_limited", retryable=True, native_error_code="http_429"), False),
        (
            ProviderError(
                "overloaded",
                retryable=True,
                native_error_code="http_503",
                native_param="error_body",
            ),
            False,
        ),
        (ProviderError("overloaded", retryable=True, native_error_code="http_503"), True),
        (ProviderError("upstream", retryable=True, native_error_code="http_500"), True),
        (ProviderError("transient_network", retryable=True), True),
        (ProviderError("transient_network", retryable=True, native_code="connect_failed"), False),
    ],
)
def test_create_refusal_vs_uncertain_outcome(error: ProviderError, uncertain: bool) -> None:
    assert workers.create_may_have_started(error) is uncertain


async def test_create_boundary_is_after_upload_and_before_provider_create(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    calls: list[str] = []

    async def async_create() -> None:
        calls.append("create")

    google.upload_errors = [ProviderError("overloaded", retryable=True)]
    with pytest.raises(NotStarted):
        await NeonWorker(google).run(replace(await order(sm), creating=async_create))
    assert calls == []
    google.upload_errors = []
    google.responses = [ProviderError("transient_network", retryable=True)]
    with pytest.raises(ProviderError):
        await NeonWorker(google).run(replace(await order(sm), creating=async_create))
    assert calls == ["create"]


async def test_a_stop_gets_through_while_google_answers_no_reads(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress")]
    google.reads["run-1"] = [
        ProviderError("overloaded", retryable=True),
        run("cancelled", usage=USAGE),
    ]
    given = await order(sm)
    given.stop.set()
    work = NeonWorker(google, poll_s=0.01).run(given)
    answer = await _hang(work, "test_a_stop_gets_through_while_google_answers_no_reads")
    assert (answer.outcome, google.cancelled) == ("stopped", ["run-1"]), "it is cancelled at once"


@pytest.mark.parametrize("reason", ["stop", "deadline", "budget"])
async def test_stalled_provider_read_does_not_block_limits(
    committing_sessionmaker: Sessions, monkeypatch: pytest.MonkeyPatch, reason: str
) -> None:
    monkeypatch.setattr(workers, "PROVIDER_CALL_TIMEOUT_S", 0.2, raising=False)
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress")]
    terminal_cancel(google)
    if reason == "budget":
        google.held_streams.add("run-1")
        google.streams["run-1"] = [{"event_id": "1", "interaction": {"usage": USAGE}}]
    entered = asyncio.Event()
    release = asyncio.Event()
    original_get = google.get

    async def stalled_get(run_id: str) -> dict[str, JsonValue]:
        entered.set()
        if not google.cancelled:
            await release.wait()
        return await original_get(run_id)

    google.get = stalled_get  # type: ignore[method-assign]
    given = await order(sm, max_usd="0.10" if reason == "budget" else "5")
    if reason == "deadline":
        given = replace(given, deadline=datetime.now(UTC) + timedelta(milliseconds=40))
    work = asyncio.create_task(NeonWorker(google, poll_s=0.01).run(given))
    try:
        await _hang(entered.wait(), "test_stalled_provider_read_does_not_block_limits")
        if reason == "stop":
            given.stop.set()
        answer = await _hang(work, "test_stalled_provider_read_does_not_block_limits")
        assert (
            answer.outcome
            == {"stop": "stopped", "deadline": "timed_out", "budget": "over_budget"}[reason]
        )
        assert google.cancelled == ["run-1"]
    finally:
        release.set()
        if not work.done():
            work.cancel()
            await asyncio.gather(work, return_exceptions=True)


async def test_unconfirmed_cancel_keeps_resources_for_cleanup(
    committing_sessionmaker: Sessions, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(workers, "PROVIDER_CALL_TIMEOUT_S", 0.02)
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress")]
    release = asyncio.Event()

    async def stalled_cancel(_run_id: str) -> dict[str, JsonValue]:
        await release.wait()
        return run("cancelled")

    google.cancel = stalled_cancel  # type: ignore[method-assign]
    given = await order(sm)
    given.stop.set()
    worker = NeonWorker(google, poll_s=0.005)
    with pytest.raises(workers.CancellationUnconfirmed):
        await _hang(worker.run(given), "test_unconfirmed_cancel_keeps_resources_for_cleanup")
    assert google.deleted_environments == []
    assert not await _hang(
        worker.clear("environment-1", "run-1"),
        "test_unconfirmed_cancel_keeps_resources_for_cleanup",
    )
    assert google.deleted_environments == []
    release.set()


async def test_accepted_cancel_with_running_read_keeps_run_and_sandbox(
    committing_sessionmaker: Sessions,
) -> None:
    given = await order(committing_sessionmaker)
    given.stop.set()
    google = FakeTransport()
    google.responses = [run("in_progress")]
    with pytest.raises(workers.CancellationUnconfirmed):
        await NeonWorker(google, poll_s=0.001).run(given)
    assert google.cancelled == ["run-1"], "Google accepted one cancel request"
    assert google.deleted_environments == []
    assert "environment-1" in google.environment_files


@pytest.mark.parametrize("failure", ["timeout", "provider"])
async def test_unconfirmed_cancel_uses_one_attempt_set_and_keeps_sandbox(
    committing_sessionmaker: Sessions, failure: str
) -> None:
    given = await order(committing_sessionmaker)
    given.stop.set()
    google = FakeTransport()
    google.responses = [run("in_progress")]
    attempts = 0

    async def refused(_run_id: str) -> dict[str, JsonValue]:
        nonlocal attempts
        attempts += 1
        if failure == "timeout":
            raise TimeoutError
        raise ProviderError("overloaded", retryable=True)

    google.cancel = refused  # type: ignore[method-assign]
    with pytest.raises(workers.CancellationUnconfirmed):
        await NeonWorker(google, poll_s=0.001).run(given)
    assert attempts == (1 if failure == "timeout" else 6)
    assert google.deleted_environments == []


@pytest.mark.parametrize("stage", ["create_environment", "upload_archive", "create"])
async def test_provider_create_calls_have_a_short_bound(
    committing_sessionmaker: Sessions, monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    monkeypatch.setattr(workers, "PROVIDER_CALL_TIMEOUT_S", 0.02)
    sm, google = committing_sessionmaker, FakeTransport()
    release = asyncio.Event()

    async def stalled(*_args: object, **_kwargs: object) -> object:
        await release.wait()
        raise AssertionError("the provider was released after the bound")

    setattr(google, stage, stalled)
    try:
        with pytest.raises(TimeoutError):
            await _hang(
                NeonWorker(google, poll_s=0.005).run(await order(sm)),
                "test_provider_create_calls_have_a_short_bound",
            )
    finally:
        release.set()
    assert google.deleted_environments == (["environment-1"] if stage == "upload_archive" else [])


async def test_stalled_stream_open_is_bounded_while_plain_reads_finish(
    committing_sessionmaker: Sessions, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(workers, "PROVIDER_CALL_TIMEOUT_S", 0.02)
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress")]
    google.reads["run-1"] = [run("in_progress"), run("completed", usage=USAGE, steps=SAID)]
    release = asyncio.Event()

    async def stalled_stream(*_args: object, **_kwargs: object) -> object:
        await release.wait()
        raise AssertionError("the stream was released after the bound")

    google.open_stream = stalled_stream  # type: ignore[method-assign]
    try:
        answer = await _hang(
            NeonWorker(google, poll_s=0.01).run(await order(sm)),
            "test_stalled_stream_open_is_bounded_while_plain_reads_finish",
        )
    finally:
        release.set()
    assert answer.outcome == "done" and answer.text == "Because."


@pytest.mark.parametrize(
    ("status", "cancelled"), [("in_progress", ["run-1"]), ("completed", list[str]())]
)
async def test_what_a_dead_process_left_is_cleared_by_its_ids(
    committing_sessionmaker: Sessions, status: str, cancelled: list[str]
) -> None:
    sm, google, held = committing_sessionmaker, FakeTransport(), list[tuple[str, str | None]]()
    google.responses = [run(status, usage=USAGE)]

    async def holds(environment: str, run_id: str | None) -> None:
        held.append((environment, run_id))
        if run_id is not None:
            raise asyncio.CancelledError  # the last thing the process did

    worker = NeonWorker(google, poll_s=0.01)
    with pytest.raises(asyncio.CancelledError):
        await worker.run(replace(await order(sm), holds=holds))
    assert held == [("environment-1", None), ("environment-1", "run-1")], "both ids are handed over"
    google.cancelled.clear()
    google.deleted_environments.clear()
    google.environment_files["environment-1"] = {}
    confirmed = await worker.clear("environment-1", "run-1")
    assert google.cancelled == cancelled, "a run that still goes is cancelled"
    if status == "in_progress":
        assert not confirmed and not google.deleted_environments, "cleanup waits for a final status"
        google.saved["run-1"] = run("cancelled", usage=USAGE)
        assert await worker.clear("environment-1", "run-1")
    else:
        assert confirmed
    assert google.deleted_environments == ["environment-1"], "and the code is deleted"


async def test_shutdown_before_create_deletes_its_sandbox(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()

    async def holds(_environment: str, _run_id: str | None) -> None:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await NeonWorker(google, poll_s=0.01).run(replace(await order(sm), holds=holds))
    assert google.requests == []
    assert google.deleted_environments == ["environment-1"]


async def test_shutdown_after_create_waits_for_the_run_id_to_be_saved(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress")]
    holding = asyncio.Event()
    release = asyncio.Event()
    saved: list[str] = []

    async def holds(_environment: str, run_id: str | None) -> None:
        if run_id is not None:
            holding.set()
            await release.wait()
            saved.append(run_id)

    work = asyncio.create_task(
        NeonWorker(google, poll_s=0.01).run(replace(await order(sm), holds=holds))
    )
    await _hang(holding.wait(), "test_shutdown_after_create_waits_for_the_run_id_to_be_saved")
    work.cancel()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await work
    assert saved == ["run-1"], "the run id survives shutdown after create answered"


async def test_stalled_run_id_save_has_a_bounded_shutdown(
    committing_sessionmaker: Sessions, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(workers, "RUN_ID_SAVE_GRACE_S", 0.02, raising=False)
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress")]
    holding = asyncio.Event()
    release = asyncio.Event()

    async def holds(_environment: str, run_id: str | None) -> None:
        if run_id is not None:
            holding.set()
            await release.wait()

    work = asyncio.create_task(
        NeonWorker(google, poll_s=0.01).run(replace(await order(sm), holds=holds))
    )
    await _hang(holding.wait(), "test_stalled_run_id_save_has_a_bounded_shutdown")
    work.cancel()
    with stopped_clock() as clock:
        await clock.advance(0.06)
    ended_before_release = work.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await _hang(work, "test_stalled_run_id_save_has_a_bounded_shutdown")
    assert ended_before_release, "shutdown cannot wait for an unresponsive database save"


async def test_stalled_run_id_save_uses_one_shutdown_grace(
    committing_sessionmaker: Sessions, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(workers, "RUN_ID_SAVE_GRACE_S", 0.02)
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress")]
    holding, release, save_cancelled = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def holds(_environment: str, run_id: str | None) -> None:
        if run_id is None:
            return
        holding.set()
        try:
            await release.wait()
        except asyncio.CancelledError:
            save_cancelled.set()
            while not release.is_set():
                with suppress(asyncio.CancelledError):
                    await release.wait()

    work = asyncio.create_task(
        NeonWorker(google, poll_s=0.01).run(replace(await order(sm), holds=holds))
    )
    await _hang(holding.wait(), "test_stalled_run_id_save_uses_one_shutdown_grace")
    work.cancel()
    await _hang(save_cancelled.wait(), "test_stalled_run_id_save_uses_one_shutdown_grace")
    for _ in range(3):
        await asyncio.sleep(0)
    finished_after_one_grace = work.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await _hang(work, "test_stalled_run_id_save_uses_one_shutdown_grace")
    assert finished_after_one_grace, "a cancelled save must not get a second grace"


async def test_slow_run_id_save_without_shutdown_waits_for_the_database(
    committing_sessionmaker: Sessions, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(workers, "RUN_ID_SAVE_GRACE_S", 0.01)
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("completed", usage=USAGE, steps=SAID)]
    entered = asyncio.Event()
    release = asyncio.Event()

    async def holds(_environment: str, run_id: str | None) -> None:
        if run_id is not None:
            entered.set()
            await release.wait()

    task = asyncio.create_task(
        NeonWorker(google, poll_s=0.01).run(replace(await order(sm), holds=holds))
    )
    await _hang(entered.wait(), "test_slow_run_id_save_without_shutdown_waits_for_the_database")
    with stopped_clock() as clock:
        await clock.advance(0.03)
    assert not task.done(), "a normal save outlasts the shutdown-only grace"
    release.set()
    assert (
        await _hang(task, "test_slow_run_id_save_without_shutdown_waits_for_the_database")
    ).outcome == "done"
    assert google.cancelled == []


@pytest.mark.parametrize("reason", ["stop", "deadline", "budget"])
async def test_run_controls_continue_while_its_id_is_being_saved(
    committing_sessionmaker: Sessions, reason: str
) -> None:
    google = FakeTransport()
    google.responses = [run("in_progress")]
    google.held_streams.add("run-1")
    if reason == "budget":
        google.streams["run-1"] = [{"event_id": "1", "interaction": {"usage": USAGE}}]
    terminal_cancel(google)
    cancelled = asyncio.Event()
    original_cancel = google.cancel

    async def cancel(run_id: str) -> dict[str, JsonValue]:
        result = await original_cancel(run_id)
        cancelled.set()
        return result

    google.cancel = cancel  # type: ignore[method-assign]
    saving, release = asyncio.Event(), asyncio.Event()
    saved: list[str] = []

    async def holds(_environment: str, run_id: str | None) -> None:
        if run_id is not None:
            saving.set()
            await release.wait()
            saved.append(run_id)

    given = await order(committing_sessionmaker, max_usd="0.10" if reason == "budget" else "5")
    if reason == "deadline":
        given = replace(given, deadline=datetime.now(UTC) + timedelta(milliseconds=40))
    task = asyncio.create_task(NeonWorker(google, poll_s=0.005).run(replace(given, holds=holds)))
    try:
        await _hang(saving.wait(), "test_run_controls_continue_while_its_id_is_being_saved")
        if reason == "stop":
            given.stop.set()
        await _hang(cancelled.wait(), "test_run_controls_continue_while_its_id_is_being_saved")
        assert not task.done(), "the accepted run id still has to be saved"
    finally:
        release.set()
    answer = await _hang(task, "test_run_controls_continue_while_its_id_is_being_saved")
    assert (
        answer.outcome
        == {"stop": "stopped", "deadline": "timed_out", "budget": "over_budget"}[reason]
    )
    assert saved == ["run-1"]


async def test_shutdown_during_cancel_still_waits_for_the_run_id_save(
    committing_sessionmaker: Sessions,
) -> None:
    google = FakeTransport()
    google.responses = [run("in_progress")]
    saving, save_release, cancelling = asyncio.Event(), asyncio.Event(), asyncio.Event()
    saved: list[str] = []

    async def holds(_environment: str, run_id: str | None) -> None:
        if run_id is not None:
            saving.set()
            await save_release.wait()
            saved.append(run_id)

    async def cancel(_run_id: str) -> dict[str, JsonValue]:
        cancelling.set()
        await asyncio.Event().wait()
        return run("cancelled")

    google.cancel = cancel  # type: ignore[method-assign]
    given = await order(committing_sessionmaker)
    task = asyncio.create_task(NeonWorker(google, poll_s=0.005).run(replace(given, holds=holds)))
    await _hang(saving.wait(), "test_shutdown_during_cancel_still_waits_for_the_run_id_save")
    given.stop.set()
    await _hang(cancelling.wait(), "test_shutdown_during_cancel_still_waits_for_the_run_id_save")
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done(), "shutdown still waits for the accepted run id"
    save_release.set()
    with pytest.raises(asyncio.CancelledError):
        await _hang(task, "test_shutdown_during_cancel_still_waits_for_the_run_id_save")
    assert saved == ["run-1"]


async def test_failed_run_id_save_cancels_the_provider_run(
    committing_sessionmaker: Sessions,
) -> None:
    sm, google = committing_sessionmaker, FakeTransport()
    google.responses = [run("in_progress")]
    terminal_cancel(google)

    async def holds(_environment: str, run_id: str | None) -> None:
        if run_id is not None:
            raise RuntimeError("database refused save")

    with pytest.raises(RuntimeError, match="database refused save"):
        await NeonWorker(google, poll_s=0.01).run(replace(await order(sm), holds=holds))
    assert google.cancelled == ["run-1"]
    assert google.deleted_environments == ["environment-1"]
