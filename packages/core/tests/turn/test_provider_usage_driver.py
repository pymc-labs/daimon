"""Native observation billing remains independent of display IDs and SDK meters."""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from functools import partial
from types import SimpleNamespace
from typing import Literal, cast

import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta.sessions import (
    BetaManagedAgentsEventParams,
    BetaManagedAgentsSessionEvent,
    BetaManagedAgentsSpanModelRequestEndEvent,
)
from daimon.core.turn import driver
from daimon.core.turn.io import TurnEvent, TurnIO, TurnStream, turn_io
from daimon.core.turn.persistence import TurnPersistence
from daimon.core.turn.posture import BillingExempt
from daimon.core.usage_billing import ObservationBilled
from daimon.testing.turn_fakes import BlockForever, FakeAnthropic, RecordingLifecycle, YieldEvent
from daimon.testing.turn_leg import LEG_SCOPE
from mux.contracts.ids import ChannelRef, ModelRef, ResourceRef, Scope, ThreadRef
from mux.contracts.receipts import StopObservation
from mux.contracts.resources import ProviderBinding
from mux.contracts.usage import UsageObservation
from mux.errors import ProviderError
from mux.state.lease import LeaseBusy
from mux.state.memory import MemoryStateStore
from mux.state.store import binding_slot
from mux.testing.drivers.anthropic.ma_models import ma_model_usage

from .conftest import make_agent_message, make_end_turn, make_status_idle

_run_turn = partial(
    driver.run_turn, session_id="sess_1", user_message="hi", render_interval_s=0.001
)


def usage(provider: Literal["openai", "gemini"], revision: int = 1) -> UsageObservation:
    return UsageObservation(
        id="native-usage",
        revision=revision,
        grain="turn",
        basis="cumulative",
        session=ResourceRef(
            id="sess_1",
            kind="session",
            provider=provider,
            account_scope_id="workspace",
            tenant_id="tenant",
        ),
        model=ModelRef(provider=provider, id="model"),
        input_tokens=10,
        input_cached_tokens=2,
        output_tokens=100 + revision,
        native_meter={"actual_provider_meter": revision},
        completeness="partial",
        observed_at=datetime(2026, 10, 10, tzinfo=UTC),
    )


class NativeStream:
    def __init__(self, source: TurnStream, live: deque[UsageObservation], pure_only: bool) -> None:
        self.source, self.live = source, live
        self.pure_only = pure_only

    def __aiter__(self) -> NativeStream:
        return self

    async def __anext__(self) -> TurnEvent:
        item = await self.source.__anext__()
        if self.pure_only and self.live:
            # N4 owns TurnEvent's optional native field declaration. Exercise
            # that runtime contract without constructing any SDK meter.
            return cast(
                TurnEvent, SimpleNamespace(native=None, normalized=None, usage=self.live.popleft())
            )
        return TurnEvent(item.native, item.normalized, self.live.popleft() if self.live else None)

    async def close(self) -> None:
        await self.source.close()


class Codec:
    def __init__(self, fake: FakeAnthropic, observations: Sequence[UsageObservation]) -> None:
        self.source = turn_io(cast(AsyncAnthropic, fake), "sess_1", scope=LEG_SCOPE)
        self.live = deque(observations)
        self.reconciled = list(observations[-1:])
        self.opened = asyncio.Event()
        self.fetches = 0
        self.fail_open = False
        self.pure_only = False

    async def open_stream(self, *, read_timeout_s: float) -> TurnStream:
        if self.fail_open:
            raise RuntimeError("codec failure")
        stream = await self.source.open_stream(read_timeout_s=read_timeout_s)
        self.opened.set()
        return NativeStream(stream, self.live, self.pure_only)

    async def send(self, events: Sequence[BetaManagedAgentsEventParams]) -> None:
        await self.source.send(events)

    async def status(self) -> str:
        return await self.source.status()

    async def replay(self, *, timeout_s: float = 30) -> list[BetaManagedAgentsSessionEvent]:
        return await self.source.replay(timeout_s=timeout_s)

    async def interrupt(self, *, timeout_s: float) -> StopObservation | None:
        return await self.source.interrupt(timeout_s=timeout_s)

    async def archive(self) -> None:
        await self.source.archive()

    async def replay_usage(self) -> Sequence[UsageObservation]:
        self.fetches += 1
        return self.reconciled


def install(monkeypatch: pytest.MonkeyPatch, codec: Codec) -> None:
    def factory(*args: object, **kwargs: object) -> Codec:
        return codec

    monkeypatch.setattr(driver, "turn_io", factory)


@pytest.mark.parametrize("provider", ["openai", "gemini"])
async def test_revisions_survive_duplicate_display_ids_and_postrun_replay(
    monkeypatch: pytest.MonkeyPatch, provider: Literal["openai", "gemini"]
) -> None:
    fake = FakeAnthropic()
    fake.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(make_agent_message(event_id="same-display-id", text="hello")),
            YieldEvent(make_agent_message(event_id="same-display-id", text="hello")),
            YieldEvent(make_status_idle(event_id="terminal", stop_reason=make_end_turn())),
        ]
    ]
    codec = Codec(fake, [usage(provider), usage(provider, 2)])
    install(monkeypatch, codec)
    recorded: list[UsageObservation] = []

    async def record(*, observation: UsageObservation) -> bool:
        recorded.append(observation)
        return True

    final = await _run_turn(
        anthropic=cast(AsyncAnthropic, fake),
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        billing=ObservationBilled(record),
    )
    assert {value.revision for value in recorded} == {1, 2}
    assert final.usage_totals.output_tokens == 102
    assert codec.fetches == 1
    assert len(final.content) == 1 and final.content[0].kind == "text"
    assert all(value.input_cache_write_tokens is None for value in recorded)


@pytest.mark.parametrize("refusal", ["read", "recorder"])
async def test_metered_failure_after_a_clean_close(
    monkeypatch: pytest.MonkeyPatch, refusal: str
) -> None:
    denied = ProviderError("permission", retryable=False)

    class Denied(Codec):
        async def status(self) -> str:
            raise denied

        async def replay_usage(self) -> Sequence[UsageObservation]:
            if refusal == "read":
                raise ProviderError("auth", retryable=False)
            return [usage("openai")]

    fake = FakeAnthropic()
    fake.beta.sessions.events.stream_scripts = [
        [YieldEvent(make_agent_message(event_id="answer", text="partial"))]
    ]
    install(monkeypatch, Denied(fake, []))
    lifecycle = RecordingLifecycle()
    recorder_error = ProviderError("auth", retryable=False)

    async def record(*, observation: UsageObservation) -> bool:
        raise recorder_error

    run = _run_turn(
        anthropic=cast(AsyncAnthropic, fake),
        lifecycle=lifecycle,
        cancel=asyncio.Event(),
        billing=ObservationBilled(record),
    )
    if refusal == "recorder":
        with pytest.raises(ProviderError) as caught:
            await run
        assert caught.value is recorder_error
    else:
        final = await run
        assert final.error is not None and final.error.cause is denied
        assert [block.text for block in final.content if block.kind == "text"] == ["partial"]
    assert len(lifecycle.terminal_failures) == 1


async def test_pending_same_revision_is_retried_after_run(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeAnthropic()
    fake.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(make_status_idle(event_id="terminal", stop_reason=make_end_turn())),
        ]
    ]
    codec = Codec(fake, [usage("openai")])
    install(monkeypatch, codec)
    recorded: list[UsageObservation] = []

    async def record(*, observation: UsageObservation) -> bool:
        recorded.append(observation)
        return len(recorded) > 1

    final = await _run_turn(
        anthropic=cast(AsyncAnthropic, fake),
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        billing=ObservationBilled(record),
    )
    assert len(recorded) == 2 and recorded[0] == recorded[1]
    assert final.usage_totals.output_tokens == 101


@pytest.mark.parametrize("provider", ["openai", "gemini"])
@pytest.mark.parametrize("failed", [False, True])
async def test_persisted_provider_pump_keeps_lease_through_usage_reconciliation(
    monkeypatch: pytest.MonkeyPatch, provider: Literal["openai", "gemini"], failed: bool
) -> None:
    store = MemoryStateStore()
    binding = ProviderBinding(
        id="provider-binding",
        thread=ThreadRef(
            channel=ChannelRef(tenant_id="tenant", platform="slack", channel_id="channel"),
            thread_id="thread",
        ),
        provider=provider,
        profile=f"{provider}.test",
        native_refs={"session": "sess_1"},
        generation=1,
        config_revision=1,
        legacy_account_id="caller",
    )
    await store.put_binding(binding, expected_generation=0)
    persistence = TurnPersistence(
        store,
        binding,
        Scope(
            tenant_id="tenant",
            account_id="caller",
            principal_id="daimon",
            authorization_id="admitted",
        ),
        operation_key="provider-turn",
    )

    class LeasedCodec(Codec):
        async def replay_usage(self) -> Sequence[UsageObservation]:
            # A competing worker cannot take over during the post-run fetch,
            # including the reconciliation after a failed pump.
            with pytest.raises(LeaseBusy):
                await store.acquire_lease(
                    binding_slot(binding),
                    holder="competitor",
                    turn_id="another-turn",
                    now=datetime.now(UTC),
                    ttl=timedelta(minutes=1),
                )
            return await super().replay_usage()

    fake = FakeAnthropic()
    fake.beta.sessions.events.stream_scripts = [
        [YieldEvent(make_status_idle(event_id="terminal", stop_reason=make_end_turn()))]
    ]
    codec = LeasedCodec(fake, [usage(provider)])
    codec.fail_open = failed
    install(monkeypatch, codec)
    recorded: list[UsageObservation] = []

    async def record(*, observation: UsageObservation) -> bool:
        recorded.append(observation)
        return True

    with persistence.activate():
        run = _run_turn(
            anthropic=cast(AsyncAnthropic, fake),
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            billing=ObservationBilled(record),
        )
        if failed:
            with pytest.raises(RuntimeError, match="codec failure"):
                await run
        else:
            final = await run
            assert final.usage_totals.output_tokens == 101
    assert codec.fetches == 1 and recorded
    assert all(value == usage(provider) for value in recorded)
    successor = await store.acquire_lease(
        binding_slot(binding),
        holder="successor",
        turn_id="next-turn",
        now=datetime.now(UTC),
        ttl=timedelta(minutes=1),
    )
    assert successor.fence == 2 and not successor.took_over


@pytest.mark.parametrize("cancelled", [False, True])
async def test_failed_or_cancelled_pump_fetches_native_usage(
    monkeypatch: pytest.MonkeyPatch, cancelled: bool
) -> None:
    fake = FakeAnthropic()
    fake.beta.sessions.events.stream_scripts = [[BlockForever()]]
    codec = Codec(fake, [usage("openai")])
    codec.fail_open = not cancelled
    install(monkeypatch, codec)
    recorded: list[UsageObservation] = []

    async def record(*, observation: UsageObservation) -> bool:
        recorded.append(observation)
        return False  # captured durably, actual infrastructure still unknown

    task = asyncio.create_task(
        _run_turn(
            anthropic=cast(AsyncAnthropic, fake),
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            billing=ObservationBilled(record),
        )
    )
    if cancelled:
        await asyncio.wait_for(codec.opened.wait(), 2)
        task.cancel()
    with pytest.raises(asyncio.CancelledError if cancelled else RuntimeError):
        await task
    assert codec.fetches == 1 and recorded == codec.reconciled


async def test_billed_codec_without_reconciliation_refuses_before_send(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeAnthropic()
    source = turn_io(cast(AsyncAnthropic, fake), "sess_1", scope=LEG_SCOPE)

    def factory(*args: object, **kwargs: object) -> TurnIO:
        return source

    monkeypatch.setattr(driver, "turn_io", factory)

    async def record(*, observation: UsageObservation) -> bool:
        raise AssertionError("must not bill")

    with pytest.raises(ValueError, match="before sending"):
        await _run_turn(
            anthropic=cast(AsyncAnthropic, fake),
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            billing=ObservationBilled(record),
            render_interval_s=0.05,
        )
    assert not fake.beta.sessions.events.sent_events


async def test_usage_only_native_frame_is_folded_without_an_sdk_meter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeAnthropic()
    fake.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(make_agent_message(event_id="ignored-display", text="unused")),
            YieldEvent(make_status_idle(event_id="terminal", stop_reason=make_end_turn())),
        ]
    ]
    codec = Codec(fake, [usage("gemini")])
    codec.pure_only = True
    install(monkeypatch, codec)
    recorded: list[UsageObservation] = []

    async def record(*, observation: UsageObservation) -> bool:
        recorded.append(observation)
        return True

    final = await _run_turn(
        anthropic=cast(AsyncAnthropic, fake),
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        billing=ObservationBilled(record),
    )
    assert final.usage_totals.output_tokens == 101 and final.content == []
    assert recorded and all(value == usage("gemini") for value in recorded)


async def test_neutral_billing_refuses_an_anthropic_span_meter() -> None:
    async def record(*, observation: UsageObservation) -> bool:
        raise AssertionError("cannot bill a synthetic meter")

    event = BetaManagedAgentsSpanModelRequestEndEvent(
        id="fake-meter",
        type="span.model_request_end",
        model_request_start_id="start",
        processed_at=datetime(2026, 10, 10, tzinfo=UTC),
        model_usage=ma_model_usage(),
    )
    with pytest.raises(ValueError, match="synthetic Anthropic meter"):
        await driver._bill_once(ObservationBilled(record), event, set())


async def test_a_turn_no_person_pays_for_shows_each_observation_once_and_bills_none() -> None:
    """An exempt reply still ends what it holds (a Gemini cap hold) with its usage."""
    seen: list[UsageObservation] = []

    async def observe(*, observation: UsageObservation) -> bool:
        seen.append(observation)
        return True

    billing = BillingExempt(reason="mcp-internal-caller", observe=observe)
    billed: set[str] = set()
    for _ in range(2):  # live, then in a replay
        await driver._bill_once(billing, usage("gemini"), billed)
    assert seen == [usage("gemini")]
