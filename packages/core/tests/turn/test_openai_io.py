"""Host turn isolation/recovery/cancel through the actual offline OpenAI SDK."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from datetime import UTC, date, datetime
from decimal import Decimal
from uuid import uuid4

import httpx
import pytest
from daimon.core.pricing import ProviderPrice
from daimon.core.turn.host_spend_cap import SpendGuard, priced_cents
from daimon.core.turn.hosted_io import OpenAITurnIO
from daimon.core.turn.io import TurnConnectionLost
from daimon.core.turn.reducers import apply
from daimon.core.turn.state import TextBlock, TurnState
from mux.contracts.events import Event
from mux.contracts.ids import ResourceRef, Scope
from mux.contracts.receipts import SendReceipt
from mux.drivers.openai import OpenAIDriver
from mux.drivers.openai.transport import SDKTransport
from mux.drivers.openai.turn import MemoryRecoveryJournal
from mux.drivers.openai.usage import MemoryUsageRevisions
from mux.errors import ProviderError, ScopeViolation, UnsupportedCapability
from openai import AsyncOpenAI

SCOPE = Scope(
    tenant_id="tenant", account_id="account", principal_id="user", authorization_id="host"
)
SESSION = ResourceRef(
    id="session",
    kind="session",
    provider="openai",
    account_scope_id="project",
    tenant_id="tenant",
    account_id="account",
)


class Persistence:
    def __init__(self) -> None:
        self.records: list[Event] = []
        self.operations: list[tuple[str, dict]] = []
        self.refuse_record = False
        self.restored: SendReceipt | None = None
        self.stops: list[str] = []
        self.gaps = 0

    async def stopped(self, key, session):
        assert session == SESSION
        self.stops.append(key)

    async def gap(self, session):
        assert session == SESSION
        self.gaps += 1

    async def record(self, session, event, *, source_key=None):
        assert session == SESSION
        if self.refuse_record:
            raise RuntimeError("offline journal unavailable")
        self.records.append(event)

    async def mutate(self, session, kind, request, deliver, receipt_type, status_of):
        assert session == SESSION
        self.operations.append((kind, request))
        if self.restored is not None:
            return self.restored
        value = await deliver("claimed-" + str(uuid4()))
        assert isinstance(value, receipt_type)
        assert status_of(value) in ("accepted", "processed", "outcome_unknown")
        return value


def turn(identity: str, status="completed", *, child=None):
    return {
        "id": identity,
        "session_id": "session",
        "agent_id": "agent",
        "subagent_id": child,
        "status": status,
        "created_at": 0,
        "usage": {
            "input_tokens": 100,
            "input_tokens_details": {"cached_tokens": 10},
            "output_tokens": 20,
            "output_tokens_details": {"reasoning_tokens": 5},
        },
    }


def message(identity: str, root: str, text: str, role="assistant"):
    return {
        "id": identity,
        "turn_id": root,
        "type": "message",
        "role": role,
        "status": "completed",
        "content": [{"type": "output_text" if role == "assistant" else "input_text", "text": text}],
    }


class SSE(httpx.AsyncByteStream):
    def __init__(self, wire: Wire) -> None:
        self.wire = wire
        self.closed = False

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for value in self.wire.live:
            yield ("data: " + json.dumps(value) + "\n\n").encode()
        if self.wire.eof:
            return
        # Recovery must keep consuming while all snapshot pages are read.
        await asyncio.Event().wait()

    async def aclose(self) -> None:
        self.closed = True


def approval_request(root: str = "root") -> dict:
    return {
        "type": "computer_use_approval_request",
        "request_id": "approval",
        "turn_id": root,
        "request": {"type": "browser_origin_access", "origin": "https://example.com"},
    }


class Wire:
    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.turns = [turn("old")]
        self.items = [message("old-answer", "old", "previous answer")]
        self.live: list[dict] = []
        self.sources: list[SSE] = []
        self.running = False
        self.paused: str | None = None
        self.pause_on_send = False
        self.waits = 0
        self.delay_stop = False
        self.foreign_stop = False
        self.foreign_usage = False
        self.eof = False
        self.cancelled = False

    def event(self, suffix, id_, **fields):
        return {
            "type": "agent.session." + suffix,
            "event_id": id_,
            "session_id": "session",
            **fields,
        }

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path.removeprefix("/v1")
        if path.endswith("/events"):
            if request.method == "GET":
                assert request.url.params["stream"] == "true"
                assert request.headers["Accept"] == "text/event-stream"
                source = SSE(self)
                self.sources.append(source)
                return httpx.Response(
                    200, stream=source, headers={"Content-Type": "text/event-stream"}
                )
            assert request.headers["Idempotency-Key"].startswith("claimed-")
            body = json.loads(request.content)
            if body["events"][0]["type"] == "agent.session.input.cancel":
                self.running = False
                self.paused = None
                self.cancelled = True
            elif (
                body["events"][0]["type"]
                == "agent.session.input.computer_use_approval_request_result"
            ):
                assert self.paused == "root"
                self.paused = None
            else:
                assert body == {
                    "events": [
                        {
                            "type": "agent.session.input.message",
                            "input": [
                                {
                                    "role": "user",
                                    "content": [{"type": "input_text", "text": "second question"}],
                                }
                            ],
                        }
                    ]
                }
                self.turns.append(turn("root", "in_progress"))
                self.items.extend(
                    [
                        message("input", "root", "second question", "user"),
                        message("answer", "root", "current answer"),
                    ]
                )
                self.running = True
                if self.pause_on_send:
                    self.paused = "root"
            return httpx.Response(202, json={})
        if path == "/agents/sessions/session":
            return httpx.Response(
                200,
                json={
                    "id": "session",
                    "agent": {"id": "agent", "model": "gpt-6-luna"},
                    "created_at": 0,
                    "environment": {"type": "openai_hosted", "id": "environment"},
                    "status": "requires_action"
                    if self.paused
                    else ("in_progress" if self.running else "idle"),
                    "required_actions": [approval_request(self.paused)] if self.paused else [],
                    "metadata": {"mux_tenant": "tenant"},
                },
            )
        if path.endswith("/turns/root") and not self.cancelled:
            known = [value for value in self.turns if value["id"] == "root"]
            if self.foreign_usage:
                known = [{**turn("root"), "session_id": "foreign"}]
            return httpx.Response(200, json=known[-1]) if known else httpx.Response(404, json={})
        if path.endswith("/turns/root"):
            self.waits += 1
            if self.foreign_stop:
                return httpx.Response(200, json=turn("another-root", "cancelled"))
            return httpx.Response(
                200,
                json=turn(
                    "root", "in_progress" if self.delay_stop and self.waits == 1 else "cancelled"
                ),
            )
        if path.endswith("/turns"):
            values = self.turns
            if self.foreign_usage:
                values = [{**turn("root"), "session_id": "foreign"}]
            if request.url.params.get("order") == "desc":
                values = values[::-1]
                if "after" in request.url.params:
                    ids = [value["id"] for value in values]
                    values = values[ids.index(request.url.params["after"]) + 1 :]
                limit = int(request.url.params.get("limit", 100))
                return httpx.Response(
                    200,
                    json={
                        "data": values[:limit],
                        "has_more": len(values) > limit,
                        "last_id": values[:limit][-1]["id"] if values else None,
                    },
                )
        else:
            assert path.endswith("/items")
            values = self.items
        return httpx.Response(
            200,
            json={
                "data": values,
                "has_more": False,
                "last_id": values[-1]["id"] if values else None,
            },
        )


@pytest.fixture
async def host():
    wire, persistence = Wire(), Persistence()
    async with AsyncOpenAI(
        api_key="offline-placeholder",
        max_retries=0,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(wire.handle)),
    ) as sdk:
        backend = OpenAIDriver(
            SDKTransport(sdk),
            account_scope_id="project",
            authorization=lambda scope, kind, id_: scope == SCOPE,
            journal=MemoryRecoveryJournal(),
            usage_revisions=MemoryUsageRevisions(),
        )
        yield (
            OpenAITurnIO(backend, SCOPE, SESSION, persistence=persistence),
            backend,
            wire,
            persistence,
        )


async def send(io):
    await io.send(
        [{"type": "user.message", "content": [{"type": "text", "text": "second question"}]}]
    )


@pytest.mark.asyncio
async def test_live_second_turn_keeps_neutral_provenance_and_journals_before_display(host):
    io, _, wire, persistence = host
    wire.live = [
        wire.event("turn.in_progress", "running", turn=turn("root", "in_progress")),
        wire.event(
            "turn.item.done",
            "answer-event",
            turn_id="root",
            item=message("answer", "root", "current answer"),
        ),
        wire.event("turn.completed", "done", turn=turn("root")),
    ]
    source = await io.open_stream(read_timeout_s=2)
    await send(io)
    state = TurnState()
    for _ in range(3):
        frame = await source.__anext__()
        assert frame.normalized in persistence.records and frame.usage is None
        state = apply(state, frame.native)
    await source.close()
    assert wire.sources[0].closed
    assert [part.text for part in state.content if isinstance(part, TextBlock)] == [
        "current answer"
    ]
    assert state.usage_totals == TurnState().usage_totals


@pytest.mark.asyncio
async def test_recovery_renders_current_items_before_terminal_and_excludes_first_turn(host):
    io, _, wire, persistence = host
    await send(io)
    wire.running = False
    wire.turns[-1] = turn("root")
    values = await io.replay(timeout_s=2)
    assert [value.type for value in values] == [
        "user.message",
        "agent.message",
        "session.status_idle",
    ]
    assert values[-1].id == "openai:turn:root:ended"
    assert any(event.turn_id == "old" for event in persistence.records)
    assert all("old" not in value.id for value in values)
    state = TurnState()
    for value in values:
        state = apply(state, value)
    assert [part.text for part in state.content if isinstance(part, TextBlock)] == [
        "current answer"
    ]
    assert wire.sources[-1].closed


@pytest.mark.asyncio
async def test_restart_requires_explicit_root_binding_and_usage_excludes_history_and_children(host):
    _, backend, wire, persistence = host
    wire.turns.extend([turn("root"), turn("child", child="subagent")])
    wire.items.append(message("answer", "root", "current answer"))
    io = OpenAITurnIO(backend, SCOPE, SESSION, persistence=persistence, root_turn_id="root")
    values = await io.replay(timeout_s=2)
    assert [value.id for value in values] == ["openai:item:answer", "openai:turn:root:ended"]
    usage = await io.replay_usage()
    assert len(usage) == 1 and usage[0].turn_id == "root"
    assert usage[0].model is None and usage[0].input_cache_write_tokens is None
    assert usage[0].input_tokens == 100 and usage[0].output_tokens == 20
    unbound = OpenAITurnIO(backend, SCOPE, SESSION, persistence=persistence)
    assert await unbound.replay_usage() == ()


@pytest.mark.asyncio
async def test_unknown_send_and_restored_receipt_never_issue_a_second_post(host):
    io, _, wire, persistence = host
    persistence.restored = SendReceipt(operation_id="saved", status="outcome_unknown", input_ids=())
    with pytest.raises(TurnConnectionLost):
        await send(io)
    with pytest.raises(UnsupportedCapability):
        await send(io)
    assert not any(request.method == "POST" for request in wire.requests)


@pytest.mark.asyncio
async def test_journal_failure_prevents_display_delivery(host):
    io, _, wire, persistence = host
    wire.live = [wire.event("turn.in_progress", "running", turn=turn("root", "in_progress"))]
    source = await io.open_stream(read_timeout_s=2)
    await send(io)
    persistence.refuse_record = True
    with pytest.raises(RuntimeError, match="journal unavailable"):
        await source.__anext__()
    await source.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("confirmed", [True, False], ids=["stopped", "unconfirmed"])
async def test_driver_cancels_and_observes_an_unanswered_provider_action(
    host, monkeypatch, confirmed
):
    from anthropic import AsyncAnthropic
    from daimon.core.turn import driver
    from daimon.core.turn.posture import BillingExempt, RequireApproval
    from daimon.testing.turn_fakes import RecordingLifecycle

    io, _, wire, persistence = host
    wire.foreign_stop = not confirmed
    wire.pause_on_send = True
    wire.live = [
        wire.event("turn.in_progress", "running", turn=turn("root", "in_progress")),
        wire.event(
            "requires_action",
            "paused",
            session={"id": "session", "required_actions": [approval_request()]},
        ),
    ]
    monkeypatch.setattr(driver, "turn_io", lambda *args, **kwargs: io)
    async with AsyncAnthropic(api_key="offline") as client:
        state = await driver.run_turn(
            anthropic=client,
            session_id="session",
            user_message="second question",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            billing=BillingExempt(reason="test"),
            tool_confirmation=RequireApproval(),
        )
    assert state.error is not None and state.error.kind == "requires_action"
    assert [kind for kind, _ in persistence.operations] == ["send", "cancel"]
    assert wire.waits == 1
    assert len(persistence.stops) == int(confirmed)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "after_pause", ["running", "other-root", "other-action", "answered", "replayed"]
)
async def test_abandon_checks_the_live_pause_and_ignores_answered_history(host, after_pause):
    io, _, wire, persistence = host
    await send(io)
    wire.paused = "root"
    wire.live = [
        wire.event("turn.in_progress", "running", turn=turn("root", "in_progress")),
        wire.event(
            "requires_action",
            "paused",
            session={"id": "session", "required_actions": [approval_request()]},
        ),
    ]
    assert any(frame.type == "session.status_idle" for frame in await io.replay(timeout_s=2))
    wire.live = []
    if after_pause in ("answered", "replayed"):
        await io.send(
            [
                {
                    "type": "user.tool_confirmation",
                    "tool_use_id": "openai:tool:approval",
                    "result": "allow",
                }
            ]
        )
        if after_pause == "replayed":
            # The journal retains the old pause even though the live session is running.
            assert any(
                frame.type == "session.status_idle" for frame in await io.replay(timeout_s=2)
            )
    elif after_pause in ("other-root", "other-action"):
        wire.paused = "another-root"
        if after_pause == "other-root":
            wire.turns.append(turn("another-root", "waiting"))
    else:
        wire.paused = None

    requests = len(wire.requests)
    await io.abandon_native()
    assert not wire.cancelled
    assert all(kind != "cancel" for kind, _ in persistence.operations)
    # Answered holds, including replayed history, do not even check for a live pause.
    assert bool(wire.requests[requests:]) is (after_pause not in ("answered", "replayed"))


@pytest.mark.asyncio
async def test_cancel_uses_actual_root_and_polls_without_resending_cancel(host):
    io, _, wire, persistence = host
    await send(io)
    wire.delay_stop = True
    stopped = await io.interrupt(timeout_s=2)
    assert stopped.stopped and stopped.outcome == "interrupted"
    assert wire.waits == 2
    assert [kind for kind, _ in persistence.operations] == ["send", "cancel"]
    assert persistence.operations[-1][1] == {"turn_id": "root"}
    cancels = [
        request
        for request in wire.requests
        if request.method == "POST"
        and json.loads(request.content)["events"][0]["type"] == "agent.session.input.cancel"
    ]
    assert len(cancels) == 1
    assert persistence.records[-1].type == "session.turn_ended"
    assert persistence.records[-1].turn_id == "root"
    assert persistence.records[-1].payload["outcome"] == "interrupted"
    assert persistence.stops == [stopped.receipt_operation_id]


@pytest.mark.asyncio
async def test_cancel_without_owned_root_refuses_without_a_write(host):
    io, _, wire, _ = host
    with pytest.raises(UnsupportedCapability):
        await io.interrupt(timeout_s=2)
    assert not any(request.method == "POST" for request in wire.requests)


@pytest.mark.asyncio
async def test_foreign_usage_refuses_instead_of_billing(host):
    _, backend, wire, persistence = host
    io = OpenAITurnIO(backend, SCOPE, SESSION, persistence=persistence, root_turn_id="root")
    wire.foreign_usage = True
    with pytest.raises(ProviderError):
        await io.replay_usage()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "events",
    [
        [{"type": "system.message", "content": [{"type": "text", "text": "privileged framing"}]}],
        [{"type": "user.tool_confirmation", "tool_use_id": "anthropic-tool", "result": "allow"}],
    ],
)
async def test_unsupported_privileged_input_and_foreign_confirmation_refuse_before_io(host, events):
    io, _, wire, _ = host
    with pytest.raises(UnsupportedCapability):
        await io.send(events)
    assert wire.requests == []


def test_foreign_account_cannot_construct_host_codec():
    class Backend:
        def capabilities(self):
            from mux.profiles.openai import PERSISTENT_WORKSPACE

            return PERSISTENT_WORKSPACE

    with pytest.raises(ScopeViolation):
        OpenAITurnIO(
            Backend(),
            SCOPE.model_copy(update={"account_id": "other"}),
            SESSION,
            persistence=Persistence(),
        )


@pytest.mark.asyncio
async def test_conflicting_root_outcome_is_refused_before_journal_mutation(host):
    from daimon.core.turn.hosted_codec import OPENAI, display_event
    from mux.drivers.openai.normalize import EventNormalizer

    _, backend, _, persistence = host
    io = OpenAITurnIO(backend, SCOPE, SESSION, persistence=persistence, root_turn_id="root")
    completed = EventNormalizer("session").saved_turn(turn("root"))
    cancelled = EventNormalizer("session").saved_turn(turn("root", "cancelled"))
    assert completed is not None and cancelled is not None
    await io.accept_record(completed)
    assert display_event(completed, session_id="session", codec=OPENAI) is not None
    before = list(persistence.records)
    with pytest.raises(ProviderError):
        await io.accept_record(cancelled)
    assert persistence.records == before


@pytest.mark.asyncio
async def test_buffered_current_item_waits_for_explicit_root_and_foreign_child_never_renders(host):
    from mux.drivers.openai.normalize import EventNormalizer

    io, _, _, persistence = host
    await send(io)
    normalizer = EventNormalizer("session")
    item = normalizer.saved_item(message("early", "root", "current answer"))
    child = normalizer.saved_turn(turn("child", "in_progress", child="subagent"))
    root = normalizer.saved_turn(turn("root", "in_progress"))
    assert item is not None and child is not None and root is not None
    assert await io.accept_record(item) == []
    assert await io.accept_record(child) == []
    frames = await io.accept_record(root)
    assert [frame.native.type for frame in frames] == ["agent.message", "session.status_running"]
    assert all(frame.normalized.turn_id == "root" for frame in frames)
    assert child in persistence.records


@pytest.mark.asyncio
async def test_two_new_roots_during_recovery_refuse_ambiguous_attribution_before_journal(host):
    io, _, wire, persistence = host
    await send(io)
    wire.running = False
    wire.turns[-1] = turn("root")
    wire.turns.append(turn("unexpected"))
    with pytest.raises(ProviderError) as caught:
        await io.replay(timeout_s=2)
    assert caught.value.native_code == "ambiguous_host_root"
    assert persistence.records == []


@pytest.mark.asyncio
async def test_eof_without_explicit_root_outcome_checkpoints_gap_and_reconnects(host):
    io, _, wire, persistence = host
    wire.eof = True
    source = await io.open_stream(read_timeout_s=2)
    await send(io)
    with pytest.raises(TurnConnectionLost, match="without a root outcome"):
        await source.__anext__()
    assert persistence.gaps == 1 and wire.sources[-1].closed
    assert not persistence.records


def _price(*, cache_write: Decimal | None = Decimal(10)) -> ProviderPrice:
    return ProviderPrice(
        "openai",
        "gpt-6-luna",
        date(2020, 1, 1),
        Decimal(1000),
        Decimal(1000),
        Decimal(1),
        cache_write,
    )


async def _capped(host, *, limit_cents: int, clock=lambda: 0.0):
    _, backend, wire, persistence = host
    told: list[str] = []

    async def notify() -> None:
        told.append("notified")

    guard = SpendGuard(limit_cents=limit_cents, price=_price(), notify=notify, clock=clock)
    io = OpenAITurnIO(
        backend, SCOPE, SESSION, persistence=persistence, root_turn_id="root", spend_guard=guard
    )
    wire.turns.append(turn("root", "in_progress"))
    wire.running = True
    wire.live = [
        wire.event(
            "turn.item.done",
            "answer-event",
            turn_id="root",
            item=message("answer", "root", "current answer"),
        )
    ]
    return io, wire, persistence, told


@pytest.mark.asyncio
async def test_a_turn_over_the_spend_limit_is_cancelled_and_told(host):
    from daimon.core.turn.driver import InterruptedDuringRecovery

    io, wire, persistence, told = await _capped(host, limit_cents=1)
    # 100 input and 20 output tokens at $1000/M is $0.12 = 12 cents.
    source = await io.open_stream(read_timeout_s=2)
    said = await source.__anext__()
    assert said.native.type == "agent.message", "what came with the cost is handed on first"
    with pytest.raises(InterruptedDuringRecovery):
        await source.__anext__()
    assert told == ["notified"]
    assert persistence.operations[-1][0] == "cancel"
    assert persistence.records[-1].payload["outcome"] == "interrupted"


@pytest.mark.asyncio
@pytest.mark.parametrize("limit_cents", [100, 1])
async def test_a_finished_answer_is_handed_on_whatever_it_cost(host, limit_cents):
    io, wire, persistence, told = await _capped(host, limit_cents=limit_cents)
    wire.turns[-1], wire.running = turn("root"), False
    wire.live.append(wire.event("turn.completed", "done", turn=turn("root")))
    source = await io.open_stream(read_timeout_s=2)
    frames = [await source.__anext__() for _ in range(2)]
    await source.close()
    assert [frame.normalized.type for frame in frames] == ["agent.message", "session.turn_ended"]
    assert told == [] and not wire.cancelled
    assert bool(persistence.operations) is (limit_cents == 1)


@pytest.mark.asyncio
async def test_a_turn_under_the_spend_limit_runs_on(host):
    io, wire, persistence, told = await _capped(host, limit_cents=100)
    more = message("more", "root", "more of it")
    wire.live.append(wire.event("turn.item.done", "more-event", turn_id="root", item=more))
    source = await io.open_stream(read_timeout_s=2)
    for _ in range(2):  # the second read asks what the first one cost
        await source.__anext__()
    await source.close()
    assert told == [] and not persistence.operations


@pytest.mark.asyncio
async def test_the_guard_polls_the_meter_at_most_once_an_interval():
    now, reads = [0.0], []

    async def read():
        reads.append(now[0])
        return ()

    async def notify() -> None: ...

    guard = SpendGuard(limit_cents=1, price=_price(), notify=notify, clock=lambda: now[0])
    for now[0] in (0.0, 1.0, 4.9, 5.0, 9.0):
        assert await guard.exceeded(read) is False
    assert reads == [0.0, 5.0]
    with pytest.raises(ValueError):
        SpendGuard(limit_cents=0, price=_price(), notify=notify)


@pytest.mark.asyncio
async def test_a_guard_with_no_limit_tells_each_new_cost_and_stops_nothing(host):
    io, _, wire, persistence = host
    io = OpenAITurnIO(io._backend, SCOPE, SESSION, persistence=persistence, root_turn_id="root")
    wire.turns.append(turn("root", "in_progress"))
    heard: list[Decimal] = []

    async def notify() -> None:
        raise AssertionError("nothing was stopped, so nobody is told")

    guard = SpendGuard(
        limit_cents=None, price=_price(), notify=notify, interval_s=0, hear=heard.append
    )
    # 100 input and 20 output tokens at $1000/M is $0.12; then 50 more are written.
    for _ in range(2):
        assert await guard.exceeded(io.replay_usage) is False
    wire.turns[-1]["usage"] = {**wire.turns[-1]["usage"], "output_tokens": 70}
    assert await guard.exceeded(io.replay_usage) is False
    assert heard[0] < heard[1] and len(heard) == 2, "the same cost again is no news"
    assert heard[1] - heard[0] == Decimal("0.05")


@pytest.mark.asyncio
async def test_usage_is_priced_without_cache_writes_and_the_latest_revision_wins(host):
    io, _, wire, persistence = host
    io = OpenAITurnIO(io._backend, SCOPE, SESSION, persistence=persistence, root_turn_id="root")
    wire.turns.append(turn("root"))
    observed = await io.replay_usage()
    assert observed[0].input_cache_write_tokens is None
    spent = priced_cents(observed, _price())
    assert spent == priced_cents(observed, _price(cache_write=None))
    assert spent == priced_cents([*observed, observed[0]], _price())
    assert (
        priced_cents([observed[0].model_copy(update={"completeness": "unknown"})], _price()) is None
    )


@pytest.mark.asyncio
async def test_usage_poll_when_thread_is_long_then_reads_only_the_root_turn(host):
    """The guard's poll reads the root turn alone, so no other turn can time it out or fail it."""
    _, backend, wire, persistence = host
    wire.turns = [turn(f"old-{index}") for index in range(600)] + [turn("root")]
    io = OpenAITurnIO(backend, SCOPE, SESSION, persistence=persistence, root_turn_id="root")
    before = len(wire.requests)
    usage = await io.replay_usage()
    assert [value.turn_id for value in usage] == ["root"], usage
    read = [r.url.path.removeprefix("/v1") for r in wire.requests[before:]]
    assert read == [
        "/agents/sessions/session/turns/root",
        "/agents/sessions/session/turns/root/items",
    ], read


def _observation(input_tokens: int, output_tokens: int):
    from mux.contracts.ids import ModelRef
    from mux.contracts.usage import UsageObservation

    return UsageObservation(
        id="o",
        revision=1,
        session=SESSION,
        turn_id="root",
        model=ModelRef(provider="openai", id="gpt-6-luna"),
        grain="turn",
        basis="cumulative",
        input_tokens=input_tokens,
        input_cached_tokens=0,
        input_cache_write_tokens=0,
        output_tokens=output_tokens,
        completeness="measured",
        observed_at=datetime.now(UTC),
    )


@pytest.mark.asyncio
async def test_guard_when_meter_fails_then_keeps_the_last_known_total():
    """A failed read neither ends the reply on its own nor forgets what was spent."""

    async def notify() -> None: ...

    async def read():
        return (_observation(100, 20),)  # 12 cents at $1000/M

    guard = SpendGuard(limit_cents=20, price=_price(), notify=notify, clock=lambda: 0.0)
    assert await guard.exceeded(read) is False, "12 cents is under a 20 cent cap"
    assert guard.unread(TimeoutError()) is False, "a failed read alone does not stop the reply"
    capped = SpendGuard(limit_cents=10, price=_price(), notify=notify, clock=lambda: 0.0)
    assert await capped.exceeded(read) is True, "12 cents is over a 10 cent cap"
    assert capped.unread(TimeoutError()) is True, "a failed read keeps the cap that already fired"


@pytest.mark.asyncio
async def test_guard_when_one_request_is_unpriceable_then_counts_the_others():
    """A request the tariff cannot price keeps its last known cost; the others count on."""

    async def notify() -> None: ...

    first = _observation(100, 20)  # 12 cents at $1000/M
    unpriced = first.model_copy(update={"id": "u", "input_cache_write_tokens": 10})
    later = first.model_copy(update={"id": "later", "output_tokens": 10})  # 11 cents
    observed = [(first, unpriced)]

    async def read():
        return observed[-1]

    now = [0.0]
    price = _price(cache_write=None)
    guard = SpendGuard(limit_cents=20, price=price, notify=notify, clock=lambda: now[0])
    assert await guard.exceeded(read) is False, "12 cents counted"
    now[0] = 5.0
    observed.append((first, unpriced.model_copy(update={"revision": 2}), later))
    assert await guard.exceeded(read) is True, "12 + 11 cents pass a 20 cent cap"


def test_usage_past_the_priced_limit_when_no_long_rate_then_counts_at_the_base_rate():
    """A turn total past the limit bills at the base rate and counts toward the cap."""
    from daimon.core.pricing import provider_cost_of

    price = ProviderPrice(
        "openai",
        "gpt-6-luna",
        date(2020, 1, 1),
        Decimal(1),
        Decimal(1),
        Decimal(1),
        max_priced_input_tokens=1000,
    )
    observation = _observation(2_000_000, 0)
    assert provider_cost_of(observation, price, infrastructure_usd=Decimal(0)) == Decimal(2), (
        "a turn total is not one request, so it bills at the base rate"
    )
    assert priced_cents([observation], price) == Decimal(200), "base rate: 2M at $1/M"


@pytest.mark.asyncio
async def test_usage_when_the_turn_resource_lacks_it_then_the_terminal_event_prices_the_turn(host):
    """A completed turn whose resource reports no usage is billed from its terminal event."""
    _, backend, wire, persistence = host
    unmetered = {**turn("root"), "usage": None}
    wire.turns.append(unmetered)
    wire.live = [wire.event("turn.completed", "done", turn=unmetered, usage=turn("root")["usage"])]
    wire.eof = True
    io = OpenAITurnIO(backend, SCOPE, SESSION, persistence=persistence, root_turn_id="root")
    source = await io.open_stream(read_timeout_s=2)
    frame = await source.__anext__()
    await source.close()
    assert frame.normalized is not None and frame.normalized.type == "session.turn_ended", frame
    usage = await io.replay_usage()
    assert [(u.input_tokens, u.output_tokens) for u in usage] == [(100, 20)], usage
    assert priced_cents(usage, _price()) is not None, "the spend cap can price the turn"


async def test_history_reads_more_than_five_thousand_events_in_large_pages():
    from types import SimpleNamespace

    from daimon.core.turn.hosted_codec import OPENAI

    total, requested = 6500, []

    async def list_events(scope, session, *, page):
        requested.append(page.limit)
        start = int(page.cursor) + 1 if page.cursor else 0
        data = [
            SimpleNamespace(
                id=str(i), session_id=session.id, native=SimpleNamespace(provider="openai")
            )
            for i in range(start, min(start + page.limit, total))
        ]
        more = start + len(data) < total
        return SimpleNamespace(data=data, has_more=more, next_cursor=data[-1].id if more else None)

    backend = SimpleNamespace(
        capabilities=lambda: SimpleNamespace(profile_id=OPENAI.profile),
        events=SimpleNamespace(list=list_events),
    )
    io = OpenAITurnIO(backend, SCOPE, SESSION, persistence=Persistence())
    assert len(await io._history()) == total
    assert requested == [1000] * 7
