"""The completed-orphan reader recovers through the scoped port with read-only SDK requests."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID

import httpx
import pytest
import structlog.testing
from anthropic import AsyncAnthropic
from daimon.core.stores.domain import ThreadSessionRow
from daimon.core.turn import orphan_card
from daimon.core.turn.io import TurnConnectionLost
from daimon.testing.turn_router import turn_events
from mux.contracts.ids import Scope
from mux.drivers.anthropic import AnthropicManagedAgents
from mux.errors import MuxError, ProviderError, UnsupportedCapability
from mux.testing.drivers.anthropic.ma_models import ma_session
from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport

NOW = datetime(2026, 10, 11, 8, tzinfo=UTC)
TENANT = UUID(int=7)
ACCOUNT = UUID(int=8)


def row(*, marker: datetime | None = NOW, account: UUID | None = ACCOUNT) -> ThreadSessionRow:
    return ThreadSessionRow(
        id=UUID(int=9),
        tenant_id=TENANT,
        account_id=account,
        platform="discord",
        thread_id="thread-N7",
        ma_session_id="session-N7",
        watermark_message_id=None,
        status="active",
        created_at=NOW,
        updated_at=NOW,
        active_turn_started_at=marker,
    )


STOPS: dict[str, dict[str, object]] = {
    "failed": {"type": "retries_exhausted"},
    "waits-for-approval": {"type": "requires_action", "event_ids": ["event-tool"]},
    "an-old-pause": {"type": "requires_action", "event_ids": ["event-tool"]},
}


def events(
    *,
    old: bool = False,
    user: bool = True,
    stop: dict[str, object] | None = None,
    approved: bool = False,
) -> list[dict[str, object]]:
    processed = NOW - timedelta(seconds=1) if old else NOW
    result: list[dict[str, object]] = (
        [
            {
                "id": "event-user",
                "type": "user.message",
                "processed_at": processed.isoformat(),
                "content": [{"type": "text", "text": "Question"}],
            }
        ]
        if user
        else []
    )
    result.extend(
        turn_events(
            agent_text="Recovered [answer](/mnt/session/outputs/reply.txt)",
            usage_event_id=None,
            now=processed,
        )
    )
    if stop:
        result[-1]["stop_reason"] = stop
    if approved:  # the turn paused for an approval, got it, and went on to its answer
        pause = turn_events(agent_text="", usage_event_id=None, now=processed, event_id_suffix="-p")
        pause[-1]["stop_reason"] = STOPS["waits-for-approval"]
        approval: dict[str, object] = {
            "id": "event-approval",
            "type": "user.tool_confirmation",
            "processed_at": processed.isoformat(),
            "result": "allow",
            "tool_use_id": "event-tool",
        }
        result[1:1] = [pause[-1], approval]
    return result


def replies(
    payload: dict[str, object],
    *,
    scenario: str,
    code: int = 200,
    retry: bool = False,
) -> list[ScriptedReply]:
    result = []
    if retry:
        result.append(
            ScriptedReply(
                "GET",
                "/v1/sessions/session-N7",
                httpx.Response(500, json={"error": {"type": "api_error", "message": "retry"}}),
            )
        )
    result.append(
        ScriptedReply("GET", "/v1/sessions/session-N7", httpx.Response(code, json=payload))
    )
    if code == 200 and payload.get("status") == "idle":
        result.append(
            ScriptedReply(
                "GET",
                "/v1/sessions/session-N7/events",
                httpx.Response(
                    200,
                    json={
                        "data": events(
                            old=scenario in ("old", "an-old-pause"),
                            user=scenario != "no-user",
                            stop=STOPS.get(scenario),
                            approved=scenario == "approved",
                        ),
                        "has_more": False,
                        "next_page": None,
                    },
                ),
            )
        )
    return result


def test_the_read_deadline_is_unchanged() -> None:
    assert orphan_card.ORPHAN_RESULT_READ_TIMEOUT_S == 5.0


@pytest.mark.parametrize(
    ("payload", "scenario", "expected"),
    [
        ({"status": "running"}, "current", None),
        ({"status": "terminated"}, "current", None),
        ({"status": "future-provider-status"}, "current", None),
        ({"status": None}, "current", None),
        ({"status": "idle"}, "current", "Recovered answer"),
        (
            {"status": "idle", "id": None, "agent": None, "metadata": None},
            "current",
            "Recovered answer",
        ),
        (
            {"status": "idle", "agent": "unused-partial-field", "resources": [None]},
            "current",
            "Recovered answer",
        ),
        (
            ma_session(id="session-N7", status="idle").model_dump(mode="json"),
            "current",
            "Recovered answer",
        ),
        ({"status": "idle"}, "old", None),
        ({"status": "idle"}, "no-user", None),
        ({"status": "idle"}, "no-marker", None),
        ({"status": "idle"}, "failed", None),
        ({"status": "idle"}, "approved", "Recovered answer"),
    ],
)
async def test_status_only_read_and_recovery_match_main(
    payload: dict[str, object], scenario: str, expected: str | None
) -> None:
    after = ScriptedTransport()
    after.queue(*replies(payload, scenario=scenario))
    mapping = row(marker=None if scenario == "no-marker" else NOW)
    async with after.client() as new:
        assert (await orphan_card.read_orphan_turn(new, mapping)).text == expected
    after.assert_consumed()
    assert all(request.method == "GET" for request in after.requests)


@pytest.mark.parametrize(
    ("scenario", "finished"),
    [
        ("current", True),
        ("failed", True),
        ("no-user", True),
        ("waits-for-approval", False),
        ("approved", True),
        ("an-old-pause", False),
    ],
)
async def test_an_idle_session_is_finished_unless_it_waits_for_an_approval(
    scenario: str, finished: bool
) -> None:
    """Such a session refuses the next message until it is interrupted."""
    after = ScriptedTransport()
    after.queue(*replies({"status": "idle"}, scenario=scenario))
    async with after.client() as new:
        assert (await orphan_card.read_orphan_turn(new, row())).finished is finished
    after.assert_consumed()


@pytest.mark.parametrize("code", [401, 404, 429, 500])
async def test_api_error_is_still_handled_without_an_event_read(code: int) -> None:
    payload = {"error": {"type": "api_error", "message": "provider rejected read"}}
    after = ScriptedTransport()
    after.queue(*replies(payload, scenario="current", code=code))
    async with after.client() as new:
        assert (await orphan_card.read_orphan_turn(new, row())).text is None
    after.assert_consumed()
    assert len(after.requests) == 1


@pytest.mark.parametrize(
    "error",
    [
        ProviderError("upstream", retryable=False, native_code="malformed_event"),
        UnsupportedCapability(("event_history",), "anthropic.managed_agents"),
        # The walk's lost connection, as `_native_error_edge` re-raises it.
        httpx.ReadError("connection reset"),
        TurnConnectionLost("connection reset"),
    ],
)
async def test_a_mux_error_on_the_event_replay_reads_no_result(
    monkeypatch: pytest.MonkeyPatch, error: MuxError | httpx.HTTPError | TurnConnectionLost
) -> None:
    """An unreadable replay is no result, never a failed orphan sweep."""

    class FailingReplay:
        async def replay(self, *, timeout_s: float) -> list[object]:
            raise error

    monkeypatch.setattr(orphan_card, "turn_io", lambda *args, **kwargs: FailingReplay())
    after = ScriptedTransport()
    after.queue(
        ScriptedReply(
            "GET", "/v1/sessions/session-N7", httpx.Response(200, json={"status": "idle"})
        )
    )
    with structlog.testing.capture_logs() as logs:
        async with after.client() as new:
            assert (await orphan_card.read_orphan_turn(new, row())).text is None
    after.assert_consumed()
    assert [entry["event"] for entry in logs] == ["turn.orphan_result_read_failed"]
    assert logs[0]["error_type"] == type(error).__name__


@pytest.mark.parametrize("payload", [{}, {"id": None, "metadata": None}])
async def test_missing_consumed_status_keeps_the_sdk_none_default(
    payload: dict[str, object],
) -> None:
    after = ScriptedTransport()
    after.queue(*replies(payload, scenario="current"))
    async with after.client() as new:
        assert (await orphan_card.read_orphan_turn(new, row())).text is None
    after.assert_consumed()


@pytest.mark.parametrize(
    ("status", "known"),
    [
        ("running", True),
        ("rescheduling", True),
        ("terminated", False),
        (None, False),
        ("future-provider-status", False),
    ],
)
async def test_only_a_running_session_is_known_to_be_running(
    status: str | None, known: bool
) -> None:
    after = ScriptedTransport()
    after.queue(*replies({"status": status}, scenario="current"))
    async with after.client() as new:
        turn = await orphan_card.read_orphan_turn(new, row())
    assert (turn.finished, turn.known) == (False, known)


async def test_sdk_read_retries_and_then_replays_without_mutating_client_policy() -> None:
    after = ScriptedTransport()
    after.queue(*replies({"status": "idle"}, scenario="current", retry=True))
    async with after.client(max_retries=1) as new:
        assert (await orphan_card.read_orphan_turn(new, row())).text == "Recovered answer"
        assert new.max_retries == 1
    after.assert_consumed()
    assert [request.path for request in after.requests] == [
        "/v1/sessions/session-N7",
        "/v1/sessions/session-N7",
        "/v1/sessions/session-N7/events",
    ]


@pytest.mark.parametrize("account", [ACCOUNT, None])
async def test_read_authorizes_only_the_mapping_session_and_uses_its_tenant(
    monkeypatch: pytest.MonkeyPatch, account: UUID | None
) -> None:
    original = orphan_card.managed_agents
    observed: list[tuple[Scope, frozenset[tuple[str, str]]]] = []

    def capture(
        client: AsyncAnthropic, *, scope: Scope, resources: frozenset[tuple[str, str]]
    ) -> AnthropicManagedAgents:
        observed.append((scope, resources))
        return original(client, scope=scope, resources=resources)

    monkeypatch.setattr(orphan_card, "managed_agents", capture)
    transport = ScriptedTransport()
    transport.queue(*replies({"status": "running"}, scenario="current"))
    async with transport.client() as client:
        assert (await orphan_card.read_orphan_turn(client, row(account=account))).text is None
    transport.assert_consumed()
    assert len(observed) == 1
    scope, resources = observed[0]
    assert scope.tenant_id == str(TENANT)
    assert scope.account_id == (str(account) if account else "service")
    assert scope.authorization_id == "discord:completed_orphan_text"
    assert not scope.is_platform and not scope.is_legacy_host_authorized
    assert resources == frozenset({("session", "session-N7")})
