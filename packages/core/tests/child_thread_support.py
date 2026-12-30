"""The recorded fan-out (`fixtures/ma_subagents`) on the shared Managed Agents stand-in."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast
from uuid import UUID

import httpx
from anthropic import AsyncAnthropic
from anthropic._models import construct_type
from anthropic.types.beta import BetaManagedAgentsSession
from daimon.core.ma import SessionEvent
from daimon.core.scope import ResolvedConfig
from daimon.core.turn.admission import Admission
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.prepare import PreparedTurn, bind_recorder
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic
from mux.testing.drivers.anthropic.ma_models import ma_session, ma_session_agent

_FIXTURES = Path(__file__).parent / "fixtures" / "ma_subagents"

FANOUT = "sesn_01QZ6tcns4Sajq25PiciqxTg"
LEAD_MODEL = "claude-sonnet-5-5"
CHILD_MODEL = "claude-haiku-5-5"
FIRST = "sthr_018gXYbU9Qtg33oThot6H2eC"
SECOND = "sthr_01R5Thb4p93Bk69njqAiPAJf"


def recorded(stream: str) -> list[dict[str, Any]]:
    return [json.loads(line) for line in (_FIXTURES / f"{stream}.jsonl").read_text().splitlines()]


def _listed(name: str) -> list[dict[str, Any]]:
    return json.loads((_FIXTURES / f"{name}.json").read_text())["data"]


def coordinator_session(**kwargs: Any) -> BetaManagedAgentsSession:
    """The recorded session, its agent frozen with the roster it ran with."""
    lead, child, _ = _listed("threads")
    agent = ma_session_agent(id=lead["agent"]["id"], name=lead["agent"]["name"], model=LEAD_MODEL)
    roster = {"type": "coordinator", "agents": [child["agent"]]}
    frozen = type(agent).model_validate({**agent.model_dump(mode="json"), "multiagent": roster})
    return ma_session(id=FANOUT, agent=frozen, **kwargs)


class FanoutMA:
    """The session after its fan-out turn, and every request it was sent."""

    def __init__(self, session: BetaManagedAgentsSession | None = None) -> None:
        self.state = FakeSessionsState(ma=FakeMAState())
        self.state.sessions[FANOUT] = session or coordinator_session()
        self.state.events[FANOUT] = recorded("fanout")
        self.state.threads[FANOUT] = _listed("threads")
        self.state.thread_events = {
            FIRST: _listed("thread_events_t6H2eC"),
            SECOND: _listed("thread_events_AiPAJf"),
        }
        self.requests: list[tuple[str, str]] = []
        self.fail: Callable[[str], bool] = lambda path: False
        serve = make_fake_sessions_handler(self.state)

        def handle(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            self.requests.append((request.method, path))
            if self.fail(path):
                error = {"type": "api_error", "message": "Internal server error"}
                return httpx.Response(
                    500,
                    headers={"x-should-retry": "false"},  # the SDK would wait before it retries
                    json={"type": "error", "error": error},
                )
            return serve(request)

        self.handle = handle
        self.client: AsyncAnthropic = build_fake_anthropic(handle)

    def thread(self, thread_id: str) -> dict[str, Any]:
        return next(t for t in self.state.threads[FANOUT] if t["id"] == thread_id)

    def until_listed_again(self, thread_id: str) -> Callable[[str], bool]:
        """For `fail`: this thread can't be read before the session's threads are listed twice,
        which the last render does once."""
        return lambda path: thread_id in path and self.thread_requests().count(("GET", "")) < 2

    def thread_requests(self) -> list[tuple[str, str]]:
        """What was asked of the session's threads, as (method, rest of the path)."""
        prefix = f"/v1/sessions/{FANOUT}/threads"
        return [(m, p.removeprefix(prefix)) for m, p in self.requests if p.startswith(prefix)]


def prepared_fanout(deps: TurnDeps, *, tenant_id: UUID, account_id: UUID) -> PreparedTurn:
    """The next turn on the recorded session."""
    record = bind_recorder(
        deps,
        tenant_id=tenant_id,
        external_user_id="user-1",
        ma_session_id=FANOUT,
        model_id=LEAD_MODEL,
    )
    admission = Admission(
        account_id=account_id,
        agent=ma_agent(id="ag_1", tenant_id=tenant_id, model=LEAD_MODEL),
        environment=ma_environment(id="env_1", tenant_id=tenant_id),
        config=ResolvedConfig(agent_name="daimon", environment_name="default"),
        memory_read_only=False,
    )
    return PreparedTurn(
        admission=admission,
        ma_session_id=FANOUT,
        mapping_id=None,
        watermark=None,
        reused=True,
        session_account_id=account_id,
        _record=record,
    )


def session_events(events: list[dict[str, Any]]) -> list[SessionEvent]:
    """As the SDK gives them: a type it does not know yet (`session.usage`) passes too."""
    return [cast(SessionEvent, construct_type(type_=SessionEvent, value=e)) for e in events]


def web_search(use_id: str, *, failed: bool = False) -> list[dict[str, Any]]:
    """A search's use and its result, in the shape of the one tool call a child recorded."""
    events = _listed("thread_events_t6H2eC")
    use, result = (e for e in events if e["type"] in ("agent.tool_use", "agent.tool_result"))
    return [
        {**use, "id": use_id, "name": "web_search"},
        {**result, "id": f"{use_id}_result", "tool_use_id": use_id, "is_error": failed},
    ]


def model_calls(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [e for e in events if e["type"] == "span.model_request_end"]
