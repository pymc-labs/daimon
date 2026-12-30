"""The recorded fan-out (`fixtures/ma_subagents`) on the shared Managed Agents stand-in."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

import httpx
from anthropic import AsyncAnthropic
from anthropic._models import construct_type
from anthropic.types.beta import BetaManagedAgentsSession
from daimon.core.ma import SessionEvent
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
                return httpx.Response(500, json={"type": "error", "error": error})
            return serve(request)

        self.client: AsyncAnthropic = build_fake_anthropic(handle)

    def thread(self, thread_id: str) -> dict[str, Any]:
        return next(t for t in self.state.threads[FANOUT] if t["id"] == thread_id)

    def thread_requests(self) -> list[tuple[str, str]]:
        """What was asked of the session's threads, as (method, rest of the path)."""
        prefix = f"/v1/sessions/{FANOUT}/threads"
        return [(m, p.removeprefix(prefix)) for m, p in self.requests if p.startswith(prefix)]


def session_events(events: list[dict[str, Any]]) -> list[SessionEvent]:
    """As the SDK gives them: a type it does not know yet (`session.usage`) passes too."""
    return [cast(SessionEvent, construct_type(type_=SessionEvent, value=e)) for e in events]


def model_calls(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [e for e in events if e["type"] == "span.model_request_end"]
