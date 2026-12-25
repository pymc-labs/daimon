"""What the kit needs from the caller, and what each case reports."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol
from uuid import uuid4

import httpx
from pydantic import JsonValue

from mux.drivers.selfhosted.wire import (
    Event,
    FilePart,
    InlineSkill,
    Limits,
    MCPServer,
    TurnRequest,
)

from ..fake_model_server import RecordedRequest, Reply, Step
from .client import HarnessClient


class ModelScripter(Protocol):
    """The fake model as the kit drives it; ``FakeModelServer`` satisfies this."""

    generations: dict[str, dict[str, Any]]  # what its gateway answers a usage lookup with

    def script(self, steps: Sequence[Step], *, conversation: str = ...) -> None: ...

    def requests_for(self, conversation: str | None = None) -> list[RecordedRequest]: ...


RestartHook = Callable[[], Awaitable[str | None]]
"""Stop the harness (abruptly if possible) and start a new one on the same home.
Return the new base URL if it changed."""


def default_mcp_tool_name(server: str, tool: str) -> str:
    """How the model sees an MCP tool (the OpenAI Agents SDK convention)."""
    return f"{server}__{tool}"


def identity_tool_name(name: str) -> str:
    """How the model sees a built-in tool (``bash``, ``read``, ``write``, ``edit``)."""
    return name


ListingSwitch = Callable[[bool], Awaitable[None]]
"""Make the fake provider's model list fail (``True``) or answer again (``False``)."""


@dataclass(frozen=True)
class FakeProvider:
    """A provider registered in the harness under test whose endpoint is the fake model server.

    Register one per API style the harness serves, each with a model entry per model name the
    cases use (the kit sends ``<provider id>/<unique name>``; a provider that lists models only
    explicitly needs a way to accept any name, or discovers them from the fake's ``/models``).
    """

    id: str
    price: Literal["reported", "table", "free"] = "reported"
    """The provider's ``price`` setting: whether a request's cost is the fake's ``cost``,
    computed by the host, or always zero."""
    web_search_tool: Mapping[str, JsonValue] | None = None
    """The tool the harness appends to ``tools`` when a turn asks for web search."""
    zero_retention: Mapping[str, JsonValue] | None = None
    """The fields the harness lays over a request when a turn asks for zero retention."""


@dataclass
class HarnessTarget:
    """A running harness plus the handles the kit uses to drive and observe it."""

    base_url: str
    token: str
    model: ModelScripter
    restart: RestartHook | None = None
    mcp_tool_name: Callable[[str, str], str] = default_mcp_tool_name
    tool_name: Callable[[str], str] = identity_tool_name
    """Maps a built-in tool name to the name the model sees, for engines that prefix them."""
    session_id: str = field(default_factory=lambda: f"conf-{uuid4().hex[:12]}")
    timeout_s: float = 20
    http_transport: httpx.AsyncBaseTransport | None = None
    """Optional transport, for a harness mounted in-process as an ASGI app."""
    providers: tuple[FakeProvider, ...] = ()
    """Providers that call the fake model; the cases about models, cost, effort,
    search and ``/v0/complete`` run once per entry and skip when there are none."""
    multi_session: bool = False
    """True when the harness runs one tool identity per session (``HARNESS_SESSION_MODE=multi``);
    only then can the isolation case say anything."""
    models_ttl_s: float = 0
    fail_listing: ListingSwitch | None = None
    """With the harness's model list cache lifetime, lets the stale-list case break discovery."""
    expire_turn_deadline: Callable[[HarnessClient, str], Awaitable[None]] | None = None
    """Optionally advance the harness's deadline timer for a turn already in flight."""


Status = Literal["pass", "skip", "fail"]


@dataclass(frozen=True)
class CaseResult:
    name: str
    status: Status
    detail: str = ""


class SkipCase(Exception):
    """Raised by a case the target cannot support; the reason is reported, never hidden."""


@dataclass
class TurnRun:
    request: TurnRequest
    conversation: str
    events: list[Event]

    def of(self, event_type: str) -> list[Event]:
        return [event for event in self.events if event.type == event_type]

    @property
    def types(self) -> list[str]:
        return [event.type for event in self.events]

    @property
    def outcome(self) -> str:
        return str(self.of("turn_ended")[-1].data["outcome"])


class CaseContext:
    """Per-case helpers: unique turn ids, a unique fake-model conversation, polling."""

    def __init__(self, target: HarnessTarget, client: HarnessClient, name: str) -> None:
        self.target = target
        self.client = client
        self.name = name
        self.conversation = f"conf-{name}-{uuid4().hex[:8]}"
        self._turns = 0
        self._arguments: dict[str, dict[str, Any]] = {}  # each scripted call's, by its id

    @property
    def session_id(self) -> str:
        return self.target.session_id

    def turn_request(
        self,
        text: str = "hello",
        *,
        instructions: str = "You are a conformance test agent.",
        tool_policy: dict[str, Literal["auto", "ask", "deny"]] | None = None,
        skills: list[InlineSkill] | None = None,
        mcp_servers: list[MCPServer] | None = None,
        max_tool_calls: int = 5,
        deadline_s: float = 60,
        max_cost_usd: str | None = None,
        command_s: float | None = None,
        model: str | None = None,
        session_id: str | None = None,
        files: Sequence[FilePart] = (),
        **options: object,
    ) -> TurnRequest:
        """A turn on the case's model; ``options`` are request fields such as ``effort``."""
        self._turns += 1
        tag = f"{self.conversation}-{self._turns}"
        limits = Limits(
            max_tool_calls=max_tool_calls,
            deadline_s=deadline_s,
            max_cost_usd=max_cost_usd,
            command_s=command_s,
        )
        return TurnRequest.model_validate(
            {
                "session_id": session_id or self.session_id,
                "turn_id": f"turn-{tag}",
                "idempotency_key": f"key-{tag}",
                "model": model or self.conversation,
                "instructions": instructions,
                "input": [
                    {"type": "text", "text": text},
                    *(part.model_dump(mode="json") for part in files),
                ],
                "mcp_servers": [server.model_dump() for server in mcp_servers or []],
                "skills": [skill.model_dump() for skill in skills or []],
                "limits": limits.model_dump(mode="json"),
                "tool_policy": tool_policy or {},
                **options,
            }
        )

    def qualified(self, provider: FakeProvider) -> str:
        """This case's model as ``provider`` serves it."""
        return f"{provider.id}/{self.conversation}"

    def tool(self, name: str) -> str:
        """The model-visible name of a built-in tool."""
        return self.target.tool_name(name)

    def script(self, *steps: Step) -> None:
        for step in steps:
            if isinstance(step, Reply):
                self._arguments |= {c.call_id: c.arguments for c in step.tool_calls if c.call_id}
        self.target.model.script(steps, conversation=self.conversation)

    def call_id(self, events: list[Event], scripted: str) -> str:
        """The harness's id of the call the model made as ``scripted``. A loop runs each call
        under an id of its own, never the model's, so the call is found by its input."""
        ids = [
            str(e.data["call_id"])
            for e in events
            if e.type == "tool_use" and e.data["input"] == self._arguments[scripted]
        ]
        check(len(ids) == 1, f"expected one tool_use for {scripted}, got {len(ids)}")
        return ids[0]

    def tool_result(self, events: list[Event], scripted: str) -> Event:
        call_id = self.call_id(events, scripted)
        matches = [e for e in events if e.type == "tool_result" and e.data["call_id"] == call_id]
        check(len(matches) == 1, f"expected one tool_result for {scripted}, got {len(matches)}")
        return matches[0]

    def model_requests(self) -> list[RecordedRequest]:
        return self.target.model.requests_for(self.conversation)

    def providers(self) -> tuple[FakeProvider, ...]:
        """The providers the case runs against; skips the case when the target names none."""
        if not self.target.providers:
            raise SkipCase("the target names no provider that calls the fake model")
        return self.target.providers

    async def start(self, request: TurnRequest) -> None:
        response = await self.client.submit(request)
        check(
            response.status_code == 202, f"POST /v0/turns answered {response.status_code}, not 202"
        )

    async def run_turn(self, request: TurnRequest | None = None) -> TurnRun:
        request = request or self.turn_request()
        await self.start(request)
        events = await self.client.wait_ended(request.session_id, request.turn_id)
        return TurnRun(request, self.conversation, events)

    async def wait_for_model_requests(self, count: int) -> None:
        try:
            async with asyncio.timeout(self.target.timeout_s):
                while len(self.model_requests()) < count:
                    await asyncio.sleep(0.02)
        except TimeoutError:
            raise AssertionError(
                f"model received {len(self.model_requests())} of {count} requests"
            ) from None


def check(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def text_of(value: object) -> str:
    return json.dumps(value, sort_keys=True)
