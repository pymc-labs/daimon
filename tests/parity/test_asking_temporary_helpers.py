"""An agent sets up a temporary helper through its real tool, and the turn runs it.

`team` is the agent, on Claude, with the providers' wires scripted. What a helper sends of the
agent that asked is `test_temporary_helpers.py`'s; here it is asked for, asked again, refused,
stopped and paid for.
"""

from __future__ import annotations

import asyncio
import json
import re
import socket
from collections import defaultdict
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, cast

import httpx
import pytest
from anthropic.types.beta import (
    BetaCloudConfig,
    BetaLimitedNetwork,
    BetaManagedAgentsAgent,
    BetaManagedAgentsAgentReference,
    BetaManagedAgentsMultiagent,
)
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import helpers as tool
from daimon.adapters.mcp.tools._session_gate import session_card_gap
from daimon.adapters.mcp.tools.agents import _fork_agent_impl  # pyright: ignore[reportPrivateUsage]
from daimon.core import helpers, output_delivery
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.capability_tools import ISOLATED_AGENT_TOOLS
from daimon.core.channel_backend import record_born_backend
from daimon.core.confirmation import AskedBy, ConfirmationAnswer, ConfirmationPrompt
from daimon.core.defaults.owned import owned_scope
from daimon.core.features.service import set_workspace_feature
from daimon.core.helper_folder import one_file
from daimon.core.helper_spend import BUDGET_SPENT, UNPRICED
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.pricing import provider_prices
from daimon.core.provider_turn_cost import LATE_TURN_COSTS
from daimon.core.scope import ScopeContext, TenantScopeRef
from daimon.core.stores import (
    agent_owners,
    agent_tool_rules,
    connections,
    helper_asks,
    helper_folder,
    scoped_config_write,
    selfhosted_catalog,
    tenant_ledger,
    thread_models,
    turn_origins,
    usage_events,
)
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.agent_tool_rules import Rule
from daimon.core.stores.domain import FeatureTarget, Role, TurnOriginRow, helper_thread_key
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.scoped_config_read import resolve
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.temporary_helpers import SANDBOX_TOOLS
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn import host_spend_cap
from daimon.core.turn.admission import admit
from daimon.core.turn.helper_sessions import HELPER_SESSIONS
from daimon.core.turn.outcomes import (
    HelperLine,
    SideCost,
    TurnObservation,
    current_outcome,
    drain_outcomes,
)
from daimon.core.turn_hold import RequesterOrg
from daimon.core.turn_origin import turn_origin
from daimon.core.usage_sweep import sweep_headless_usage
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent
from daimon.testing.shared_connections import FakeServer
from daimon.testing.shared_connections import tool as listed_tool
from fastmcp.exceptions import ToolError
from mux.contracts.ids import ModelRef, Provider, ResourceRef
from mux.contracts.resources import AgentPatch, AgentSpec, MCPConnection, ToolSpec
from mux.contracts.usage import UsageObservation
from mux.profiles.gemini import INLINE_REUSE
from mux.profiles.openai import PERSISTENT_WORKSPACE
from mux.testing.drivers.anthropic.ma import MARouter, NotHandled
from mux.testing.drivers.anthropic.ma_models import EMPTY_CLOUD_CONFIG, ma_model_usage
from mux.testing.fake_model_server import say
from sqlalchemy import text

from packages.adapters.mcp.tests.harness import auth_identity

from .selfhosted_e2e import (
    ASK,
    CHANNEL,
    OTHER_MODEL,
    PERSON,
    PLATFORM,
    PROMPT,
    THREAD,
    answer,
    replying,
)
from .test_selfhosted_moves import CLAUDE, OPENAI, A, Choice, ClaudeWire, _asks
from .test_selfhosted_moves import moves as moves
from .test_temporary_helpers import BACKENDS, DAIMON, GEMINI, NOTES, SANDBOX, Team, _sent
from .test_temporary_helpers import team as team

pytestmark = pytest.mark.usefixtures("provider_keys")

GATED = "delete_post"
"""Waits for the person's Approve on every turn."""
EXTRA = "https://extra.example/mcp"
CONNECTIONS_ONLY = "connections only"
LONG_AGO = datetime(2000, 1, 1, tzinfo=UTC)
PIECES = ("event_start", "event_delta")
"""Claude's events for a message being written, which it keeps no record of."""


def _spent(output_tokens: int) -> dict[str, Any]:
    """Claude's event for a model request that wrote `output_tokens`."""
    return {
        "type": "span.model_request_end",
        "id": "evt_spent",
        "is_error": False,
        "model_request_start_id": "evt_start",
        "model_usage": ma_model_usage(input_tokens=0, output_tokens=output_tokens).model_dump(
            mode="json"
        ),
        "processed_at": datetime.now(UTC).isoformat(),
    }


def _said(words: str) -> dict[str, Any]:
    """Claude's event for something a turn says before it is over."""
    return {
        "type": "agent.message",
        "id": "evt_said",
        "content": [{"type": "text", "text": words}],
        "processed_at": datetime.now(UTC).isoformat(),
    }


def _writing(words: str) -> list[dict[str, Any]]:
    """Claude's events for a message it has not finished (documented, never seen live)."""
    message = {"id": "evt_writing", "type": "agent.message"}
    piece = {"type": "content_delta", "index": 0, "content": {"type": "text", "text": words}}
    return [
        {"type": "event_start", "event": message},
        {"type": "event_delta", "event_id": message["id"], "delta": piece},
    ]


def _ran_a_command() -> dict[str, Any]:
    """Claude's event for a call to the sandbox's shell."""
    return {
        "type": "agent.tool_use",
        "id": "evt_ran",
        "name": "bash",
        "input": {"command": "make report.txt"},
        "evaluated_permission": "allow",
        "processed_at": datetime.now(UTC).isoformat(),
    }


class _Live(httpx.AsyncByteStream):
    """A session's events from when it is opened: Daimon listens before it sends a message.
    The pieces of a message being written go only to those who asked for them."""

    def __init__(self, call: httpx.Request) -> None:
        self.events: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.pieces = "event_deltas" in str(call.url.params)
        self.sent = self.asked = 0

    def send(self, event: dict[str, Any]) -> None:
        if self.pieces or event["type"] not in PIECES:
            self.sent += 1
            self.events.put_nowait(event)

    @property
    def handled(self) -> bool:
        """The next event was asked for, so all before it were dealt with."""
        return self.asked > self.sent

    async def __aiter__(self) -> AsyncIterator[bytes]:
        while True:
            self.asked += 1
            event = await self.events.get()
            yield f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode()


@dataclass
class Script:
    """Claude turns that do more than answer at once, told apart by a word of their message."""

    wire: ClaudeWire
    steps: dict[str, list[dict[str, Any]]]
    """The events a message holding this word starts with; its answer then waits."""
    waiting: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    """By session, the rest of a turn until it is stopped, its write is answered or `finish`."""
    listening: defaultdict[str, list[_Live]] = field(default_factory=lambda: defaultdict(list))

    def __post_init__(self) -> None:
        events = r"/v1/sessions/([^/]+)/events"
        self.wire.router.routes[:0] = [
            ("POST", re.compile(events), self._post),
            ("GET", re.compile(rf"{events}/stream"), self._listen),
        ]

    def _post(self, call: httpx.Request, match: re.Match[str]) -> httpx.Response:
        session, [event] = match[1], json.loads(call.content)["events"]
        if event["type"] != "user.message":
            self.finish(session)
            return httpx.Response(200, json={"data": [{**event, "id": "evt_sent"}]})
        sent, words = self.wire._send(call, match), event["content"][0]["text"]  # pyright: ignore[reportPrivateUsage]
        said, *answer = self.wire.events[session][-3:]
        del self.wire.events[session][-3:]
        self._emit(session, [said])
        for word, step in self.steps.items():
            if word in words:
                self._emit(session, step)
                self.waiting[session] = answer
                self.wire.sessions[session]["status"] = "running"
                return sent
        self._emit(session, answer)
        return sent

    def _listen(self, call: httpx.Request, match: re.Match[str]) -> httpx.Response:
        self.listening[match[1]].append(live := _Live(call))
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=live)

    def _emit(self, session: str, events: list[dict[str, Any]]) -> None:
        self.wire.events[session] += [e for e in events if e["type"] not in PIECES]
        for live in self.listening[session]:
            for event in events:
                live.send(event)

    def copy_worked(self, session: str, output_tokens: int) -> str:
        """The session's agent put a new copy of itself to work, which is done. The event of
        what it used, which only the copy's own thread lists."""
        threads = self.wire.copies.threads.setdefault(session, [])
        thread, agent = f"sthr_{session}_{len(threads) + 1}", self.wire.sessions[session]["agent"]
        at, spent = datetime.now(UTC).isoformat(), {**_spent(output_tokens), "id": f"evt_{thread}"}
        about = {"session_thread_id": thread, "agent_name": agent["name"], "processed_at": at}
        self._emit(session, [{"type": "session.thread_created", "id": f"{thread}_new", **about}])
        threads.append(
            {
                "id": thread,
                "type": "session_thread",
                "session_id": session,
                "parent_thread_id": "sthr_lead",
                "agent": agent,
                "status": "idle",
                "created_at": at,
                "updated_at": at,
                "archived_at": None,
            }
        )
        self.wire.copies.thread_events[thread] = [spent]
        return spent["id"]

    def finish(self, session: str) -> None:
        self.wire.sessions[session]["status"] = "idle"
        self._emit(session, self.waiting.pop(session, []))


@dataclass
class Turn:
    """One message being answered by the team's agent, which asks helpers with its tools."""

    team: Team
    runtime: McpRuntime
    auth: Any
    origin: TurnOriginRow
    card: TurnObservation

    async def ask(self, helper: str, message: str = "Do the job", **given: Any) -> Any:
        given.setdefault("wait", True)
        if helper == "new":
            given.setdefault("title", "A job")
        return await tool._ask_helper_impl(  # pyright: ignore[reportPrivateUsage]
            self.runtime,
            self.auth,
            origin_context_id=str(self.origin.id),
            helper=helper,
            message=message,
            **given,
        )

    async def wait(self, *asks: Any) -> list[Any]:
        found = await tool._wait_for_helpers_impl(  # pyright: ignore[reportPrivateUsage]
            self.runtime,
            self.auth,
            origin_context_id=str(self.origin.id),
            ask_ids=[ask.ask_id for ask in asks],
        )
        return found.answers

    async def list(self) -> Any:
        return await tool._list_helpers_impl(  # pyright: ignore[reportPrivateUsage]
            self.runtime, self.auth, origin_context_id=str(self.origin.id)
        )

    async def stop(self, ask: Any) -> Any:
        return await tool._stop_helper_impl(  # pyright: ignore[reportPrivateUsage]
            self.runtime, self.auth, origin_context_id=str(self.origin.id), ask_id=ask.ask_id
        )

    async def drawn(self, *lines: HelperLine) -> bool:
        async def shown() -> bool:
            return self.card.helpers == lines

        return await eventually(shown)

    async def read(self, store: Any, **where: Any) -> Any:
        async with self.team.moves.e2e.sessionmaker() as db:
            return await store(db, tenant_id=self.origin.tenant_id, **where)

    @property
    def first_key(self) -> str:
        """The key of this turn's first temporary helper."""
        return helper_thread_key(THREAD, "new~1", turn=self.origin.id)

    async def picks(self) -> dict[str, Any]:
        """The model kept for this conversation, and for its first temporary helper."""
        return await self.read(
            thread_models.get_thread_choices,
            platform=PLATFORM,
            thread_ids=[THREAD, self.first_key],
        )


def _host(team: Team) -> None:
    """Daimon's server at a public address, as every provider but a self-hosted one needs it."""
    moves, e2e = team.moves, team.moves.e2e
    if str(e2e.deps.mcp.public_url) != DAIMON:
        team.serve(DAIMON)
        mcp = e2e.deps.mcp.model_copy(update={"public_url": DAIMON})
        moves.settings = moves.settings.model_copy(update={"mcp": mcp})
        e2e.deps = replace(e2e.deps, mcp=mcp, public_url=DAIMON, settings=moves.settings)


@asynccontextmanager
async def _asking(
    team: Team,
    *,
    role: Role = Role.ADMIN,
    hosted: bool = True,
    confirm: Any = None,
    deadline: datetime | None = None,
    guarded: bool = True,
) -> AsyncIterator[Turn]:
    """Unless `guarded`, a test may move the loop's clock by more than a minute."""
    moves, e2e = team.moves, team.moves.e2e
    if hosted:
        _host(team)
    admission = await admit(
        e2e.deps,
        origin="chat",
        attended=None,
        tenant_id=e2e.tenant_id,
        requester_org=RequesterOrg.HOST,
        platform=PLATFORM,
        external_user_id=PERSON,
        channel_id=CHANNEL,
        thread_id=THREAD,
        now=datetime.now(UTC),
    )
    card = TurnObservation(e2e.sessionmaker, e2e.tenant_id, PLATFORM)
    async with (
        hang_limit("the turn and its helpers") if guarded else nullcontext(),
        turn_origin(
            e2e.sessionmaker,
            tenant_id=e2e.tenant_id,
            account_id=admission.account_id,
            platform=PLATFORM,
            parent_channel_id=CHANNEL,
            thread_id=THREAD,
            responder_ma_agent_id=admission.agent.id,
            responder_name=admission.config.agent_name or admission.agent.name,
            role=Role.USER,
            sender_foreign=False,
            shared_channel=False,
            platform_channel_id=CHANNEL,
            chat_session_id="asking",
        ) as origin,
    ):
        with card.activate():
            async with helpers.serve_helpers(
                e2e.deps,
                admission,
                origin="chat",
                deadline=deadline,
                confirm_write=confirm,
                provider_action=None,
            ):
                yield Turn(
                    team,
                    McpRuntime(
                        session_factory=e2e.sessionmaker,
                        client=e2e.deps.anthropic,
                        settings=moves.settings,
                        deployment_default=e2e.deps.deployment_default,
                    ),
                    auth_identity(
                        admission.account_id,
                        e2e.tenant_id,
                        role=role,
                        platform=PLATFORM,
                        platform_user_id=PERSON,
                        chat_session_id="asking",
                    ),
                    origin,
                    card,
                )


@pytest.fixture(autouse=True)
def fast_polls(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tool, "_POLL_S", 0.01)
    monkeypatch.setattr(helpers, "POLL_S", 0.01)
    monkeypatch.setattr(helpers, "IDLE_POLL_S", 0.01)
    monkeypatch.setattr(output_delivery, "_MIN_SETTLE_S", 0.01)


async def _hire(
    team: Team, agent_id: str, name: str, *, made: datetime, leads_itself: bool = False
) -> BetaManagedAgentsAgent:
    """Another agent of the person's, made at `made`, with Daimon's server and one of its own."""
    wire, e2e = team.moves.claude, team.moves.e2e
    urls = {"daimon-mcp": str(e2e.deps.mcp.public_url), "extra": EXTRA}
    agent = ma_agent(
        id=agent_id,
        name=name,
        model=wire.agent.model.id,
        tenant_id=e2e.tenant_id,
        mcp_servers=[{"name": n, "type": "url", "url": url} for n, url in urls.items()],
        tools=[
            _asks("agent_toolset_20260401", "always_allow"),
            *(_asks("mcp_toolset", "always_allow", mcp_server_name=n) for n in urls),
        ],
        created_at=made,
    )
    if leads_itself:
        own = BetaManagedAgentsAgentReference(id=agent_id, type="agent", version=agent.version)
        agent.multiagent = BetaManagedAgentsMultiagent(type="coordinator", agents=[own])
    helper, served = wire.agent, MARouter()

    def create(call: httpx.Request, match: re.Match[str]) -> httpx.Response:
        asked = json.loads(call.content)["agent"]
        if (asked if isinstance(asked, str) else asked["id"]) != agent.id:
            raise NotHandled
        wire.agent = agent
        try:
            return wire._create(call, match)  # pyright: ignore[reportPrivateUsage]
        finally:
            wire.agent = helper

    served.add_agent_list(helper, agent)
    served.add_agent(agent)
    served.add("POST", r"/v1/sessions", create)
    wire.router.routes[:0] = served.routes
    await _own(team, agent.id)
    return agent


async def _own(team: Team, agent_id: str) -> None:
    """The person owns the agent, so they may use it."""
    e2e = team.moves.e2e
    async with e2e.sessionmaker.begin() as db:
        await agent_owners.set_owner(
            db,
            tenant_id=e2e.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=e2e.tenant_id, ma_agent_id=agent_id),
            owner_account_id=e2e.account_id,
            source="created",
        )


def _changed(
    team: Team, agent: BetaManagedAgentsAgent, at: datetime, *, unread: bool = False, **to: Any
) -> None:
    """`agent`, a record of Claude's, saved again at `at` with `to`; its last version stays."""
    was, served = agent.model_dump(mode="json"), MARouter()
    for name, value in {**to, "version": agent.version + 1, "updated_at": at}.items():
        setattr(agent, name, value)
    now = agent.model_dump(mode="json")

    def version(call: httpx.Request, _: re.Match[str]) -> httpx.Response:
        if call.url.params.get("version") != str(was["version"]):
            return httpx.Response(200, json=now)
        if unread:
            return httpx.Response(404, json={"error": {"type": "not_found_error", "message": ""}})
        return httpx.Response(200, json=was)

    served.add("GET", rf"/v1/agents/{agent.id}", version)
    team.moves.claude.router.routes[:0] = served.routes


def _builtins(agent: BetaManagedAgentsAgent, *off: str) -> list[Any]:
    """`agent`'s toolsets, with the built-in tools `off` off and the others on."""
    tools: list[Any] = []
    for own in agent.tools:
        if own.type == "agent_toolset_20260401":
            asks = _asks(own.type, "always_allow")
            asks["configs"] = [{**asks["default_config"], "name": n, "enabled": False} for n in off]
            own = type(own).model_validate(asks)
        tools.append(own)
    return tools


async def _switch_off(team: Team, key: str) -> None:
    await _set_here(team, key, "off")


async def _set_here(team: Team, key: str, value: str) -> None:
    """A feature set for the workspace."""
    e2e = team.moves.e2e
    async with e2e.sessionmaker.begin() as db:
        await set_workspace_feature(
            db,
            None,
            tenant_id=e2e.tenant_id,
            platform=PLATFORM,
            key=key,
            value=value,
            account_id=None,
            surface="cli",
        )


async def _credit(team: Team, usd: int) -> None:
    e2e = team.moves.e2e
    async with e2e.sessionmaker.begin() as db:
        await tenant_ledger.insert_entry(
            db,
            tenant_id=e2e.tenant_id,
            delta_usd=Decimal(usd),
            reason="manual_credit",
            idempotency_key="more",
        )


@pytest.mark.parametrize(
    ("said", "name", "reply"),
    [
        ("Astra", "GPT-6.3 Astra", "answer turn-1"),
        # The gateway's name for `OTHER_MODEL`; Daimon names a model by its id.
        ("DeepSeek V4.1", "M2", "Done"),
    ],
    ids=["openai", "selfhosted"],
)
async def test_another_models_answer_leaves_no_agent_and_no_model_behind(
    team: Team, said: str, name: str, reply: str
) -> None:
    e2e, claude = team.moves.e2e, team.moves.claude
    async with e2e.sessionmaker.begin() as db:
        setup = await selfhosted_catalog.get_setup(db, tenant_id=e2e.tenant_id)
        assert setup is not None
        named = [
            row.model_copy(update={"name": "DeepSeek: DeepSeek V4.1"})
            if row.model_id == OTHER_MODEL
            else row
            for row in await selfhosted_catalog.load_models(db, setup)
        ]
        await selfhosted_catalog.replace_models(db, setup, named)
    e2e.pi.script(replying("Done"))
    e2e.gateway.script([say("Working")])

    hosted = name.startswith("GPT")
    async with _asking(team, hosted=hosted) as turn:
        answer = await turn.ask("new", model=said, title="Second opinion")
        assert (answer.status, answer.helper, answer.reply) == ("done", name, reply)
        assert await turn.drawn(HelperLine(name, "Second opinion", "done"))
        kept = list(await turn.picks())
        assert kept == [turn.first_key], "its own, never the conversation's"

    assert not await turn.picks()
    assert not [c for c in claude.calls if c.method == "POST" and c.url.path == "/v1/agents"]

    # The next message's first helper has nothing of this one.
    async with _asking(team, hosted=hosted) as turn:
        answer = await turn.ask("new")
        assert (answer.helper, answer.reply) == ("Helper", "From Claude")


async def _two_turns(team: Team, helper: str, *, hosted: bool, **given: Any) -> None:
    """The same ask in two turns of one thread; the second's helper is asked twice."""
    e2e, held = team.moves.e2e, list[str]()

    async def ask(turn: Turn, helper: str, message: str, **given: Any) -> Any:
        e2e.pi.script(replying("Done"))
        e2e.gateway.script([say("Working")])
        answer = await turn.ask(helper, message, **given)
        assert answer.status == "done", answer.reply
        # Its session: a Claude one, or the provider conversation in its slot.
        held.append(await _session_of(team))
        return answer

    async with _asking(team, hosted=hosted) as turn:
        await ask(turn, helper, "ALPHA-MARK", **given)
    before = [len(wire) for wire in team.wires()]
    async with _asking(team, hosted=hosted) as turn:
        first = await ask(turn, helper, "BETA-MARK", **given)
        await ask(turn, first.ask_id, "GAMMA-MARK")
    new = (call for wire, n in zip(team.wires(), before, strict=True) for call in wire[n:])
    sent = "\n".join(map(_sent, new))
    assert "BETA-MARK" in sent and "GAMMA-MARK" in sent
    assert "ALPHA-MARK" not in sent, "an earlier turn's helper is another helper"
    alpha, beta, gamma = held
    assert alpha != beta == gamma, "asked again in one turn, a helper goes on"


async def _session_of(team: Team) -> str:
    """The session of the helper's turn that ran last."""
    await drain_outcomes()
    async with team.moves.e2e.sessionmaker() as db:
        live = await db.execute(
            text(
                "SELECT session_id FROM turn_outcomes WHERE origin = 'helper' "
                "ORDER BY started_at DESC LIMIT 1"
            )
        )
    return str(live.scalar_one())


@BACKENDS
async def test_a_helper_never_starts_with_an_earlier_turns_conversation(
    team: Team, to: Choice
) -> None:
    await _two_turns(team, "new", hosted=to != A, model=":".join(to))


@pytest.mark.parametrize("to", [OPENAI, GEMINI], ids=lambda to: to[0])
async def test_a_copy_never_starts_with_an_earlier_turns_conversation(
    team: Team, to: Choice
) -> None:
    _leads_itself(team)
    await team.moves.choose("setting", to)
    await _two_turns(team, "self", hosted=True)


async def test_a_helper_asked_again_goes_on_even_after_it_was_stopped(team: Team) -> None:
    claude, script = team.moves.claude, Script(team.moves.claude, {"WAIT": []})

    async def working() -> bool:
        return bool(script.waiting)

    async with _asking(team) as turn:
        first = await turn.ask("new", "WAIT", model="Opus", tools=["daimon-mcp"], wait=False)
        assert await eventually(working)
        assert (await turn.stop(first)).status == "stopped"
        again = await turn.ask(first.ask_id, "Go on")
        assert (again.status, again.helper) == ("done", "Claude Opus 5.6")
        with pytest.raises(ToolError, match="keeps its model and tools"):
            await turn.ask(first.ask_id, "Go on", tools=["web_search"])

    [session] = claude.sessions.values()
    assert session["agent"]["model"]["id"] == "claude-opus-5-6"
    assert [server["name"] for server in session["agent"]["mcp_servers"]] == ["daimon-mcp"]
    assert "WAIT" in claude.prompts[0] and "Go on" in claude.prompts[1]


@pytest.mark.parametrize("grace", [15, 0], ids=["at-once", "waited-for"])
async def test_a_stopped_helper_hands_over_what_it_had_written(
    team: Team, monkeypatch: pytest.MonkeyPatch, grace: int
) -> None:
    """From `stop_helper`, or from `wait_for_helpers` when stopping takes longer. All of a long
    one is in the folder, with the files it saved."""
    texts = {"SHORT": "Half done.", "LONG": "word " * helpers.MAX_REPLY_CHARS}
    steps = {key: [_ran_a_command(), _said(said), _spent(1)] for key, said in texts.items()}
    Script(team.moves.claude, steps)
    head = "Helper was stopped before it finished.\n\nWhat it had written so far, unfinished:\n"

    async with _asking(team) as turn:

        async def stopped(word: str) -> Any:
            before = len(turn.card.side_costs)
            ask = await turn.ask("new", word, title=word, wait=False)

            async def heard() -> bool:
                costs = list(turn.card.side_costs.values())[before:]
                return any(cost.refs for cost in costs)

            assert await eventually(heard), "what it spent comes after what it wrote"
            with monkeypatch.context() as patched:
                patched.setattr(tool, "STOP_GRACE_S", grace)
                patched.setattr(output_delivery, "_POLL_DELAYS_S", (0.0,))  # One listing settles.
                answer = await turn.stop(ask)
                if not grace:
                    assert answer.status == "running"
                    [answer] = await turn.wait(ask)
            assert answer.status == "stopped"
            return answer

        short = await stopped("SHORT")
        assert short.reply == f"{head}Half done."
        assert [file.path for file in short.files] == ["SHORT/report.txt"]
        long = await stopped("LONG")
        assert long.reply.startswith(head) and "LONG/reply.md" in long.reply
        assert {file.path for file in long.files} == {"LONG/reply.md", "LONG/report.txt"}
        async with team.moves.e2e.sessionmaker() as db:
            kept = await helper_folder.read_file(db, origin_id=turn.origin.id, path="LONG/reply.md")
        assert kept == f"{head}{texts['LONG'].strip()}".encode()


def _writes(
    team: Team, to: Choice, words: str
) -> tuple[Callable[[], Awaitable[bool]], Callable[[], Any]]:
    """The next helper on `to` gets as far as `words` of its answer: whether Daimon has heard
    them, and whether the provider was told to stop it."""
    claude, openai, gemini, e2e = team.moves.claude, team.moves.openai, team.gemini, team.moves.e2e

    def once(seen: Callable[[], bool]) -> Callable[[], Awaitable[bool]]:
        async def check() -> bool:
            return seen()

        return check

    if to == CLAUDE:
        listening = Script(claude, {"WRITE": _writing(words)}).listening
        return (
            once(lambda: any(live.sent and live.handled for [live] in listening.values())),
            lambda: any(b"user.interrupt" in call.content for call in claude.calls),
        )
    if to == OPENAI:
        openai.running, openai.writing = True, words
        return once(openai.handled.is_set), lambda: openai.cancelled
    if to == GEMINI:
        gemini.running, gemini.writing = True, words
        return once(gemini.handled.is_set), lambda: gemini.cancelled
    # Its model is asked once more after them, so that its stream tells a usage after them.
    e2e.pi.script([PROMPT, *answer(words)[:2], ASK])
    e2e.gateway.script([say("Working")])

    async def read_on() -> bool:
        async with e2e.sessionmaker() as db:
            usage = text("SELECT 1 FROM journal WHERE event ->> 'type' = 'usage.observed'")
            return await db.scalar(usage) is not None

    return read_on, lambda: any(c["type"] == "abort" for c in e2e.pi.records("command"))


@pytest.mark.parametrize("late", [False, True], ids=["stopped", "out-of-time"])
@BACKENDS
async def test_a_helper_cut_short_is_ended_at_its_provider_and_hands_over_the_message_it_was_writing(
    team: Team, monkeypatch: pytest.MonkeyPatch, to: Choice, late: bool
) -> None:
    heard, ended = _writes(team, to, "It costs $4 a")
    loop = asyncio.get_running_loop()
    started, deadline = loop.time(), datetime.now(UTC) + timedelta(seconds=75)

    async with _asking(team, hosted=to != A, deadline=deadline) as turn:
        ask = await turn.ask("new", "WRITE", model=":".join(to), wait=False)

        assert await eventually(heard)
        assert not ended()
        if late:
            # 50 of the turn's 75 seconds pass. Its helpers have until 60, and are told before.
            ahead = started + 50 - loop.time()
            monkeypatch.setattr(loop, "time", lambda now=loop.time: now() + ahead)
            [cut] = await turn.wait(ask)
        else:
            cut = await turn.stop(ask)
        assert ended(), "it must not go on at its provider"

    how = "ran out of time" if late else "was stopped"
    assert (cut.status, cut.reply) == (
        "failed" if late else "stopped",
        f"{ask.helper} {how} before it finished.\n\n"
        "What it had written so far, unfinished:\nIt costs $4 a",
    )


@pytest.fixture
def ended_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ending a helper's session is tried once, not again as time passes."""
    monkeypatch.setattr(HELPER_SESSIONS, "_delays", (0.0,))


async def test_a_temporary_helpers_claude_session_ends_with_the_turn_and_a_saved_ones_stays(
    team: Team, ended_once: None
) -> None:
    async with _asking(team) as turn:
        await _hire(team, "agent_reviewer", "Reviewer", made=LONG_AGO)
        assert (await turn.ask("new")).status == "done"
        assert (await turn.ask("Reviewer")).status == "done"
        assert await _open(team) == {"sess_1", "sess_2"}, "both may still be asked again"
    await HELPER_SESSIONS.wait()
    assert await _open(team) == {"sess_2"}, "only a saved agent goes on in a later turn"
    assert team.moves.claude.sessions["sess_2"]["archived_at"] is None


async def test_a_temporary_helpers_claude_session_that_still_runs_is_interrupted_then_archived(
    team: Team, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its Stop never arrived: Claude keeps it running, and billed, after the turn is over."""
    monkeypatch.setattr(HELPER_SESSIONS, "_delays", (0.0, 0.0))
    claude, sent = team.moves.claude, list[str]()

    def interrupted(call: httpx.Request, match: re.Match[str]) -> httpx.Response:
        [event] = json.loads(call.content)["events"]
        sent.append(event["type"])
        claude.sessions[match[1]]["status"] = "idle"
        return httpx.Response(200, json={"data": [{**event, "id": "evt_sent"}]})

    async with _asking(team) as turn:
        assert (await turn.ask("new")).status == "done"
        claude.sessions["sess_1"]["status"] = "running"
        claude.router.routes.insert(
            0, ("POST", re.compile(r"/v1/sessions/([^/]+)/events"), interrupted)
        )
    await HELPER_SESSIONS.wait()
    assert sent == ["user.interrupt"], "it must be told to stop, once"
    assert claude.sessions["sess_1"]["archived_at"], "the next try must archive it"


async def _open(team: Team) -> set[str]:
    """The Claude sessions neither archived nor out of use."""
    async with team.moves.e2e.sessionmaker() as db:
        rows = await db.execute(
            text("SELECT ma_session_id FROM thread_sessions WHERE status='live'")
        )
        live = {row[0] for row in rows}
    sessions = team.moves.claude.sessions
    return {key for key in live if sessions[key]["archived_at"] is None}


@pytest.mark.parametrize("told", [True, False], ids=["usage-told", "usage-not-told"])
async def test_a_temporary_helpers_openai_session_goes_once_its_usage_is_final(
    team: Team, ended_once: None, told: bool
) -> None:
    openai = team.moves.openai
    if not told:
        openai.usage = None
    async with _asking(team) as turn:
        assert (await turn.ask("new", model="Astra")).status == "done"
        assert not openai.deleted, "it may still be asked again"
    await HELPER_SESSIONS.wait()
    assert openai.deleted == told, "what it cost can only be read from the session"


async def test_a_helpers_session_that_cannot_be_ended_never_troubles_the_turn(
    team: Team, ended_once: None
) -> None:
    team.moves.claude.router.routes.insert(
        0,
        (
            "POST",
            re.compile(r"/v1/sessions/[^/]+/archive"),
            lambda *_: httpx.Response(400, json={"type": "error", "error": {"type": "api_error"}}),
        ),
    )
    async with _asking(team) as turn:
        assert (await turn.ask("new")).status == "done"
    await HELPER_SESSIONS.wait()
    assert await _open(team) == {"sess_1"}


@pytest.mark.parametrize(
    ("role", "model", "why"),
    [
        (Role.USER, "Astra", "Only the agent's owner or an admin"),
        (Role.ADMIN, "Nonesuch 9", "That model isn't available. Name another: Claude "),
        (Role.ADMIN, "Claude", "could mean Claude Fable 5.2, Claude Opus 5.6.* You decide which"),
    ],
    ids=["not-theirs", "unknown", "only-its-maker"],
)
async def test_a_model_a_helper_cannot_have_is_refused_before_anything_is_asked(
    team: Team, role: Role, model: str, why: str
) -> None:
    await _switch_off(team, "thread_providers")
    async with _asking(team, role=role) as turn:
        with pytest.raises(ToolError, match=why):
            await turn.ask("new", model=model)
        assert not await turn.read(helper_asks.list_asks, origin_id=turn.origin.id)


async def test_the_turn_judges_a_named_model_by_the_person_it_answers(team: Team) -> None:
    """Here the tool took its caller for an admin, who may name any model."""
    await _switch_off(team, "thread_providers")
    async with _asking(team, role=Role.ADMIN) as turn:
        refused = await turn.ask("new", model="Astra")
        assert refused.status == "failed"
        assert "Only the agent's owner or an admin" in refused.reply
        assert not await turn.picks()


async def test_a_new_helper_asked_without_a_title_is_refused_but_asked_again_needs_none(
    team: Team,
) -> None:
    async with _asking(team) as turn:
        for title in (None, "  "):
            with pytest.raises(ToolError, match="Give a new helper a title"):
                await turn.ask("new", title=title)
        assert not await turn.read(helper_asks.list_asks, origin_id=turn.origin.id), (
            "the refused ask left nothing behind"
        )
        first = await turn.ask("new", title="Check prices")
        assert first.status == "done", first.reply
        again = await turn.ask(first.ask_id, "Go on")
        assert again.status == "done", "asked again by its ask id keeps its title"


async def test_a_tool_the_agent_lacks_and_a_provider_that_is_down_stop_only_that_helper(
    team: Team,
) -> None:
    async with _asking(team) as turn:
        lacking = await turn.ask("new", tools=["linear"])
        assert lacking.status == "failed"
        for offered in ("linear", "daimon-mcp", "notes", "web_search"):
            assert offered in lacking.reply
        team.moves.claude.down = True
        assert (await turn.ask("new")).status == "failed"
        team.moves.claude.down = False
        assert (await turn.ask("new")).status == "done", "neither spends the budget"


async def test_a_temporary_ask_recorded_without_a_setup_has_the_least(team: Team) -> None:
    e2e, claude = team.moves.e2e, team.moves.claude
    async with _asking(team) as turn:
        assert (await turn.ask("new")).status == "done"
        async with e2e.sessionmaker.begin() as db:
            ask = await helper_asks.create_ask(
                db,
                tenant_id=e2e.tenant_id,
                origin_id=turn.origin.id,
                helper_agent_id=claude.agent.id,
                helper_name="Helper",
                message="Do the job",
                now=datetime.now(UTC),
                lane_kind="new",
            )

        async def answered() -> bool:
            asks = await turn.read(helper_asks.list_asks, origin_id=turn.origin.id)
            return {each.id: each.status for each in asks}[ask.id] == "done"

        assert await eventually(answered)
    bare, unset = (session["agent"] for session in claude.sessions.values())
    assert unset == bare and not bare["mcp_servers"]


async def test_a_helper_whose_models_price_is_not_known_never_starts(team: Team) -> None:
    claude = team.moves.claude
    claude.agent.model.id = "claude-unpriced"
    async with _asking(team) as turn:
        refused = await turn.ask("new")
        assert refused.status == "failed" and UNPRICED in refused.reply
        assert not claude.sessions
        named = await turn.ask("new", model=":".join(CLAUDE))
        assert named.status == "done", "the refusal says to name another model"


async def test_the_spending_limit_stops_temporary_helpers_and_no_saved_agent(team: Team) -> None:
    script = Script(team.moves.claude, {"WAIT": [], "SPEND": [_spent(100_000_000)]})

    async def working() -> bool:
        return len(script.waiting) == 2

    async with _asking(team) as turn:
        await _hire(team, "agent_reviewer", "Reviewer", made=LONG_AGO)
        saved = await turn.ask("Reviewer", "WAIT", wait=False)
        waiting = await turn.ask("new", "WAIT", wait=False)
        assert await eventually(working)
        spending = await turn.ask("new", "SPEND", wait=False)
        for stopped in await turn.wait(waiting, spending):
            assert (stopped.status, stopped.reply) == ("stopped", BUDGET_SPENT)
        for session in list(script.waiting):
            script.finish(session)
        [answer] = await turn.wait(saved)
        assert (answer.status, answer.reply) == ("done", "From Claude")
        refused = await turn.ask("new")
        assert (refused.status, refused.reply) == ("failed", BUDGET_SPENT)


async def test_an_agent_made_in_this_turn_spends_the_turns_budget_and_a_saved_one_its_own(
    team: Team,
) -> None:
    script = Script(team.moves.claude, {"SPEND": [_spent(24_000_000)]})  # $12 each
    await _credit(team, 100)

    async def working() -> bool:
        return bool(script.waiting)

    async with _asking(team) as turn:
        await _hire(team, "agent_reviewer", "Reviewer", made=LONG_AGO)
        saved = await turn.ask("Reviewer", "SPEND", wait=False)
        assert await eventually(working)
        await _hire(team, "agent_made", "Made", made=datetime.now(UTC))
        first = await turn.ask("Made")
        assert first.status == "done", first.reply
        made = await turn.ask("Made", "SPEND")
        assert (made.status, made.reply) == ("stopped", BUDGET_SPENT)
        for refused in (await turn.ask("Made"), await turn.ask("new")):
            assert (refused.status, refused.reply) == ("failed", BUDGET_SPENT)
        await _hire(team, "agent_late", "Late", made=datetime.now(UTC))
        started = len(team.moves.claude.sessions)
        late = await turn.ask("Late")
        assert (late.status, late.reply) == ("failed", BUDGET_SPENT), "also when first asked"
        assert len(team.moves.claude.sessions) == started
        script.finish(next(iter(script.waiting)))
        [answer] = await turn.wait(saved)
        assert (answer.status, answer.reply) == ("done", "From Claude")


@BACKENDS
async def test_helpers_on_any_model_leave_the_others_money_to_run(team: Team, to: Choice) -> None:
    async with _asking(team, hosted=to != A) as turn:
        for _ in range(2):
            team.moves.e2e.pi.script(replying("Done"))
            team.moves.e2e.gateway.script([say("Working")])
            assert (await turn.ask("new", model=":".join(to))).status == "done"
        last = await turn.ask("new")
        assert (last.status, last.reply) == ("done", "From Claude")


@pytest.mark.parametrize("to", [CLAUDE, A], ids=lambda to: to[0])
async def test_stopping_one_helper_mid_request_leaves_the_others_running(
    team: Team, to: Choice
) -> None:
    e2e, script = team.moves.e2e, Script(team.moves.claude, {"WAIT": [], "HOLD": []})
    e2e.pi.script(replying("Done"))
    e2e.gateway.script([say("Never sent", when="HOLD", delay_s=3600), say("Working")])

    async def working() -> bool:
        return len(script.waiting) + len(e2e.gateway.requests) == 2

    async with _asking(team, hosted=to != A) as turn:
        other = await turn.ask("new", "WAIT", wait=False)
        held = await turn.ask("new", "HOLD", model=":".join(to), wait=False)
        assert await eventually(working)
        assert (await turn.stop(held)).status == "stopped"
        assert (await turn.ask(held.ask_id, "Go on")).status == "done"
        [session] = script.waiting
        script.finish(session)
        [answer] = await turn.wait(other)
        assert (answer.status, answer.reply) == ("done", "From Claude")


@pytest.mark.parametrize("broken", [False, True], ids=["never-reported", "unreadable"])
async def test_a_cost_openai_never_tells_counts_a_fixed_amount_and_stops_nobody(
    team: Team, broken: bool
) -> None:
    """The $9.50 spent next alone is within the limit; with what was never told it is not."""
    script = Script(team.moves.claude, {"WAIT": [], "SPEND": [_spent(19_000_000)]})
    usage = {"input_tokens": 1, "output_tokens": 1, "input_tokens_details": {"cached_tokens": 2}}
    team.moves.openai.usage = usage if broken else None

    async def working() -> bool:
        return len(script.waiting) == 1

    async with _asking(team) as turn:
        waiting = await turn.ask("new", "WAIT", wait=False)
        assert await eventually(working)
        untold = await turn.ask("new", model="Astra")
        assert untold.status == ("failed" if broken else "done")
        spending = await turn.ask("new", "SPEND", wait=False)
        for stopped in await turn.wait(waiting, spending):
            assert (stopped.status, stopped.reply) == ("stopped", BUDGET_SPENT)


async def test_a_helpers_late_usage_reaches_the_turn_that_asked(team: Team) -> None:
    """OpenAI reports after the helper's turn ended, in a read nothing of the turn holds."""
    team.moves.openai.usage = None

    async def counted() -> bool:
        """The desk's next look at the ask, which may be after its answer was read."""
        return any(side.refs for side in turn.card.side_costs.values())

    async with _asking(team) as turn:
        assert (await turn.ask("new", model="Astra")).status == "done"
        assert await eventually(counted)
        [(key, side)] = turn.card.side_costs.items()
        assert side.usd is None
        [ref] = side.refs
        late = UsageObservation(
            id=ref["event_id"],
            revision=2,
            session=ResourceRef(
                id=ref["session_id"], kind="session", provider="openai",
                account_scope_id="daimon-deployment", tenant_id=str(team.moves.e2e.tenant_id),
            ),
            model={"provider": "openai", "id": "gpt-6.3-astra"},
            turn_id="turn-1",
            grain="turn",
            basis="cumulative",
            input_tokens=100,
            input_cached_tokens=10,
            output_tokens=20,
            completeness="measured",
            observed_at=datetime.now(UTC),
            final=True,
        )  # fmt: skip
        LATE_TURN_COSTS.settle(
            late,
            price=provider_prices(PERSISTENT_WORKSPACE.profile_id).get(("openai", "gpt-6.3-astra")),
            infrastructure_usd=Decimal(0),
            markup=Decimal(1),
        )
        assert turn.card.side_costs[key].usd == Decimal("0.001524")


def _leads_itself(team: Team) -> None:
    """The team's agent leads copies of itself, as an agent on Claude does natively."""
    agent = team.moves.claude.agent
    agent.multiagent = BetaManagedAgentsMultiagent(
        type="coordinator",
        agents=[BetaManagedAgentsAgentReference(id=agent.id, type="agent", version=agent.version)],
    )
    team.serve(DAIMON)


async def test_a_helper_that_leads_copies_of_itself_is_held_by_claudes_own_limit_to_what_is_left(
    team: Team,
) -> None:
    """Its copies take its settings, so its limits hold for them. What it used and what they
    did both count toward the $10, once."""
    claude, script = team.moves.claude, Script(team.moves.claude, {"WORK": []})
    _leads_itself(team)

    async def works(turn: Turn, helper: str, cents: int, ended: str = "end_turn") -> Any:
        """The answer of `helper`, who used $1 itself and whose new copy used the rest."""
        ask = await turn.ask(helper, "WORK", wait=False)

        async def working() -> bool:
            return bool(script.waiting)

        assert await eventually(working), (await turn.wait(ask))[0].reply
        [(session, answer)] = script.waiting.items()
        cost = claude.sessions[session]["usage"]["list_cost"]
        cost["amount"] = str(int(cost["amount"]) + cents)
        own = {**_spent(2_000_000), "id": f"evt_own_{cost['amount']}"}
        script._emit(session, [own])  # pyright: ignore[reportPrivateUsage]
        script.copy_worked(session, (cents - 100) * 20_000)
        answer[-1]["stop_reason"] = {"type": ended}
        script.finish(session)
        return (await turn.wait(ask))[0]

    def limits() -> list[str]:
        return [s["budget"]["max_list_cost"]["amount"] for s in claude.sessions.values()]

    await _credit(team, 20)  # the team can pay for more
    async with _asking(team) as turn:
        first = await works(turn, "new", 700)
        assert (first.status, first.reply) == ("done", "From Claude")
        second = await works(turn, "new", 100)
        assert second.status == "done"
        assert limits() == ["1000", "300"], "each starts with what is left of the turn's $10"
        [asked] = {json.dumps(s["agent"]["tools"]) for s in claude.sessions.values()}
        assert "mcp_toolset" not in asked, "it is narrowed as any temporary helper"

        again = await works(turn, first.ask_id, 220, ended="budget_reached")
        assert limits()[0] == "900", "the $7 it had cost and the $2 left"
        written = "What it had written so far, unfinished:\nFrom Claude"
        assert (again.status, again.reply) == ("failed", f"{BUDGET_SPENT}\n\n{written}")
        refused = await turn.ask("new")
        assert (refused.status, refused.reply) == ("failed", BUDGET_SPENT)


async def test_helpers_that_lead_copies_of_themselves_share_the_limit_as_they_run(
    team: Team, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Claude tells the turn nothing of a copy's cost until the turn is over; its session does."""
    claude, script = team.moves.claude, Script(team.moves.claude, {"WORK": []})
    _leads_itself(team)
    await _credit(team, 100)

    async def start(turn: Turn, *helpers: str) -> list[Any]:
        asks = [await turn.ask(helper, "WORK", wait=False) for helper in helpers]

        async def working() -> bool:
            return len(script.waiting) == len(asks)

        assert await eventually(working)
        return asks

    def spend(cents: int) -> None:
        for session in script.waiting:
            cost = claude.sessions[session]["usage"]["list_cost"]
            cost["amount"] = str(int(cost["amount"]) + cents)

    with monkeypatch.context() as patched:
        patched.setattr(host_spend_cap, "POLL_INTERVAL_S", 0.01)
        async with _asking(team) as turn:
            asks = await start(turn, "new", "new", "new")
            spend(400)
            answers = await turn.wait(*asks)
            assert [(a.status, a.reply) for a in answers] == [("stopped", BUDGET_SPENT)] * 3

        async with _asking(team) as turn:
            # $3 the turn tells too at its end, $1 of it its own; then $2 more on the same session.
            helper = "new"
            for dollars in (3, 2):
                [ask] = await start(turn, helper)
                helper = ask.ask_id
                [session] = script.waiting
                spend(dollars * 100)
                own = {**_spent(2_000_000), "id": f"evt_own_{dollars}"}  # $1
                script._emit(session, [own])  # pyright: ignore[reportPrivateUsage]
                script.copy_worked(session, (dollars - 1) * 2_000_000)
                script.finish(session)
                assert (await turn.wait(ask))[0].status == "done"
            await start(turn, "new")
            [session] = script.waiting
            left = claude.sessions[session]["budget"]["max_list_cost"]["amount"]
            script.finish(session)
    assert left == "500", "the $5 spent counts once"


async def test_a_helpers_copies_read_only_after_its_turn_count_for_the_turn_that_asked(
    team: Team,
) -> None:
    script, looks = Script(team.moves.claude, {"WORK": [_spent(2_000_000)]}), 0  # $1 of its own
    _leads_itself(team)

    def not_yet(call: httpx.Request, match: re.Match[str]) -> httpx.Response:
        """The first look, for the helper's last render, fails."""
        nonlocal looks
        looks += 1
        if looks > 1:
            raise NotHandled
        error = {"type": "api_error", "message": "Internal server error"}
        return httpx.Response(
            500, headers={"x-should-retry": "false"}, json={"type": "error", "error": error}
        )

    events = re.compile(r"/v1/sessions/[^/]+/threads/[^/]+/events")
    team.moves.claude.router.routes.insert(0, ("GET", events, not_yet))

    async def working() -> bool:
        return bool(script.waiting)

    async with _asking(team) as turn:
        ask = await turn.ask("new", "WORK", wait=False)
        assert await eventually(working)
        [session] = script.waiting
        script.copy_worked(session, 4_000_000)  # $2
        script.finish(session)
        assert (await turn.wait(ask))[0].status == "done"
    [cost] = turn.card.side_costs.values()
    assert (cost.usd, len(cost.refs)) == (Decimal(3), 2), "the copy's part is in it"


@pytest.mark.parametrize("in_time", [True, False], ids=["done", "cut-off"])
async def test_a_helpers_copies_are_billed_and_its_session_archived(
    team: Team, monkeypatch: pytest.MonkeyPatch, in_time: bool
) -> None:
    """Also when the helper didn't stop in time, so its turn was cut off before it was settled."""
    monkeypatch.setattr(HELPER_SESSIONS, "_delays", (0.0, 0.0))
    claude, script = team.moves.claude, Script(team.moves.claude, {"WORK": []})
    db, anthropic = team.moves.e2e.sessionmaker, team.moves.e2e.deps.anthropic
    _leads_itself(team)

    async def working() -> bool:
        return bool(script.waiting)

    with monkeypatch.context() as patched:
        patched.setattr(helpers, "STOP_GRACE_S", 0)
        async with _asking(team) as turn:
            ask = await turn.ask("new", "WORK", wait=False)
            assert await eventually(working)
            [session] = script.waiting
            used = script.copy_worked(session, 2_000_000)

            [live] = script.listening[session]

            async def seen() -> bool:
                return live.handled

            assert await eventually(seen)
            if in_time:
                script.finish(session)
                assert (await turn.wait(ask))[0].status == "done"
    await HELPER_SESSIONS.wait()
    if not in_time:
        await sweep_headless_usage(anthropic, db, markup=Decimal(1))
    async with db() as read:
        billed = await usage_events.list_event_ids_for_session(read, managed_session_id=session)
    assert used in billed
    assert claude.sessions[session]["archived_at"]


async def test_an_agent_made_this_turn_that_leads_itself_has_claudes_own_limit_too(
    team: Team,
) -> None:
    async with _asking(team) as turn:
        await _hire(team, "agent_made", "Made", made=datetime.now(UTC), leads_itself=True)
        assert (await turn.ask("Made")).status == "done"
        await _hire(team, "agent_saved", "Saved", made=LONG_AGO, leads_itself=True)
        assert (await turn.ask("Saved")).status == "done"
    made, saved = team.moves.claude.sessions.values()
    assert made["budget"]["max_list_cost"]["amount"] == "1000"
    assert "budget" not in saved, "a saved agent spends as it does when it answers"


@asynccontextmanager
async def _nearly_spent(team: Team) -> AsyncIterator[tuple[Turn, Any, Script]]:
    """A turn whose helpers cost $9.70 so far, one of them, on Claude, that waits, and
    Claude's script."""
    script = Script(team.moves.claude, {"WAIT": [], "SPEND": [_spent(19_400_000)]})
    await _credit(team, 20)  # the team can pay for more

    async def working() -> bool:
        return len(script.waiting) == 1

    async with _asking(team) as turn:
        spent = await turn.ask("new", "SPEND", wait=False)
        assert await eventually(working)
        script.finish(next(iter(script.waiting)))
        assert (await turn.wait(spent))[0].status == "done"
        waiting = await turn.ask("new", "WAIT", wait=False)
        assert await eventually(working)
        yield turn, waiting, script


async def test_a_cost_known_only_once_the_turn_ended_stops_the_others(
    team: Team, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert team.moves.openai.usage is not None
    team.moves.openai.usage["output_tokens"] = 5_000  # $0.20
    with monkeypatch.context() as patched:
        patched.setattr(host_spend_cap, "POLL_INTERVAL_S", 0)
        async with _nearly_spent(team) as (turn, waiting, _):
            for _ in range(2):  # the second passes the limit, and keeps its reply
                answer = await turn.ask("new", model="Astra")
                assert (answer.status, answer.reply) == ("done", "answer turn-1")
            [stopped] = await turn.wait(waiting)
    assert (stopped.status, stopped.reply) == ("stopped", BUDGET_SPENT)


def _for_41_cents(to: Choice) -> int:
    """How many tokens `to` writes for $0.41 on any day: more than `_nearly_spent` leaves of the
    $10, and less than one reply's own limit."""
    profile = {OPENAI: PERSISTENT_WORKSPACE, GEMINI: INLINE_REUSE}[to]
    return int(410_000 / provider_prices(profile.profile_id)[to].output)


@pytest.mark.parametrize("to", [OPENAI, GEMINI], ids=lambda to: to[0])
async def test_a_cost_told_while_a_helper_runs_stops_it_and_the_others(
    team: Team, monkeypatch: pytest.MonkeyPatch, to: Choice
) -> None:
    openai, gemini = team.moves.openai, team.gemini
    openai.running, openai.usage["output_tokens"] = True, _for_41_cents(OPENAI)
    gemini.running, gemini.output_tokens = True, _for_41_cents(GEMINI)
    with monkeypatch.context() as patched:
        patched.setattr(host_spend_cap, "POLL_INTERVAL_S", 0)
        async with _nearly_spent(team) as (turn, waiting, _):
            running = await turn.ask("new", model=":".join(to), wait=False)
            answers = await turn.wait(waiting, running)
            assert openai.cancelled or gemini.cancelled, "it must not go on at its provider"
    for stopped in answers:
        assert stopped.status == "stopped" and stopped.reply.startswith(BUDGET_SPENT)


async def test_a_stopped_helper_whose_cost_was_never_told_counts_a_fixed_amount(
    team: Team,
) -> None:
    """$1, on top of the $9.70 spent before it."""
    async with _nearly_spent(team) as (turn, waiting, _):
        assert (await turn.stop(waiting)).status == "stopped"
        another = await turn.ask("new")
        assert (another.status, another.reply) == ("failed", BUDGET_SPENT)


async def test_a_helper_stopped_before_its_message_went_out_costs_nothing(team: Team) -> None:
    assert team.moves.openai.usage is not None
    team.moves.openai.usage["output_tokens"] = 5_000  # $0.20
    async with _nearly_spent(team) as (turn, _, script):
        starting, started = asyncio.Event(), asyncio.Event()

        async def slow(call: httpx.Request, match: re.Match[str]) -> httpx.Response:
            starting.set()
            await started.wait()
            return script.wire._create(call, match)  # pyright: ignore[reportPrivateUsage]

        script.wire.router.routes.insert(0, ("POST", re.compile("/v1/sessions"), cast(Any, slow)))
        early = await turn.ask("new", "WAIT", wait=False)
        await starting.wait()
        stopping = asyncio.create_task(turn.stop(early))

        async def told() -> bool:
            asks = await turn.read(helper_asks.list_asks, origin_id=turn.origin.id)
            return any(str(ask.id) == early.ask_id and ask.stop_requested for ask in asks)

        assert await eventually(told)
        # Its answer shows that the desk looked again since, so it stopped the other one.
        assert (await turn.ask("new", model="Astra")).status == "done"
        started.set()
        assert (await stopping).status == "stopped"
        assert (await turn.ask("new", model="Astra")).status == "done", "$9.90 before it"


async def test_a_cost_gemini_has_not_told_yet_stops_nobody_until_it_is_known(
    team: Team, monkeypatch: pytest.MonkeyPatch
) -> None:
    gemini = team.gemini
    gemini.running, gemini.untold, gemini.output_tokens = True, True, _for_41_cents(GEMINI)

    async def working() -> bool:
        return gemini.turns == 1

    async def both() -> bool:
        return len(script.waiting) == 2

    with monkeypatch.context() as patched:
        patched.setattr(host_spend_cap, "POLL_INTERVAL_S", 0)
        async with _nearly_spent(team) as (turn, waiting, script):
            unknown = await turn.ask("new", model=":".join(GEMINI), wait=False)
            assert await eventually(working)
            meanwhile = await turn.ask("new", "WAIT", wait=False)
            assert await eventually(both), "a cost not known yet must not keep others from starting"
            gemini.finish()
            [answer] = await turn.wait(unknown)
            assert (answer.status, answer.reply) == ("done", "answer"), "it had finished"
            others = await turn.wait(waiting, meanwhile)
    for stopped in others:
        assert (stopped.status, stopped.reply) == ("stopped", BUDGET_SPENT)


async def test_what_a_helpers_own_copies_cost_counts_too(team: Team) -> None:
    script = Script(team.moves.claude, {"WAIT": [], "WRITE": _held_call("daimon-mcp", GATED)})

    async def working() -> bool:
        return len(script.waiting) == 1

    async def approve(_: ConfirmationPrompt) -> ConfirmationAnswer:
        helper = current_outcome.get()
        assert helper is not None
        helper.side_costs["its copy"] = SideCost(Decimal(11))
        return "approved"

    async with _asking(team, confirm=approve) as turn:
        waiting = await turn.ask("new", "WAIT", wait=False)
        assert await eventually(working)
        leading = await turn.ask("new", "WRITE", tools=["daimon-mcp"], wait=False)
        [stopped, _] = await turn.wait(waiting, leading)
        assert (stopped.status, stopped.reply) == ("stopped", BUDGET_SPENT)


async def test_a_helper_out_of_time_ends_before_the_turn_and_hands_over_what_it_wrote(
    team: Team, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its time passes all at once, so nothing could tell it to stop before."""
    Script(team.moves.claude, {"LONG": [_said("Half done."), *_held_call("daimon-mcp", GATED)]})
    asked = asyncio.Event()

    async def nobody_there(_: ConfirmationPrompt) -> ConfirmationAnswer:
        asked.set()
        return await asyncio.Future()

    deadline = datetime.now(UTC) + timedelta(seconds=50)
    async with _asking(team, confirm=nobody_there, deadline=deadline) as turn:
        long = await turn.ask("new", "LONG", tools=["daimon-mcp"], wait=False)
        await asked.wait()
        # 41 of its 50 seconds pass: the last fifth is kept for the turn's own answer.
        loop = asyncio.get_running_loop()
        monkeypatch.setattr(loop, "time", lambda now=loop.time: now() + 41)
        with monkeypatch.context() as patched:
            patched.setattr(output_delivery, "_POLL_DELAYS_S", (0.0,))  # One listing settles.
            [late] = await turn.wait(long)
        another = await turn.ask("new")
        assert (late.status, late.reply) == (
            "failed",
            "Helper ran out of time before it finished.\n\n"
            "What it had written so far, unfinished:\nHalf done.",
        )
        assert [file.path for file in late.files] == ["A_job/report.txt"]
        assert (another.status, another.reply) == ("failed", helpers.NO_TIME_LEFT)
        assert len(team.moves.claude.sessions) == 1, "the last one never started"


async def test_an_agents_own_shorter_time_limit_holds_when_it_helps(
    team: Team, monkeypatch: pytest.MonkeyPatch
) -> None:
    script = Script(team.moves.claude, {"WAIT": [_said("Half done.")]})
    async with _asking(team, guarded=False) as turn:
        await _hire(team, "agent_reviewer", "Reviewer", made=LONG_AGO)
        await _set_for_it(team, "turn_time_limit", "15", agent="agent_reviewer")
        asked = [await turn.ask(helper, "WAIT", wait=False) for helper in ("new", "Reviewer")]

        async def working() -> bool:
            live = [script.listening[session][-1] for session in script.waiting]
            return len(live) == 2 and all(each.handled for each in live)

        assert await eventually(working)
        loop = asyncio.get_running_loop()  # All but 10 seconds of its 15 minutes pass.
        monkeypatch.setattr(loop, "time", lambda now=loop.time: now() + 14 * 60 + 50)
        async with hang_limit("the one that is out of time, then the other"):
            [late] = await turn.wait(asked[1])
            assert (late.status, late.reply) == (
                "failed",
                "Reviewer ran out of time before it finished.\n\n"
                "What it had written so far, unfinished:\nHalf done.",
            )
            [other] = script.waiting
            script.finish(other)
            assert (await turn.wait(asked[0]))[0].status == "done"


def _lose_once(claude: ClaudeWire) -> list[str]:
    """Claude loses the session that the first answer to a tool call is sent to."""
    lost: list[str] = []

    def lose(call: httpx.Request, match: re.Match[str]) -> httpx.Response:
        if lost or json.loads(call.content)["events"][0]["type"] == "user.message":
            raise NotHandled
        lost.append(match[1])
        error = {"type": "not_found_error", "message": "session not found"}
        return httpx.Response(404, json={"type": "error", "error": error})

    claude.router.routes.insert(0, ("POST", re.compile(r"/v1/sessions/([^/]+)/events"), lose))
    return lost


@pytest.mark.parametrize(
    ("each", "other"),
    [(9_800_000, ("done", "From Claude")), (10_400_000, ("stopped", BUDGET_SPENT))],
    ids=["within-the-limit", "past-it-together"],
)
async def test_a_helper_whose_session_is_replaced_partway_pays_for_both(
    team: Team, each: int, other: tuple[str, str]
) -> None:
    """Claude loses its session while the person approves its write, so it starts over."""
    claude = team.moves.claude
    writes = [_spent(each), *_held_call("daimon-mcp", GATED)]
    script = Script(claude, {"WAIT": [], "WRITE": writes})
    lost = _lose_once(claude)

    async def working() -> bool:
        return bool(script.waiting)

    await _credit(team, 20)

    async def approve(_: ConfirmationPrompt) -> ConfirmationAnswer:
        return "approved"

    async with _asking(team, confirm=approve) as turn:
        waiting = await turn.ask("new", "WAIT", wait=False)
        assert await eventually(working)
        answer = await turn.ask("new", "WRITE", tools=["daimon-mcp"])
        assert lost == ["sess_2"] and "sess_3" in claude.sessions, "it must have been replaced"
        assert (answer.status, answer.reply) == ("done", "From Claude")
        for session in list(script.waiting):
            if other[0] == "done":
                script.finish(session)
        [waited] = await turn.wait(waiting)
        assert (waited.status, waited.reply) == other


async def test_a_replaced_session_of_a_helper_that_leads_copies_is_the_one_counted(
    team: Team, monkeypatch: pytest.MonkeyPatch
) -> None:
    claude = team.moves.claude
    script = Script(claude, {"WRITE": _held_call("daimon-mcp", GATED)})
    lost = _lose_once(claude)
    _leads_itself(team)

    async def approve(_: ConfirmationPrompt) -> ConfirmationAnswer:
        script.steps["WRITE"] = []  # Started over, it works on without asking.
        return "approved"

    async def started_over() -> bool:
        return "sess_2" in script.waiting

    with monkeypatch.context() as patched:
        patched.setattr(host_spend_cap, "POLL_INTERVAL_S", 0.01)
        async with _asking(team, confirm=approve) as turn:
            ask = await turn.ask("new", "WRITE", tools=["daimon-mcp"], wait=False)
            assert await eventually(started_over) and lost == ["sess_1"]
            claude.sessions["sess_2"]["usage"]["list_cost"]["amount"] = "1100"
            [answer] = await turn.wait(ask)
    assert (answer.status, answer.reply) == ("stopped", BUDGET_SPENT)


async def test_a_copy_that_worked_in_a_lost_session_counts_once(
    team: Team, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What it cost is in what that session cost, so none of it is the next session's."""
    claude, script = team.moves.claude, Script(team.moves.claude, {"WRITE": []})
    lost = _lose_once(claude)
    _leads_itself(team)
    await _credit(team, 20)

    def reads() -> int:
        return sum(c.method == "GET" and c.url.path == "/v1/sessions/sess_1" for c in claude.calls)

    async def approve(_: ConfirmationPrompt) -> ConfirmationAnswer:
        claude.sessions["sess_1"]["usage"]["list_cost"]["amount"] = "300"
        before = reads()

        async def counted() -> bool:
            return reads() > before + 1

        assert await eventually(counted)
        return "approved"

    async def in_session(session: str) -> None:
        async def waiting() -> bool:
            return session in script.waiting

        assert await eventually(waiting)

    with monkeypatch.context() as patched:
        patched.setattr(host_spend_cap, "POLL_INTERVAL_S", 0.01)
        async with _asking(team, confirm=approve) as turn:
            ask = await turn.ask("new", "WRITE", tools=["daimon-mcp"], wait=False)
            await in_session("sess_1")
            script.copy_worked("sess_1", 4_000_000)
            script._emit("sess_1", _held_call("daimon-mcp", GATED))  # pyright: ignore[reportPrivateUsage]
            await in_session("sess_2")
            assert lost == ["sess_1"]
            script._emit("sess_2", [_spent(2_000_000)])  # pyright: ignore[reportPrivateUsage]
            script.finish("sess_2")
            assert (await turn.wait(ask))[0].status == "done"
            assert (await turn.ask("new")).status == "done"
    left = claude.sessions["sess_3"]["budget"]["max_list_cost"]["amount"]
    assert left == "600", "$3 for the lost session, $1 for the next, and no more for the copy"


def _limited(team: Team, *hosts: str, servers: bool) -> None:
    """The agent's Claude environment lets its sandbox reach only these hosts."""
    claude = team.moves.claude
    claude.environment.config = BetaCloudConfig(
        type="cloud",
        networking=BetaLimitedNetwork(
            type="limited",
            allowed_hosts=list(hosts),
            allow_mcp_servers=servers,
            allow_package_managers=False,
        ),
        packages=EMPTY_CLOUD_CONFIG.packages,
    )
    changed = MARouter()
    changed.add_environment(claude.environment)
    changed.add_environment_list(claude.environment)
    claude.router.routes[:0] = changed.routes


async def _share(turn: Turn, path: str, content: bytes) -> None:
    """The asking agent puts a file in the folder."""
    async with turn.team.moves.e2e.sessionmaker.begin() as db:
        await helper_folder.write_files(
            db,
            access=helper_folder.FolderAccess(turn.origin.id, turn.origin.tenant_id),
            files=one_file(path, content),
            keep_newer=False,
            now=datetime.now(UTC),
        )


def _mounts(claude: ClaudeWire) -> list[tuple[str, str, bytes]]:
    """Each file mounted into a session: which one, the path the helper finds it at, its upload."""
    calls = [
        (match[1], json.loads(call.content)["mount_path"])
        for call in claude.calls
        if (match := re.fullmatch(r"/v1/sessions/([^/]+)/resources", call.url.path))
    ]
    return [
        (session, f"/mnt/session/uploads{path}", content)
        for (session, path), content in zip(calls, claude.mounted, strict=True)
    ]


async def test_a_helper_whose_network_keeps_it_from_the_folder_gets_its_files_mounted(
    team: Team,
) -> None:
    claude = team.moves.claude
    _limited(team, servers=True)
    async with _asking(team) as turn:
        await _share(turn, "data/my totals.csv", b"\xff\x00binary")
        await _share(turn, "notes.txt", b"more")
        first = await turn.ask("new", files=["data/my totals.csv"])
        again = await turn.ask(first.ask_id, "Go on", files=["notes.txt"])
        assert (first.status, again.status) == ("done", "done")
        mounts = _mounts(claude)
        with_server = await turn.ask("new", tools=["daimon-mcp"], files=["notes.txt"])
        assert with_server.status == "done"
        listed = await turn.list()

    (one, path, data), (two, second, more) = mounts
    assert one == two == "sess_1", "asked again, it goes on in its session"
    assert path.endswith("/data/my_totals.csv") and second.endswith("/notes.txt")
    assert b"\xff\x00binary" in data and b"more" in more, "the files' own bytes"
    asked, asked_again, reaching = claude.prompts
    assert path in asked and second in asked_again and path not in asked_again
    for prompt in (asked, asked_again):
        assert "helper-folder" not in prompt, "a command that would fail there"
        assert "/mnt/session/outputs" in prompt, "how its own files come back"
    assert "helper-folder" in reaching, "Daimon's server is a host it may reach"
    assert _mounts(claude) == mounts, "so it pulls the folder itself"
    assert listed.folder is not None, "and so does the agent that asked"
    async with team.moves.e2e.sessionmaker() as db:
        due = await db.scalar(text("SELECT count(*) FROM pending_file_deletes"))
    assert due == 2, "every upload is deleted later"


async def test_a_replaced_session_gets_its_files_again_and_a_blocked_agent_is_told(
    team: Team,
) -> None:
    claude = team.moves.claude
    _limited(team, servers=False)
    Script(claude, {"WRITE": _held_call("daimon-mcp", GATED)})
    lost = _lose_once(claude)

    async def approve(_: ConfirmationPrompt) -> ConfirmationAnswer:
        return "approved"

    async with _asking(team, confirm=approve) as turn:
        await _share(turn, "notes.txt", b"more")
        answer = await turn.ask("new", "WRITE", tools=["daimon-mcp"], files=["notes.txt"])
        listed = await turn.list()

    assert lost == ["sess_1"] and answer.status == "done", "it must have been replaced"
    first, second = _mounts(claude)
    assert (first[0], second[0]) == ("sess_1", "sess_2"), "a new session has none of the mounts"
    assert second[1] in claude.prompts[-1]
    assert listed.folder is None and "allowing daimon" in (listed.folder_note or "")


async def test_a_file_that_cannot_be_mounted_is_named_and_the_helper_still_runs(
    team: Team,
) -> None:
    claude = team.moves.claude
    _limited(team, servers=True)
    refused = {"type": "error", "error": {"type": "invalid_request_error", "message": "No"}}
    claude.router.routes.insert(
        0,
        (
            "POST",
            re.compile(r"/v1/sessions/[^/]+/resources"),
            lambda *_: httpx.Response(400, json=refused),
        ),
    )
    async with _asking(team) as turn:
        await _share(turn, "notes.txt", b"more")
        assert (await turn.ask("new", files=["notes.txt"])).status == "done"
    [prompt] = claude.prompts
    assert "could not be given to you, so say so in your reply: notes.txt." in prompt


def _off(session: dict[str, Any]) -> set[str]:
    """The built-in tools a Claude session was started without."""
    return {
        tool["name"]
        for toolset in session["agent"]["tools"]
        if toolset["type"].startswith("agent_toolset")
        for tool in toolset["configs"]
        if not tool["enabled"]
    }


@pytest.mark.parametrize(
    ("maker", "cut"),
    [(CLAUDE, {"grep"}), (GEMINI, SANDBOX_TOOLS)],
    ids=["claude", "one-tool-for-all-six"],
)
async def test_an_agent_made_in_this_turn_is_held_to_its_makers_tools(
    team: Team, maker: Choice, cut: set[str]
) -> None:
    """Of what its maker has on, the agent made on Claude has what the maker's model runs."""
    agent = team.moves.claude.agent
    off = _asks("agent_toolset_20260401", "always_allow")
    off["configs"] = [{**off["default_config"], "name": "grep", "enabled": False}]
    agent.tools[1] = type(agent.tools[1]).model_validate(off)
    team.serve(DAIMON)
    if maker != CLAUDE:
        await team.moves.choose("setting", maker)
    async with _asking(team) as turn:
        await _hire(team, "agent_made", "Made", made=datetime.now(UTC))
        assert (await turn.ask("Made")).status == "done"
        await _hire(team, "agent_older", "Older", made=LONG_AGO)
        assert (await turn.ask("Older")).status == "done"

    servers = [
        [server["name"] for server in session["agent"]["mcp_servers"]]
        for session in team.moves.claude.sessions.values()
    ]
    assert servers == [["daimon-mcp"], ["daimon-mcp", "extra"]]
    made, older = map(_off, team.moves.claude.sessions.values())
    assert (made, older) == (cut, set())


async def _rule(
    team: Team,
    tool_key: str,
    rule: Rule,
    url: str,
    channel: str | None,
    *,
    agent: tuple[str, str] | None = None,
) -> None:
    """An admin's rule on one of the asking agent's tools; `agent` is (id, name) when it is not
    the team's own."""
    own = team.moves.claude.agent
    agent_id, agent_name = agent or (own.id, own.name)
    async with team.moves.e2e.sessionmaker.begin() as db:
        await agent_tool_rules.set_rule(
            db,
            tenant_id=team.moves.e2e.tenant_id,
            agent_id=agent_id,
            agent_name=agent_name,
            tool_key=tool_key,
            channel_id=channel,
            server_url=url,
            rule=rule,
            set_by="admin",
            actor=Subject(is_admin=True),
        )


async def _set_for_it(team: Team, key: str, value: str, *, agent: str | None = None) -> None:
    """A feature set for one agent alone, the asking one unless `agent` names another."""
    e2e = team.moves.e2e
    async with e2e.sessionmaker.begin() as db:
        await set_feature_value(
            db,
            tenant_id=e2e.tenant_id,
            target=FeatureTarget("agent", agent_id=agent or team.moves.claude.agent.id),
            key=key,
            value=value,
            set_by=None,
            surface="chat",
        )


def _servers(session: dict[str, Any]) -> list[str]:
    """The servers a Claude session was started with; Daimon's is CONNECTIONS_ONLY with no more
    than the tools that use shared connections."""
    kept = [server["name"] for server in session["agent"]["mcp_servers"]]
    if "daimon-mcp" not in kept:
        return kept
    tools = session["agent"]["tools"]
    [daimon] = [tool for tool in tools if tool.get("mcp_server_name") == "daimon-mcp"]
    if daimon["default_config"]["enabled"]:
        return kept
    assert {tool["name"] for tool in daimon["configs"] if tool["enabled"]} == ISOLATED_AGENT_TOOLS
    return sorted(CONNECTIONS_ONLY if name == "daimon-mcp" else name for name in kept)


async def _made_with(team: Team, *, rules_on: bool = True) -> list[str]:
    """The servers of an agent made in the turn, whose maker has both of them."""
    agent, e2e = team.moves.claude.agent, team.moves.e2e
    agent.mcp_servers[1].url = EXTRA
    team.serve(DAIMON)
    e2e.deps = replace(e2e.deps, tool_safety=ToolSafetyPolicy(enabled=True, agent_rules=rules_on))
    async with _asking(team) as turn:
        await _hire(team, "agent_made", "Made", made=datetime.now(UTC))
        answer = await turn.ask("Made")
    assert answer.status == "done", answer.reply
    [session] = team.moves.claude.sessions.values()
    return _servers(session)


@pytest.mark.parametrize(
    ("limited", "left"),
    [
        ("rule on a connector's tool", ["daimon-mcp"]),
        ("rule on a Daimon tool", [CONNECTIONS_ONLY, "extra"]),
        ("rule on the tool that uses connections", ["extra"]),
        ("rule on a connection's tool", ["extra"]),
        ("tool off in its toolset", ["daimon-mcp"]),
        ("server listed twice", ["daimon-mcp"]),
        ("feature off for it alone", ["extra"]),
        ("must ask where others need not", [CONNECTIONS_ONLY, "extra"]),
        ("may tag fewer people", [CONNECTIONS_ONLY, "extra"]),
        ("kept to this channel", ["extra"]),
    ],
)
async def test_an_agent_made_in_this_turn_goes_without_a_server_limited_for_its_maker(
    team: Team, limited: str, left: list[str]
) -> None:
    """The limits sit on the maker alone, so the agent it makes would have none of them. Of
    Daimon's own server, one that leaves shared connections alone leaves it those."""
    e2e, agent = team.moves.e2e, team.moves.claude.agent
    if limited == "rule on a connector's tool":
        await _rule(team, "notes/read", "ask", EXTRA, CHANNEL)
    elif limited == "rule on a Daimon tool":
        await _rule(team, f"daimon-mcp/{GATED}", "deny", DAIMON, None)
    elif limited == "rule on the tool that uses connections":
        await _rule(team, "daimon-mcp/use_tool", "ask", DAIMON, None)
    elif limited == "rule on a connection's tool":
        # Reached through Daimon's own tools, under the agent's rule for it.
        url = "https://crm.example/mcp"
        async with e2e.sessionmaker.begin() as db:
            await connections.create_connection(
                db,
                tenant_id=e2e.tenant_id,
                key="crm",
                name="CRM",
                url=url,
                sign_in="none",
                signed_server=None,
                added_by=None,
            )
        await _rule(team, "crm/read", "ask", url, None)
    elif limited == "tool off in its toolset":
        off = _asks("mcp_toolset", "always_allow", mcp_server_name="notes")
        off["configs"] = [{**off["default_config"], "name": "read", "enabled": False}]
        agent.tools[2] = type(agent.tools[2]).model_validate(off)
    elif limited == "server listed twice":
        await _rule(team, "notes/read", "ask", EXTRA, None)
        agent.mcp_servers.append(
            agent.mcp_servers[1].model_copy(update={"name": "again", "url": EXTRA})
        )
        agent.tools.append(agent.tools[2].model_copy(update={"mcp_server_name": "again"}))
    elif limited == "feature off for it alone":
        await _set_for_it(team, "agent_connections", "off")
    elif limited == "must ask where others need not":
        await _set_here(team, "watch_approval", "skip")
        await _set_for_it(team, "watch_approval", "ask")
    elif limited == "may tag fewer people":
        await _set_for_it(team, "outbound_people", "1")
    else:
        async with e2e.sessionmaker.begin() as db:
            await set_access_policy(
                db,
                tenant_id=e2e.tenant_id,
                policy=TenantAccessPolicy(agent_rules={agent.name: AgentRule(runs_in=(CHANNEL,))}),
            )
    assert await _made_with(team) == left


async def test_what_does_not_limit_its_maker_alone_leaves_an_agent_made_in_this_turn_whole(
    team: Team,
) -> None:
    await _rule(team, "notes/read", "deny", EXTRA, "elsewhere")
    await _rule(team, "notes/read", "allow", EXTRA, None)
    await _switch_off(team, "routines")
    await _set_for_it(team, "routines", "off")
    # Off for everyone: by default, and without a support channel.
    await _set_for_it(team, "compute", "off")
    await _set_for_it(team, "support_feedback", "on")
    assert await _made_with(team) == ["daimon-mcp", "extra"]


async def test_a_rule_the_deployment_does_not_apply_limits_no_agent_made_in_this_turn(
    team: Team,
) -> None:
    await _rule(team, "notes/read", "deny", EXTRA, None)
    assert await _made_with(team, rules_on=False) == ["daimon-mcp", "extra"]


@pytest.mark.parametrize(
    ("maker", "held"), [(CLAUDE, False), (GEMINI, True)], ids=["claude", "follows-the-record"]
)
async def test_a_tool_its_maker_must_ask_before_using_is_not_passed_on_where_the_record_is_followed(
    team: Team, maker: Choice, held: bool
) -> None:
    """The maker's own record sets it, and the agent it makes would run the tool unasked. On
    Claude, Daimon's rules decide who is asked, for the maker as for the agent it makes."""
    agent = team.moves.claude.agent
    for at, name in ((1, "grep"), (0, GATED)):
        asks = agent.tools[at].model_dump(mode="json")
        ask = {"name": name, "enabled": True, "permission_policy": {"type": "always_ask"}}
        asks["configs"] = [ask]
        agent.tools[at] = type(agent.tools[at]).model_validate(asks)
    team.serve(DAIMON)
    if maker != CLAUDE:
        await team.moves.choose("setting", maker)
    async with _asking(team) as turn:
        await _hire(team, "agent_made", "Made", made=datetime.now(UTC))
        assert (await turn.ask("Made")).status == "done"
    [made] = team.moves.claude.sessions.values()
    left = ([CONNECTIONS_ONLY], SANDBOX_TOOLS) if held else (["daimon-mcp"], set())
    assert (_servers(made), _off(made)) == left


async def _saved_at(
    team: Team, at: Choice, tools: tuple[str, ...] | None, *servers: MCPConnection
) -> None:
    """The team's agent is one saved at `at`, listing its provider's own `tools` and `servers`."""
    e2e, model = team.moves.e2e, at[1]
    provider = cast(Provider, at[0])
    record = await SelfHostedAgents(e2e.sessionmaker).create(
        owned_scope(e2e.tenant_id, None),
        AgentSpec(
            name="Saved",
            model=ModelRef(provider=provider, id=model),
            mcp_servers=(MCPConnection(name="daimon-mcp", url=DAIMON), *servers),
            tools=None
            if tools is None
            else (
                *(
                    ToolSpec(name=t, kind="mcp_toolset" if t == "daimon-mcp" else "builtin")
                    for t in tools
                ),
                *(ToolSpec(name=s.name, kind="mcp_toolset") for s in servers),
            ),
        ),
        key="saved",
    )
    async with e2e.sessionmaker.begin() as db:
        await record_born_backend(
            db,
            tenant_id=e2e.tenant_id,
            record_id=record.ref.id,
            agent_name="Saved",
            provider=provider,
            model=model,
        )
        await scoped_config_write.set_fields(
            db,
            scope=TenantScopeRef(tenant_id=e2e.tenant_id),
            tenant_id=e2e.tenant_id,
            agent_name="Saved",
        )


@pytest.mark.parametrize(
    ("at", "tools", "off_here", "runs"),
    [
        (OPENAI, ("bash",), None, True),
        (OPENAI, None, None, True),
        (GEMINI, ("code_execution",), None, True),
        (GEMINI, None, None, True),
        (GEMINI, ("web_search",), None, False),
        (OPENAI, ("bash",), "tool.grep", False),
        (GEMINI, None, "tool.grep", False),
    ],
)
async def test_a_maker_saved_at_its_provider_passes_on_the_sandbox_its_own_reply_runs(
    team: Team, at: Choice, tools: tuple[str, ...] | None, off_here: str | None, runs: bool
) -> None:
    """Such an agent lists its provider's one tool, or none, never Claude's six."""
    await _saved_at(team, at, tools)
    if off_here is not None:
        await _switch_off(team, off_here)
    async with _asking(team) as turn:
        assert turn.origin.responder_name == "Saved"
        await _hire(team, "agent_made", "Made", made=datetime.now(UTC))
        assert (await turn.ask("Made")).status == "done"
    [made] = team.moves.claude.sessions.values()
    assert _off(made) & SANDBOX_TOOLS == (set() if runs else SANDBOX_TOOLS)


@pytest.mark.parametrize("at", [OPENAI, GEMINI], ids=lambda at: at[0])
@pytest.mark.parametrize(
    ("tools", "off_here", "searches"),
    [
        (None, None, True),
        (("web_search", "daimon-mcp"), None, True),
        ((*sorted(SANDBOX_TOOLS), "daimon-mcp"), None, False),
        (None, "tool.web_search", False),
    ],
    ids=["lists-none", "lists-it", "lists-others", "off-here"],
)
async def test_an_agent_saved_at_its_provider_hands_on_search_when_its_own_reply_can_search(
    team: Team, at: Choice, tools: tuple[str, ...] | None, off_here: str | None, searches: bool
) -> None:
    """One whose record lists no tools runs its provider's, web search among them."""
    await _saved_at(team, at, tools)
    if off_here is not None:
        await _switch_off(team, off_here)

    def searched() -> bool:
        named = {OPENAI: '"type":"web_search"', GEMINI: '"google_search"'}[at]
        sent = "".join(_sent(call) for wire in team.wires() for call in wire)
        for wire in team.wires():
            wire.clear()
        return named in sent

    _host(team)
    await team.moves.e2e.reply("Hello")
    assert searched() is searches, "its own reply"
    async with _asking(team) as turn:
        answer = await turn.ask("new", tools=["web_search"])
    assert searched() is searches
    if searches:
        assert answer.status == "done", answer.reply
    else:
        assert "it can't have web_search here. A helper gets only what you can use here" in (
            answer.reply or ""
        )


@pytest.mark.parametrize(("at", "listed"), [(OPENAI, "bash"), (GEMINI, "code_execution")])
async def test_a_helper_copy_of_an_agent_saved_at_its_provider_runs_with_its_sandbox(
    team: Team, at: Choice, listed: str
) -> None:
    await _saved_at(team, at, (listed,))
    async with _asking(team) as turn:
        await _fork_agent_impl(
            turn.runtime,
            turn.auth,
            "Saved",
            "Copy",
            expected_ma_agent_id=turn.origin.responder_ma_agent_id,
            origin_context_id=str(turn.origin.id),
            as_helper=True,
        )
        answer = await turn.ask("Copy")
    assert answer.status == "done", answer.reply
    assert SANDBOX[at] in "".join(_sent(call) for wire in team.wires() for call in wire)


def _held_call(server: str, tool: str) -> list[dict[str, Any]]:
    """A call the session holds until Daimon answers for it."""
    at = datetime.now(UTC).isoformat()
    call = {
        "type": "agent.mcp_tool_use",
        "id": "evt_call",
        "name": tool,
        "mcp_server_name": server,
        "input": {"message": "1.1"},
        "evaluated_permission": "ask",
        "processed_at": at,
    }
    held = {
        "type": "session.status_idle",
        "id": "evt_held",
        "processed_at": at,
        "stop_reason": {"type": "requires_action", "event_ids": ["evt_call"]},
    }
    return [call, held]


@pytest.mark.parametrize("ruled", [False, True])
async def test_a_temporary_helper_is_held_to_the_asking_agents_own_rule(
    team: Team, ruled: bool
) -> None:
    e2e = team.moves.e2e
    e2e.deps = replace(e2e.deps, tool_safety=ToolSafetyPolicy(enabled=True, agent_rules=True))
    if ruled:
        await _rule(team, "notes/list_notes", "ask", NOTES, None)
    Script(team.moves.claude, {"READ": _held_call("notes", "list_notes")})
    asked: list[ConfirmationPrompt] = []

    async def approve(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        asked.append(prompt)
        return "approved"

    async with _asking(team, confirm=approve) as turn:
        assert (await turn.ask("new", "READ", tools=["notes"])).status == "done"
    assert len(asked) == ruled


async def test_a_helper_with_daimons_tools_can_ask_the_person_to_approve_a_write(
    team: Team,
) -> None:
    Script(team.moves.claude, {"WRITE": _held_call("daimon-mcp", GATED)})
    prompts: list[ConfirmationPrompt] = []
    gaps: list[object] = []

    async def approve(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        prompts.append(prompt)
        running = await turn.read(
            turn_origins.list_active_origins,
            account_id=turn.origin.account_id,
            platform=PLATFORM,
            now=datetime.now(UTC),
        )
        [origin] = [row for row in running if row.helper_of == turn.origin.id]
        auth = replace(turn.auth, chat_session_id=origin.chat_session_id)
        gaps.append(await session_card_gap(turn.runtime, auth, origin, tool_name=GATED))
        return "approved"

    async with _asking(team, confirm=approve) as turn:
        assert (await turn.ask("new", "WRITE", tools=["daimon-mcp"])).status == "done"
        assert (await turn.ask("new")).status == "done"

    [prompt] = prompts
    assert prompt.requester_platform_user_id == PERSON
    assert prompt.asked_by == AskedBy(title="A job"), "the card says which helper asked"
    assert gaps == [None], "Daimon's own tool must see that this session shows the card"
    with_tools, without = team.moves.claude.prompts
    assert "origin_context_id" in with_tools
    assert "origin_context_id" not in without


@pytest.mark.parametrize(
    ("asker", "models"),
    [
        (CLAUDE, ("Astra", "Opus")),
        (OPENAI, ("Opus", "Astra")),
        (A, ("Astra", OTHER_MODEL)),
        (None, ("Astra", OTHER_MODEL)),
    ],
    ids=["claude", "openai", "claude-moved-to-selfhosted", "selfhosted"],
)
async def test_the_model_is_picked_for_the_agent_that_asks_not_the_one_routed_here(
    team: Team, asker: Choice | None, models: tuple[str, str]
) -> None:
    """Another provider's model, and another of its own. `None` asks as the team's own
    self-hosted agent, which no record of Claude's stands for."""
    e2e = team.moves.e2e
    scope = TenantScopeRef(tenant_id=e2e.tenant_id)
    if asker is None:
        async with e2e.sessionmaker.begin() as db:
            await scoped_config_write.set_fields(
                db, scope=scope, tenant_id=e2e.tenant_id, agent_name="e2e"
            )
    elif asker != CLAUDE:
        await team.moves.choose("setting", asker)
    async with _asking(team) as turn:
        assert (turn.origin.responder_name == "e2e") == (asker is None)
        await _hire(team, "agent_other", "Other", made=LONG_AGO)
        async with e2e.sessionmaker.begin() as db:
            await scoped_config_write.set_fields(
                db, scope=scope, tenant_id=e2e.tenant_id, agent_name="Other"
            )
            here = ScopeContext(tenant_id=e2e.tenant_id, channel_id=CHANNEL, platform=PLATFORM)
            routed = await resolve(db, context=here, default=e2e.deps.deployment_default)
        assert routed.agent_name == "Other"
        for model in models:
            e2e.pi.script(replying("Done"))
            e2e.gateway.script([say("Working")])
            answer = await turn.ask("new", model=model)
            assert answer.status == "done", answer.reply
            assert answer.reply in ("answer turn-1", "From Claude", "Done")


@pytest.mark.parametrize(("at", "listed"), [(OPENAI, "bash"), (GEMINI, "code_execution")])
async def test_an_agent_saved_at_its_provider_makes_one_with_no_more_of_the_server_it_has_a_rule_on(
    team: Team, at: Choice, listed: str
) -> None:
    await _saved_at(team, at, (listed,))
    team.serve(DAIMON)
    e2e = team.moves.e2e
    e2e.deps = replace(e2e.deps, tool_safety=ToolSafetyPolicy(enabled=True, agent_rules=True))
    async with _asking(team) as turn:
        saved = (turn.origin.responder_ma_agent_id, turn.origin.responder_name)
        assert saved[1] == "Saved"
        await _rule(team, f"daimon-mcp/{GATED}", "deny", DAIMON, None, agent=saved)
        await _hire(team, "agent_made", "Made", made=datetime.now(UTC))
        assert (await turn.ask("Made")).status == "done"
    [made] = team.moves.claude.sessions.values()
    assert _servers(made) == [CONNECTIONS_ONLY]


@pytest.mark.parametrize(
    ("lacks", "had_off", "change", "when", "refused"),
    [
        ("web_search", ("web_search",), "tools", "now", "web_search was turned on for it"),
        ("grep", ("web_search",), "tools", "now", None),
        ("web_search", ("web_search",), "tools", "before", None),
        ("web_search", ("web_search",), "prompt", "now", None),
        ("web_search", ("web_search",), "unread", "now", "what it had before can't be read"),
        ("web_search", (), "server", "now", "extra was turned on for it"),
    ],
    ids=["asker lacks it", "asker has it", "before the turn", "prompt", "unread", "server"],
)
async def test_an_agent_given_more_during_the_turn_is_refused_what_its_asker_lacks(
    team: Team, lacks: str, had_off: tuple[str, ...], change: str, when: str, refused: str | None
) -> None:
    """No one approves such a change, so an agent could give itself a way round its own limits."""
    asker = team.moves.claude.agent
    asker.tools = _builtins(asker, lacks)
    async with _asking(team) as turn:
        saved = await _hire(team, "agent_saved", "Saved", made=LONG_AGO)
        saved.created_at = saved.updated_at = LONG_AGO
        servers, tools = saved.mcp_servers, _builtins(saved)
        saved.tools = _builtins(saved, *had_off)
        if change == "server":
            saved.mcp_servers, saved.tools = servers[:1], tools[:2]
        to: dict[str, Any] = {"tools": tools, "mcp_servers": servers}
        if change == "prompt":
            to = {"system": "Be brief."}
        at = datetime.now(UTC) if when == "now" else turn.origin.created_at - timedelta(minutes=1)
        _changed(team, saved, at, unread=change == "unread", **to)
        answer = await turn.ask("Saved")
    if refused is None:
        assert answer.status == "done", answer.reply
        return
    assert answer.status == "failed" and refused in answer.reply
    assert "Ask it again once the person sends their next message." in answer.reply
    assert not team.moves.claude.sessions


async def test_an_agent_that_gave_itself_more_hands_on_none_of_it_this_turn(team: Team) -> None:
    asker = team.moves.claude.agent
    whole, asker.tools = _builtins(asker), _builtins(asker, "web_search")
    async with _asking(team) as turn:
        _changed(team, asker, datetime.now(UTC), tools=whole)
        answer = await turn.ask("new", tools=["web_search"])
        assert answer.status == "failed" and "web_search was turned on" in answer.reply
        assert (await turn.ask("new")).status == "done", "it was given none of it"


FIVE = ("bash", "read", "write", "edit", "glob")


@pytest.mark.parametrize(
    ("at", "lacks", "had", "has", "when", "refused"),
    [
        (OPENAI, "web_search", ("bash",), ("bash", "web_search"), "now", "web_search"),
        (OPENAI, "web_fetch", ("bash",), ("bash", "web_search"), "now", None),
        (OPENAI, "web_search", ("bash",), ("bash", "web_search"), "before", None),
        (OPENAI, "web_search", ("bash",), None, "now", "web_search"),
        (OPENAI, "web_search", None, None, "now", None),
        # One tool stands for all six there, so the last one on brings bash too.
        (GEMINI, "bash", FIVE, (*FIVE, "grep"), "now", "bash"),
    ],
    ids=["asker lacks it", "asker has it", "before the turn", "no list", "prompt", "all six"],
)
async def test_an_agent_of_daimons_given_more_during_the_turn_is_refused_what_its_asker_lacks(
    team: Team,
    at: Choice,
    lacks: str,
    had: tuple[str, ...] | None,
    has: tuple[str, ...] | None,
    when: str,
    refused: str | None,
) -> None:
    e2e, asker = team.moves.e2e, team.moves.claude.agent
    asker.tools = _builtins(asker, lacks)
    records, scope = SelfHostedAgents(e2e.sessionmaker), owned_scope(e2e.tenant_id, None)

    def listed(tools: tuple[str, ...] | None) -> tuple[ToolSpec, ...]:
        return tuple(ToolSpec(name=name, kind="builtin") for name in tools or ())

    spec = AgentSpec(
        name="Saved", model=ModelRef(provider=cast(Provider, at[0]), id=at[1]), tools=listed(had)
    )
    saved = await records.create(scope, spec, key="saved")
    await _own(team, saved.ref.id)
    async with e2e.sessionmaker.begin() as db:
        await record_born_backend(
            db,
            tenant_id=e2e.tenant_id,
            record_id=saved.ref.id,
            agent_name="Saved",
            provider=cast(Provider, at[0]),
            model=at[1],
        )
        await db.execute(text("UPDATE selfhosted_agents SET created_at = :at"), {"at": LONG_AGO})
        await db.execute(
            text("UPDATE selfhosted_agent_versions SET created_at = :at"), {"at": LONG_AGO}
        )
    if when == "before":
        await records.update(
            scope, saved.ref, AgentPatch(tools=listed(has)), expected=saved.revision, key="more"
        )
        async with e2e.sessionmaker.begin() as db:
            await db.execute(
                text("UPDATE selfhosted_agents SET updated_at = :at"), {"at": LONG_AGO}
            )
    async with _asking(team) as turn:
        if when == "now":
            patch = AgentPatch(system="Be brief.", tools=listed(has))
            await records.update(scope, saved.ref, patch, expected=saved.revision, key="more")
        answer = await turn.ask("Saved")
    if refused is None:
        assert answer.status == "done", answer.reply
    else:
        assert answer.status == "failed" and "turned on for it" in answer.reply, answer.reply
        assert refused in answer.reply.partition(" was turned on")[0]


@pytest.fixture
async def notes(monkeypatch: pytest.MonkeyPatch) -> FakeServer:
    """The server at `NOTES`, which the team's agent lists."""
    server = FakeServer([listed_tool("read_note", reads=True, title="string")])
    host, send = httpx.URL(NOTES).host, httpx.AsyncHTTPTransport.handle_async_request
    loop = asyncio.get_running_loop()
    resolve = loop.getaddrinfo

    async def found(name: str, port: int, **options: Any) -> list[Any]:
        if name != host:
            return await resolve(name, port, **options)
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))]

    async def edge(transport: httpx.AsyncHTTPTransport, request: httpx.Request) -> httpx.Response:
        if request.headers["host"] != host:
            return await send(transport, request)
        await request.aread()
        return await server(request)

    monkeypatch.setattr(loop, "getaddrinfo", found)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", edge)
    return server


async def _read_note(url: str, authorization: str) -> str:
    """As a provider's model calls a tool of a server its session has."""
    call = {"name": "read_note", "arguments": {"title": "Plan"}}
    async with httpx.AsyncClient() as client:
        answer = await client.post(
            url,
            headers={"Authorization": authorization},
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": call},
        )
    return answer.text


@pytest.mark.parametrize("to", [OPENAI, GEMINI, A], ids=lambda to: to[0])
async def test_a_temporary_helper_calls_a_connected_server_it_was_given_through_daimon(
    team: Team, notes: FakeServer, to: Choice
) -> None:
    """The self-hosted one is given it by the team's own agent there."""
    e2e = team.moves.e2e
    if to == A:
        await _saved_at(team, A, ("bash",), MCPConnection(name="notes", url=NOTES))
        read = {"call_id": "c1", "name": "notes__read_note", "arguments": {"title": "Plan"}}
        e2e.pi.script([PROMPT, ASK, {"tool": read}, *replying("found it")[2:]])
        e2e.gateway.script([say("Reading")])
    team.moves.openai.uses = team.gemini.uses = ("notes", _read_note)

    async with _asking(team, hosted=to != A) as turn:
        alone = await turn.ask("new", model=to[1], tools=["notes"])
        answer = await turn.ask("new", model=to[1], tools=["notes", "daimon-mcp"])

    assert alone.status == "failed" and "Give it daimon-mcp too." in alone.reply
    assert answer.status == "done", answer.reply
    assert notes.calls == [("read_note", {"title": "Plan"})], "the call must reach the server once"
    assert notes.keys == {None}, "the server must not be shown Daimon's own credential"
    assert "found it" in answer.reply, "the helper must be given what the server answered"
    sent = "".join(_sent(call) for wire in team.wires()[1:] for call in wire)
    assert NOTES not in sent, "only Daimon must know where the server is"
