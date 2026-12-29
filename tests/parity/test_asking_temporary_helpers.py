"""An agent sets up a temporary helper through its real tool, and the turn runs it.

`team` is the agent, on Claude, with the providers' wires scripted. What a helper sends of the
agent that asked is `test_temporary_helpers.py`'s; here it is asked for, asked again, refused,
stopped and paid for.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections import defaultdict
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, cast

import httpx
import pytest
from anthropic.types.beta import BetaManagedAgentsAgentReference, BetaManagedAgentsMultiagent
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import helpers as tool
from daimon.adapters.mcp.tools._session_gate import session_card_gap
from daimon.adapters.mcp.tools.agents import _fork_agent_impl  # pyright: ignore[reportPrivateUsage]
from daimon.core import helpers, output_delivery
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.channel_backend import record_born_backend
from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt
from daimon.core.defaults.owned import owned_scope
from daimon.core.features.service import set_workspace_feature
from daimon.core.helper_spend import BUDGET_SPENT
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import ScopeContext, TenantScopeRef
from daimon.core.stores import (
    agent_owners,
    agent_tool_rules,
    connections,
    helper_asks,
    scoped_config_write,
    selfhosted_catalog,
    tenant_ledger,
    thread_models,
    turn_origins,
)
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.agent_tool_rules import Rule
from daimon.core.stores.domain import FeatureTarget, Role, TurnOriginRow, helper_thread_key
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.scoped_config_read import resolve
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.temporary_helpers import SANDBOX_TOOLS
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn.admission import admit
from daimon.core.turn.outcomes import HelperLine, TurnObservation, drain_outcomes
from daimon.core.turn_hold import RequesterOrg
from daimon.core.turn_origin import turn_origin
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent
from fastmcp.exceptions import ToolError
from mux.contracts.ids import ModelRef, Provider
from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec
from mux.testing.drivers.anthropic.ma import MARouter, NotHandled
from mux.testing.drivers.anthropic.ma_models import ma_model_usage
from mux.testing.fake_model_server import say
from sqlalchemy import text

from packages.adapters.mcp.tests.harness import auth_identity

from .selfhosted_e2e import CHANNEL, OTHER_MODEL, PERSON, PLATFORM, THREAD, replying
from .test_selfhosted_moves import CLAUDE, OPENAI, A, Choice, ClaudeWire, _asks
from .test_selfhosted_moves import moves as moves
from .test_temporary_helpers import BACKENDS, DAIMON, GEMINI, NOTES, SANDBOX, Team, _sent
from .test_temporary_helpers import team as team

pytestmark = pytest.mark.usefixtures("provider_keys")

GATED = "delete_post"
"""Waits for the person's Approve on every turn."""
EXTRA = "https://extra.example/mcp"
LONG_AGO = datetime(2000, 1, 1, tzinfo=UTC)


def _spent(output_tokens: int) -> dict[str, Any]:
    """Claude's event for a model request that wrote `output_tokens`."""
    return {
        "type": "span.model_request_end",
        "id": "evt_spent",
        "is_error": False,
        "model_request_start_id": "evt_start",
        "model_usage": ma_model_usage(output_tokens=output_tokens).model_dump(mode="json"),
        "processed_at": datetime.now(UTC).isoformat(),
    }


class _Live(httpx.AsyncByteStream):
    """A session's events from when it is opened: Daimon listens before it sends a message."""

    def __init__(self) -> None:
        self.events: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

    async def __aiter__(self) -> AsyncIterator[bytes]:
        while True:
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
                return sent
        self._emit(session, answer)
        return sent

    def _listen(self, _: httpx.Request, match: re.Match[str]) -> httpx.Response:
        self.listening[match[1]].append(live := _Live())
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=live)

    def _emit(self, session: str, events: list[dict[str, Any]]) -> None:
        self.wire.events[session] += events
        for live in self.listening[session]:
            for event in events:
                live.events.put_nowait(event)

    def finish(self, session: str) -> None:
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


@asynccontextmanager
async def _asking(
    team: Team, *, role: Role = Role.ADMIN, hosted: bool = True, confirm: Any = None
) -> AsyncIterator[Turn]:
    moves, e2e = team.moves, team.moves.e2e
    if hosted and str(e2e.deps.mcp.public_url) != DAIMON:
        team.serve(DAIMON)
        mcp = e2e.deps.mcp.model_copy(update={"public_url": DAIMON})
        e2e.deps = replace(e2e.deps, mcp=mcp, public_url=DAIMON)
        moves.settings = moves.settings.model_copy(update={"mcp": mcp})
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
        hang_limit("the turn and its helpers"),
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
                deadline=None,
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


async def _hire(team: Team, agent_id: str, name: str, *, made: datetime) -> None:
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
    async with e2e.sessionmaker.begin() as db:
        await agent_owners.set_owner(
            db,
            tenant_id=e2e.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=e2e.tenant_id, ma_agent_id=agent.id),
            owner_account_id=e2e.account_id,
            source="created",
        )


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
    agent = team.moves.claude.agent
    agent.multiagent = BetaManagedAgentsMultiagent(
        type="coordinator",
        agents=[BetaManagedAgentsAgentReference(id=agent.id, type="agent", version=agent.version)],
    )
    team.serve(DAIMON)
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


@pytest.mark.parametrize(
    ("role", "model", "why"),
    [
        (Role.USER, "Astra", "Only the agent's owner or an admin"),
        (Role.ADMIN, "Nonesuch 9", "That model isn't available"),
        (Role.ADMIN, "Claude", "could mean Claude Fable 5.2, Claude Opus 5.6"),
    ],
    ids=["not-theirs", "unknown", "ambiguous"],
)
async def test_a_model_a_helper_cannot_have_is_refused_before_anything_is_asked(
    team: Team, role: Role, model: str, why: str
) -> None:
    await _switch_off(team, "thread_providers")
    async with _asking(team, role=role) as turn:
        with pytest.raises(ToolError, match=why):
            await turn.ask("new", model=model)
        assert not await turn.read(helper_asks.list_asks, origin_id=turn.origin.id)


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


async def test_a_cost_known_only_once_the_turn_ended_stops_the_others(team: Team) -> None:
    script = Script(team.moves.claude, {"WAIT": [], "SPEND": [_spent(18_600_000)]})
    assert team.moves.openai.usage is not None
    team.moves.openai.usage["output_tokens"] = 10_000  # $0.40, on top of the $9.30 spent
    await _credit(team, 20)  # the team can pay for both

    async def working() -> bool:
        return len(script.waiting) == 1

    async with _asking(team) as turn:
        spent = await turn.ask("new", "SPEND", wait=False)
        assert await eventually(working)
        script.finish(next(iter(script.waiting)))
        assert (await turn.wait(spent))[0].status == "done"
        waiting = await turn.ask("new", "WAIT", wait=False)
        assert await eventually(working)
        for _ in range(2):  # the second passes the limit, and keeps its reply
            answer = await turn.ask("new", model="Astra")
            assert (answer.status, answer.reply) == ("done", "answer turn-1")
        [stopped] = await turn.wait(waiting)
        assert (stopped.status, stopped.reply) == ("stopped", BUDGET_SPENT)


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


async def _set_for_it(team: Team, key: str, value: str) -> None:
    """A feature set for the asking agent alone."""
    e2e = team.moves.e2e
    async with e2e.sessionmaker.begin() as db:
        await set_feature_value(
            db,
            tenant_id=e2e.tenant_id,
            target=FeatureTarget("agent", agent_id=team.moves.claude.agent.id),
            key=key,
            value=value,
            set_by=None,
            surface="chat",
        )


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
    return [server["name"] for server in session["agent"]["mcp_servers"]]


@pytest.mark.parametrize(
    ("limited", "left"),
    [
        ("rule on a connector's tool", ["daimon-mcp"]),
        ("rule on a Daimon tool", ["extra"]),
        ("rule on a connection's tool", ["extra"]),
        ("tool off in its toolset", ["daimon-mcp"]),
        ("server listed twice", ["daimon-mcp"]),
        ("feature off for it alone", ["extra"]),
        ("must ask where others need not", ["extra"]),
        ("may tag fewer people", ["extra"]),
        ("kept to this channel", ["extra"]),
    ],
)
async def test_an_agent_made_in_this_turn_goes_without_a_server_limited_for_its_maker(
    team: Team, limited: str, left: list[str]
) -> None:
    """The limits sit on the maker alone, so the agent it makes would have none of them."""
    e2e, agent = team.moves.e2e, team.moves.claude.agent
    if limited == "rule on a connector's tool":
        await _rule(team, "notes/read", "ask", EXTRA, CHANNEL)
    elif limited == "rule on a Daimon tool":
        await _rule(team, f"daimon-mcp/{GATED}", "deny", DAIMON, None)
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
    team.moves.e2e.deps = replace(team.moves.e2e.deps, settings=team.moves.settings)
    assert await _made_with(team) == ["daimon-mcp", "extra"]


async def test_a_rule_the_deployment_does_not_apply_limits_no_agent_made_in_this_turn(
    team: Team,
) -> None:
    await _rule(team, "notes/read", "deny", EXTRA, None)
    assert await _made_with(team, rules_on=False) == ["daimon-mcp", "extra"]


async def _saved_at(team: Team, at: Choice, tools: tuple[str, ...] | None) -> None:
    """The team's agent is one saved at `at`, listing its provider's own `tools`."""
    e2e, model = team.moves.e2e, at[1]
    provider = cast(Provider, at[0])
    record = await SelfHostedAgents(e2e.sessionmaker).create(
        owned_scope(e2e.tenant_id, None),
        AgentSpec(
            name="Saved",
            model=ModelRef(provider=provider, id=model),
            mcp_servers=(MCPConnection(name="daimon-mcp", url=DAIMON),),
            tools=None if tools is None else tuple(ToolSpec(name=t, kind="builtin") for t in tools),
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
async def test_an_agent_saved_at_its_provider_makes_one_without_the_server_it_has_a_rule_on(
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
    assert [server["name"] for server in made["agent"]["mcp_servers"]] == []
