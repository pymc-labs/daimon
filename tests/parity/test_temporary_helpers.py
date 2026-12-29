"""What a temporary helper takes to its model provider, on every backend.

It runs as the agent that asked for it, so everything of that agent's is within reach: this
asks each provider's wire what it was sent. Admission, preparation, stores and the harness are
the real ones; Claude's API, OpenAI's, Gemini's, pi and the model gateway are scripted.
"""

from __future__ import annotations

import asyncio
import gzip
import json
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from anthropic.types.beta import (
    BetaManagedAgentsAnthropicSkill,
    BetaManagedAgentsMCPServerURLDefinition,
)
from daimon.core.anthropic_guard import guard_selfhosted_channel
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.scope import HelperTarget
from daimon.core.stores.agent_files import put_agent_file
from daimon.core.stores.domain import HelperSetup, helper_thread_key
from daimon.core.temporary_helpers import (
    SANDBOX_TOOLS,
    TEMPORARY_PROMPT,
    HelperMaker,
    HelperRefused,
)
from daimon.core.thread_model_flow import build_thread_pick
from daimon.core.thread_model_switch import HelperModel, pick_helper_model
from daimon.core.turn.admission import HelperCall, admit, admit_helper
from daimon.core.turn.outcomes import drain_outcomes
from daimon.core.turn.prepare import bind_session_impl
from daimon.core.turn.run import RunOutcome, run_prepared_turn
from daimon.core.turn_hold import RequesterOrg
from daimon.testing.turn_fakes import RecordingLifecycle, recovery_lifecycle, reseed_user_message
from mux.testing.drivers.anthropic.ma import MARouter
from mux.testing.fake_model_server import say
from pydantic import TypeAdapter
from starlette.requests import Request
from starlette.responses import Response

from packages.core.tests.turn.test_gemini_codec import interaction

from .selfhosted_e2e import CHANNEL, PERSON, PLATFORM, THREAD, CallNext, replying
from .test_selfhosted_moves import CLAUDE, OPENAI, A, Choice, Moves, _asks
from .test_selfhosted_moves import moves as moves

pytestmark = pytest.mark.usefixtures("provider_keys")
GEMINI: Choice = ("gemini", "gemini-3.8-flash")
NOTES = "https://notes.example/mcp"
DAIMON = "https://daimon.example/mcp"
"""Daimon's address for the hosted providers, which take only public HTTPS."""


def _sent(call: httpx.Request | bytes) -> str:
    """A write to a provider, or a turn the harness got less the tools it was told to refuse."""
    if isinstance(call, bytes):
        turn = json.loads(call)
        turn["tool_policy"] = {k: v for k, v in turn["tool_policy"].items() if v != "deny"}
        return json.dumps(turn, separators=(",", ":"))
    if call.method == "GET":
        return ""
    body = call.content
    packed = body.startswith(b"\x1f\x8b")  # the keys file on its way into Gemini's sandbox
    return f"{call.url.path} {(gzip.decompress(body) if packed else body).decode()}"


@dataclass
class GeminiWire:
    """Gemini's API: it keeps the agents it is sent and ends every interaction at once."""

    calls: list[httpx.Request] = field(default_factory=list)
    agents: dict[str, Any] = field(default_factory=dict)
    turns: int = 0

    def handle(self, call: httpx.Request) -> httpx.Response:
        self.calls.append(call)
        path = call.url.path
        name = path.rsplit("/", 1)[-1]
        if "/environments" in path:
            return httpx.Response(200, json={"id": "workspace", "files": []})
        if "/agents" in path:
            if call.method == "POST":
                body = json.loads(call.content)
                self.agents[body["id"]] = body
                return httpx.Response(200, json=body)
            if name not in self.agents:
                return httpx.Response(404, json={"error": {"message": "not found"}})
            return httpx.Response(200, json=self.agents[name])
        if call.method == "POST":
            self.turns += 1
            name = f"turn-{self.turns}"
        return httpx.Response(200, json=interaction(name))


@dataclass
class Team:
    """An agent with a prompt, a skill, a key, a connector, memory and Daimon's tools, asked in
    `THREAD`, and what every provider was sent."""

    moves: Moves
    gemini: GeminiWire
    turns: list[bytes] = field(default_factory=list)
    """The turn requests the harness got."""

    def wires(self) -> tuple[Sequence[httpx.Request | bytes], ...]:
        return self.moves.claude.calls, self.moves.openai.requests, self.gemini.calls, self.turns

    def serve(self, daimon_url: str) -> None:
        """Claude's API answers with the agent as it stands, Daimon's server at `daimon_url`."""
        agent, served = self.moves.claude.agent, MARouter()
        agent.mcp_servers[0].url = daimon_url
        served.add_agent_list(agent)
        served.add_agent(agent)
        self.moves.claude.router.routes[:0] = served.routes

    async def harness(self, request: Request, call_next: CallNext) -> Response:
        if request.method == "POST" and request.url.path == "/v0/turns":
            self.turns.append(await request.body())
        return await call_next(request)

    async def ask(
        self, to: Choice, setup: tuple[str, ...] | None = None, *, maker: HelperMaker | None = None
    ) -> tuple[RunOutcome, str]:
        """One job for a helper on `to`: a temporary one given the tools `setup`, else the
        asking agent as a saved helper, or as one `maker` made. The outcome, and what it sent."""
        moves, e2e = self.moves, self.moves.e2e
        lane = "new~1" if setup is not None else "saved" if maker is None else "made"
        key = helper_thread_key(THREAD, lane)
        if to != A:
            self.serve(DAIMON)
            mcp = e2e.deps.mcp.model_copy(update={"public_url": DAIMON})
            e2e.deps = replace(e2e.deps, mcp=mcp, public_url=DAIMON)
            moves.settings = moves.settings.model_copy(update={"mcp": mcp})
        made = None
        if setup is None:
            await moves.choose("thread pick", to)
        else:
            pick = await build_thread_pick(
                turn_deps=e2e.deps,
                sessionmaker=e2e.sessionmaker,
                settings=moves.settings,
                tenant_id=e2e.tenant_id,
                platform=PLATFORM,
                user_id=PERSON,
                admin=True,
                anthropic=e2e.deps.anthropic,
                default=e2e.deps.deployment_default,
                channel_id=CHANNEL,
                conversation_id=THREAD,
            )
            assert pick is not None
            picked = await pick_helper_model(
                pick, ":".join(to), channel_id=CHANNEL, thread_key=key, admin=True
            )
            assert isinstance(picked, HelperModel), picked
            made = HelperSetup(model=picked.value, tools=setup)
        e2e.pi.script(replying("Done"))
        e2e.gateway.script([say("Working")])
        asking = await admit(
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
        before = [
            len(wire) for wire in self.wires()
        ]  # the asking agent's own setup is not the helper's
        call = HelperCall(
            target=HelperTarget(ma_agent_id=asking.agent.id, name="helper"),
            thread_key=key,
            asked_by=asking.agent.id,
            setup=made,
            maker=maker,
        )
        async with guard_selfhosted_channel(
            e2e.sessionmaker,
            tenant_id=e2e.tenant_id,
            platform=PLATFORM,
            channel_id=CHANNEL,
            thread_id=key if setup is not None else THREAD,
            caller_id=PERSON,
            default=e2e.deps.deployment_default,
        ):
            assert asking.request is not None
            admitted = await admit_helper(e2e.deps, asking.request, call, now=datetime.now(UTC))
            prepared = await bind_session_impl(
                e2e.deps,
                admitted,
                tenant_id=e2e.tenant_id,
                platform=PLATFORM,
                external_user_id=PERSON,
                thread_id=key,
                session_account_id=admitted.account_id,
                reuse_existing=True,
            )
            outcome = await run_prepared_turn(
                e2e.deps,
                prepared,
                tenant_id=e2e.tenant_id,
                platform=PLATFORM,
                thread_id=key,
                external_user_id=PERSON,
                user_message="Do the job",
                lifecycle=RecordingLifecycle(),
                cancel=asyncio.Event(),
                reseed_user_message=reseed_user_message,
                recovery_lifecycle=recovery_lifecycle,
                render_interval_s=0.01,
                origin="helper",
                attended=True,
            )
            await drain_outcomes()
        assert outcome.state.error is None, outcome.state.error
        new = (c for wire, n in zip(self.wires(), before, strict=True) for c in wire[n:])
        return outcome, "\n".join(map(_sent, new))


@pytest.fixture
async def team(moves: Moves, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Team]:
    monkeypatch.setenv(DEFAULT_KEY_ENV["gemini"], "offline")
    team, build = Team(moves, GeminiWire()), httpx.AsyncClient.__init__

    def offline(client: httpx.AsyncClient, **options: Any) -> None:
        if options.keys() == {"trust_env", "timeout", "verify", "proxy"}:  # only Gemini's client
            options["transport"] = httpx.MockTransport(team.gemini.handle)
        build(client, **options)
        client.event_hooks["request"].append(served_here)

    async def served_here(request: httpx.Request) -> None:
        if request.url.host == httpx.URL(DAIMON).host:
            request.url = httpx.URL(str(moves.e2e.settings.mcp.public_url))
            request.headers["host"] = request.url.netloc.decode()

    monkeypatch.setattr(httpx.AsyncClient, "__init__", offline)
    agent, e2e = moves.claude.agent, moves.e2e
    agent.system = "ASKERS-PROMPT"
    agent.skills = [BetaManagedAgentsAnthropicSkill(type="anthropic", skill_id="pdf", version="1")]
    agent.mcp_servers.append(
        BetaManagedAgentsMCPServerURLDefinition(name="notes", type="url", url=NOTES)
    )
    agent.tools = [
        TypeAdapter(type(tool)).validate_python(asks)
        for tool, asks in (
            (agent.tools[0], _asks("mcp_toolset", "always_allow", mcp_server_name="daimon-mcp")),
            (agent.tools[1], _asks("agent_toolset_20260401", "always_allow")),
            (agent.tools[0], _asks("mcp_toolset", "always_allow", mcp_server_name="notes")),
        )
    ]
    async with e2e.sessionmaker.begin() as db:
        await put_agent_file(
            db,
            tenant_id=e2e.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=e2e.tenant_id, ma_agent_id=agent.id),
            key="API_KEY",
            content="ASKERS-KEY",
            set_by_account_id=None,
        )
    team.serve(agent.mcp_servers[0].url)
    moves.openai.distinct_creates = True
    moves.openai.upload_size = len("API_KEY=ASKERS-KEY\n")
    e2e.fault = team.harness
    yield team


PROMPT, KEY, MEMORY = "ASKERS-PROMPT", "ASKERS-KEY", "memory_view"
NAMED = {
    CLAUDE: '"mcp_server_name":"daimon-mcp"',
    OPENAI: '"server_label":"daimon-mcp"',
    GEMINI: '"name":"daimon_mcp"',
    A: '"name":"daimon-mcp"',
}
"""Daimon's server, as each provider is told of it."""
THEIRS = {
    # Claude and OpenAI keep the agent itself, so its prompt is not sent again.
    CLAUDE: (KEY, "/v1/memory_stores", "notes.example", "/v1/vaults", "vault_ids"),
    OPENAI: (KEY, MEMORY, '"type":"web_search"', "/v1/vaults", "vault_ids"),
    GEMINI: (PROMPT, KEY, MEMORY, "google_search"),
    A: (PROMPT, KEY, MEMORY, '"web_search":true'),
}
"""What each provider is sent of the asking agent's when that agent answers."""
SANDBOX = {
    CLAUDE: '"type":"agent_toolset_20260401"',
    OPENAI: '"type":"openai_hosted"',
    GEMINI: '"type":"code_execution"',
    A: '"bash":"auto"',
}
BACKENDS = pytest.mark.parametrize("to", [CLAUDE, OPENAI, GEMINI, A], ids=lambda to: to[0])


def _carried(to: Choice, sent: str) -> list[str]:
    """What of the asking agent's `sent` holds."""
    return [
        mark for mark in (*THEIRS[to], NAMED[to], PROMPT, "notes.example", '"pdf"') if mark in sent
    ]


def _created(sent: str) -> dict[str, Any]:
    """The session Claude was asked to create."""
    create = next(line for line in sent.splitlines() if line.startswith("/v1/sessions {"))
    return json.loads(create.removeprefix("/v1/sessions "))


def _off(sent: str) -> set[str]:
    """The built-ins off in the session Claude was asked to create."""
    [builtins] = [t for t in _created(sent)["agent"]["tools"] if t["type"].startswith("agent_")]
    return {tool["name"] for tool in builtins["configs"] if not tool["enabled"]}


@BACKENDS
async def test_a_temporary_helper_sends_nothing_of_the_asking_agents_it_was_not_given(
    team: Team, to: Choice
) -> None:
    _, saved = await team.ask(to)
    missing = [mark for mark in (*THEIRS[to], NAMED[to]) if mark not in saved]
    assert not missing, f"the asking agent itself must show what is looked for: {missing}"

    _, named = await team.ask(to, ("web_search", "daimon-mcp"))
    assert NAMED[to] in named, "a tool it was given must reach the provider"
    left = {PROMPT, KEY, MEMORY, "/v1/memory_stores", "notes.example", '"pdf"'} & {
        *_carried(to, named)
    }
    assert not left, f"a named tool must bring nothing else of the agent's: {left}"

    # The same conversation, handed nothing this time: every backend must take the tools back.
    _, bare = await team.ask(to, ())
    _, reused = await team.ask(to, ())
    assert not _carried(to, bare), "a tool from an earlier job must not stay"
    assert not _carried(to, reused), "a reused session must not bring anything back"


@BACKENDS
async def test_an_agent_whose_maker_passes_on_a_connector_but_not_daimons_server_runs(
    team: Team, to: Choice
) -> None:
    maker = HelperMaker(
        since=datetime(2000, 1, 1, tzinfo=UTC),
        server_urls=frozenset({NOTES}),
        builtins=SANDBOX_TOOLS,
        daimon_tools=False,
    )
    for turn in range(2):
        _, sent = await team.ask(to, maker=maker)
        assert NAMED[to] not in sent
        # Only Claude calls a connector itself. Elsewhere Daimon's server would, so it has none.
        if turn == 0:
            assert ("notes.example" in sent) == (to == CLAUDE)


@BACKENDS
async def test_a_bare_helper_starts_and_continues_with_a_sandbox_and_its_own_prompt(
    team: Team, to: Choice
) -> None:
    first, started = await team.ask(to, ())
    again, reused = await team.ask(to, ())

    assert again.ma_session_id == first.ma_session_id, "the second job must reuse the session"
    assert not _carried(to, started) + _carried(to, reused)
    assert TEMPORARY_PROMPT in started and to[1] in started and SANDBOX[to] in started
    if to == CLAUDE:
        # Whatever a session leaves out here, Claude fills in from the saved agent.
        session = _created(started)
        agent = session["agent"]
        assert agent["system"] == TEMPORARY_PROMPT
        assert agent["skills"] == agent["mcp_servers"] == []
        assert _off(started) == {"web_search", "web_fetch"} and len(agent["tools"]) == 1
        assert not {"resources", "vault_ids"} & session.keys()


@BACKENDS
async def test_an_agent_made_this_turn_keeps_its_prompt_and_only_its_makers_tools(
    team: Team, to: Choice
) -> None:
    long_ago = datetime(2000, 1, 1, tzinfo=UTC)
    maker = HelperMaker(
        since=long_ago,
        server_urls=frozenset(),
        builtins=SANDBOX_TOOLS - {"bash"},
        daimon_tools=False,
    )
    if to == OPENAI:
        # Its sandbox is part of every session, whatever the agent lists.
        with pytest.raises(HelperRefused, match="always comes with a sandbox"):
            await team.ask(to, maker=maker)
        maker = replace(maker, builtins=SANDBOX_TOOLS)
    for turn in range(2):
        _, sent = await team.ask(to, maker=maker)
        # Its memory is its own; Claude mounts it, the others reach it through Daimon's server.
        left = {*_carried(to, sent)} - {PROMPT, MEMORY, "/v1/memory_stores"}
        assert not left, f"a maker without these must not hand them on: {left}"
        if to == CLAUDE and turn == 0:
            assert _off(sent) == {"bash", "web_search", "web_fetch"}
        elif to in (GEMINI, A):
            assert SANDBOX[to] not in sent, "a maker with bash off must not hand it on"
        assert TEMPORARY_PROMPT not in sent, "it keeps its own instructions"
