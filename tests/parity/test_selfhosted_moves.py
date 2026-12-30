"""A conversation that moves between models when a self-hosted one is involved.

One agent answers one thread while its model changes by the agent's setting, the thread's pick
or a confirmed switch. Guard, admission, preparation, stores and harness are the real ones; pi,
the model gateway, Claude's API and OpenAI's are scripted at their wire.
"""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from daimon.core.anthropic_guard import anthropic_disabled, guard_selfhosted_channel
from daimon.core.channel_backend import load_backend_agent
from daimon.core.config import Settings, TurnSettings
from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt
from daimon.core.mcp_oauth import discovery
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.scope import TenantScopeRef
from daimon.core.stores import scoped_config_write, thread_provider_releases
from daimon.core.stores.access_policy import set_selfhosted_models
from daimon.core.switch_cards import move_this_thread
from daimon.core.thread_model_flow import build_thread_pick, pick_thread_model, thread_actor
from daimon.core.thread_release import caller_slot
from daimon.core.turn import openai_deployment
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from mux.drivers.openai import mcp_auth, vaults
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    MARouter,
    build_fake_anthropic,
    list_response,
    sse_response,
)
from mux.testing.drivers.anthropic.ma_models import ma_session
from mux.testing.fake_model_server import say
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from packages.core.tests.turn.test_openai_full_source import FullWire
from packages.core.tests.turn.test_openai_runtime_transport import clients_for
from packages.core.tests.turn.test_openai_tenant_environment import DEPLOYMENT
from packages.core.tests.turn.test_template_environment import SetupEnvironments

from .selfhosted_e2e import (
    ASK,
    CHANNEL,
    E2E,
    MODEL,
    OTHER_MODEL,
    PERSON,
    PLATFORM,
    PROMPT,
    THREAD,
    Reply,
    replying,
    selfhosted_e2e,
)

pytestmark = pytest.mark.usefixtures("provider_keys")

type Choice = tuple[str, str]
A: Choice = ("selfhosted", MODEL)
B: Choice = ("selfhosted", OTHER_MODEL)
CLAUDE: Choice = ("anthropic", "claude-haiku-5-5")
OPENAI: Choice = ("openai", "gpt-6-luna")
FILES = {"notes.txt": "plan", "outputs/report.txt": "totals"}
"""What the agent leaves in its self-hosted workspace: working notes and an output file."""
NOW = "2026-12-25T00:00:00Z"


def _asks(kind: str, policy: str, **named: str) -> dict[str, Any]:
    config = {"enabled": True, "permission_policy": {"type": policy}}
    return {"type": kind, "configs": [], "default_config": config, **named}


@dataclass
class ClaudeWire:
    """Claude's API with one agent, whose sessions answer every message and leave a file."""

    down: bool = False
    sessions: dict[str, dict[str, Any]] = field(default_factory=dict)
    events: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    prompts: list[str] = field(default_factory=list)
    uploaded: list[bytes] = field(default_factory=list)
    mounted: list[bytes] = field(default_factory=list)
    calls: list[httpx.Request] = field(default_factory=list)
    copies: FakeSessionsState = field(default_factory=lambda: FakeSessionsState(ma=FakeMAState()))
    """The shared stand-in: it lists a session's events, and the threads of the copies it
    runs (`threads`, `thread_events`)."""

    def __post_init__(self) -> None:
        self.copies.events = self.events

    def client(self, tenant_id: uuid.UUID, mcp_url: str) -> Any:
        self.agent = ma_agent(
            id="agent_helper",
            tenant_id=str(tenant_id),
            name="Helper",
            mcp_servers=[{"name": "daimon-mcp", "type": "url", "url": mcp_url}],
            tools=[
                _asks("mcp_toolset", "always_allow", mcp_server_name="daimon-mcp"),
                _asks("agent_toolset_20260401", "always_ask"),
            ],
        )
        self.agent.model.id = CLAUDE[1]
        self.environment = ma_environment(tenant_id=tenant_id)
        self.environment.metadata["daimon_name"] = "e2e"
        router = self.router = MARouter()
        router.add_agent_list(self.agent)
        router.add_agent(self.agent)
        router.add_environment(self.environment)
        router.add_environment_list(self.environment)
        session = r"/v1/sessions/([^/]+)"
        listed = make_fake_sessions_handler(self.copies)
        for method, path, handler in (
            ("GET", r"/v1/vaults(/.*)?", lambda *_: list_response([])),
            ("POST", r"/v1/vaults(/.*)?", self._vault),
            ("GET", r"/v1/files", lambda *_: list_response([self._file("file_made")])),
            ("GET", r"/v1/files/.*", lambda *_: httpx.Response(200, content=b"totals")),
            ("POST", r"/v1/files", self._upload),
            ("POST", r"/v1/sessions", self._create),
            ("GET", session, lambda _, m: httpx.Response(200, json=self.sessions[m[1]])),
            ("POST", session, lambda c, m: self._configured(m[1], json.loads(c.content))),
            ("POST", rf"{session}/archive", self._archive),
            ("GET", rf"{session}/events", lambda call, _: listed(call)),
            ("GET", rf"{session}/events/stream", lambda _, m: sse_response(self.events[m[1]][-3:])),
            ("POST", rf"{session}/events", self._send),
            ("POST", rf"{session}/resources", self._mount),
            ("GET", rf"{session}/threads(/.*)?", lambda call, _: listed(call)),
        ):
            router.add(method, path, handler)
        return build_fake_anthropic(self._called)

    def _called(self, call: httpx.Request) -> httpx.Response:
        self.calls.append(call)
        return self.router.dispatch(call)

    def _archive(self, _: httpx.Request, match: re.Match[str]) -> httpx.Response:
        if self.sessions[match[1]]["status"] == "running":  # synthetic: no probe has seen it
            return httpx.Response(400, json={"type": "error", "error": {"type": "api_error"}})
        self.sessions[match[1]]["archived_at"] = NOW
        return httpx.Response(200, json=self.sessions[match[1]])

    def _vault(self, call: httpx.Request, match: re.Match[str]) -> httpx.Response:
        kind = "vault_credential" if match[1] else "vault"
        made = {"created_at": NOW, "updated_at": NOW, "archived_at": None, "metadata": {}}
        body = {**made, **json.loads(call.content), "id": f"{kind}_1", "type": kind}
        return httpx.Response(200, json=body)

    def _file(self, file_id: str) -> dict[str, Any]:
        made = {"id": file_id, "type": "file", "created_at": NOW, "downloadable": True}
        return {**made, "filename": "report.txt", "mime_type": "text/plain", "size_bytes": 6}

    def _upload(self, call: httpx.Request, _: re.Match[str]) -> httpx.Response:
        self.uploaded.append(call.content)
        return httpx.Response(200, json=self._file(f"file_{len(self.uploaded)}"))

    def _create(self, call: httpx.Request, _: re.Match[str]) -> httpx.Response:
        if self.down:
            return httpx.Response(500, json={"type": "error", "error": {"type": "api_error"}})
        made = ma_session(
            id=f"sess_{len(self.sessions) + 1}",
            agent=self.agent,
            environment_id=self.environment.id,
            metadata=json.loads(call.content).get("metadata"),
        )
        self.copies.sessions[made.id] = made
        held = self.sessions[made.id] = made.model_dump(mode="json")
        if self.agent.multiagent is not None:  # its roster here is only ever itself
            held["agent"]["multiagent"] = {"type": "coordinator", "agents": [{**held["agent"]}]}
        self.sessions[made.id]["usage"]["list_cost"] = {"amount": "0", "currency": "USD"}
        self.events[made.id] = []
        return self._configured(made.id, json.loads(call.content))

    def _configured(self, session: str, asked: dict[str, Any]) -> httpx.Response:
        """The session with what `asked` gives it, each as Claude reads it back."""
        if "budget" in asked:
            self.sessions[session]["budget"] = asked["budget"]
        agent = asked.get("agent", {})
        held = self.sessions[session]["agent"]
        held |= {key: agent[key] for key in ("tools", "mcp_servers", "skills") if key in agent}
        if "model" in agent:
            named = agent["model"]
            held["model"] |= {"id": named} if isinstance(named, str) else named
        return httpx.Response(200, json=self.sessions[session])

    def _mount(self, call: httpx.Request, _: re.Match[str]) -> httpx.Response:
        body = json.loads(call.content)
        self.mounted.append(self.uploaded[int(body["file_id"].removeprefix("file_")) - 1])
        made = {"id": "sesrsc_1", "created_at": NOW, "updated_at": NOW}
        return httpx.Response(200, json={**body, **made})

    def _send(self, call: httpx.Request, match: re.Match[str]) -> httpx.Response:
        [message] = json.loads(call.content)["events"]
        self.prompts.append(message["content"][0]["text"])
        turn, at = f"turn_{len(self.prompts)}", datetime.now(UTC).isoformat()
        answer = {"content": [{"type": "text", "text": "From Claude"}]}
        ended = {"stop_reason": {"type": "end_turn"}}
        events = [
            {**message, "id": f"{turn}_user", "processed_at": at},
            {"type": "agent.message", "id": f"{turn}_said", "processed_at": at, **answer},
            {"type": "session.status_idle", "id": f"{turn}_idle", "processed_at": at, **ended},
        ]
        self.events[match[1]] += events
        return httpx.Response(200, json={"data": events[:1]})


@dataclass
class Moves:
    """The team's Claude agent, which may run on any provider, answering `THREAD`."""

    e2e: E2E
    claude: ClaudeWire
    openai: FullWire
    settings: Settings
    sandboxes: SetupEnvironments
    """The environments made at OpenAI."""
    sent: int = 0

    async def choose(self, how: str, to: Choice) -> None:
        """An admin gives the conversation `to` by `how`."""
        e2e, (provider, model) = self.e2e, to
        asking: dict[str, Any] = {
            "turn_deps": e2e.deps,
            "sessionmaker": e2e.sessionmaker,
            "settings": self.settings,
            "tenant_id": e2e.tenant_id,
            "platform": PLATFORM,
            "user_id": PERSON,
            "admin": True,
        }
        if how == "thread pick":
            pick = await build_thread_pick(
                **asking,
                anthropic=e2e.deps.anthropic,
                default=e2e.deps.deployment_default,
                channel_id=CHANNEL,
                conversation_id=THREAD,
            )
            note = await pick_thread_model(
                sessionmaker=e2e.sessionmaker,
                settings=self.settings,
                pick=pick,
                tenant_id=e2e.tenant_id,
                platform=PLATFORM,
                conversation_id=THREAD,
                choice=f"{provider}:{model}",
                admin=True,
            )
            assert "Nothing changed" not in note, note
            return
        actor, service = await thread_actor(**asking)
        agent = await load_backend_agent(
            e2e.deps.anthropic, e2e.sessionmaker, tenant_id=e2e.tenant_id, agent_name="Helper"
        )
        picked = None if to == CLAUDE else model  # the agent's own Claude model
        preview = await service.preview(agent, provider, picked)
        await service.set_backend(agent, provider, preview.setting_revision, actor, model=picked)
        if how == "confirmed switch":
            note = await move_this_thread(
                e2e.sessionmaker,
                tenant_id=e2e.tenant_id,
                account_id=e2e.account_id,
                platform=PLATFORM,
                parent_channel_id=CHANNEL,
                thread_id=THREAD,
                responder_name="Helper",
                agent_name="Helper",
                target=provider,
                pinned_here=False,
            )
            assert "moves to" in note, note

    async def message(self, to: Choice, *, files: bool = False) -> Reply:
        """The person's next message, inside the guard a chat adapter opens around it. It
        runs on `to`, and only a self-hosted one forbids calls to Claude."""
        e2e, on_harness = self.e2e, to[0] == "selfhosted"
        self.sent += 1
        steps = [
            {
                "tool": {
                    "call_id": path,
                    "name": "write",
                    "arguments": {"path": path, "content": text},
                }
            }
            for path, text in (FILES if files else {}).items()
        ]
        e2e.pi.script([PROMPT, ASK, *steps, *replying(f"Answer {self.sent}")[2:]])
        e2e.gateway.script([say("Working")])
        requests = len(e2e.gateway.requests)
        async with guard_selfhosted_channel(
            e2e.sessionmaker,
            tenant_id=e2e.tenant_id,
            platform=PLATFORM,
            channel_id=CHANNEL,
            thread_id=THREAD,
            caller_id=PERSON,
            default=e2e.deps.deployment_default,
        ) as predicted:
            assert predicted == on_harness, "what the guard reads before the turn"
            reply = await e2e.reply(f"Message {self.sent}", confirm=_approve)
            assert anthropic_disabled() == on_harness, "the guard inside the turn"
        assert reply.outcome.state.error is None, reply.outcome.state.error
        assert f"Message {self.sent}" in self.prompt(to), "it ran on another provider"
        assert len(e2e.gateway.requests) == requests + on_harness, "reading a session costs nothing"
        if on_harness:
            assert e2e.gateway.requests[-1].body["model"] == to[1].removeprefix("openrouter/")
        return reply

    def prompt(self, to: Choice) -> str:
        """The last message `to`'s provider was sent."""
        if to[0] == "anthropic":
            return self.claude.prompts[-1]
        if to[0] == "openai":
            return self.openai.items[-2]["content"][0]["text"]
        sent = [step["message"] for step in self.e2e.pi.records("command") if "message" in step]
        return sent[-1]

    def workspaces(self) -> list[Path]:
        return sorted(self.e2e.home.glob("sessions/*/work"))

    def files_arrived(self, to: Choice) -> bool:
        """Whether the conversation's output file is in `to`'s new session."""
        if to[0] == "anthropic":
            return any(b"totals" in file for file in self.claude.mounted)
        if to[0] == "openai":
            uploads = [call for call in self.openai.requests if call.url.path == "/v1/files"]
            return any(b"totals" in call.content for call in uploads)
        newest = max(self.workspaces(), key=lambda work: work.stat().st_ctime)
        return [path.read_text() for path in newest.rglob("report.txt")] == ["totals"]


async def _approve(_: ConfirmationPrompt) -> ConfirmationAnswer:
    return "approved"


@pytest.fixture
async def moves(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[Moves]:
    # Daimon's MCP server listens on loopback here; a deployment's is public HTTPS.
    monkeypatch.setattr(discovery, "assert_public_https_url", lambda url, **_: url)
    split = vaults.urlsplit
    monkeypatch.setattr(vaults, "urlsplit", lambda url: split(url.replace("http:", "https:")))
    monkeypatch.setattr(mcp_auth, "_destination", lambda _: True)
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    # A pool gives each session a container of its own; one harness process stands in for it.
    monkeypatch.setenv("HARNESS_SESSION_MODE", "multi")
    claude = ClaudeWire()
    async with selfhosted_e2e(sm, tmp_path, monkeypatch, claude=claude.client) as e2e:
        monkeypatch.setenv(DEFAULT_KEY_ENV["openai"], "offline")
        openai, sandboxes = FullWire(str(e2e.tenant_id)), SetupEnvironments()
        clients_for(monkeypatch, openai.handle)
        monkeypatch.setattr(openai_deployment, "_deployment_id", AsyncMock(return_value=DEPLOYMENT))
        monkeypatch.setattr(openai_deployment, "_environments", lambda *_: sandboxes)
        async with sm.begin() as db:
            await scoped_config_write.set_fields(
                db,
                scope=TenantScopeRef(tenant_id=e2e.tenant_id),
                tenant_id=e2e.tenant_id,
                agent_name="Helper",
                environment_name="e2e",
            )
        settings = Settings(
            database={"url": "postgresql+asyncpg://fixture:fixture@localhost/fixture"},
            mcp=e2e.deps.mcp,
            turn=TurnSettings(channel_backends=True, agent_backends=True),
            _env_file=None,
        )
        yield Moves(e2e, claude, openai, settings, sandboxes)


@pytest.mark.parametrize("how", ["setting", "thread pick", "confirmed switch"])
@pytest.mark.parametrize(
    "path",
    [(A, B), (A, CLAUDE), (A, OPENAI), (CLAUDE, A), (A, CLAUDE, B)],
    ids=lambda path: " to ".join(model for _, model in path),
)
async def test_a_conversation_and_its_files_move_with_the_model(
    moves: Moves, path: tuple[Choice, ...], how: str
) -> None:
    if path[0] != CLAUDE:
        await moves.choose("setting", path[0])
    before = await moves.message(path[0], files=path[0][0] == "selfhosted")
    for old, new in zip(path, path[1:], strict=False):
        await moves.choose(how, new)
        after = await moves.message(new)
        if old[0] == new[0]:  # the same session goes on: nothing is copied or told again
            assert after.outcome.ma_session_id == before.outcome.ma_session_id
            [work] = moves.workspaces()
            assert {name: (work / name).read_text() for name in FILES} == FILES
            history = moves.e2e.pi.records("start")[-1]["session"]
        else:
            assert moves.files_arrived(new)
            history = moves.prompt(new)
        for sent in range(1, moves.sent):
            assert f"Message {sent}" in history, "the conversation's earlier messages"
        before = after
    slot = caller_slot(
        tenant_id=moves.e2e.tenant_id,
        platform=PLATFORM,
        channel_id=CHANNEL,
        thread_id=THREAD,
        account_id=moves.e2e.account_id,
    )
    async with moves.e2e.sessionmaker() as db:
        assert await thread_provider_releases.requested_generation(db, slot) is None
    again = await moves.message(path[-1])
    assert again.outcome.ma_session_id == before.outcome.ma_session_id, "it moves once"


async def test_a_conversation_leaves_a_self_hosted_model_no_longer_offered(moves: Moves) -> None:
    await moves.choose("setting", A)
    await moves.message(A, files=True)
    await moves.choose("setting", CLAUDE)
    async with moves.e2e.sessionmaker.begin() as db:
        await set_selfhosted_models(db, tenant_id=moves.e2e.tenant_id, patterns=(OTHER_MODEL,))

    await moves.message(CLAUDE)

    assert "Message 1" in moves.prompt(CLAUDE)
    assert moves.files_arrived(CLAUDE)


async def test_a_message_whose_first_try_crashed_after_the_release_still_carries(
    moves: Moves,
) -> None:
    """The self-hosted conversation was let go, then the reply on Claude failed."""
    await moves.choose("setting", A)
    await moves.message(A, files=True)
    await moves.choose("setting", CLAUDE)
    moves.claude.down = True
    with pytest.raises(Exception, match="500"):
        await moves.message(CLAUDE)
    moves.claude.down = False

    await moves.message(CLAUDE)

    assert "Message 1" in moves.prompt(CLAUDE)
    assert moves.files_arrived(CLAUDE)


async def test_an_unreachable_harness_never_fails_the_reply_on_claude(moves: Moves) -> None:
    await moves.choose("setting", A)
    await moves.message(A, files=True)
    await moves.choose("setting", CLAUDE)
    await moves.e2e.stop_harness()

    await moves.message(CLAUDE)

    assert "Message 1" in moves.prompt(CLAUDE), "the conversation is Daimon's own record"
    assert not moves.files_arrived(CLAUDE)
