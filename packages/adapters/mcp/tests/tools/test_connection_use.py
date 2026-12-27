"""An agent using connections in its running turn, on every provider: what it is shown, what
waits for a person, and what is refused however it is asked. The numbers are the claims each
test guards."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any, Literal, cast

import httpx
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.connection_tools import CONNECTION_TOOLS, HUB_NOTE
from daimon.adapters.mcp.middleware.harness_call import HarnessCall, harness_call
from daimon.adapters.mcp.middleware.host_call_gate import APPROVALS_OFF_TEXT, HostCallGate
from daimon.adapters.mcp.middleware.mcp_identity import IdentityMiddleware
from daimon.adapters.mcp.search_transform import AgentChatAwareBM25SearchTransform
from daimon.adapters.mcp.tools import _conversation_calls, connection_use
from daimon.adapters.mcp.tools._card import CHANGED_SINCE, NEEDS_CARD
from daimon.adapters.mcp.tools.connection_forms import (
    register_connection_form_tools,
    sign_in_to_connection_impl,
)
from daimon.adapters.mcp.tools.connection_messages import register_connection_message_tools
from daimon.adapters.mcp.tools.connection_use import register_connection_use_tools
from daimon.adapters.mcp.tools.connections import (
    register_connection_chat_tools,
    show_connection_impl,
)
from daimon.core import host_calls
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    McpIdentitySettings,
    McpSettings,
    Settings,
)
from daimon.core.connections import agent_use as rule
from daimon.core.connections import chat_cards, requests, standing
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import Deps
from daimon.core.connections.sign_in import NO_OWN_SIGN_IN
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.continuity.wakes import claim_wake, start_wake
from daimon.core.hub_identity import HubTenant
from daimon.core.lead_intake_execution import current_intake_execution
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.posted_controls import PostedCard
from daimon.core.routine_approval import revision_now
from daimon.core.stores import connection_consents, connection_run_asks, mux_state
from daimon.core.stores import connections as store
from daimon.core.stores.accounts import set_role
from daimon.core.stores.connection_requests import open_request
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import AccountRow, Role, TurnOriginRow
from daimon.core.stores.host_call_cards import HostCallCardRow, cancel, list_cards
from daimon.core.stores.lead_intake import routine_execution
from daimon.core.stores.routines import create_routine, get_routine, list_routines_for_tenant
from daimon.core.stores.security_audit import list_events
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import delete_origin
from daimon.core.stores.web_notices import WebControlNotice
from daimon.core.stores.workspace_members import replace_members
from daimon.core.thread_release import caller_slot
from daimon.core.tool_safety import (
    CONNECTION_CARD_TOOLS,
    CONNECTION_MANAGE_TOOLS,
    ToolSafetyPolicy,
)
from daimon.core.turn.invocation import human_invocation
from daimon.core.turn.selfhosted_state import decision_event
from daimon.core.turn_hold import TurnHold
from daimon.testing.builders import new_routine, revision_of, set_routine_private
from daimon.testing.shared_helpers import door_settings
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from mux.contracts.actions import UserToolConfirmation
from mux.contracts.events import Event, NativeProvenance
from mux.contracts.ids import ResourceRef
from mux.contracts.resources import ProviderBinding
from mux.drivers.selfhosted import wire
from mux.testing.drivers.anthropic.ma import list_response
from mux.testing.drivers.anthropic.ma_models import ma_session, ma_session_agent
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..hub.test_connections import FERNET, Hub, Server
from .agent_turns import AGENT, DM, GRANT, Turns, agent_turns

Provider = Literal["claude", "hosted", "selfhosted"]
PROVIDERS: tuple[Provider, ...] = ("claude", "hosted", "selfhosted")
CARDED = ["use_my_connections", "make_change"]
_URL = "https://mcp.example.com/mcp"
_CARD_MESSAGE = "msg-1"
ASK_THREAD = "w1"
USED = CONNECTION_TOOLS | {"use_my_connections"}
ADMIN = {"is_admin": True, "is_platform_admin": True}


async def _public(_host: str, _port: int) -> str:
    return "93.184.216.34"


async def _none(_: MiddlewareContext) -> str | None:
    return None


def _settings(policy: ToolSafetyPolicy | None = None, **features: str) -> Settings:
    return Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
        mcp=McpSettings(jwt_secret=SecretStr("s" * 32), public_url=HttpUrl(_URL)),
        features={"tool_safety": "on"} | features,
        tool_safety=policy or ToolSafetyPolicy(),
    )


@dataclass
class _As(Middleware):
    """Stands in for the identity edge: every request is `identity`'s, for one harness call."""

    edge: IdentityMiddleware
    identity: AuthIdentity
    harness: HarnessCall | None = None

    async def on_request(self, context: MiddlewareContext, call_next: CallNext) -> object:
        assert context.fastmcp_context is not None, "every request has a context"
        await context.fastmcp_context.set_state("auth", self.identity, serializable=False)
        token = harness_call.set(self.harness)
        try:
            return await self.edge._dispatch_for_backend(  # pyright: ignore[reportPrivateUsage]
                context, call_next, self.identity
            )
        finally:
            harness_call.reset(token)


@dataclass
class Scene:
    """Ana's private chat with Analyst, on a workspace with connections on. She added Tracker,
    a server with one tool that reads and one that changes."""

    turns: Turns
    server: Server
    posted: list[object] = field(default_factory=list)
    journal: list[Event] = field(default_factory=list)
    events: list[dict[str, Any]] = field(default_factory=list)

    @property
    def sessions(self) -> async_sessionmaker[AsyncSession]:
        return self.turns.runtime.session_factory

    def configure(self, settings: Settings) -> None:
        runtime = self.turns.runtime
        changes = Deps(
            sessions=self.sessions, client=runtime.client, fernet=FERNET,
            identity=McpIdentitySettings(), public_url=None, clock=lambda: datetime.now(UTC),
        )  # fmt: skip
        upstream = UpstreamDeps(
            sessions=self.sessions, fernet=FERNET, identity=McpIdentitySettings(),
            resolve=_public, wire=httpx.MockTransport(self.server),
        )  # fmt: skip
        deps = CallDeps(
            upstream=upstream, settings=settings, tools=ToolsCache(),
            app_root_url="https://daimon.example.com", changes=changes,
        )  # fmt: skip
        self.turns.runtime = replace(runtime, settings=settings, connections=deps)

    def identity(self, provider: Provider = "claude", **changes: Any) -> AuthIdentity:
        kind: dict[str, Any] = {
            "claude": {},
            "hosted": {"no_confirmation_surface": True},
            "selfhosted": {"anthropic_disabled": True},
        }[provider]
        return self.turns.auth(is_chat_execution=True, **(kind | changes))

    async def call(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        *,
        identity: AuthIdentity | None = None,
        harness: HarnessCall | None = None,
        proxy: bool = False,
    ) -> str:
        """Call one tool of Daimon's own server as the agent's session would."""
        runtime = self.turns.runtime
        edge = IdentityMiddleware(
            subject_resolver=_none, tenant_resolver=_none, role_resolver=_none,
            agent_id_resolver=_none, is_admin_resolver=_none, internal_resolver=_none,
            sessionmaker=self.sessions,
        )  # fmt: skip
        edge.attach_host_call_gate(HostCallGate(runtime, public_url=_URL))
        mcp = FastMCP("test")
        register_connection_use_tools(mcp, runtime)
        register_connection_chat_tools(mcp, runtime)
        register_connection_form_tools(mcp, runtime)
        register_connection_message_tools(mcp, runtime)
        mcp.add_transform(AgentChatAwareBM25SearchTransform())
        mcp.add_middleware(_As(edge, identity or self.identity(), harness))
        sent = arguments or {}
        async with Client(mcp) as client:
            if proxy:
                name, sent = "call_tool", {"name": name, "arguments": sent}
            done = await client.call_tool(name, sent)
        text = "".join(getattr(part, "text", "") for part in done.content)
        if name in USED:
            assert "tracker.example.com" not in text, f"claim 12, no address reaches it: {text}"
        return text

    async def change(self, **kwargs: Any) -> str:
        return await self.call("make_change", CHANGE, **kwargs)

    async def allow(
        self, conversation: str = DM, platform: str = "discord", *, day: bool = False
    ) -> None:
        """Ana's yes for Tracker, as a press on the first question keeps it: in her private chat
        for them all, anywhere else, or with `day`, for that conversation."""
        tracker, ids = (await self.connection()).id, (self.turns.tenant.id, self.turns.ana.id)
        key = connection_consents.ConsentKey(*ids, AGENT, platform, conversation)
        if conversation == DM and not day:
            key = connection_consents.ConsentKey(*ids, AGENT, "", "", "private")
        async with self.sessions.begin() as session:
            await connection_consents.allow(session, key, tracker)

    async def share(self, person: AccountRow | None = None) -> None:
        """Share Tracker with everyone, or with one person, its tools checked by an admin."""
        conn, now, by = await self.connection(), datetime.now(UTC), self.turns.ana.id
        ids = {"tenant_id": conn.tenant_id, "connection_id": conn.id}
        levels: dict[str, store.Level] = {"create_issue": "ask", "list_issues": "full"}
        async with self.sessions.begin() as session:
            await store.add_share(
                session, **ids, audience="person" if person else "everyone", state="approved",
                person_id=person.id if person else None, requested_by=by,
            )  # fmt: skip
        # A listing records its tools, which an admin then checks.
        origin = await self.turns.turn()
        await self.allow()
        await self.call("what_can_i_use")
        await _ended(self, origin)
        async with self.sessions.begin() as session:
            for name, level in levels.items():
                checked = await store.set_tool(
                    session, **ids, name=name, level=level, by=by, now=now
                )
                assert checked, f"{name} was listed"

    async def connection(self) -> store.ConnectionRow:
        async with self.sessions() as session:
            rows = await store.list_connections(session, tenant_id=self.turns.tenant.id)
        return next(row for row in rows if row.key == "tracker")

    async def cards(self) -> list[HostCallCardRow]:
        async with self.sessions() as session:
            return await list_cards(session, tenant_id=self.turns.tenant.id)


CHANGE: dict[str, Any] = {
    "connection": "Tracker",
    "tool": "create_issue",
    "arguments": {"title": "Late"},
}
READ: dict[str, Any] = {"connection": "Tracker", "tool": "list_issues", "arguments": {}}


@pytest.fixture
async def scene(
    committing_sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> Scene:
    return await _scene(committing_sessionmaker, monkeypatch, "discord")


@pytest.fixture
async def slack_scene(
    committing_sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> Scene:
    return await _scene(committing_sessionmaker, monkeypatch, "slack")


async def _scene(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    platform: str,
) -> Scene:
    turns = await agent_turns(committing_sessionmaker, platform=platform)
    server = Server(["create_issue", "list_issues"])
    server.hints = {"create_issue": {}}
    scene = Scene(turns, server)
    scene.configure(_settings())
    await turns.feature("connections", "on")
    async with committing_sessionmaker.begin() as session:
        await store.create_connection(
            session, tenant_id=turns.tenant.id, key="tracker", name="Tracker", sign_in="none",
            url="https://tracker.example.com/mcp", signed_server=None, added_by=turns.ana.id,
        )  # fmt: skip
        # Older than any card, however far ahead of this machine the database's clock runs.
        await session.execute(
            text("UPDATE connections SET created_at = created_at - interval '1 minute'")
        )

    async def post(*_: object, card: object, **__: object) -> str:
        scene.posted.append(card)
        return _CARD_MESSAGE

    async def journal(_db: object, _session_id: str, *, after: int = -1) -> list[Event]:
        numbered = [e.model_copy(update={"sequence": n}) for n, e in enumerate(scene.journal)]
        return [e for e in numbered if e.sequence > after]

    monkeypatch.setattr("daimon.adapters.mcp.tools.discord._switch_card.post_switch_card", post)
    monkeypatch.setattr(mux_state, "read_events", journal)
    return scene


# --- A person's press, on every provider ----------------------------------------------


async def _claude_session(scene: Scene, *, gated: bool) -> None:
    """The conversation's live session, holding the carded tools on `always_ask` or not."""
    ask = {"enabled": True, "permission_policy": {"type": "always_ask"}}
    tools = {
        "type": "mcp_toolset",
        "mcp_server_name": "daimon-mcp",
        "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
        "configs": [{"name": name} | ask for name in CONNECTION_CARD_TOOLS] if gated else [],
    }
    agent = ma_session_agent(id=AGENT, name="Analyst", tools=[tools])
    scene.turns.router.add_session(ma_session(id="sesn_1", agent=agent))
    events = r"/v1/sessions/sesn_1/events$"
    scene.turns.router.add("GET", events, lambda _r, _m: list_response(scene.events))
    async with scene.sessions.begin() as session:
        await create_thread_session(
            session, tenant_id=scene.turns.tenant.id, platform="discord", thread_id=DM,
            account_id=scene.turns.ana.id, ma_session_id="sesn_1", ma_agent_id=AGENT,
        )  # fmt: skip


async def _selfhosted_session(scene: Scene) -> None:
    slot = caller_slot(
        tenant_id=scene.turns.tenant.id, platform="discord", channel_id="D1", thread_id=DM,
        account_id=scene.turns.ana.id,
    )  # fmt: skip
    binding = ProviderBinding(
        id="binding", thread=slot.thread, legacy_account_id=slot.account_id,
        provider="selfhosted", profile="selfhosted.harness",
        native_refs={"session": "sh-1", "agent": AGENT}, generation=1, config_revision=0,
    )  # fmt: skip
    async with scene.sessions.begin() as session:
        await mux_state.put_binding(session, binding, expected_generation=0)


async def _session(scene: Scene, provider: Provider) -> None:
    """The conversation's session; a yes given before a newer one ends with it."""
    if provider == "claude":
        await _claude_session(scene, gated=True)
    if provider == "selfhosted":
        await _selfhosted_session(scene)


def _journaled(name: str, arguments: dict[str, Any], *, press: str | None) -> list[Event]:
    """The harness's call to `name`, then the host's record of its answer. `press` is
    "allow" or "deny" on a card, "host" where the host allowed it alone, None for no answer."""
    call = Event(
        id=uuid.uuid4().hex, session_id="sh-1", sequence=0, type="agent.tool_use",
        observed_at=datetime.now(UTC), authority="record",
        payload={
            "call_id": "call-1", "tool_name": f"{_conversation_calls.DAIMON_SERVER_NAME}/{name}",
            "input": arguments, "executor": "mcp", "permission": "ask",
        },
        native=NativeProvenance(provider="selfhosted", api_revision=wire.PROTOCOL),
    )  # fmt: skip
    if press is None:
        return [call]
    session = ResourceRef(
        id="sh-1", kind="session", provider="selfhosted", tenant_id="t", account_scope_id="t"
    )
    answer = UserToolConfirmation(
        action_id="act-1", decision="deny" if press == "deny" else "allow"
    )
    return [call, decision_event(session, "call-1", answer, cursor=None, on_card=press == "allow")]


async def _press(scene: Scene, message_id: str = _CARD_MESSAGE) -> uuid.UUID:
    """Ana presses Approve on the hosted card posted last."""
    *_, card = await scene.cards()

    async def admin(_: str) -> bool:
        return True

    pressed = await host_calls.press_host_call(
        sessionmaker=scene.sessions, enabled=True, tenant_id=scene.turns.tenant.id,
        card_id=card.id, action="approve", clicker="u-ana", message_id=message_id,
        current_admin=admin, now=datetime.now(UTC),
    )  # fmt: skip
    assert pressed is not None and pressed.approved, f"her press approves it: {pressed}"
    return card.id


async def _approved(
    scene: Scene,
    provider: Provider,
    name: str,
    arguments: dict[str, Any],
    between: Callable[[], Awaitable[object]] | None = None,
    **who: Any,
) -> str:
    """Run `name` as `provider` runs a call its person approved, after `between` happened. Its
    session is there already (`_session`)."""
    if provider == "claude":
        at = {"processed_at": datetime.now(UTC).isoformat()}
        scene.events = [
            {"id": "use-1", "type": "agent.mcp_tool_use", "mcp_server_name": "daimon-mcp",
             "name": name, "input": arguments} | at,
            {"id": "yes-1", "type": "user.tool_confirmation", "tool_use_id": "use-1",
             "result": "allow"} | at,
        ]  # fmt: skip
        if between:
            await between()
        return await scene.call(name, arguments, identity=scene.identity(**who))
    if provider == "selfhosted":
        scene.journal = _journaled(name, arguments, press="allow")
        if between:
            await between()
        return await scene.call(
            name,
            arguments,
            identity=scene.identity("selfhosted", **who),
            harness=HarnessCall("call-1", name, arguments),
        )
    asked = await scene.call(name, arguments, identity=scene.identity("hosted", **who))
    assert asked == host_calls.waiting_text("the person who asked"), f"it waits: {asked}"
    card_id = await _press(scene)
    if between:
        await between()
    pressed = {"confirmed_call_id": card_id, "no_confirmation_surface": False}
    confirmed = scene.identity("hosted", **pressed, **who)
    return await scene.call(name, arguments, identity=confirmed)


@pytest.mark.parametrize("provider", PROVIDERS)
async def test_the_first_yes_and_a_change_run_once_a_person_approved_them(
    scene: Scene, provider: Provider
) -> None:
    """Claims 3 and 4: the press is what lets each of them through, on any provider."""
    origin = await scene.turns.turn()
    first = {"origin_context_id": str(origin.id), "connection": "Tracker"}
    await _session(scene, provider)
    shown = await _approved(scene, provider, "use_my_connections", first)
    async with scene.sessions() as session:
        yes = await session.execute(
            text("SELECT kind, place_id, platform FROM connection_consents")
        )
        assert yes.all() == [("private", "", "")], "it stands for all her private chats with it"
    assert "- Tracker (tracker)" in shown, f"after the yes it lists what she has: {shown}"
    assert "create_issue (changes things, ask first)" in shown, "with what each tool does"


@pytest.mark.parametrize("provider", PROVIDERS)
async def test_a_press_lets_one_routine_use_one_connection_and_nothing_else(
    scene: Scene, provider: Provider
) -> None:
    """Claims 3 and 4: the yes is the routine's, for the connection the card named, kept until
    she stops it; it opens no conversation, no other routine and no other connection."""
    origin = await scene.turns.turn()
    async with scene.sessions.begin() as session:
        for name in ("Weekly report", "Daily digest"):
            await create_routine(
                session, tenant_id=scene.turns.tenant.id, created_by_user_id="u-ana",
                agent_id=AGENT, agent_name="Analyst", cron_expr="0 9 * * 1", timezone_="UTC",
                trigger_message="Write it", name=name, destination_kind="channel",
                destination_id="100", channel_id="100",
            )  # fmt: skip
    await _session(scene, provider)
    conn = await scene.connection()
    ask = {"origin_context_id": str(origin.id), "connection": "Tracker", "routine": "Weekly report"}
    done = await _approved(scene, provider, "use_my_connections", ask)
    assert done == "Weekly report can use your Tracker now."
    async with scene.sessions() as session:
        routines = {r.name: str(r.id) for r in await list_routines_for_tenant(
            session, tenant_id=scene.turns.tenant.id
        )}  # fmt: skip
        key = standing.key_of(
            tenant_id=scene.turns.tenant.id, account_id=scene.turns.ana.id, agent_id=AGENT,
            kind="routine", place_id=routines["Weekly report"],
        )  # fmt: skip
        now = datetime.now(UTC)
        assert set(await connection_consents.held(session, key, now=now)) == {conn.id}
        other = replace(key, place_id=routines["Daily digest"])
        assert await connection_consents.held(session, other, now=now) == {}
        here = replace(key, kind="conversation", platform="discord", place_id=DM)
        assert await connection_consents.held(session, here, now=now) == {}, "not this chat"


async def _routine(scene: Scene, owner: str, name: str = "Weekly report") -> uuid.UUID:
    async with scene.sessions.begin() as session:
        made = await create_routine(
            session, tenant_id=scene.turns.tenant.id, created_by_user_id=owner, agent_id=AGENT,
            agent_name="Analyst", cron_expr="0 9 * * 1", timezone_="UTC", trigger_message="Check",
            name=name, destination_kind="channel", destination_id="C1", channel_id="C1",
        )  # fmt: skip
    return made.id


@asynccontextmanager
async def _routine_run(scene: Scene, routine: uuid.UUID) -> AsyncIterator[AuthIdentity]:
    """One run of the routine, with nobody there."""
    tenant = scene.turns.tenant
    async with scene.sessions() as session:
        row = await get_routine(session, routine, tenant_id=tenant.id)
        assert row is not None
        began = await revision_now(session, row)
    async with routine_execution(
        scene.sessions, tenant.id, routine, lifetime_s=60, revision=revision_of(began)
    ):
        grant = current_intake_execution.get()
        assert grant is not None
        yield scene.turns.auth(routine_id=routine, execution_id=grant[1], is_chat_execution=True)


async def test_a_run_asks_its_owner_only_for_the_connection_it_named_in_a_call(
    scene: Scene,
) -> None:
    """Claim 3: looking asks nobody, but the list and the search say that something of the owner's
    waits, by no name where others read; a call that names it asks for that one alone."""
    conn = await scene.connection()
    origin = await scene.turns.turn()  # Ana lists Tracker once, so its tools are known
    await scene.allow()
    await scene.call("what_can_i_use")
    await _ended(scene, origin)

    async def asked(run: uuid.UUID) -> list[tuple[str, object]]:
        async with scene.sessions() as session:
            rows = await connection_run_asks.list_for_task(
                session, kind="routine", place_id=str(run)
            )
        return [(row.state, row.connection_id) for row in rows]

    routine = await _routine(scene, "u-ana")
    async with _routine_run(scene, routine) as run:
        for words in ("weather forecast", "check Tracker", "tracker", "list issues"):
            found = await scene.call("find_tools", {"query": words}, identity=run)
            assert f"{rule.ONE_WAITS} {rule.THEY_ARE_ASKED}" in found, f"{words}: it can ask"
            assert "tracker" not in found.lower(), "a channel reads the answer"
        assert rule.ONE_WAITS in await scene.call("what_can_i_use", identity=run)
        assert await asked(routine) == [], "looking asks nobody"
        for connection in ("nothing", "tracker"):
            with pytest.raises(ToolError):
                await scene.call("use_tool", READ | {"connection": connection}, identity=run)
        assert await asked(routine) == [("pending", conn.id)], "the one it named, once"


@pytest.mark.parametrize("private", [True, False], ids=["private", "shared"])
async def test_a_private_job_uses_only_the_declared_reads_of_the_attached_server(
    scene: Scene, private: bool
) -> None:
    """By the job itself, so also for a run whose session never took the list. The server is
    known by its registered name: here its handle is another."""
    tenant = scene.turns.tenant
    async with scene.sessions.begin() as session:
        await store.create_connection(
            session, tenant_id=tenant.id, key="library", name="Library", sign_in="none",
            url="https://library.example.com/mcp", signed_server=None,
            added_by=scene.turns.ana.id,
        )  # fmt: skip
        await session.execute(
            text("UPDATE connections SET signed_server = 'records' WHERE key = 'tracker'")
        )
        made = await new_routine(
            session, tenant.id, created_by_user_id="u-ana", agent_id=AGENT, agent_name="Analyst"
        )
        await session.execute(
            text("UPDATE routines SET destination_kind = 'dm', destination_id = created_by_user_id")
        )
        if private:
            await set_routine_private(session, made.id)
        for conn in await store.list_connections(session, tenant_id=tenant.id):
            await standing.allow(
                session, tenant_id=tenant.id, account_id=scene.turns.ana.id, agent_id=AGENT,
                kind="routine", place_id=str(made.id), connection_ids=[conn.id],
            )  # fmt: skip
    [door] = door_settings("records").mcp_identity.doors
    entry = door.model_dump(mode="json")
    entry["channel_scoped"] = False
    entry["door"]["tools"] = [["list_issues", "read"], ["create_issue", "write"]]
    identity = McpIdentitySettings.model_validate({"servers": [entry]})
    scene.configure(_settings().model_copy(update={"mcp_identity": identity}))

    async with _routine_run(scene, made.id) as run:
        found = await connection_use.look(scene.turns.runtime, run)
        used = {source.handle: source.only for source in found.sources}
        if not private:
            assert used.get("library", "not limited") is None, used
            return
        assert used == {"tracker": frozenset({"list_issues"})}
        for call in (CHANGE, READ | {"connection": "library"}):
            with pytest.raises(ToolError, match="This is a private job"):
                await scene.call("use_tool", call, identity=run)
    assert scene.server.called == []


async def _owned_by_ben(scene: Scene) -> tuple[uuid.UUID, store.ConnectionRow]:
    """Ana, an admin reachable by private message, shared Tracker with Ben, whose routine holds
    his yes for it and runs it."""
    turns = scene.turns
    async with scene.sessions.begin() as session:
        await set_role(session, turns.ana.id, Role.ADMIN)
        await set_dm_enabled(session, tenant_id=turns.tenant.id, enabled=True)
    await scene.share(turns.ben)
    conn = await scene.connection()
    routine = await _routine(scene, "u-ben")
    async with scene.sessions.begin() as session:
        await standing.allow(
            session, tenant_id=turns.tenant.id, account_id=turns.ben.id, agent_id=AGENT,
            kind="routine", place_id=str(routine), connection_ids=[conn.id],
        )  # fmt: skip
    async with _routine_run(scene, routine) as run:
        assert await scene.call("use_tool", READ, identity=run) == "ran list_issues"
    await _told(scene)  # what setting it up sent is not under test
    return routine, conn


@pytest.mark.parametrize("listed", ["*", "tracker", "tracker/create_issue", "docs", None])
async def test_a_routine_changes_what_asks_first_only_where_the_operator_lets_runs_write(
    scene: Scene, listed: str | None
) -> None:
    """Nobody is there to press, so `unattended_writes` decides, and the list the agent reads
    says the same. In a chat the tool still asks."""
    routine, _ = await _owned_by_ben(scene)
    scene.configure(_settings(ToolSafetyPolicy(unattended_writes=(listed,) if listed else ())))
    let = listed not in (None, "docs")

    async with _routine_run(scene, routine) as run:
        shown = await scene.call("what_can_i_use", identity=run)
        assert ("create_issue (changes things)" in shown) is let, shown
        assert ("create_issue (changes things, ask first)" in shown) is not let, shown
        if let:
            assert await scene.call("use_tool", CHANGE, identity=run) == "ran create_issue"
        else:
            with pytest.raises(ToolError, match="nobody is here to say yes"):
                await scene.call("use_tool", CHANGE, identity=run)

    await scene.turns.turn()
    await scene.allow()
    assert "create_issue (changes things, ask first)" in await scene.call("what_can_i_use")
    with pytest.raises(ToolError, match="Call make_change"):
        await scene.call("use_tool", CHANGE)


async def _told(scene: Scene) -> list[tuple[str, str]]:
    """Every private message the next round sends, as (who, headline)."""
    sent: list[tuple[str, str]] = []

    async def send(_: uuid.UUID, user: str, card: PostedCard) -> object:
        sent.append((user, card.headline))
        return object()

    async def links(*_: object) -> None:
        return None

    runtime = scene.turns.runtime
    assert runtime.connections is not None
    await chat_cards.follow_connection_requests(
        runtime.connections.changes, runtime.settings, platform="discord",
        send=send, links=links, now=datetime.now(UTC),
    )  # fmt: skip
    return sent


async def _runs_without_its_yes(scene: Scene, routine: uuid.UUID) -> None:
    async with _routine_run(scene, routine) as run:
        with pytest.raises(ToolError):
            await scene.call("use_tool", READ, identity=run)


async def _leave_workspace(scene: Scene) -> None:
    """Ben leaves the workspace but keeps his account, as the member sync finds out."""
    tenant = scene.turns.tenant.id
    async with scene.sessions.begin() as session:
        await replace_members(
            session,
            tenant_id=tenant,
            members={"u-ana": True},
            workspace_name="w",
            now=datetime.now(UTC),
        )
        await requests.forget_left(
            session, tenant_id=tenant, platform="discord", user_ids=["u-ben"]
        )


async def _lose_share(scene: Scene) -> None:
    conn = await scene.connection()
    async with scene.sessions.begin() as session:
        (share,) = [
            s
            for s in await store.list_shares(session, tenant_id=conn.tenant_id)
            if s.person_id == scene.turns.ben.id
        ]
        assert await store.drop_share(session, tenant_id=conn.tenant_id, share_id=share.id)


@pytest.mark.parametrize(
    ("loss", "told"),
    [(_leave_workspace, None), (_lose_share, "u-ben")],
    ids=["left_the_workspace", "share_lost"],
)
async def test_a_routine_that_lost_its_owner_s_yes_is_told_once_to_its_owner_alone(
    scene: Scene, loss: Callable[[Scene], Awaitable[None]], told: str | None
) -> None:
    """Claim 5: when only the share ended, the owner hears once which routine lost which
    connection; once the owner has left, nobody is messaged. Either way the run cannot use it."""
    routine, _ = await _owned_by_ben(scene)
    await loss(scene)
    await _runs_without_its_yes(scene, routine)
    message = "🔐 Weekly report cannot use Tracker any more"
    assert await _told(scene) == ([(told, message)] if told else [])
    await _runs_without_its_yes(scene, routine)
    assert await _told(scene) == [], "nobody is told twice"


@pytest.mark.parametrize("provider", PROVIDERS)
async def test_an_approved_change_runs(scene: Scene, provider: Provider) -> None:
    """Claim 4: and nothing reaches the server before the press."""
    await scene.turns.turn()
    await _session(scene, provider)
    await scene.allow()

    async def untouched() -> None:
        assert scene.server.called == [], "the server saw nothing before the press"

    ran = await _approved(scene, provider, "make_change", CHANGE, untouched)
    assert ran == "ran create_issue" and scene.server.called == ["create_issue"]
    async with scene.sessions() as session:
        (event,) = await list_events(session, tenant_id=scene.turns.tenant.id)
    assert "Late" not in str(event), "the record keeps no value of the call"


@pytest.mark.parametrize("name", CARDED)
@pytest.mark.parametrize(
    "how", ["claude_no_session", "claude_not_held", "no_record", "no_answer", "denied", "host"]
)
async def test_a_call_that_did_not_pause_for_a_person_is_refused(
    scene: Scene, name: str, how: str
) -> None:
    """Claims 3 and 4: no model can skip the card, whatever its provider let through. OpenAI
    and Gemini have no case here: their every call becomes a card (the next test)."""
    origin = await scene.turns.turn()
    first = {"origin_context_id": str(origin.id), "connection": "Tracker"}
    arguments = CHANGE if name == "make_change" else first
    identity, harness = scene.identity(), None
    if how == "claude_not_held":
        await _claude_session(scene, gated=False)
    elif not how.startswith("claude"):
        await _selfhosted_session(scene)
        identity = scene.identity("selfhosted")
        press = {"no_answer": None, "denied": "deny", "host": "host"}.get(how)
        scene.journal = [] if how == "no_record" else _journaled(name, arguments, press=press)
        harness = HarnessCall("call-1", name, arguments)
    if name == "make_change":
        await scene.allow()
    with pytest.raises(ToolError, match=NEEDS_CARD):
        await scene.call(name, arguments, identity=identity, harness=harness)
    assert scene.server.called == [], "nothing reached the server"
    if name == "use_my_connections":
        with pytest.raises(ToolError, match=rule.ASK_FIRST):
            await scene.call("use_tool", READ, identity=identity)


async def test_an_approval_of_one_change_is_not_one_of_another(scene: Scene) -> None:
    """Claim 4, self-hosted and hosted: the press covers the tool and values on the card."""
    await scene.turns.turn()
    await scene.allow()
    other = CHANGE | {"arguments": {"title": "Something else"}}
    await _selfhosted_session(scene)
    scene.journal = _journaled("make_change", CHANGE, press="allow")
    with pytest.raises(ToolError, match=NEEDS_CARD):
        await scene.call(
            "make_change",
            other,
            identity=scene.identity("selfhosted"),
            harness=HarnessCall("call-1", "make_change", other),
        )
    await scene.change(identity=scene.identity("hosted"))
    confirmed = scene.identity(
        "hosted", confirmed_call_id=await _press(scene), no_confirmation_surface=False
    )
    with pytest.raises(ToolError, match="isn't the one that was approved"):
        await scene.call("make_change", other, identity=confirmed)
    assert scene.server.called == [], "neither ran"
    await scene.change(identity=confirmed)
    with pytest.raises(ToolError, match="isn't the one that was approved"):
        await scene.change(identity=confirmed)
    assert scene.server.called == ["create_issue"], "and one press runs it once"


@pytest.mark.parametrize("provider", PROVIDERS)
@pytest.mark.parametrize("name", CARDED)
async def test_neither_runs_through_the_proxy(scene: Scene, provider: Provider, name: str) -> None:
    """Claim 3: a pause on `call_tool` would approve nothing a person can read."""
    await scene.turns.turn()
    await _claude_session(scene, gated=True)
    await scene.allow()
    with pytest.raises(ToolError, match=f"{name} can't run through call_tool"):
        await scene.call(name, CHANGE, identity=scene.identity(provider), proxy=True)
    assert scene.posted == [] and scene.server.called == [], "no card and no call"


@pytest.mark.parametrize(
    "sent", [{"connection": "Tracker"}, {"connection": "Tracker", "origin_context_id": None}]
)
async def test_a_first_question_without_its_id_never_gives_a_yes(
    scene: Scene, sent: dict[str, Any]
) -> None:
    """Claim 3: Claude's session pauses only on a call that has it, so one without is refused."""
    await scene.turns.turn()
    await _claude_session(scene, gated=True)
    with pytest.raises(ToolError, match="origin_context_id"):
        await scene.call("use_my_connections", sent)
    with pytest.raises(ToolError, match="tool"):
        await scene.call("make_change", CHANGE | {"tool": None})
    with pytest.raises(ToolError, match=rule.ASK_FIRST):
        await scene.call("use_tool", READ)


# --- OpenAI and Gemini ------------------------------------------------------------------


async def test_a_hosted_card_says_what_claude_s_card_says(scene: Scene) -> None:
    await scene.turns.turn()
    hosted = scene.identity("hosted")
    await scene.call(
        "use_my_connections", {"origin_context_id": "x", "connection": "Tracker"}, identity=hosted
    )
    first = cast(Any, scene.posted[0])
    assert first.headline == "Let Analyst use your Tracker in your private chats?"
    assert first.facts[0] == "Your yes lasts until you stop it.", "the same words on every provider"
    await scene.allow()
    await scene.change(identity=hosted)
    change = cast(Any, scene.posted[1])
    assert change.headline == "Create issue on Tracker?"
    assert change.facts[0] == "It needs no sign-in.", "whose access, from the database"
    assert '"title": "Late"' in change.facts[1], "and the exact values"


async def _managing(scene: Scene) -> dict[str, dict[str, Any]]:
    """Tracker with its tools listed and a colleague's request about Wiki: one call of each
    tool that manages connections, by name."""
    origin = await scene.turns.turn()
    await scene.allow()
    await scene.call("what_can_i_use")  # a listing records its tools
    async with scene.sessions.begin() as session:
        await connection_consents.delete_for_account(session, account_id=scene.turns.ana.id)
    await _ended(scene, origin)
    tenant_id, ben = scene.turns.tenant.id, scene.turns.ben.id
    async with scene.sessions.begin() as session:
        wiki = await store.create_connection(
            session, tenant_id=tenant_id, key="wiki", name="Wiki", sign_in="none",
            url="https://wiki.example.com/mcp", signed_server=None, added_by=ben,
        )  # fmt: skip
        share = await store.add_share(
            session, tenant_id=tenant_id, connection_id=wiki.id, audience="everyone",
            state="pending", requested_by=ben,
        )  # fmt: skip
        asked = await open_request(
            session, tenant_id=tenant_id, kind="share", connection_id=wiki.id, share_id=share.id,
            requested_by=ben, requester_platform="discord", requester_platform_user_id="77",
            payload={},
        )  # fmt: skip
    agent = {"agent": "Analyst", "expected_ma_agent_id": AGENT}
    return {
        "change_connection": {"connection": "Tracker", "skills": "free"},
        "remove_connection": {"connection": "Tracker"},
        "share_connection": {"connection": "Tracker", "people": ["77"], "everyone": True},
        "review_connection": {
            "connection": "Tracker", "tools": {"list_issues": "ask", "create_issue": "full"},
        },
        "decide_connection_request": {"requests": [str(asked.id)], "approve": True},
        "pick_message_admins": {"kind": "share", "people": ["77"]},
        "share_agent": {"everyone": True} | agent,
    }  # fmt: skip


async def _state(scene: Scene) -> list[object]:
    """Everything the managing tools change, as stored."""
    ids, state = {"tenant_id": scene.turns.tenant.id}, list[object]()
    async with scene.sessions() as session:
        for conn in await store.list_connections(session, **ids):
            state.append(conn)
            state += await store.list_tools(session, connection_id=conn.id, **ids)
        state += await store.list_shares(session, **ids)
    return state


async def _card(scene: Scene, name: str, sent: dict[str, Any]) -> str:
    """What the card for Ana's call says, as an admin on a hosted model, then taken back."""
    answer = await scene.call(name, sent, identity=scene.identity("hosted", **ADMIN))
    assert answer == host_calls.waiting_text("the person who asked"), f"{name}: {answer}"
    async with scene.sessions.begin() as session:
        for row in await list_cards(session, tenant_id=scene.turns.tenant.id):
            await cancel(session, tenant_id=row.tenant_id, card_id=row.id, outcome="")
    card = cast(Any, scene.posted[-1])
    return "\n".join((card.headline, *card.facts)).replace("\u200b", "")


@pytest.mark.parametrize("how", ["claude_no_session", "claude_not_held", "no_answer", "hosted"])
async def test_no_agent_manages_connections_without_a_press(scene: Scene, how: str) -> None:
    """In an admin's own private chat, and in a session from before these tools asked."""
    calls = await _managing(scene)
    assert calls.keys() == CONNECTION_MANAGE_TOOLS, "every one of them is tried"
    await scene.turns.turn()
    if how == "claude_not_held":
        await _claude_session(scene, gated=False)
    elif how == "no_answer":
        await _selfhosted_session(scene)
    before = await _state(scene)
    for name, sent in calls.items():
        if how == "hosted":
            await _card(scene, name, sent)
            continue
        provider: Provider = "claude" if how.startswith("claude") else "selfhosted"
        scene.journal = _journaled(name, sent, press=None)
        with pytest.raises(ToolError, match=NEEDS_CARD):
            await scene.call(
                name,
                sent,
                identity=scene.identity(provider, **ADMIN),
                harness=HarnessCall("call-1", name, sent) if how == "no_answer" else None,
            )
    assert await _state(scene) == before, "nothing changed"


@pytest.mark.parametrize("provider", PROVIDERS)
async def test_one_press_runs_a_whole_review(scene: Scene, provider: Provider) -> None:
    sent = (await _managing(scene))["review_connection"]
    await scene.turns.turn()
    await _session(scene, provider)
    assert await _approved(scene, provider, "review_connection", sent, **ADMIN) == "Saved."
    conn = await scene.connection()
    async with scene.sessions() as session:
        tools = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    assert {t.name: (t.kind, t.level) for t in tools} == {
        "list_issues": ("read", "ask"),
        "create_issue": ("change", "full"),
    }, "every tool on the card, with one press"


async def test_an_admin_opens_what_everyone_has_to_rooms_people_from_outside_read(
    scene: Scene,
) -> None:
    """`change_connection` with `outside`: its card says so, and a member's press is refused."""
    await scene.share()
    await scene.turns.turn()
    opened = {"connection": "Tracker", "outside": True}
    told = "It also works in rooms that people from outside read, and anyone there can use it."
    assert told in await _card(scene, "change_connection", opened)
    with pytest.raises(ToolError, match="Only an admin"):
        await _approved(scene, "hosted", "change_connection", opened)
    assert not (await scene.connection()).outside
    await _approved(scene, "hosted", "change_connection", opened, **ADMIN)
    assert (await scene.connection()).outside


async def test_a_card_says_all_that_managing_a_connection_sets_off(scene: Scene) -> None:
    calls = await _managing(scene)
    await scene.turns.turn()
    said = {name: (await _card(scene, name, sent)).split("\n") for name, sent in calls.items()}
    nobody = "Who has it: only the person who added it."
    assert said == {
        "change_connection": [
            "Change Tracker?",
            "New skills are used without a review.",
            nobody,
        ],
        "remove_connection": [
            "Remove Tracker?",
            "It is deleted for everyone, with people's sign-ins to it.",
            nobody,
        ],
        "share_connection": [
            "Share Tracker?",
            "With: the person with the user id 77, everyone here.",
            r"Tools it approves with full access: list\_issues.",
            r"Tools it approves that ask first: create\_issue.",
        ],
        "review_connection": [
            "Review Tracker?",
            r"Tools with full access: create\_issue \(changes things\).",
            r"Tools that ask first: list\_issues.",
            nobody,
        ],
        "decide_connection_request": [
            "Approve the request about Wiki?",
            "Share Wiki with everyone here.",
            "Asked by: the person with the user id 77.",
            nobody,
        ],
        "pick_message_admins": [
            "Change who gets messages about share requests?",
            "They get these by private message: the person with the user id 77.",
        ],
        "share_agent": [
            "Share the agent Analyst?",
            "With: everyone here.",
            "They can use it from their coding tool.",
        ],
    }


async def test_a_hosted_agent_needs_approvals_turned_on(scene: Scene) -> None:
    """With no way to show a card there is no yes, and the words name who can help."""
    scene.configure(_settings(host_call_gate="off"))
    await scene.turns.turn()
    await scene.allow()
    first = {"origin_context_id": "x", "connection": "Tracker"}
    for name, sent in (("use_my_connections", first), ("make_change", CHANGE)):
        with pytest.raises(ToolError, match=APPROVALS_OFF_TEXT):
            await scene.call(name, sent, identity=scene.identity("hosted"))
    assert scene.posted == [] and scene.server.called == []


async def test_a_hosted_card_is_refused_where_the_call_could_not_run(scene: Scene) -> None:
    """Claims 6 and 10: no card names a connection the agent cannot use here."""
    hosted = scene.identity("hosted")
    await scene.turns.turn()
    with pytest.raises(ToolError, match=rule.ASK_FIRST):
        await scene.change(identity=hosted)
    await scene.allow()
    with pytest.raises(ToolError, match=rule.ASK_FIRST):
        await scene.call("make_change", CHANGE | {"connection": "nothing"}, identity=hosted)
    ask = {"origin_context_id": "x", "connection": "nothing"}
    with pytest.raises(ToolError, match=rule.UNKNOWN):
        await scene.call("use_my_connections", ask, identity=hosted)
    await scene.turns.feature("agent_connections", "off")
    with pytest.raises(ToolError, match=rule.OFF):
        await scene.change(identity=hosted)
    assert scene.posted == [], "and nobody was asked"


# --- After the press everything is read again -----------------------------------------


@pytest.mark.parametrize("provider", PROVIDERS)
@pytest.mark.parametrize("lost", ["access", "setting", "yes", "verdict", "turn", "room"])
async def test_what_changed_between_the_card_and_the_run_stops_it(
    scene: Scene, provider: Provider, lost: str
) -> None:
    """Claim 11: the press approves the call, not what was true when the card was shown."""
    origin = await scene.turns.turn()
    await _session(scene, provider)
    await scene.allow()

    happened: list[str] = []

    async def gone() -> None:
        happened.append(lost)
        if lost == "yes":
            async with scene.sessions.begin() as session:
                await connection_consents.delete_for_account(session, account_id=scene.turns.ana.id)
        elif lost == "verdict":
            scene.configure(_settings(ToolSafetyPolicy(denied=("tracker",))))
        elif lost == "setting":
            await scene.turns.feature("agent_connections", "off")
        elif lost == "access":
            conn = await scene.connection()
            async with scene.sessions.begin() as session:
                await store.delete_connection(
                    session, tenant_id=conn.tenant_id, connection_id=conn.id
                )
        else:
            await _ended(scene, origin)
            if lost == "room":
                await scene.turns.turn(dm=False)

    with pytest.raises(ToolError) as refused:
        await _approved(scene, provider, "make_change", CHANGE, gone)
    words = {
        "access": rule.ASK_FIRST, "setting": rule.OFF, "yes": rule.ASK_FIRST, "verdict": "A rule stops this tool here.",
        "turn": rule.TRY_AGAIN, "room": rule.ASK_FIRST,
    }  # fmt: skip
    assert words[lost] in str(refused.value), f"{lost}: {refused.value}"
    assert happened == [lost], "it was approved before that"
    assert scene.server.called == [], f"{lost} is gone, so nothing ran"


@pytest.mark.parametrize("provider", PROVIDERS)
@pytest.mark.parametrize(
    "name",
    [
        "make_change", "change_connection", "remove_connection", "share_connection",
        "use_my_connections",
    ],
)  # fmt: skip
async def test_a_press_is_for_the_connection_the_card_named(
    scene: Scene, provider: Provider, name: str
) -> None:
    """One made under the same name after the card gets nothing; one made before it does, though
    the turn was already running."""
    origin = await scene.turns.turn()
    await _session(scene, provider)
    await scene.allow()
    named: dict[str, Any] = {"connection": "Tracker"}
    sent = {
        "make_change": CHANGE,
        "change_connection": named | {"paused": True},
        "remove_connection": named,
        "share_connection": named | {"everyone": True},
        "use_my_connections": named
        | {"routine": "Weekly report", "origin_context_id": str(origin.id)},
    }[name]
    await _routine(scene, "u-ana")

    async def again() -> None:
        await asyncio.sleep(0.05)  # the database keeps its own clock
        old = await scene.connection()
        ids = {"tenant_id": old.tenant_id}
        async with scene.sessions.begin() as session:
            await store.delete_connection(session, **ids, connection_id=old.id)
            await store.create_connection(
                session, **ids, key="tracker", name="Tracker", sign_in="none",
                url="https://tracker.example.com/other", signed_server=None, added_by=old.added_by,
            )  # fmt: skip
        await scene.allow()  # so the card's age alone decides
        await asyncio.sleep(0.05)

    await again()
    who = {} if name in ("make_change", "use_my_connections") else ADMIN
    with pytest.raises(ToolError, match=CHANGED_SINCE):
        await _approved(scene, provider, name, sent, again, **who)
    assert scene.server.called == [], "the server made since is not called"
    assert not (await scene.connection()).paused, "and it is as it was made"
    async with scene.sessions() as session:
        assert await store.list_shares(session, tenant_id=scene.turns.tenant.id) == []
    await _approved(scene, provider, name, sent, **who)


async def test_a_web_chat_asks_and_runs_on_the_press(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A hosted agent's first question and a change, in a chat no chat app holds."""
    shown: list[WebControlNotice] = []

    async def notified(_: AsyncSession, notice: WebControlNotice) -> None:
        shown.append(notice)

    monkeypatch.setattr("daimon.core.stores.web_notices.send_web_notice", notified)
    place: dict[str, Any] = {
        "platform": "web", "parent_channel_id": "web", "thread_id": "web:1",
        "platform_channel_id": None,
    }  # fmt: skip
    origin = await scene.turns.turn(**place)
    for name, sent in (("use_my_connections", {}), ("make_change", CHANGE)):
        sent = sent or {"origin_context_id": str(origin.id), "connection": "Tracker"}
        asked = await scene.call(name, sent, identity=scene.identity("hosted"))
        assert asked == host_calls.waiting_text("the person who asked"), f"{name} waits: {asked}"
        assert "\\" not in shown[-1].title + shown[-1].details[0], "its words show as they are"
        card_id = await _press(scene, shown[-1].card_id)
        # The press's reply is a turn of its own.
        await _ended(scene, origin)
        origin = await scene.turns.turn(**place)
        pressed = {"confirmed_call_id": card_id, "no_confirmation_surface": False}
        await scene.call(name, sent, identity=scene.identity("hosted", **pressed))
    assert '"title": "Late"' in shown[-1].details[-1], "a change shows its values"
    assert scene.server.called == ["create_issue"], "her press ran it once"


async def _ended(scene: Scene, origin: TurnOriginRow) -> None:
    async with scene.sessions.begin() as session:
        await delete_origin(session, origin_id=origin.id)


# --- Whose connections, and where -----------------------------------------------------


async def test_a_yes_is_for_one_person_one_agent_and_one_conversation(scene: Scene) -> None:
    """Claims 1, 3 and 9: Ana's yes is not Ben's, and counts in this thread alone. In a session
    people share it does not count at all: there runs what everyone has, for whoever asks."""
    await scene.share(scene.turns.ben)
    await scene.allow("T1")

    async def runs(asker: AccountRow, *, shared: bool = False, **where: Any) -> str:
        origin = await scene.turns.turn(asker, dm=False, **where)
        works = where.get("responder_ma_agent_id", AGENT)
        session = {"requester_account_id": asker.id, "platform_user_id": None}
        identity = scene.turns.auth(
            uuid.uuid4() if shared else asker.id, is_chat_execution=True,
            chat_agent_id=derive_agent_uuid(tenant_id=scene.turns.tenant.id, ma_agent_id=works),
            **(session if shared else {}),
        )  # fmt: skip
        try:
            return await scene.call("use_tool", READ, identity=identity)
        except ToolError as refused:
            return str(refused)
        finally:
            await _ended(scene, origin)

    ana, ben = scene.turns.ana, scene.turns.ben
    assert await runs(ana) == "ran list_issues", "her yes, in this conversation"
    assert await runs(ben) == rule.ASK_FIRST, "Ben asks in the same thread, with no yes"
    assert await runs(ana, thread_id="T2") == rule.ASK_FIRST, "nor hers in another thread"
    assert await runs(ana, responder_ma_agent_id="agent_other") == rule.ASK_FIRST, "or agent"
    assert await runs(ana, shared=True) == rule.YOUR_OWN, "nor in a session people share"
    await scene.share()
    scene.server.called.clear()
    for asker in (ana, ben):
        assert await runs(asker, shared=True) == "ran list_issues", "everyone has it now"
    assert scene.server.called == ["list_issues"] * 2


async def test_she_sees_and_stops_the_agents_she_let_in_a_private_chat_alone(scene: Scene) -> None:
    """Her yes for all her private chats ends when she says so; Ben's own stays."""
    await scene.share(scene.turns.ben)
    tracker = (await scene.connection()).id
    origin = await scene.turns.turn()
    await scene.allow()
    async with scene.sessions.begin() as session:
        ben = connection_consents.private_key(
            tenant_id=scene.turns.tenant.id, account_id=scene.turns.ben.id, agent_id=AGENT
        )
        await connection_consents.allow(session, ben, tracker)

    async def agents() -> list[str]:
        shown = await show_connection_impl(scene.turns.runtime, scene.identity(), "tracker")
        return shown.your_agents

    assert await agents() == ["Analyst"]
    assert await scene.call("use_tool", READ) == "ran list_issues", "until she stops it"
    stop = {"connection": "tracker", "agent": "analyst"}
    said = await scene.call("unshare_connection", stop)
    assert said == "Stopped. analyst asks you again before it uses Tracker in a private chat."
    assert await agents() == []
    assert await _refusal(scene, "use_tool", READ) == rule.ASK_FIRST
    assert "has no yes from you" in await _refusal(scene, "unshare_connection", stop)
    async with scene.sessions() as session:
        assert await connection_consents.held(session, ben, now=datetime.now(UTC)), "his own"

    await scene.allow()
    await _ended(scene, origin)
    await scene.share()
    await scene.turns.turn(dm=False)
    assert await agents() == [], "a room does not read whom she let"


async def test_unsharing_in_a_room_says_nothing_of_a_connection_it_hides(scene: Scene) -> None:
    await scene.turns.turn(dm=False)
    answers = {
        await _refusal(scene, "unshare_connection", {"connection": name} | what)
        for name in ("tracker", "nothing")
        for what in ({"everyone": True}, {"people": ["77"]}, {"agent": "Analyst"})
    }
    assert len(answers) == 1, f"the same for a hidden and a missing one: {answers}"


async def test_a_turn_nobody_attends_uses_only_what_needs_no_question(scene: Scene) -> None:
    """Claim 2: Ana's own needs her yes, what everyone has does not. It changes nothing with tool
    safety on and no change listed for unattended runs."""
    await scene.allow()
    routine = await scene.turns.turn(attended=False)
    assert "Tracker" not in await scene.call("what_can_i_use"), "Ana's own is not there"
    await _ended(scene, routine)
    await scene.share()
    await scene.turns.turn(attended=False)
    assert "Tracker" in await scene.call("what_can_i_use"), "shared with everyone, it is"
    assert await scene.call("use_tool", READ) == "ran list_issues", "it looks things up"
    with pytest.raises(ToolError):
        await scene.change()
    assert scene.server.called == ["list_issues"], "and changes nothing"


async def test_people_from_outside_read_only_what_an_admin_allowed_there(scene: Scene) -> None:
    conn = await scene.connection()
    await scene.share()
    await scene.turns.turn(dm=False, shared_channel=True)
    held = scene.identity(hold=TurnHold(platform="discord", channel_id="C1", client=False))
    assert "racker" not in await scene.call("what_can_i_use", identity=held)
    with pytest.raises(ToolError, match=rule.OUTSIDERS):
        await scene.call("use_tool", READ, identity=held)
    async with scene.sessions.begin() as session:
        await store.set_outside(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, outside=True
        )
    assert "Tracker" in await scene.call("what_can_i_use", identity=held)
    assert await scene.call("use_tool", READ, identity=held) == "ran list_issues"
    with pytest.raises(ToolError):
        await scene.call("make_change", CHANGE, identity=held)
    assert scene.server.called == ["list_issues"], "nobody there can approve a change"


async def test_on_slack_a_person_uses_their_connections_and_a_shared_channel_is_held(
    slack_scene: Scene,
) -> None:
    """The tools are not hidden from a Slack turn, and the room rules are the core's."""
    scene = slack_scene
    await scene.turns.turn()
    await scene.allow(platform="slack")
    assert "Tracker" in await scene.call("what_can_i_use"), "in a private chat, their own"
    assert await scene.call("use_tool", READ) == "ran list_issues"
    await scene.turns.turn(dm=False, shared_channel=True)
    held = scene.identity(hold=TurnHold(platform="slack", channel_id="C1", client=False))
    assert "Tracker" not in await scene.call("what_can_i_use", identity=held)
    with pytest.raises(ToolError):
        await scene.call("use_tool", READ, identity=held)


async def _refusal(scene: Scene, name: str, sent: dict[str, Any]) -> str:
    with pytest.raises(ToolError) as refused:
        await scene.call(name, sent)
    return str(refused.value)


async def test_a_page_s_question_is_not_the_viewer_asking(scene: Scene) -> None:
    """Claim 1: an ask thread is attended, but its text is the page's. A yes or On is not used."""
    await scene.turns.feature("agent_connections", "on")
    await scene.allow(ASK_THREAD, "web")
    await scene.allow()
    await scene.turns.turn(
        platform="web", parent_channel_id="web", thread_id=ASK_THREAD,
        platform_channel_id=ASK_THREAD, human_invocation=human_invocation("page", True),
    )  # fmt: skip
    assert "Tracker" not in await scene.call("what_can_i_use")
    assert await _refusal(scene, "use_tool", READ) == rule.YOUR_OWN


async def test_a_handed_over_task_never_asks_though_the_agent_is_on(scene: Scene) -> None:
    """Claim 9: the turn acts for Ana on another agent's words, so On does not count, and it
    cannot ask her: only her own turn can."""
    await scene.turns.feature("agent_connections", "on")
    origin = await scene.turns.turn(platform_message_id=None)
    ask = {"origin_context_id": str(origin.id), "connection": "Tracker"}
    for name, sent in (("use_tool", READ), ("use_my_connections", ask)):
        assert await _refusal(scene, name, sent) == rule.YOUR_OWN
    await scene.allow()
    assert await _refusal(scene, "use_tool", READ) == rule.YOUR_OWN, "nor her private chats' yes"
    await scene.allow(day=True)
    assert await scene.call("use_tool", READ) == "ran list_issues", "a yes she gave here counts"


@pytest.mark.parametrize("own", [True, False], ids=["her_message", "handed_over"])
async def test_the_turn_after_her_press_is_as_much_hers_as_the_one_that_asked(
    scene: Scene, own: bool
) -> None:
    """Claims 1 and 9: a wake is hers to answer only after a card she pressed here, and On counts
    only where her own message began the turn that showed it."""
    await scene.turns.feature("agent_connections", "on")
    await scene.allow(day=True)
    asking = await scene.turns.turn(platform_message_id="m-1" if own else None)
    await scene.change(identity=scene.identity("hosted"))
    key = host_calls.wake_key(await _press(scene))
    await _ended(scene, asking)
    async with scene.sessions.begin() as session:
        await connection_consents.delete_for_account(session, account_id=scene.turns.ana.id)
    later = {"human_invocation": False, "platform_message_id": None}
    other = await scene.turns.turn(**later)
    assert await _refusal(scene, "use_tool", READ) == rule.YOUR_OWN, "any other wake"
    await _ended(scene, other)
    now = datetime.now(UTC)
    claim = await claim_wake(scene.sessions, idempotency_key=key, now=now)
    assert claim is not None and await start_wake(scene.sessions, claim, now=now)
    await scene.turns.turn(origin_id=uuid.UUID(claim.owner), **later)
    if own:
        assert await scene.call("use_tool", READ) == "ran list_issues"
    else:
        assert await _refusal(scene, "use_tool", READ) == rule.YOUR_OWN


async def test_a_room_never_hears_of_a_connection_of_one_person(scene: Scene) -> None:
    """Claim 6: listing, searching, running and changing all read as if it were not there."""
    origin = await scene.turns.turn(dm=False)
    for name, sent in (("what_can_i_use", {}), ("find_tools", {"query": "issue"})):
        shown = await scene.call(name, sent)
        assert "racker" not in shown and "issue" not in shown.lower(), f"{name} names it: {shown}"
    for connection in ("Tracker", "nothing"):
        assert (
            await _refusal(scene, "use_tool", READ | {"connection": connection}) == rule.ASK_FIRST
        )
        change = CHANGE | {"connection": connection}
        assert await _refusal(scene, "make_change", change) == rule.ASK_FIRST
    ask = {"origin_context_id": str(origin.id), "connection": "nothing"}
    assert await _refusal(scene, "use_my_connections", ask) == rule.PRIVATE_ONLY


async def test_a_room_s_list_holds_what_everyone_there_has_and_nothing_else(scene: Scene) -> None:
    """Claim 6: an admin who asks in a room gets no more than anyone who reads the answer."""
    admin = scene.identity(**ADMIN)
    async with scene.sessions.begin() as session:
        made = await store.create_connection(
            session, tenant_id=scene.turns.tenant.id, key="handbook", name="Handbook",
            sign_in="none", url="https://handbook.example.com/mcp", signed_server=None,
            added_by=scene.turns.ana.id,
        )  # fmt: skip
        await store.add_share(
            session, tenant_id=made.tenant_id, connection_id=made.id, audience="everyone",
            state="approved", requested_by=scene.turns.ana.id,
        )  # fmt: skip
        await open_request(
            session, tenant_id=made.tenant_id, kind="skills", connection_id=made.id,
            payload={"skills": {}}, requested_by=scene.turns.ben.id,
        )  # fmt: skip
    origin = await scene.turns.turn(dm=False)
    listed = json.loads(await scene.call("list_connections", identity=admin))
    assert [line["handle"] for line in listed["connections"]] == ["handbook"]
    assert (listed["open_requests"], listed["note"]) == ([], rule.ROOM_LIST)
    shown = await scene.call("show_connection", {"connection": "Handbook"}, identity=admin)
    seen = json.loads(shown)
    assert "handbook.example.com/" not in shown and seen["address"] is None
    assert seen["shares"] == []
    for name in ("Tracker", "nothing"):
        assert await _refusal(scene, "show_connection", {"connection": name}) == rule.PRIVATE_ONLY
    for name, sent in (("list_connection_calls", {}), ("list_agent_shares", {"agent": "Analyst"})):
        assert await _refusal(scene, name, sent) == rule.PRIVATE_ONLY
    await _ended(scene, origin)
    await scene.turns.turn()
    listed = json.loads(await scene.call("list_connections", identity=admin))
    assert len(listed["connections"]) == 2, "in private, all"
    assert {ask["kind"] for ask in listed["open_requests"]} == {"skills", "tools"}


async def test_showing_a_connection_reaches_its_server_only_as_a_use_would(scene: Scene) -> None:
    """Claims 1 and 3: before a yes it is shown as last noted, and with nobody asking not at all."""
    origin = await scene.turns.turn()
    show = {"connection": "Tracker"}
    before = json.loads(await scene.call("show_connection", show))
    assert (before["tools"], before["note"]) == ([], rule.ASK_FIRST)
    assert scene.server.listed == 0, "nothing reached the server"
    await scene.allow()
    after = json.loads(await scene.call("show_connection", show))
    assert [t["name"] for t in after["tools"]] == ["create_issue", "list_issues"]
    await _ended(scene, origin)
    await scene.turns.turn(attended=False)
    for name, sent in (("list_connections", {}), ("show_connection", show)):
        assert await _refusal(scene, name, sent) == rule.YOUR_OWN


@pytest.mark.parametrize("isolated", [False, True])
async def test_a_blocked_agent_can_do_nothing_in_a_session_it_already_has(
    scene: Scene, isolated: bool
) -> None:
    """Claim 10: the setting is read for every call, so an open conversation loses it too."""
    origin = await scene.turns.turn()
    await scene.allow()
    agent = scene.identity(isolated=isolated)
    assert await scene.call("use_tool", READ, identity=agent) == "ran list_issues", "before"
    await scene.turns.feature("agent_connections", "off")
    calls: dict[str, dict[str, Any]] = {
        "what_can_i_use": {},
        "find_tools": {"query": "issue"},
        "use_tool": READ,
        "make_change": CHANGE,
        "read_skill": {"connection": "Tracker", "skill": "s"},
        "read_knowledge": {"connection": "Tracker", "uri": "docs://x"},
        "use_my_connections": {"origin_context_id": str(origin.id), "connection": "Tracker"},
    }
    for name, sent in calls.items():
        with pytest.raises(ToolError, match=rule.OFF):
            await scene.call(name, sent, identity=agent)
    assert scene.server.called == ["list_issues"], "nothing after"


@pytest.mark.parametrize("provider", PROVIDERS)
async def test_an_isolated_agent_asks_as_any_other_does(scene: Scene, provider: Provider) -> None:
    """The same words, the same card and the same proof of the press: its word alone is no yes."""
    origin = await scene.turns.turn()
    boxed = scene.identity(provider, isolated=True)
    asks = {"origin_context_id": str(origin.id), "connection": "Tracker"}
    assert rule.ASK_FOR_ONE in await scene.call("what_can_i_use", identity=boxed)
    with pytest.raises(ToolError, match=rule.ASK_FIRST):
        await scene.call("use_tool", READ, identity=boxed)
    if provider != "hosted":  # there an unpressed call posts the card itself
        with pytest.raises(ToolError):
            await scene.call("use_my_connections", asks, identity=boxed)
    assert scene.server.called == [], "no card was pressed"
    await _session(scene, provider)
    done = await _approved(scene, provider, "use_my_connections", asks, isolated=True)
    assert "- Tracker (tracker)" in done
    assert await scene.call("use_tool", READ, identity=boxed) == "ran list_issues"


# --- Tool safety on the tool behind the call ------------------------------------------


async def test_a_read_tool_safety_would_ask_about_never_runs_with_use_tool(scene: Scene) -> None:
    """Claim 5: the operator says every tool of Tracker is a change, so it needs the card."""
    scene.configure(_settings(ToolSafetyPolicy(effects={"tracker": "write"})))
    await scene.turns.turn()
    await scene.allow()
    with pytest.raises(ToolError, match="make_change"):
        await scene.call("use_tool", READ)
    assert scene.server.called == [], "it did not run"
    with pytest.raises(ToolError, match="make_change"):
        await scene.call("use_tool", CHANGE)


@pytest.mark.parametrize(
    "identity",
    [
        {"chat_agent_id": None},
        {"chat_agent_id": None, "agent_id": uuid.uuid4()},
        {"token_kind": "operator"},
    ],
    ids=["a_person", "agent_key", "operator"],
)
async def test_only_an_agent_at_work_has_these_tools(
    scene: Scene, identity: dict[str, Any]
) -> None:
    """Claim 2: a coding key or a person at `/mcp` has the hub, not an agent's use."""
    await scene.turns.turn()
    await scene.allow()
    with pytest.raises(ToolError, match="Only an agent in a conversation"):
        await scene.call("what_can_i_use", identity=replace(scene.identity(), **identity))
    assert scene.identity().chat_session_id == GRANT, "the turn itself was there"


# --- The rest of the agent's side -----------------------------------------------------


def _lines(text: str) -> list[str]:
    return [line.strip() for line in text.strip().splitlines()]


async def test_an_agent_and_a_coding_tool_get_the_same_tools_and_answers(scene: Scene) -> None:
    """One set of tools on both servers: names, schemas, results and all texts but one never
    drift. An app is told to change things with `make_change`, an agent what asks first."""
    await scene.turns.turn()
    await scene.allow()
    mcp = FastMCP("test")
    register_connection_use_tools(mcp, scene.turns.runtime)
    ours = {
        tool.name: tool.to_mcp_tool().model_dump(mode="json", by_alias=True, exclude_none=True)
        for tool in await mcp.list_tools()
    }
    assert set(ours) == CONNECTION_TOOLS | {"use_my_connections"}, "only the first yes is extra"
    turns = scene.turns
    hub = Hub(scene.sessions, scene.server)
    hub.people["ana"] = [
        HubTenant(
            tenant_id=turns.tenant.id, account_id=turns.ana.id,
            workspace_id=turns.tenant.external_id, workspace_name="Acme",
        )
    ]  # fmt: skip
    calls: list[tuple[str, dict[str, Any]]] = [
        ("what_can_i_use", {}),
        ("find_tools", {"query": "issue"}),
        ("use_tool", READ),
        ("use_tool", CHANGE),
        ("use_tool", READ | {"tool": "nothing"}),
        ("read_skill", {"connection": "Tracker", "skill": "nothing"}),
        ("read_knowledge", {"connection": "Tracker", "uri": "docs://nothing"}),
        ("use_tool", READ | {"connection": "nothing"}),
    ]
    differ = {
        ("use_tool", "description"), ("use_tool", "annotations"), ("make_change", "description"),
    }  # fmt: skip
    words = (
        ("Run a tool that reads with use_tool, and any other with make_change.",
         "Run a tool with use_tool, and one that says ask first with make_change."),
        ("This changes something. Call", "This asks the person first. Call"),
        (rule.UNKNOWN, rule.ASK_FIRST),
        # Only a coding tool has nothing but this note to make it ask.
        ("Ask the user before using this. It may change things outside this app. ", ""),
    )  # fmt: skip
    async with hub.serving():
        theirs = await hub.tools("ana")
        for name in CONNECTION_TOOLS:
            for part in ("description", "inputSchema", "outputSchema", "annotations"):
                same = ours[name].get(part) == theirs[name].get(part)
                assert same is ((name, part) not in differ), f"{name}: {part}"
        assert "annotations" not in ours["use_tool"], "it runs changes with full access"
        assert theirs["use_tool"]["annotations"]["readOnlyHint"] is True, "it never does there"
        for name, sent in calls:
            there, _ = await hub.call("ana", name, sent)
            try:
                here = await scene.call(name, sent)
            except ToolError as refused:
                here = str(refused)
            # A coding tool may reach several workspaces, so its list alone names them.
            there = there.removeprefix("Acme\n").removesuffix(HUB_NOTE)
            for app, agent in words:
                there = there.replace(app, agent)
            assert _lines(here) == _lines(there), f"{name} {sent}"


async def test_an_agent_asks_for_a_sign_in_only_for_who_asks_and_in_private(scene: Scene) -> None:
    """Claims 1, 6 and 12: the same words in a room whatever the name, and never a link."""

    async def sign_in(connection: str) -> str:
        with pytest.raises(ToolError) as refused:
            await sign_in_to_connection_impl(
                scene.turns.runtime, scene.identity(), connection=connection, sign_out=False,
                origin_context_id=str(origin.id),
            )  # fmt: skip
        return str(refused.value)

    origin = await scene.turns.turn(dm=False)
    assert await sign_in("Tracker") == await sign_in("nothing") == rule.PRIVATE_ONLY
    await _ended(scene, origin)
    origin = await scene.turns.turn(scene.turns.ben)
    assert await sign_in("Tracker") == await sign_in("nothing") == rule.YOUR_OWN, "it is Ben's turn"
    await _ended(scene, origin)
    origin = await scene.turns.turn()
    assert await sign_in("Tracker") == NO_OWN_SIGN_IN, "hers, in private, is looked at"
    await _ended(scene, origin)
    await scene.share()
    origin = await scene.turns.turn(dm=False)
    assert await sign_in("Tracker") == NO_OWN_SIGN_IN, "what everyone has is, in a room too"


async def test_a_skill_is_copied_only_from_a_connection_everyone_has(scene: Scene) -> None:
    """What an agent keeps, everyone who talks to it reads: never a connection only some have."""
    await scene.turns.turn()
    await scene.allow()
    runtime, auth, made = scene.turns.runtime, scene.identity(), await scene.connection()

    async def refusal(agent_id: str = AGENT) -> str:
        with pytest.raises(ToolError) as refused:
            await connection_use.copy_connection_skill(
                runtime, auth, agent_id=agent_id, connection="tracker", skill="notes"
            )
        return str(refused.value)

    assert await refusal() == connection_use.NOT_SHARED, "hers alone"
    assert "Ask that agent" in await refusal("agent_other")
    for audience, person in (("person", scene.turns.ana.id), ("everyone", None)):
        async with scene.sessions.begin() as session:
            await store.add_share(
                session, tenant_id=made.tenant_id, connection_id=made.id, state="approved",
                audience=audience, person_id=person, requested_by=None,
            )  # fmt: skip
        said = await refusal()  # the server has no such skill
        assert (said == connection_use.NOT_SHARED) is (audience == "person"), (audience, said)


async def test_a_connections_error_answer_stays_an_error_in_the_result_daimon_audits() -> None:
    from daimon.adapters.mcp import connection_tools
    from mcp.types import CallToolResult, TextContent

    raw = CallToolResult(content=[TextContent(type="text", text="nope")], is_error=True)

    class Source:
        names = ("Example",)

        async def call(self, *_: object) -> dict[str, object]:
            return raw.model_dump(mode="json", by_alias=True, exclude_none=True)

    answered = await connection_tools.run(Source(), "find", {}, None)  # type: ignore[arg-type]
    assert answered.is_error is True
    assert answered.to_mcp_result().is_error is True
