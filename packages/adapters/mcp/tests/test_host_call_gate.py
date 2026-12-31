"""Press-applies confirmation on the MCP side, on real Postgres.

A provider turn has no confirmation card, so a gated tool is recorded and carded
instead of run, and the wake turn's one-shot credential later runs exactly that call.
"""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, replace
from types import SimpleNamespace
from typing import Any, Literal, cast

import jwt as pyjwt
import pytest
from cryptography.fernet import Fernet
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.confirmed_call import PERSON_CALL_TOOLS, host_confirmed_call
from daimon.adapters.mcp.middleware.host_call_gate import (
    MISMATCH_TEXT,
    REACH_PLAN_TEXT,
    HostCallGate,
)
from daimon.adapters.mcp.middleware.mcp_identity import IdentityMiddleware
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._outbound import TurnScope, approve
from daimon.adapters.mcp.tools.artifacts import register_artifact_tools, upload_url_impl
from daimon.adapters.mcp.tools.repo_memory import register_repo_memory_tools
from daimon.adapters.mcp.tools.routines import register_routines_tools
from daimon.adapters.mcp.tools.schedules import register_schedule_tools
from daimon.adapters.mcp.tools.secret_shares import register_secret_share_tools
from daimon.core import host_calls, routine_approval, tool_safety
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.artifact_pages.access import PageChange
from daimon.core.authz import Subject
from daimon.core.config import (
    AnthropicSettings,
    ArtifactPagesSettings,
    CryptoSettings,
    DatabaseSettings,
    DiscordSettings,
    McpSettings,
    RepoMemorySettings,
    Settings,
    WebSettings,
)
from daimon.core.confirmation import (
    ServerSkillUpdateCard,
    compute_card_skipped,
    confirmed_tools_for_turn,
)
from daimon.core.features.service import FeatureActor, change_feature
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.host_calls import ConfirmedCallRunner, confirmed_call_prefix, run_confirmed_calls
from daimon.core.lead_intake_execution import WorkflowExecution, current_intake_execution
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import ResolverCache
from daimon.core.mcp_auth import HOST_BUILTINS_CLAIM
from daimon.core.outbound.reach import ReachPlan, ReachTally, turn_tally_key
from daimon.core.repo_memory import new_entry
from daimon.core.scope import DeploymentDefault
from daimon.core.session_seal import SEAL_CLAIM
from daimon.core.stores import agent_tool_rules, helper_asks, web_people
from daimon.core.stores import artifact_pages as pages
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.agent_files import put_agent_file
from daimon.core.stores.domain import (
    AccountRow,
    ArtifactRow,
    Role,
    TenantRow,
    helper_thread_key,
)
from daimon.core.stores.file_uploads import store_upload_content
from daimon.core.stores.github_access import stage_grant
from daimon.core.stores.host_call_cards import HostCallCardRow, list_cards
from daimon.core.stores.mcp_tokens import create_mcp_token_row, get_mcp_token
from daimon.core.stores.reach_tallies import lock_tally, save_tally
from daimon.core.stores.repo_memory import list_entries, save_entry
from daimon.core.stores.routines import create_routine, get_routine
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.turn_origins import (
    bind_origin_session,
    create_origin,
    get_session_origin,
)
from daimon.core.stores.workspace_members import upsert_member
from daimon.core.tool_safety import (
    COMPUTE_APPROVAL_TOOLS,
    CONFIRMED_DAIMON_TOOLS,
    DAIMON_SERVER_NAME,
    ToolCall,
    ToolSafetyPolicy,
    confirmation_gated_tools,
)
from daimon.core.turn.approvals import agent_rule_lookup, interactive_decider, unattended_decider
from daimon.core.turn.invocation import human_invocation
from daimon.core.turn.unattended_capabilities import protected_tools
from daimon.core.turn_origin import ExecutionFlags, current_execution_origin_id, execution_origin
from daimon.core.web_identity import place_of, principal_of
from daimon.testing.factories import (
    make_account,
    make_github_app_installation,
    make_platform_principal,
    make_tenant,
    make_tenant_github_repo,
    make_web_person,
)
from daimon.testing.ma_models import ma_agent
from daimon.testing.outsiders import INTERNAL_ROLE, hold_audience, link_discord_member
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.server.transforms.search import BM25SearchTransform
from fastmcp.tools import Tool, ToolResult
from mcp.types import TextContent
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from pydantic import HttpUrl, PostgresDsn, PrivateAttr, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .chat_wires import ENTRA, GUILD, SLACK_TEAM, ChatWires
from .harness import auth_identity

_SECRET = "s" * 32
_URL = "https://mcp.example.com/mcp"
_PAGES = "https://pages.example.com"
_KEY = Fernet.generate_key().decode()
_USER = "4001"
_MA_AGENT = "agent_x"
_THREAD = "4242"
_CHANNEL = "4241"
_MESSAGE = "4300"
_TEAMS_CHANNEL = "19:room@thread.tacv2"
#: The chat workspace on each platform.
_WORKSPACES = {"discord": GUILD, "slack": SLACK_TEAM, "teams": ENTRA}


_Ran = list[tuple[str, dict[str, Any], uuid.UUID | None]]


@dataclass(frozen=True)
class Turn:
    """A live turn: its origin and the session grant its credential signs."""

    id: uuid.UUID
    grant: str


@dataclass
class Rig:
    """One thread's world: who is asking, what ran, and what the card posted."""

    sessions: async_sessionmaker[AsyncSession]
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    agent_id: uuid.UUID
    turn: Turn
    middleware: IdentityMiddleware
    ran: _Ran
    #: What Discord, Slack and Teams were asked to post, and with it their clients.
    wires: ChatWires
    failure: list[Exception]
    #: More gated tools to serve as no-argument stubs under their real names.
    extra: tuple[str, ...] = ()
    #: The chat app the person is on; a web chat of a linked person keeps theirs.
    platform: str = "discord"
    #: Their id there; None for a person who joined the web app by email.
    user: str | None = _USER
    #: What `_attach` built: the server's page tools are the real ones, on this.
    runtime: McpRuntime | None = None
    real_routines: bool = False
    real_schedules: bool = False

    @property
    def posted(self) -> list[tuple[str, str, str]]:
        return self.wires.posts

    def identity(self, **changes: Any) -> AuthIdentity:
        base = auth_identity(
            self.account_id,
            self.tenant_id,
            role=Role.USER,
            platform=self.platform,
            chat_agent_id=self.agent_id,
            platform_user_id=self.user,
            external_id=_WORKSPACES[self.platform],
            chat_session_id=self.turn.grant,
            is_chat_execution=True,
            no_confirmation_surface=True,
        )
        return replace(base, **changes)

    def server(self, identity: AuthIdentity) -> FastMCP:
        """A server whose every request is dispatched as `identity`."""
        server = FastMCP("test")

        def delete_allowance(allowance_id: str) -> str:
            return self._record("delete_allowance", {"allowance_id": allowance_id})

        def revoke_web_link(kind: str) -> str:
            return self._record("revoke_web_link", {"kind": kind})

        def approve_reach(threads: int, places: int, people: int, where: str) -> str:
            plan = {"threads": threads, "places": places, "people": people, "where": where}
            return self._record("approve_reach", plan)

        def list_agents() -> str:
            return self._record("list_agents", {})

        def set_thread_model(model: str, revision: int | None = None) -> str:
            return self._record("set_thread_model", {"model": model, "revision": revision})

        for fn in (delete_allowance, revoke_web_link, approve_reach, list_agents, set_thread_model):
            server.tool(fn)
        if self.runtime is not None:
            register_artifact_tools(server, self.runtime)
            register_secret_share_tools(server, self.runtime)
            register_repo_memory_tools(server, self.runtime)
            if self.real_routines:
                register_routines_tools(server, self.runtime)
            if self.real_schedules:
                register_schedule_tools(server, self.runtime)
        for name in self.extra:
            field = CONFIRMED_DAIMON_TOOLS.get(name)
            properties = {} if field is None else {field: {"type": "string"}}
            schema = {"type": "object", "properties": properties, "additionalProperties": True}
            stub = _Stub(name=name, parameters=schema)
            stub._ran = self._record  # pyright: ignore[reportPrivateUsage]
            server.add_tool(stub)
        # The stock proxy: it re-enters the middleware with the inner tool's name.
        server.add_transform(BM25SearchTransform(max_results=5))
        server.add_middleware(_Dispatch(self.middleware, identity))
        return server

    def _record(self, name: str, args: dict[str, Any]) -> str:
        self.ran.append((name, args, host_confirmed_call.get()))
        if self.failure:
            raise self.failure[0]
        return f"{name} done"


class _Stub(Tool):
    """A gated tool under its real name, taking its confirmation field."""

    _ran: Callable[[str, dict[str, Any]], str] = PrivateAttr()

    async def run(self, arguments: dict[str, Any]) -> ToolResult:
        return ToolResult(content=[TextContent(type="text", text=self._ran(self.name, arguments))])


class _Dispatch(Middleware):
    """Stands in for the identity edge: one fixed identity into `_dispatch_for_backend`."""

    def __init__(self, middleware: IdentityMiddleware, identity: AuthIdentity) -> None:
        self._middleware = middleware
        self._identity = identity

    async def on_request(self, context: MiddlewareContext, call_next: CallNext) -> object:
        assert context.fastmcp_context is not None
        await context.fastmcp_context.set_state("auth", self._identity, serializable=False)
        return await self._middleware._dispatch_for_backend(  # pyright: ignore[reportPrivateUsage]
            context, call_next, self._identity
        )


def _settings(**features: str) -> Settings:
    return Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
        mcp=McpSettings(jwt_secret=SecretStr(_SECRET), public_url=HttpUrl(_URL)),
        web=WebSettings(
            public_url=HttpUrl(_PAGES),
            google_client_id="google",
            google_client_secret=SecretStr("secret"),
        ),
        crypto=CryptoSettings(keys=(SecretStr(_KEY),)),
        artifact_pages=ArtifactPagesSettings(workspaces="*"),
        discord=DiscordSettings(bot_token=SecretStr("token")),
        repo_memory=RepoMemorySettings(enabled=True),
        features={"artifacts": "on", **features},
    )


async def _none(_: MiddlewareContext) -> str | None:
    return None


async def _workspace(session: AsyncSession, platform: str) -> tuple[TenantRow, AccountRow]:
    """A workspace on `platform` with the person who asks."""
    tenant = await make_tenant(session, platform=platform, workspace_id=_WORKSPACES[platform])
    account = await make_account(session, tenant=tenant)
    await make_platform_principal(
        session, platform=platform, external_id=_USER, tenant=tenant, account=account
    )
    if platform == "slack":
        fernet = build_multifernet((_KEY,))
        await upsert_slack_bot_token(
            session, team_id=SLACK_TEAM, encrypted_token=encrypt_token(fernet, "xoxb-bot")
        )
    return tenant, account


async def _turn(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    *,
    platform: str = "discord",
    channel_id: str = _CHANNEL,
    thread_id: str = _THREAD,
    started_by: str = "chat",
    attended: bool = True,
    helper_of: uuid.UUID | None = None,
    helper_key: str | None = None,
    agent: str = _MA_AGENT,
) -> Turn:
    """A live turn, stamped as the turn runner stamps one that `started_by` admitted."""
    grant = f"grant-{uuid.uuid4()}"
    now = dt.datetime.now(dt.UTC)
    async with sessions.begin() as session:
        origin = await create_origin(
            session,
            tenant_id=tenant_id,
            account_id=account_id,
            platform=platform,
            parent_channel_id=channel_id,
            thread_id=thread_id,
            responder_ma_agent_id=agent,
            responder_name="Researcher",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            expires_at=now + dt.timedelta(hours=1),
            now=now,
            sender_foreign=False,
            shared_channel=False,
            attended=attended,
            helper_of=helper_of,
            helper_key=helper_key,
        )
        await bind_origin_session(
            session,
            origin_id=origin.id,
            chat_session_id=grant,
            attended=attended,
            human_invocation=human_invocation(started_by, attended),
            memory_read_only=False,
        )
    return Turn(origin.id, grant)


def _middleware(
    sessions: async_sessionmaker[AsyncSession], safety: ToolSafetyPolicy | None = None
) -> IdentityMiddleware:
    """The dispatch under test; with `safety` it also sends a tool a rule covers to the gate."""
    return IdentityMiddleware(
        subject_resolver=_none,
        tenant_resolver=_none,
        role_resolver=_none,
        agent_id_resolver=_none,
        is_admin_resolver=_none,
        internal_resolver=_none,
        sessionmaker=sessions,
        tool_safety=safety,
        public_url=None if safety is None else _URL,
    )


@pytest.fixture
async def rig(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> Rig:
    # As the server's own engine carries them: a key or a share is stored encrypted.
    sessions = async_sessionmaker(
        committing_sessionmaker.kw["bind"], expire_on_commit=False, info={"crypto_keys": (_KEY,)}
    )
    async with sessions.begin() as session:
        tenant, account = await _workspace(session, "discord")
    turn = await _turn(sessions, tenant.id, account.id)
    return Rig(
        sessions=sessions,
        tenant_id=tenant.id,
        account_id=account.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_MA_AGENT),
        turn=turn,
        middleware=_middleware(sessions),
        ran=[],
        wires=ChatWires(monkeypatch, threads={_THREAD: _CHANNEL}, message=_MESSAGE),
        failure=[],
    )


def _attach(
    rig: Rig,
    *,
    safety: ToolSafetyPolicy | None = None,
    agent_alias: str | None = None,
    **features: str,
) -> None:
    router = MARouter()
    agent = ma_agent(
        id=_MA_AGENT,
        name="Researcher",
        tenant_id=rig.tenant_id,
        metadata={"daimon_name": agent_alias} if agent_alias else None,
    )
    router.add_agent_list(agent)
    router.add_agent(agent)
    settings = _settings(**features)
    if safety is not None:
        settings.tool_safety = safety
        rig.middleware = _middleware(rig.sessions, safety)
    runtime = SimpleNamespace(
        session_factory=rig.sessions,
        settings=settings,
        client=build_fake_anthropic(router.dispatch),
        resolver_cache=ResolverCache(),
        deployment_default=DeploymentDefault(),
        fernet=build_multifernet((_KEY,)),
        teams_client=rig.wires.teams_client,
        slack_http=rig.wires.slack_http,
    )
    rig.runtime = cast(McpRuntime, runtime)
    rig.middleware.attach_host_call_gate(HostCallGate(runtime, public_url=_URL))  # pyright: ignore[reportArgumentType]


async def _call(
    rig: Rig, identity: AuthIdentity, name: str, args: dict[str, Any], *, proxy: bool = False
) -> str:
    """Call `name` as `identity`, directly or through the `call_tool` proxy; the result text."""
    async with Client(rig.server(identity)) as client:
        if proxy:
            result = await client.call_tool("call_tool", {"name": name, "arguments": args})
        else:
            result = await client.call_tool(name, args)
    return "".join(getattr(part, "text", "") for part in result.content)


async def _cards(rig: Rig) -> list[HostCallCardRow]:
    async with rig.sessions() as session:
        return await list_cards(session, tenant_id=rig.tenant_id)


async def _card(rig: Rig) -> HostCallCardRow:
    rows = await _cards(rig)
    assert len(rows) == 1, f"one card was recorded: {len(rows)}"
    return rows[0]


_ARGS = {"allowance_id": "a1"}


async def _approved(
    rig: Rig, args: dict[str, Any] = _ARGS, name: str = "delete_allowance"
) -> uuid.UUID:
    """Ask for a gated call and press Approve on its card, as the requester does."""
    _attach(rig)
    await _call(rig, rig.identity(), name, args)
    card = await _card(rig)

    async def admin(_: str) -> bool:
        return True

    pressed = await host_calls.press_host_call(
        sessionmaker=rig.sessions,
        enabled=True,
        tenant_id=rig.tenant_id,
        card_id=card.id,
        action="approve",
        clicker=_USER,
        message_id=_MESSAGE,
        current_admin=admin,
        now=dt.datetime.now(dt.UTC),
    )
    assert pressed is not None and pressed.approved, f"the requester's press approves: {pressed}"
    rig.ran.clear()
    return card.id


async def _credential(rig: Rig, card_id: uuid.UUID) -> AuthIdentity:
    """The one-shot identity a wake mints: registered token row, naming the card."""
    jti = uuid.uuid4()
    async with rig.sessions.begin() as session:
        await create_mcp_token_row(
            session,
            jti=jti,
            account_id=rig.account_id,
            tenant_id=rig.tenant_id,
            agent_id=str(rig.agent_id),
            label=None,
            created_at=dt.datetime.now(dt.UTC),
        )
    return rig.identity(confirmed_call_id=card_id, token_jti=jti, no_confirmation_surface=False)


async def _revoked(rig: Rig, identity: AuthIdentity) -> bool:
    assert identity.token_jti is not None, "the credential has a token row"
    async with rig.sessions() as session:
        row = await get_mcp_token(session, jti=identity.token_jti)
    assert row is not None, "the token row exists"
    return row.revoked_at is not None


# --- the gate records and cards a gated call ---------------------------------------


@pytest.mark.parametrize("proxy", [False, True], ids=["direct", "call_tool_proxy"])
async def test_ask_records_and_cards_a_gated_tool_when_called_by_name_or_proxy(
    rig: Rig, proxy: bool
) -> None:
    """The proxy re-enters with the inner name, so it is gated like a direct call."""
    _attach(rig)

    text = await _call(rig, rig.identity(), "delete_allowance", _ARGS, proxy=proxy)

    card = await _card(rig)
    assert text == host_calls.waiting_text("the person who asked"), f"waiting result: {text}"
    assert card.tool_name == "delete_allowance", "gated by the inner tool's name, not call_tool"
    assert card.status == "pending", "the call waits for the person"
    assert card.message_id == _MESSAGE, "the posted card is the one the press must match"
    assert "Asked by" not in "".join(host_calls.requested_call_card(card).facts), "an agent's own"
    assert len(rig.posted) == 1, "one Approve card is posted"
    assert rig.ran == [], "the tool body does not run before the press"


@pytest.mark.parametrize(
    ("kind", "name", "line"),
    [
        (None, "Researcher", "Asked by a helper, Researcher: Check the sums"),
        ("self", "Researcher", "Asked by a helper, Copy: Check the sums"),
        ("new", "Helper", "Asked by a helper: Check the sums"),
    ],
    ids=["saved agent", "copy", "temporary helper"],
)
async def test_a_card_a_helper_asks_for_says_which_helper_asked(
    rig: Rig, kind: Literal["self", "new"] | None, name: str, line: str
) -> None:
    """On a provider's turn the gate posts it; the card names the helper like its progress line."""
    _attach(rig)
    agent = _MA_AGENT if kind else "ag_data"  # a saved agent is another one than the asker
    async with rig.sessions.begin() as session:
        ask = await helper_asks.create_ask(
            session,
            tenant_id=rig.tenant_id,
            origin_id=rig.turn.id,
            helper_agent_id=agent,
            helper_name=name,
            message="Do the job",
            now=dt.datetime.now(dt.UTC),
            lane_kind=kind,
            title="Check the sums",
        )
    key = None if ask.lane is None else helper_thread_key(_THREAD, ask.lane, turn=rig.turn.id)
    helper = await _turn(
        rig.sessions,
        rig.tenant_id,
        rig.account_id,
        helper_of=rig.turn.id,
        helper_key=key,
        agent=agent,
    )
    identity = rig.identity(
        chat_session_id=helper.grant,
        chat_agent_id=derive_agent_uuid(tenant_id=rig.tenant_id, ma_agent_id=agent),
    )

    await _call(rig, identity, "delete_allowance", _ARGS)

    [card] = await _cards(rig)
    assert host_calls.requested_call_card(card).facts[0] == line


@pytest.mark.parametrize(
    "changes",
    [
        {"chat_session_id": None},
        {"chat_session_id": "grant-with-no-live-origin"},
        {"chat_agent_id": uuid.uuid4()},
        {"platform_user_id": None},
    ],
    ids=["no_claim", "no_live_origin", "responder_changed", "no_user"],
)
async def test_ask_refuses_when_the_call_cannot_be_tied_to_a_live_turn(
    rig: Rig, changes: dict[str, Any]
) -> None:
    """A provider-turn call with no session claim or no live origin fails closed."""
    _attach(rig)

    with pytest.raises(ToolError, match=host_calls.REFUSED_TEXT):
        await _call(rig, rig.identity(**changes), "delete_allowance", _ARGS)

    assert await _cards(rig) == [], "no record is kept for a refused call"
    assert rig.posted == [], "no card is posted"
    assert rig.ran == [], "the tool does not run"


_REACH = {"threads": 3, "places": 2, "people": 0, "where": "#general and #news"}


_DIGEST = "a" * 64


#: Gated tools the rig serves with real bodies; the rest are stubs.
_REAL_TOOLS = {"delete_allowance", "revoke_web_link", "approve_reach"}


#: Every tool that needs a card, with arguments its stub takes.
_GATED_ARGS = {
    "delete_allowance": _ARGS,
    "revoke_web_link": {"kind": "all"},
    "approve_reach": _REACH,
    # What these cards need to read as a configuration change.
    "request_channel_pin": {"preview_digest": _DIGEST, "expected_revision": 0, "model": "m"},
    "request_channel_pin_clear": {"preview_digest": _DIGEST, "expected_revision": 1},
    "request_selfhosted_models": {
        "preview_digest": _DIGEST,
        "expected_revision": "r1",
        "models": ["openai/*"],
    },
}


async def skill_update(_: ToolCall) -> ServerSkillUpdateCard:
    return ServerSkillUpdateCard(name="s", version="1", new_version="2", changes={})


async def _claude_outcome(
    rig: Rig, policy: ToolSafetyPolicy, name: str, args: dict[str, Any]
) -> str:
    """What Claude's own decider does with the call: 'asked', 'ran' or 'refused'."""
    asked: list[object] = []

    async def confirm(prompt: object) -> Literal["denied"]:
        asked.append(prompt)
        return "denied"

    deps = SimpleNamespace(backend_selection_enabled=True, microsoft_send=True, tool_safety=policy)
    decide = interactive_decider(
        policy,
        requester_platform_user_id=_USER,
        confirm=confirm,  # pyright: ignore[reportArgumentType]
        trusted_servers=frozenset({DAIMON_SERVER_NAME}),
        confirmed_tools=confirmed_tools_for_turn(deps) | protected_tools(policy),  # pyright: ignore[reportArgumentType]
        rules_for=agent_rule_lookup(
            rig.sessions,
            tenant_id=rig.tenant_id,
            agent_id=_MA_AGENT,
            server_urls={DAIMON_SERVER_NAME: _URL},
            also_urls={DAIMON_SERVER_NAME: _URL},
            channel_id=_CHANNEL,
        ),
        daimon_rules=True,
        # Claude's card shows the skill's diff; a host card shows the call's own arguments.
        skill_update_for=skill_update,
    )
    call = ToolCall(
        tool_use_id="claude", server_name=DAIMON_SERVER_NAME, tool_name=name, input=args
    )
    result = await decide(call)
    return "ran" if result.allow else "asked" if asked else "refused"


async def _set_rule(rig: Rig, name: str, rule: Literal["ask", "deny"], channel: str | None) -> None:
    async with rig.sessions.begin() as session:
        await agent_tool_rules.set_rule(
            session,
            tenant_id=rig.tenant_id,
            agent_id=_MA_AGENT,
            agent_name="Researcher",
            tool_key=f"{DAIMON_SERVER_NAME}/{name}",
            channel_id=channel,
            server_url=_URL,
            rule=rule,
            set_by="admin",
            actor=Subject(is_admin=True),
        )


@pytest.mark.parametrize(
    ("safety", "rule"),
    [("off", None), ("on", None), ("on", "ask"), ("on", "channel_deny")],
)
@pytest.mark.parametrize("name", sorted(confirmation_gated_tools()))
async def test_each_gated_tool_asks_and_runs_as_on_claude(
    rig: Rig, name: str, safety: str, rule: str | None
) -> None:
    """OpenAI and Gemini turns share this credential. Each gated tool gets the outcome
    Claude's own decider gives it: a card, then one run after the press, or run or refused."""
    rig.extra = tuple(sorted(confirmation_gated_tools() - _REAL_TOOLS))
    field = CONFIRMED_DAIMON_TOOLS.get(name)
    args = _GATED_ARGS.get(name, {} if field is None else {field: "x"})
    on = safety == "on"
    settings = _settings()
    policy = settings.tool_safety.model_copy(update={"enabled": on, "agent_rules": on})
    settings = settings.model_copy(update={"tool_safety": policy})
    # A connection's card reads the agent from Anthropic, as it does in production.
    router = MARouter()
    agent = ma_agent(id=_MA_AGENT, name="Researcher", tenant_id=rig.tenant_id)
    router.add_agent_list(agent)
    router.add_agent(agent)
    runtime = SimpleNamespace(
        session_factory=rig.sessions,
        settings=settings,
        client=build_fake_anthropic(router.dispatch),
    )
    rig.middleware.attach_host_call_gate(HostCallGate(runtime, public_url=_URL))  # pyright: ignore[reportArgumentType]
    if rule is not None:
        await _set_rule(
            rig, name, "ask" if rule == "ask" else "deny", None if rule == "ask" else _CHANNEL
        )
    expected = await _claude_outcome(rig, policy, name, args)

    try:
        await _call(rig, rig.identity(), name, args)
        carded = len(await _cards(rig)) == 1
        actual = "asked" if carded else "ran" if rig.ran else "refused"
    except ToolError:
        actual = "refused"
    assert actual == expected, f"{name} ({safety}, {rule}): the gate and Claude's decider differ"
    if actual != "asked":
        return
    card = await _card(rig)
    assert rig.ran == [], "carded, not run"

    async def admin(_: str) -> bool:
        return True

    pressed = await host_calls.press_host_call(
        sessionmaker=rig.sessions,
        enabled=True,
        tenant_id=rig.tenant_id,
        card_id=card.id,
        action="approve",
        clicker=_USER,
        message_id=_MESSAGE,
        current_admin=admin,
        now=dt.datetime.now(dt.UTC),
    )
    assert pressed is not None and pressed.approved, pressed
    await _call(rig, await _credential(rig, card.id), name, args)
    assert [ran for ran, _, _ in rig.ran] == [name], "ran once after the press"
    assert (await _card(rig)).status == "applied"


@pytest.mark.parametrize("gate", ["on", "off"])
@pytest.mark.parametrize(
    ("rule", "channel", "attended"),
    [
        ("ask", None, True),
        ("ask", None, False),
        ("ask", "elsewhere", True),
        ("deny", _CHANNEL, True),
        ("deny", "elsewhere", True),
    ],
    ids=["ask", "ask_unattended", "ask_elsewhere", "channel_deny", "deny_elsewhere"],
)
async def test_a_rule_on_an_ungated_tool_is_decided_as_on_claude(
    rig: Rig, rule: Literal["ask", "deny"], channel: str | None, attended: bool, gate: str
) -> None:
    """A provider turn has no approval pause: a tool with an `ask` or channel rule goes
    to the gate, which gets the outcome Claude's decider gives. With the gate off an
    `ask` is refused, not run, and a rule elsewhere still lets the tool run."""
    policy = _settings().tool_safety.model_copy(update={"enabled": True, "agent_rules": True})
    settings = _settings(host_call_gate=gate).model_copy(update={"tool_safety": policy})
    runtime = SimpleNamespace(session_factory=rig.sessions, settings=settings)
    rig.middleware = _middleware(rig.sessions, policy)
    rig.middleware.attach_host_call_gate(HostCallGate(runtime, public_url=_URL))  # pyright: ignore[reportArgumentType]
    await _set_rule(rig, "list_agents", rule, channel)
    identity = rig.identity()
    if attended:
        expected = await _claude_outcome(rig, policy, "list_agents", {})
    else:
        grant = f"grant-{uuid.uuid4()}"
        now = dt.datetime.now(dt.UTC)
        async with rig.sessions.begin() as session:
            await create_origin(
                session, tenant_id=rig.tenant_id, account_id=rig.account_id,
                platform="discord", parent_channel_id=_CHANNEL, thread_id=_THREAD,
                responder_ma_agent_id=_MA_AGENT, responder_name="Researcher",
                configuration_target_ma_agent_id=None, configuration_target_name=None,
                role=Role.USER, expires_at=now + dt.timedelta(hours=1), now=now,
                sender_foreign=False, shared_channel=False, chat_session_id=grant,
                attended=False,
            )  # fmt: skip
        identity = rig.identity(chat_session_id=grant)
        decide = unattended_decider(
            policy,
            trusted_servers=frozenset({DAIMON_SERVER_NAME}),
            confirmed_tools=protected_tools(policy),
            rules_for=agent_rule_lookup(
                rig.sessions, tenant_id=rig.tenant_id, agent_id=_MA_AGENT,
                server_urls={DAIMON_SERVER_NAME: _URL}, also_urls={DAIMON_SERVER_NAME: _URL},
                channel_id=_CHANNEL,
            ),
            daimon_rules=True,
        )  # fmt: skip
        call = ToolCall(tool_use_id="c", server_name=DAIMON_SERVER_NAME, tool_name="list_agents")
        expected = "ran" if (await decide(call)).allow else "refused"
    if gate == "off" and expected == "asked":
        expected = "refused"

    try:
        await _call(rig, identity, "list_agents", {}, proxy=True)
        actual = "asked" if await _cards(rig) else "ran" if rig.ran else "refused"
    except ToolError:
        actual = "refused"

    assert actual == expected, f"{rule} in {channel} ({gate}): the gate and Claude's differ"


@pytest.mark.parametrize("approved", [True, False])
async def test_a_routine_s_approved_write_runs_with_nobody_watching(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, approved: bool
) -> None:
    """A routine's fire signed the credential: an approvable confirmed write runs under
    the routine's approval (`daimon.core.routine_approval`), and without one is refused."""
    tool = "crm_update"
    monkeypatch.setitem(cast(dict[str, str], tool_safety.ROUTINE_APPROVABLE_TOOLS), tool, "action")
    monkeypatch.setitem(cast(dict[str, str], CONFIRMED_DAIMON_TOOLS), tool, "action")
    routine = uuid.uuid4()
    asked: list[tuple[uuid.UUID, uuid.UUID, str]] = []

    def approval_for(
        _sessions: object, *, tenant_id: uuid.UUID, routine_id: uuid.UUID, execution_id: uuid.UUID
    ) -> Any:
        async def ask(call: ToolCall) -> bool:
            asked.append((routine_id, execution_id, call.tool_name))
            return approved

        return ask

    monkeypatch.setattr(routine_approval, "approval_for", approval_for)
    rig.extra = (tool,)
    _attach(rig)
    grant = f"grant-{uuid.uuid4()}"
    now = dt.datetime.now(dt.UTC)
    async with rig.sessions.begin() as session:
        await create_origin(
            session, tenant_id=rig.tenant_id, account_id=rig.account_id,
            platform="discord", parent_channel_id=_CHANNEL, thread_id=_THREAD,
            responder_ma_agent_id=_MA_AGENT, responder_name="Researcher",
            configuration_target_ma_agent_id=None, configuration_target_name=None,
            role=Role.USER, expires_at=now + dt.timedelta(hours=1), now=now,
            sender_foreign=False, shared_channel=False, chat_session_id=grant,
            attended=False,
        )  # fmt: skip
    fire = uuid.uuid4()
    identity = rig.identity(chat_session_id=grant, routine_id=routine, execution_id=fire)

    try:
        await _call(rig, identity, tool, {"action": "x"})
        outcome = "ran" if rig.ran else "asked"
    except ToolError:
        outcome = "refused"

    assert outcome == ("ran" if approved else "refused")
    assert asked == [(routine, fire, tool)], "asked for this fire of the routine"
    assert await _cards(rig) == []


@pytest.mark.parametrize("name", sorted(COMPUTE_APPROVAL_TOOLS))
async def test_compute_skip_still_cards_launch_and_extend_where_daimon_posts_the_card(
    rig: Rig, name: str
) -> None:
    """A deliberate difference from Claude, as with `watch_approval`: with
    `compute_approval` skip a Claude session starts or extends a machine without the
    card, but on OpenAI and Gemini Daimon posts its own card for every gated tool
    (`confirmation_gated_tools`), and neither switch changes that list. There the card
    still asks, so the person sees the machine and its time before it starts."""

    async def admin(_: object) -> bool:
        return True

    await change_feature(
        rig.sessions, _settings(), FeatureActor(rig.tenant_id, None, "web", None, admin),
        key="compute_approval", tier="agent", value="skip",
        place=FeaturePlace(rig.tenant_id, "discord", None, agent_id=_MA_AGENT),
    )  # fmt: skip
    assert await compute_card_skipped(rig.sessions, rig.tenant_id, _MA_AGENT, "discord")
    rig.extra = (name,)
    _attach(rig)

    text = await _call(rig, rig.identity(), name, {CONFIRMED_DAIMON_TOOLS[name]: "x"})

    assert text == host_calls.waiting_text("the person who asked"), f"waiting result: {text}"
    assert (await _card(rig)).tool_name == name, "the call waits on Daimon's own card"
    assert rig.ran == [], "nothing starts before the press"


async def test_ask_refuses_a_malformed_reach_plan_before_any_card(rig: Rig) -> None:
    """The card would understate what approve_reach stores: nothing is asked."""
    _attach(rig)

    with pytest.raises(ToolError, match=REACH_PLAN_TEXT):
        await _call(rig, rig.identity(), "approve_reach", {**_REACH, "threads": -1})

    assert await _cards(rig) == [], "no record for a malformed plan"
    assert rig.posted == [], "no card is posted"


@pytest.mark.parametrize(
    "name",
    ["sync_skills", "save_agent_skill_files", "resync_agent_skills", "save_library_skill_files"],
)
async def test_a_skill_change_posts_the_plan_in_words_not_the_call_s_values(
    rig: Rig, name: str
) -> None:
    """On OpenAI and Gemini the card is the one Claude's turn shows: its title and the plan, no
    ids, no hash, and a large SKILL.md cannot make it too long to post."""
    rig.extra = (name,)
    _attach(rig)
    args = {
        "agent_id": "ag_secret",
        "skill_id": "sk_secret",
        "files": {"SKILL.md": "x" * 60_000},
        "preview": "Replaces 1: notes. Adds 2: a, b.",
    }
    await _call(rig, rig.identity(), name, {"content_hash": "h" * 32, **args})

    card = await _card(rig)
    assert card.reference["values"] is False, "the call's values are not on the card"
    assert str(card.reference["title"]).endswith("?")
    assert card.reference["note"] and "Replaces 1: notes. Adds 2: a, b." in card.reference["note"]
    ((_, _, sent),) = rig.posted
    assert len(sent) < 3000, "a large file does not reach the posted card"
    for raw in ("ag_secret", "sk_secret", "h" * 32, "xxxx", name):
        assert raw not in sent, f"{raw} is not on the card"


async def test_approve_moves_the_asking_turns_reach_tally_to_the_wake_turn_once(
    rig: Rig,
) -> None:
    """The press runs approve_reach in the wake turn; what the asking turn reached counts once."""
    card_id = await _approved(rig, _REACH, "approve_reach")
    origin_id = (await _card(rig)).origin_id
    asked, woke = turn_tally_key(origin_id), "turn:wake"
    async with rig.sessions.begin() as session:
        await lock_tally(session, tenant_id=rig.tenant_id, turn_key=asked)
        await save_tally(
            session, tenant_id=rig.tenant_id, turn_key=asked, tally=ReachTally(own_threads=2)
        )
    runtime = cast("McpRuntime", SimpleNamespace(session_factory=rig.sessions))
    auth = await _credential(rig, card_id)
    scope = TurnScope(key=woke, kind="live", own_places=frozenset(), requester_id=_USER)
    plan = ReachPlan(threads=3, places=2, people=0)
    token = host_confirmed_call.set(card_id)
    try:
        await approve(runtime, auth, scope, plan)
        await approve(runtime, auth, scope, plan)
    finally:
        host_confirmed_call.reset(token)

    async with rig.sessions.begin() as session:
        moved, approved = await lock_tally(session, tenant_id=rig.tenant_id, turn_key=woke)
        left, _ = await lock_tally(session, tenant_id=rig.tenant_id, turn_key=asked)
    assert moved == ReachTally(own_threads=2), "the asking turn's reach counts once, in the wake"
    assert approved == plan, "the plan is approved for the wake turn"
    assert left == ReachTally(), "nothing stays under the asking turn"


async def test_ask_refuses_when_the_host_call_gate_is_off(rig: Rig) -> None:
    """With the feature off, today's refusal stands."""
    _attach(rig, host_call_gate="off")

    with pytest.raises(ToolError, match=host_calls.REFUSED_TEXT):
        await _call(rig, rig.identity(), "delete_allowance", _ARGS)

    assert await _cards(rig) == [], "no record with the gate off"
    assert rig.posted == [], "no card with the gate off"
    assert rig.ran == [], "the tool does not run with the gate off"


async def _tie_agent(rig: Rig, name: str = "Researcher", **policy: Any) -> None:
    """The agent answers in its own channel only, so a page open wider asks first."""
    async with rig.sessions.begin() as session:
        await set_access_policy(
            session,
            tenant_id=rig.tenant_id,
            policy=TenantAccessPolicy(
                agent_channel_pins={name: (_CHANNEL, _TEAMS_CHANNEL)}, **policy
            ),
        )


async def _upload(rig: Rig, identity: AuthIdentity) -> str:
    """The handle of a page file the caller uploaded."""
    assert rig.runtime is not None
    slot = await upload_url_impl(rig.runtime, identity, "page.html")
    async with rig.sessions.begin() as session:
        await store_upload_content(
            session,
            upload_token=slot.upload_url.rsplit("/", 1)[1],
            data=b"<html><body>Page</body></html>",
            now=dt.datetime.now(dt.UTC),
        )
    return slot.upload


async def _page(rig: Rig) -> ArtifactRow | None:
    async with rig.sessions() as session:
        return await pages.get_by_slug(session, tenant_id=rig.tenant_id, slug="page")


async def _saved(rig: Rig) -> tuple[str, int]:
    """Who the page is open to and its version."""
    page = await _page(rig)
    assert page is not None, "the page is published"
    return page.access, page.current_version


async def _put_page(rig: Rig, **change: Any) -> None:
    async with rig.sessions.begin() as session:
        await pages.publish(
            session,
            tenant_id=rig.tenant_id,
            agent_id=_MA_AGENT,
            account_id=rig.account_id,
            is_admin=False,
            slug="page",
            title="Page",
            html="<html><body>Page</body></html>",
            change=PageChange(**change),
            origin=None,
            new_link=False,
            now=dt.datetime.now(dt.UTC),
            limits=ArtifactPagesSettings(workspaces="*"),
        )


def _publish(rig: Rig, access: str, **more: Any) -> dict[str, Any]:
    return {"slug": "page", "origin_context_id": str(rig.turn.id), "access": access, **more}


#: What a new page needs beside its name; the upload is looked up only as the page publishes.
_NEW = {"title": "Votes", "upload": "upload-1"}


async def test_a_hosted_page_stays_with_the_team_or_waits_for_a_public_card(rig: Rig) -> None:
    await _tie_agent(rig)
    await _put_page(rig, access="public")
    _attach(rig, host_call_gate="on")
    await _call(rig, rig.identity(), "artifact_publish", _publish(rig, "workspace"))
    assert await _saved(rig) == ("workspace", 1)
    assert await _cards(rig) == []
    await _call(rig, rig.identity(), "artifact_publish", _publish(rig, "public"))
    assert await _saved(rig) == ("workspace", 1), "a public page waits"
    assert (await _card(rig)).tool_name == "artifact_publish"
    async with rig.sessions.begin() as session:
        await set_access_policy(session, tenant_id=rig.tenant_id, policy=TenantAccessPolicy())
    await _call(rig, rig.identity(), "artifact_publish", _publish(rig, "public"))
    assert await _saved(rig) == ("public", 1)
    assert len(await _cards(rig)) == 1, "an unrestricted agent needs no page card"
    await _tie_agent(rig)
    _attach(rig, host_call_gate="off")
    with pytest.raises(ToolError, match=host_calls.REFUSED_TEXT):
        await _call(rig, rig.identity(), "artifact_publish", _publish(rig, "public", title="New"))
    page = await _page(rig)
    assert page is not None and page.title == "Page"
    assert len(await _cards(rig)) == 1, "the off switch adds no card"


async def test_page_rule_under_another_agent_name_still_cards(rig: Rig) -> None:
    await _tie_agent(rig, "seeded")
    _attach(rig, host_call_gate="on", agent_alias="seeded")
    await _call(rig, rig.identity(), "artifact_publish", _publish(rig, "public", **_NEW))
    assert await _page(rig) is None
    card = await _card(rig)
    assert card.tool_name == "artifact_publish"
    shown = host_calls.requested_call_card(card)
    assert shown.headline == "Publish a page?"
    assert shown.facts == ("Page: Votes", "Who can open it: Anyone with the link")


async def test_an_independent_page_tool_rule_keeps_its_card_for_a_team_page(rig: Rig) -> None:
    await _set_rule(rig, "artifact_publish", "ask", None)
    _attach(
        rig,
        host_call_gate="on",
        safety=ToolSafetyPolicy(enabled=True, agent_rules=True),
    )
    await _call(rig, rig.identity(), "artifact_publish", _publish(rig, "workspace", **_NEW))
    assert await _page(rig) is None
    assert (await _card(rig)).tool_name == "artifact_publish"


async def _web_turn(rig: Rig, account_id: uuid.UUID, person_id: uuid.UUID, **started: Any) -> Turn:
    """A live web chat turn of the account."""
    return await _turn(
        rig.sessions,
        rig.tenant_id,
        account_id,
        platform="web",
        channel_id=place_of(person_id),
        thread_id=f"web:{person_id}",
        **started,
    )


async def test_linked_web_turn_can_publish_a_team_page(rig: Rig) -> None:
    rig.turn = await _web_turn(rig, rig.account_id, uuid.uuid4())
    _attach(rig, host_call_gate="on")
    upload = await _upload(rig, rig.identity())
    team = _publish(rig, "workspace", upload=upload, title="Page")
    await _call(rig, rig.identity(), "artifact_publish", team)
    assert await _saved(rig) == ("workspace", 1)
    assert await _cards(rig) == []


async def _press(rig: Rig, card: HostCallCardRow, clicker: str = _USER) -> Any:
    """Approve on `card`, as its platform's button handler presses it."""

    async def admin(_: str) -> bool:
        return False

    return await host_calls.press_host_call(
        sessionmaker=rig.sessions,
        enabled=True,
        tenant_id=rig.tenant_id,
        card_id=card.id,
        action="approve",
        clicker=clicker,
        message_id=card.message_id or "",
        current_admin=admin,
        now=dt.datetime.now(dt.UTC),
        # The web's press route runs the wake turn itself.
        queue_wake=card.platform != "web",
    )


async def _wake(rig: Rig) -> str:
    """The turn a press starts, up to its first message: what its approved calls did."""
    card = (await _cards(rig))[0]
    turn = await _turn(
        rig.sessions,
        rig.tenant_id,
        card.requester_account_id,
        platform=card.platform,
        channel_id=card.channel_id,
        thread_id=card.thread_id,
        started_by="confirmed_call",
    )
    runner = _runner(
        rig,
        call_tool=_through_server(rig, []),
        thread_id=card.thread_id,
        platform=card.platform,
    )
    with _in_turn(turn.id):
        return await run_confirmed_calls(runner)


async def test_a_member_with_no_chat_account_publishes_from_the_web(rig: Rig) -> None:
    """They joined by email. A team page needs no card; a public one waits for the card only
    their own sign-in can press, and then runs. Other gated tools stay refused."""
    async with rig.sessions.begin() as session:
        account = await make_account(session, tenant=await get_tenant(session, rig.tenant_id))
        person = await make_web_person(
            session, tenant=await get_tenant(session, rig.tenant_id), account=account
        )
    await _tie_agent(rig)
    rig.account_id, rig.user = account.id, None
    rig.turn = await _web_turn(rig, account.id, person.id)
    _attach(rig, host_call_gate="on")

    team = _publish(rig, "workspace", upload=await _upload(rig, rig.identity()), title="Page")
    await _call(rig, rig.identity(), "artifact_publish", team)
    assert await _saved(rig) == ("workspace", 1)
    assert await _cards(rig) == [], "a team page needs no card"

    await _call(rig, rig.identity(), "artifact_publish", _publish(rig, "public"))
    assert await _saved(rig) == ("workspace", 1), "a public page waits"
    card = await _card(rig)
    assert (card.platform, card.requester_account_id) == ("web", account.id)
    assert await _press(rig, card) is None, "nobody else's press"
    async with rig.sessions() as session:
        presser = await principal_of(session, person, "member")
    pressed = await _press(rig, card, presser.external_id)
    assert pressed is not None and pressed.approved
    await _wake(rig)
    assert await _saved(rig) == ("public", 1)

    with pytest.raises(ToolError, match=host_calls.REFUSED_TEXT):
        await _call(rig, rig.identity(), "delete_allowance", _ARGS)
    assert len(await _cards(rig)) == 1


async def _guest(rig: Rig) -> uuid.UUID:
    """The account of a guest: someone outside the team who signs in with their email."""
    async with rig.sessions.begin() as session:
        account = await make_account(session, tenant=await get_tenant(session, rig.tenant_id))
        await web_people.create_invited(
            session,
            person_id=uuid.uuid4(),
            tenant_id=rig.tenant_id,
            account_id=account.id,
            kind="visitor",
            display_name="Guest",
            workspace_name="Test Workspace",
            email=f"{account.id}@example.com",
            invite_id=None,
            invited_by_account_id=rig.account_id,
        )
    return account.id


async def _on(rig: Rig, platform: str, **started: Any) -> Rig:
    """The same person's turn with the same agent on `platform`, `started` as `_turn` takes it."""
    if platform == "discord":
        turn = await _turn(rig.sessions, rig.tenant_id, rig.account_id, **started)
        return replace(rig, turn=turn)
    if platform == "web":
        return replace(rig, turn=await _web_turn(rig, rig.account_id, uuid.uuid4(), **started))
    async with rig.sessions.begin() as session:
        tenant, account = await _workspace(session, platform)
    place = {}
    if platform == "teams":
        place = {"channel_id": _TEAMS_CHANNEL, "thread_id": f"{_TEAMS_CHANNEL};messageid=1"}
    return replace(
        rig,
        platform=platform,
        tenant_id=tenant.id,
        account_id=account.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_MA_AGENT),
        turn=await _turn(
            rig.sessions, tenant.id, account.id, platform=platform, **(place | started)
        ),
    )


@pytest.mark.parametrize("page", ["new_public", "email_reader", "guest_reads_it"])
@pytest.mark.parametrize("platform", ["discord", "slack", "teams", "web"])
async def test_an_approved_page_publishes_once(rig: Rig, platform: str, page: str) -> None:
    """From the ask to the page's link in the chat, with the server's own page tool: the card
    waits, one press publishes, and a second press or wake publishes nothing."""
    rig = await _on(rig, platform)
    await _tie_agent(rig)
    _attach(rig, host_call_gate="on")
    before = None
    if page == "guest_reads_it":
        await _put_page(rig, access="people", people=(await _guest(rig),))
        before = ("people", 1)
    call = _publish(rig, "public" if page == "new_public" else "people", title="Page")
    call["upload"] = await _upload(rig, rig.identity())
    if page == "email_reader":
        call["people"] = ["reader@example.com"]

    said = await _call(rig, rig.identity(), "artifact_publish", call)

    assert said == host_calls.waiting_text("the person who asked")
    found = await _page(rig)
    assert (found and (found.access, found.current_version)) == before, "nothing published yet"
    card = await _card(rig)
    assert card.platform == platform
    pressed, again = await _press(rig, card), await _press(rig, card)
    assert pressed is not None and pressed.approved
    assert again is not None and not again.approved, "the card is used up"
    told, later = await _wake(rig), await _wake(rig)
    saved = await _page(rig)
    assert saved is not None, told
    assert (saved.access, saved.current_version) == (call["access"], 1 if before is None else 2)
    assert f"{_PAGES}/a/{saved.public_id}/page" in told, "the link reaches the reply"
    assert later == "", "a second wake has nothing to run"
    assert (await _card(rig)).status == "applied"


@pytest.mark.parametrize(
    ("before", "call", "meanwhile", "opens"),
    [
        # The guest's page, shown to that guest alone on the card.
        ("people", None, {"access": "public"}, None),
        ("people", None, {"access": "workspace"}, None),
        ("people", None, {"people": ("guest", "mate")}, None),
        ("people", None, {"people": ("guest", "other_guest")}, None),
        ("workspace", None, {"people": ("guest", "other_guest")}, None),
        # Narrower than the card said, or a member the team already names.
        ("people", None, {"people": ()}, "people"),
        ("workspace", None, {"people": ("guest", "mate")}, "workspace"),
        ("workspace", None, {"access": "people"}, "people"),
        ("public", None, {"access": "people"}, "people"),
        # The call itself says who: what happened to the page changes nothing.
        ("people", "public", {"access": "workspace"}, "public"),
    ],
)
async def test_a_page_opened_further_after_the_card_asks_again(
    rig: Rig, before: str, call: str | None, meanwhile: dict[str, Any], opens: str | None
) -> None:
    """The press covers whom the card named: nobody else gets the new version by it."""
    async with rig.sessions.begin() as session:
        tenant = await get_tenant(session, rig.tenant_id)
        mate = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="discord", external_id="4002", tenant=tenant, account=mate
        )
    who = {"guest": await _guest(rig), "other_guest": await _guest(rig), "mate": mate.id}
    await _tie_agent(rig)
    await _put_page(rig, access=before, people=(who["guest"],))
    _attach(rig, host_call_gate="on")
    asked = _publish(rig, call or "", upload=await _upload(rig, rig.identity()))
    if call is None:
        del asked["access"]
    await _call(rig, rig.identity(), "artifact_publish", asked)
    pressed = await _press(rig, await _card(rig))
    assert pressed is not None and pressed.approved
    async with rig.sessions.begin() as session:
        page = await pages.get_by_slug(session, tenant_id=rig.tenant_id, slug="page")
        assert page is not None
        change = {k: tuple(who[n] for n in v) if k == "people" else v for k, v in meanwhile.items()}
        await pages.update_settings(
            session,
            page,
            PageChange(**change),
            role="owner",
            account_id=rig.account_id,
            now=dt.datetime.now(dt.UTC),
        )

    told = await _wake(rig)

    saved, card = await _page(rig), await _card(rig)
    assert saved is not None
    if opens is None:
        assert tool_safety.PAGE_OPENS_WIDER in told and saved.current_version == 1, told
        assert card.status == "failed"
    else:
        assert (saved.access, saved.current_version, card.status) == (opens, 2, "applied"), told


@pytest.mark.parametrize(
    ("page", "listed_as", "internal", "publishes"),
    [
        ("workspace", "people", True, False),
        ("people", "people", True, False),
        ("workspace", "editors", True, False),
        ("workspace", "people", False, True),
        ("people", "people", False, True),
    ],
)
async def test_a_member_who_became_a_guest_is_nobody_the_card_named(
    rig: Rig, page: str, listed_as: str, internal: bool, publishes: bool
) -> None:
    """The card named Mia as one of the team; the press covers no guest it did not name as a
    guest. A guest who joined the team since is still who it named."""

    async def join(session: AsyncSession, discord_id: str, *, member: bool) -> None:
        await upsert_member(
            session, tenant_id=rig.tenant_id, platform_user_id=discord_id, is_admin=False,
            now=dt.datetime.now(dt.UTC), role_ids=[INTERNAL_ROLE] if member else ["9002"],
        )  # fmt: skip

    async with rig.sessions.begin() as session:
        await hold_audience(session, rig.tenant_id)
        mia = await make_account(session, tenant=await get_tenant(session, rig.tenant_id))
        await join(session, _USER, member=True)
        discord_id = await link_discord_member(
            session, tenant_id=rig.tenant_id, account_id=mia.id, internal=internal
        )
    await _tie_agent(rig, internal_role_ids=(INTERNAL_ROLE,))
    guest = await _guest(rig)
    named = {"people": (guest,)}
    named[listed_as] = (*named.get(listed_as, ()), mia.id)
    await _put_page(rig, access=page, **named)
    _attach(rig, host_call_gate="on")
    asked = _publish(rig, page, upload=await _upload(rig, rig.identity()))
    await _call(rig, rig.identity(), "artifact_publish", asked)
    pressed = await _press(rig, await _card(rig))
    assert pressed is not None and pressed.approved
    async with rig.sessions.begin() as session:
        await join(session, discord_id, member=not internal)

    told = await _wake(rig)

    assert (tool_safety.PAGE_OPENS_WIDER in told) is not publishes, told
    assert await _saved(rig) == (page, 2 if publishes else 1)


@pytest.mark.parametrize("case", ["member", "quiet_editor", "reader"])
@pytest.mark.parametrize("platform", ["discord", "slack", "teams", "web"])
async def test_a_page_the_person_may_not_open_further_posts_no_card(
    rig: Rig, platform: str, case: str
) -> None:
    """Approve could only fail, so the agent gets the page tools' own words instead."""
    rig = await _on(rig, platform)
    async with rig.sessions.begin() as session:
        owner = await make_account(session, tenant=await get_tenant(session, rig.tenant_id))
    await _tie_agent(rig)
    asker = (rig.account_id,)
    await _put_page(
        replace(rig, account_id=owner.id),
        access="people" if case == "reader" else "workspace",
        people=asker if case == "reader" else (),
        editors=asker if case == "quiet_editor" else (),
        editors_can_share=False,
    )
    _attach(rig, host_call_gate="on")
    words = "No page named 'page'" if case == "reader" else "Ask the owner or an admin."

    with pytest.raises(ToolError, match=words):
        await _call(rig, rig.identity(), "artifact_publish", _publish(rig, "public"))

    assert await _cards(rig) == [] and rig.posted == [], "nobody is asked"
    page = await _page(rig)
    assert page is not None and page.access != "public"


#: Every tool that runs only for a person's own call, with arguments it takes. Publishing
#: asks by the page rule, the others where a saved rule makes them ask.
_PERSON_CALLS: dict[str, dict[str, Any]] = {
    "artifact_publish": {"slug": "page", "access": "public"},
    "artifact_source": {"slug": "page"},
    "artifact_delete": {"slug": "page"},
    "artifact_transfer": {"slug": "page", "person": "mate"},
    "share_secret_with": {"key_name": "K", "label": "K"},
    "repo_memory_list": {},
    "repo_memory_view": {"name": "note"},
    "repo_memory_save": {"title": "Note", "body": "text"},
    "repo_memory_delete": {"name": "note"},
}
_REPO = 17

_PRIVATE_CALLS: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {
    "create_routine": ({"private": True}, {"private": False}),
    "update_routine": ({"private": False}, {}),
    "schedule": ({"private": True}, {"private": False}),
    "schedules": ({"set": {"private": True}}, {"set": {"do": "digest"}}),
}


_PRIVATE_SPELLINGS: tuple[object, ...] = ("true", "false", "True", 1, 0, "1", "yes", "on", "off")


def _real_private_args(tool: str, row_id: uuid.UUID, value: object) -> dict[str, Any]:
    args: dict[str, Any] = {
        "create_routine": {
            "agent_name": "Researcher",
            "cron_expr": "0 9 * * *",
            "timezone": "UTC",
            "trigger_message": "digest",
            "destination_kind": "dm",
        },
        "update_routine": {"routine_id": str(row_id)},
        "schedule": {"do": "digest", "every": "0 9 * * *", "timezone": "UTC", "deliver": "dm"},
        "schedules": {"action": "change", "id": str(row_id)},
    }[tool]
    if tool == "schedules":
        args["set"] = {"private": value}
    else:
        args["private"] = value
    return args


@pytest.mark.parametrize("tool", ["create_routine", "update_routine", "schedule", "schedules"])
@pytest.mark.parametrize("value", _PRIVATE_SPELLINGS, ids=repr)
@pytest.mark.parametrize("start", ["helper", "page", "continuation"])
async def test_non_boolean_private_save_from_non_person_turn_has_no_card(
    rig: Rig, tool: str, value: object, start: str
) -> None:
    async with rig.sessions.begin() as session:
        row = await create_routine(
            session,
            tenant_id=rig.tenant_id,
            created_by_user_id=_USER,
            agent_id=_MA_AGENT,
            agent_name="Researcher",
            cron_expr="0 9 * * *",
            timezone_="UTC",
            trigger_message="digest",
            destination_kind="dm",
            source_provenance_known=True,
        )
    started_by = "chat" if start == "helper" else "page" if start == "page" else "confirmed_call"
    rig = await _on(
        rig,
        "discord",
        started_by=started_by,
        helper_of=rig.turn.id if start == "helper" else None,
    )
    rig.real_routines = rig.real_schedules = True
    await _tie_agent(rig)
    await _set_rule(rig, tool, "ask", None)
    _attach(rig, safety=_RULES_ON, host_call_gate="on")
    with pytest.raises(ToolError) as refused:
        await _call(rig, rig.identity(), tool, _real_private_args(tool, row.id, value))
    assert ("You are helping another agent" if start == "helper" else "Only a person") in str(
        refused.value
    )
    assert await _cards(rig) == [] and rig.posted == []


@pytest.mark.parametrize("start", ["helper", "page", "continuation"])
async def test_schedules_none_private_from_non_person_turn_has_no_card(
    rig: Rig, start: str
) -> None:
    started_by = "chat" if start == "helper" else "page" if start == "page" else "confirmed_call"
    rig = await _on(
        rig,
        "discord",
        started_by=started_by,
        helper_of=rig.turn.id if start == "helper" else None,
    )
    rig.real_schedules = True
    await _tie_agent(rig)
    await _set_rule(rig, "schedules", "ask", None)
    _attach(rig, safety=_RULES_ON, host_call_gate="on")
    with pytest.raises(ToolError) as refused:
        await _call(
            rig,
            rig.identity(),
            "schedules",
            {"action": "change", "id": str(uuid.uuid4()), "set": {"private": None}},
        )
    assert ("You are helping another agent" if start == "helper" else "Only a person") in str(
        refused.value
    )
    assert await _cards(rig) == [] and rig.posted == []


@pytest.mark.parametrize("tool", ["create_routine", "schedule"])
@pytest.mark.parametrize("start", ["helper", "page", "continuation"])
async def test_create_none_private_from_non_person_turn_has_no_card(
    rig: Rig, tool: str, start: str
) -> None:
    started_by = "chat" if start == "helper" else "page" if start == "page" else "confirmed_call"
    rig = await _on(
        rig,
        "discord",
        started_by=started_by,
        helper_of=rig.turn.id if start == "helper" else None,
    )
    rig.real_routines = rig.real_schedules = True
    await _tie_agent(rig)
    await _set_rule(rig, tool, "ask", None)
    _attach(rig, safety=_RULES_ON, host_call_gate="on")
    with pytest.raises(ToolError) as refused:
        await _call(rig, rig.identity(), tool, _real_private_args(tool, uuid.uuid4(), None))
    assert ("You are helping another agent" if start == "helper" else "Only a person") in str(
        refused.value
    )
    assert await _cards(rig) == [] and rig.posted == []


async def test_update_none_private_keeps_the_ordinary_card(rig: Rig) -> None:
    rig = await _on(rig, "discord", started_by="page")
    rig.real_routines = True
    await _tie_agent(rig)
    await _set_rule(rig, "update_routine", "ask", None)
    _attach(rig, safety=_RULES_ON, host_call_gate="on")

    assert await _call(
        rig,
        rig.identity(),
        "update_routine",
        _real_private_args("update_routine", uuid.uuid4(), None),
    ) == host_calls.waiting_text("the person who asked")
    assert len(await _cards(rig)) == 1 and len(rig.posted) == 1


@pytest.mark.parametrize("tool", ["create_routine", "update_routine", "schedule", "schedules"])
@pytest.mark.parametrize("value", _PRIVATE_SPELLINGS, ids=repr)
async def test_owners_non_boolean_private_argument_is_refused_by_real_tool(
    rig: Rig, tool: str, value: object
) -> None:
    async with rig.sessions.begin() as session:
        row = await create_routine(
            session,
            tenant_id=rig.tenant_id,
            created_by_user_id=_USER,
            agent_id=_MA_AGENT,
            agent_name="Researcher",
            cron_expr="0 9 * * *",
            timezone_="UTC",
            trigger_message="digest",
            destination_kind="dm",
            source_provenance_known=True,
        )
    rig.real_routines = rig.real_schedules = True
    _attach(rig, host_call_gate="on")
    with pytest.raises(ToolError, match="`private`.*true or false.*Nothing was changed"):
        await _call(rig, rig.identity(), tool, _real_private_args(tool, row.id, value))
    async with rig.sessions() as session:
        saved = await get_routine(session, row.id, tenant_id=rig.tenant_id)
    assert saved is not None and not saved.private


@pytest.mark.parametrize("tool", ["create_routine", "schedule"])
@pytest.mark.parametrize("include_false", [True, False])
async def test_shared_create_keeps_its_card_with_false_or_absent_private(
    rig: Rig, tool: str, include_false: bool
) -> None:
    rig.real_routines = rig.real_schedules = True
    await _tie_agent(rig)
    await _set_rule(rig, tool, "ask", None)
    _attach(rig, safety=_RULES_ON, host_call_gate="on")
    args = _real_private_args(tool, uuid.uuid4(), False)
    if not include_false:
        del args["private"]
    assert await _call(rig, rig.identity(), tool, args) == host_calls.waiting_text(
        "the person who asked"
    )
    card = await _card(rig)
    assert card.tool_name == tool and len(rig.posted) == 1


@pytest.mark.parametrize("tool", ["create_routine", "update_routine", "schedule", "schedules"])
async def test_web_chat_private_change_refused_before_card(rig: Rig, tool: str) -> None:
    rig.turn = await _web_turn(rig, rig.account_id, uuid.uuid4())
    rig.real_routines = rig.real_schedules = True
    await _tie_agent(rig)
    await _set_rule(rig, tool, "ask", None)
    _attach(rig, safety=_RULES_ON, host_call_gate="on")
    with pytest.raises(
        ToolError,
        match="A private job is made in your chat app, not on the web. Ask there.",
    ):
        await _call(rig, rig.identity(), tool, _real_private_args(tool, uuid.uuid4(), True))
    assert await _cards(rig) == [] and rig.posted == []


@pytest.mark.parametrize("tool", ["create_routine", "update_routine", "schedule", "schedules"])
async def test_web_chat_shared_change_keeps_its_card(rig: Rig, tool: str) -> None:
    rig.turn = await _web_turn(rig, rig.account_id, uuid.uuid4())
    rig.real_routines = rig.real_schedules = True
    await _tie_agent(rig)
    await _set_rule(rig, tool, "ask", None)
    _attach(rig, safety=_RULES_ON, host_call_gate="on")
    args = _real_private_args(tool, uuid.uuid4(), True)
    if tool == "schedules":
        args["set"] = {"do": "digest"}
    else:
        del args["private"]
    assert await _call(rig, rig.identity(), tool, args) == host_calls.waiting_text(
        "the person who asked"
    )
    assert (await _card(rig)).tool_name == tool


@pytest.mark.parametrize("tool", _PRIVATE_CALLS)
@pytest.mark.parametrize("start", ["helper", "page", "continuation"])
async def test_private_save_from_a_turn_no_person_started_never_posts_a_card(
    rig: Rig, tool: str, start: str
) -> None:
    started_by = "chat" if start == "helper" else "page" if start == "page" else "confirmed_call"
    rig = await _on(
        rig,
        "discord",
        started_by=started_by,
        helper_of=rig.turn.id if start == "helper" else None,
    )
    rig.extra = (tool,)
    await _tie_agent(rig)
    await _set_rule(rig, tool, "ask", None)
    _attach(rig, safety=_RULES_ON, host_call_gate="on")
    private, shared = _PRIVATE_CALLS[tool]

    with pytest.raises(ToolError) as refused:
        await _call(rig, rig.identity(), tool, private)
    assert ("You are helping another agent" if start == "helper" else "Only a person") in str(
        refused.value
    )
    assert await _cards(rig) == [] and rig.posted == [] and rig.ran == []

    assert await _call(rig, rig.identity(), tool, shared) == host_calls.waiting_text(
        "the person who asked"
    )
    assert (await _card(rig)).tool_name == tool and len(rig.posted) == 1


@pytest.mark.parametrize("tool", _PRIVATE_CALLS)
@pytest.mark.parametrize("approved_private", [True, False])
async def test_a_persons_private_save_card_runs_exactly_the_approved_call(
    rig: Rig, tool: str, approved_private: bool
) -> None:
    rig.extra = (tool,)
    await _tie_agent(rig)
    await _set_rule(rig, tool, "ask", None)
    _attach(rig, safety=_RULES_ON, host_call_gate="on")
    private, shared = _PRIVATE_CALLS[tool]
    approved, changed = (private, shared) if approved_private else (shared, private)

    assert await _call(rig, rig.identity(), tool, approved) == host_calls.waiting_text(
        "the person who asked"
    )
    card = await _card(rig)
    assert await _press(rig, card)
    identity = await _credential(rig, card.id)
    with pytest.raises(ToolError, match=MISMATCH_TEXT):
        await _call(rig, identity, tool, changed)
    assert rig.ran == [], "the approved card cannot change its private argument"
    assert await _call(rig, identity, tool, approved) == f"{tool} done"
    assert rig.ran == [(tool, approved, card.id)]
    assert (await _card(rig)).status == "applied"


async def test_an_owners_approved_private_switch_saves_the_real_routine(rig: Rig) -> None:
    async with rig.sessions.begin() as session:
        row = await create_routine(
            session,
            tenant_id=rig.tenant_id,
            created_by_user_id=_USER,
            agent_id=_MA_AGENT,
            agent_name="Researcher",
            cron_expr="0 9 * * *",
            timezone_="UTC",
            trigger_message="digest",
            destination_kind="dm",
            source_provenance_known=True,
        )
    rig.real_routines = True
    await _set_rule(rig, "update_routine", "ask", None)
    _attach(rig, safety=_RULES_ON, host_call_gate="on")
    args = {"routine_id": str(row.id), "private": True}

    assert await _call(rig, rig.identity(), "update_routine", args) == host_calls.waiting_text(
        "the person who asked"
    )
    card = await _card(rig)
    assert await _press(rig, card)
    await _wake(rig)

    async with rig.sessions() as session:
        saved = await get_routine(session, row.id, tenant_id=rig.tenant_id)
    assert saved is not None and saved.private
    assert (await _card(rig)).status == "applied"


async def _bind_repo(session: AsyncSession, rig: Rig) -> None:
    """A repository the rig's agent works in."""
    await make_github_app_installation(
        session, installation_id=7, account_login="acme", repo_full_names=["acme/site"],
        github_repo_full_names=["acme/site"],
    )  # fmt: skip
    await make_tenant_github_repo(
        session, tenant_id=rig.tenant_id, repo_id=_REPO, full_name="acme/site", installation_id=7,
        scope_agent_id=rig.agent_id, authorized_by_account_id=rig.account_id,
    )  # fmt: skip
    await stage_grant(
        session, tenant_id=rig.tenant_id, agent_id=rig.agent_id, repo_id=_REPO,
        baseline_access="read", ceiling_access="read", granted_by_account_id=rig.account_id,
        is_working_repo=True,
    )  # fmt: skip


_RULES_ON = ToolSafetyPolicy(enabled=True, agent_rules=True)


def test_every_tool_that_runs_only_for_a_person_is_a_case_here() -> None:
    """The gate's list and the cases below name the same tools."""
    assert set(_PERSON_CALLS) == PERSON_CALL_TOOLS


@pytest.mark.parametrize(
    ("platform", "started_by", "attended", "helper"),
    [
        ("web", "page", True, False),
        ("discord", "timer", True, False),
        ("discord", "confirmed_call", True, False),
        ("slack", "confirmed_call", True, False),
        ("teams", "confirmed_call", True, False),
        ("web", "confirmed_call", True, False),
        ("web", "private_input_applied", True, False),
        ("discord", "chat", True, True),
        ("discord", "watch_fired", False, False),
        ("discord", "routine", False, False),
    ],
)
@pytest.mark.parametrize("tool", _PERSON_CALLS)
async def test_a_turn_no_person_started_posts_no_card(
    rig: Rig, tool: str, platform: str, started_by: str, attended: bool, helper: bool
) -> None:
    """A press could only fail there, or let that turn act as the person: nobody is asked."""
    asking = rig.turn.id if helper else None
    rig = await _on(rig, platform, started_by=started_by, attended=attended, helper_of=asking)
    await _tie_agent(rig)
    await _put_page(rig)
    await _set_rule(rig, tool, "ask", None)
    _attach(rig, safety=_RULES_ON, host_call_gate="on")
    args = {"origin_context_id": str(rig.turn.id), **_PERSON_CALLS[tool]}

    with pytest.raises(ToolError) as refused:
        await _call(rig, rig.identity(), tool, args)

    if attended:
        why = "You are helping another agent" if helper else "Only a person in this conversation"
        assert why in str(refused.value)
    assert await _cards(rig) == [] and rig.posted == [], "nobody is asked"
    assert rig.ran == [] and await _saved(rig) == ("workspace", 1), "and nothing changed"


@pytest.mark.parametrize(
    ("started_by", "attended"), [("timer", True), ("watch_fired", False), ("routine", False)]
)
async def test_a_turn_no_person_started_learns_nothing_of_a_closed_page(
    rig: Rig, started_by: str, attended: bool
) -> None:
    """A page closed to its person and a name no page has get the same answer."""
    async with rig.sessions.begin() as session:
        owner = await make_account(session, tenant=await get_tenant(session, rig.tenant_id))
    rig = await _on(rig, "discord", started_by=started_by, attended=attended)
    await _tie_agent(rig)
    await _put_page(replace(rig, account_id=owner.id), access="people")
    _attach(rig, host_call_gate="on")
    said: list[str] = []
    for slug in ("page", "missing"):
        with pytest.raises(ToolError) as refused:
            await _call(
                rig, rig.identity(), "artifact_publish", {**_publish(rig, "public"), "slug": slug}
            )
        said.append(str(refused.value))

    assert said[0] == said[1] and "Only a person in this conversation" in said[0], said
    assert await _cards(rig) == [] and rig.posted == []


@pytest.mark.parametrize("platform", ["discord", "slack", "teams", "web"])
async def test_the_turn_a_press_wakes_publishes_nothing_more(rig: Rig, platform: str) -> None:
    """Not even a team page, which asks for no card: only the approved call is the person's."""
    rig = await _on(rig, platform, started_by="confirmed_call")
    await _tie_agent(rig)
    await _put_page(rig)
    _attach(rig, host_call_gate="on")
    more = _publish(rig, "workspace", upload=await _upload(rig, rig.identity()))

    with pytest.raises(ToolError, match="Only a person in this conversation"):
        await _call(rig, rig.identity(), "artifact_publish", more)

    assert await _saved(rig) == ("workspace", 1) and await _cards(rig) == []


@pytest.mark.parametrize("tool", ["artifact_source", "artifact_delete", "artifact_transfer"])
async def test_a_page_tool_a_rule_made_ask_runs_after_the_press(rig: Rig, tool: str) -> None:
    """The press is the person's own call, though the turn it wakes is not their message."""
    await _set_rule(rig, tool, "ask", None)
    async with rig.sessions.begin() as session:
        tenant = await get_tenant(session, rig.tenant_id)
        mate = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="discord", external_id="mate", tenant=tenant, account=mate
        )
    await _put_page(rig, editors=(mate.id,))
    _attach(rig, safety=_RULES_ON, host_call_gate="on")
    args = {"origin_context_id": str(rig.turn.id), **_PERSON_CALLS[tool]}
    await _call(rig, rig.identity(), tool, args)
    pressed = await _press(rig, await _card(rig))
    assert pressed is not None and pressed.approved

    told = await _wake(rig)

    assert (await _card(rig)).status == "applied", told
    page = await _page(rig)
    if tool == "artifact_delete":
        assert page is None
    else:
        owner = mate.id if tool == "artifact_transfer" else rig.account_id
        assert page is not None and page.owner_account_id == owner


@pytest.mark.parametrize("started_by", ["chat", "confirmed_call"])
@pytest.mark.parametrize("tool", [name for name in _PERSON_CALLS if "artifact" not in name])
async def test_the_web_app_shares_no_keys_or_notes_whoever_started_the_turn(
    rig: Rig, tool: str, started_by: str
) -> None:
    """These tools work from a turn in the chat app alone, so the web's turn after a press
    loses nothing there: the person's own message is refused in the same words."""
    async with rig.sessions.begin() as session:
        await _bind_repo(session, rig)
    rig = await _on(rig, "web", started_by=started_by)
    _attach(rig, host_call_gate="on", secret_sharing="on")
    args = {"origin_context_id": str(rig.turn.id), **_PERSON_CALLS[tool]}

    with pytest.raises(ToolError, match="This reply's origin is unavailable"):
        await _call(rig, rig.identity(), tool, args)


@pytest.mark.parametrize("tool", [name for name in _PERSON_CALLS if "artifact" not in name])
async def test_a_key_or_a_note_a_rule_made_ask_runs_after_the_press(rig: Rig, tool: str) -> None:
    """The press alone makes it the person's own call: the same call in the same later turn,
    with no card behind it, is refused."""
    await _set_rule(rig, tool, "ask", None)
    async with rig.sessions.begin() as session:
        await put_agent_file(
            session, tenant_id=rig.tenant_id, agent_id=rig.agent_id, key="K", content="s3cret",
            set_by_account_id=rig.account_id,
        )  # fmt: skip
        await _bind_repo(session, rig)
        if tool in {"repo_memory_view", "repo_memory_delete"}:
            note = new_entry(
                tenant_id=rig.tenant_id, repo_id=_REPO, repo_name="acme/site",
                account_id=rig.account_id, title="Note", body="stored", kind="reference",
                scope="repo",
            )  # fmt: skip
            await save_entry(session, entry=note)
    _attach(rig, safety=_RULES_ON, host_call_gate="on", secret_sharing="on")
    args = {"origin_context_id": str(rig.turn.id), **_PERSON_CALLS[tool]}
    await _call(rig, rig.identity(), tool, args)
    assert len(rig.posted) == 1, "the card, and nothing else yet"
    card = await _card(rig)
    pressed = await _press(rig, card)
    assert pressed is not None and pressed.approved

    told = await _wake(rig)

    assert (await _card(rig)).status == "applied", told
    async with rig.sessions() as session:
        notes = await list_entries(
            session, tenant_id=rig.tenant_id, repo_id=_REPO, account_id=rig.account_id
        )
    if tool == "share_secret_with":
        ((_, place, sent),) = rig.posted[1:]
        assert place == f"9{_USER}" and "Reveal" in sent, "the key's card, in the person's DM"
        assert "s3cret" not in sent + told
    elif tool == "repo_memory_view":
        assert "stored" in told
    else:
        assert [n.name for n in notes] == (["note"] if tool == "repo_memory_save" else []), told

    # The same words in the woken turn, without the card: refused, and nobody is asked.
    late = await _turn(rig.sessions, rig.tenant_id, rig.account_id, started_by="confirmed_call")
    again = replace(rig, turn=late)
    with pytest.raises(ToolError, match="Only a person in this conversation"):
        await _call(again, again.identity(), tool, args | {"origin_context_id": str(late.id)})
    assert len(await _cards(rig)) == 1


@pytest.mark.parametrize(
    ("tool", "args"),
    [
        (
            "artifact_publish",
            {"slug": "page", "access": "public", "origin_context_id": "x", **_NEW},
        ),
        ("delete_allowance", {"allowance_id": "a1"}),
    ],
)
async def test_the_card_switch_is_read_where_the_turn_runs(
    rig: Rig, tool: str, args: dict[str, Any]
) -> None:
    """A web chat's card follows the web's switch, as the press on it does, whatever platform
    the workspace is on: one with no chat app has no switch of its own."""
    await _tie_agent(rig)
    rig.turn = await _web_turn(rig, rig.account_id, uuid.uuid4())
    _attach(rig, host_call_gate="on")
    web = rig.identity(platform="cli")
    assert await _call(rig, web, tool, args) == host_calls.waiting_text("the person who asked")
    assert (await _card(rig)).platform == "web"
    assert rig.ran == []


async def test_dispatch_refuses_a_gated_tool_when_no_gate_is_attached(rig: Rig) -> None:
    """A partial server with no gate refuses as before and never runs the tool."""
    with pytest.raises(ToolError, match="needs a confirmation card"):
        await _call(rig, rig.identity(), "delete_allowance", _ARGS)

    assert rig.ran == [], "the tool does not run"


async def test_dispatch_runs_an_ungated_tool_through_the_proxy(rig: Rig) -> None:
    """Only gated tools wait for a card; reads run."""
    _attach(rig)

    await _call(rig, rig.identity(), "list_agents", {}, proxy=True)

    assert [name for name, _, _ in rig.ran] == ["list_agents"], "the read ran"
    assert await _cards(rig) == [], "a read records no card"


async def test_a_thread_model_pick_runs_and_only_its_move_cards(rig: Rig) -> None:
    """A pick or a move's preview runs at once; the move's confirming call waits on the card."""
    _attach(rig)

    await _call(rig, rig.identity(), "set_thread_model", {"model": "openai:gpt-5"})
    assert [name for name, _, _ in rig.ran] == ["set_thread_model"], "the pick ran"
    assert await _cards(rig) == [], "a pick records no card"

    await _call(rig, rig.identity(), "set_thread_model", {"model": "openai:gpt-5", "revision": 0})
    assert len(rig.ran) == 1, "the move waits for the card"
    assert (await _card(rig)).tool_name == "set_thread_model", "the move is carded"


async def test_a_thread_model_pick_is_refused_with_the_gate_off(rig: Rig) -> None:
    """With the gate off a move can't be carded, so the tool is refused, as each gated tool."""
    _attach(rig, host_call_gate="off")

    with pytest.raises(ToolError, match=host_calls.REFUSED_TEXT):
        await _call(rig, rig.identity(), "set_thread_model", {"model": "openai:gpt-5"})

    assert rig.ran == [] and await _cards(rig) == [], "nothing runs or cards with the gate off"


# --- the one-shot credential runs only its own call --------------------------------


async def test_confirmed_credential_runs_its_call_once_and_is_revoked(rig: Rig) -> None:
    """The consumed call runs under its own card, finishes applied and spends the token."""
    card_id = await _approved(rig)
    identity = await _credential(rig, card_id)

    text = await _call(rig, identity, "delete_allowance", _ARGS)

    card = await _card(rig)
    assert text == "delete_allowance done", f"the tool's own result: {text}"
    assert rig.ran == [("delete_allowance", _ARGS, card_id)], "ran once, as the approved card"
    assert card.status == "applied", f"finished applied: {card.status}"
    assert await _revoked(rig, identity), "the credential is revoked after its call"
    with pytest.raises(ToolError, match=MISMATCH_TEXT):
        await _call(rig, identity, "delete_allowance", _ARGS)
    assert len(rig.ran) == 1, "a second use of the credential runs nothing"


@pytest.mark.parametrize(
    "denied", [f"{DAIMON_SERVER_NAME}/delete_allowance", DAIMON_SERVER_NAME], ids=["tool", "server"]
)
@pytest.mark.parametrize("enabled", [True, False], ids=["safety_on", "safety_off"])
async def test_an_approved_card_does_not_run_after_the_operator_denied_the_tool(
    rig: Rig, denied: str, enabled: bool
) -> None:
    """The approval does not outlive the operator's deny list: nothing runs, the card
    closes saying so, and a new ask is refused instead of carded."""
    card_id = await _approved(rig)
    settings = _settings()
    settings.tool_safety = ToolSafetyPolicy(enabled=enabled, denied=(denied,))
    runtime = SimpleNamespace(session_factory=rig.sessions, settings=settings)
    rig.middleware.attach_host_call_gate(HostCallGate(runtime, public_url=_URL))  # pyright: ignore[reportArgumentType]
    identity = await _credential(rig, card_id)
    refusal = 'an admin does not allow "Remove a spending allowance"'

    with pytest.raises(ToolError, match=refusal):
        await _call(rig, identity, "delete_allowance", _ARGS)

    card = await _card(rig)
    assert rig.ran == [], "nothing ran"
    assert (card.status, card.outcome) == ("failed", host_calls.TURNED_OFF_TEXT)
    assert await _revoked(rig, identity), "the credential is spent"
    with pytest.raises(ToolError, match=refusal):
        await _call(rig, rig.identity(), "delete_allowance", {"allowance_id": "a2"})
    assert len(await _cards(rig)) == 1, "a new ask under the deny is refused, not carded"


@pytest.mark.parametrize(
    ("name", "args"),
    [
        ("revoke_web_link", {"kind": "all"}),
        ("delete_allowance", {"allowance_id": "another"}),
    ],
    ids=["other_tool", "other_digest"],
)
async def test_confirmed_credential_refuses_any_other_call(
    rig: Rig, name: str, args: dict[str, Any]
) -> None:
    """A credential for one approved call cannot run another tool or other arguments."""
    card_id = await _approved(rig)
    identity = await _credential(rig, card_id)

    with pytest.raises(ToolError, match=MISMATCH_TEXT):
        await _call(rig, identity, name, args)

    assert rig.ran == [], "nothing ran"
    assert (await _card(rig)).status == "approved", "the approved call is still waiting"


async def test_confirmed_credential_marks_the_card_failed_when_the_tool_fails(rig: Rig) -> None:
    """A tool's own refusal is recorded on the card and still reaches the caller."""
    card_id = await _approved(rig)
    identity = await _credential(rig, card_id)
    rig.failure.append(ToolError("The allowance is already gone."))

    with pytest.raises(ToolError, match="already gone"):
        await _call(rig, identity, "delete_allowance", _ARGS)

    card = await _card(rig)
    assert card.status == "failed", f"failed card: {card.status}"
    assert card.outcome is not None and "already gone" in card.outcome, f"outcome: {card.outcome}"
    assert await _revoked(rig, identity), "a failed call spends its credential too"


async def test_confirmed_credential_marks_the_card_failed_when_the_tool_raises(rig: Rig) -> None:
    """An unexpected error is recorded too, and the call is never retried."""
    card_id = await _approved(rig)
    identity = await _credential(rig, card_id)
    rig.failure.append(RuntimeError("boom"))

    with pytest.raises(ToolError, match="boom"):
        await _call(rig, identity, "delete_allowance", _ARGS)

    card = await _card(rig)
    assert card.status == "failed", f"failed card: {card.status}"
    assert card.outcome is not None and "boom" in card.outcome, f"outcome: {card.outcome}"
    with pytest.raises(ToolError, match=MISMATCH_TEXT):
        await _call(rig, identity, "delete_allowance", _ARGS)
    assert len(rig.ran) == 1, "a failed call is not run again"


# --- a wake turn runs its approved calls end to end --------------------------------


def _runner(
    rig: Rig,
    *,
    call_tool: host_calls.CallTool,
    thread_id: str = _THREAD,
    platform: str | None = None,
) -> ConfirmedCallRunner:
    return ConfirmedCallRunner(
        sessionmaker=rig.sessions,
        secret=_SECRET.encode(),
        tenant_id=rig.tenant_id,
        platform=platform or rig.platform,
        thread_id=thread_id,
        executing_agent_id=rig.agent_id,
        call_tool=call_tool,
        clock=lambda: dt.datetime.now(dt.UTC),
    )


def _through_server(rig: Rig, jtis: list[uuid.UUID]) -> host_calls.CallTool:
    """The runner's transport, with the token's claims read as the identity edge would."""

    async def call(token: str, name: str, args: Mapping[str, object]) -> object:
        claims = pyjwt.decode(token, _SECRET, algorithms=["HS256"], options={"verify_exp": False})
        jti = uuid.UUID(claims["jti"])
        jtis.append(jti)
        identity = rig.identity(
            confirmed_call_id=uuid.UUID(claims["confirmed_call"]),
            chat_agent_id=uuid.UUID(claims["chat_agent_id"]),
            chat_session_id=claims["chat_session_id"],
            token_jti=jti,
            no_confirmation_surface=False,
        )
        async with Client(rig.server(identity)) as client:
            return await client.call_tool(name, dict(args))

    return call


@contextmanager
def _in_turn(origin_id: uuid.UUID | None) -> Iterator[None]:
    token = current_execution_origin_id.set(origin_id)
    try:
        yield
    finally:
        current_execution_origin_id.reset(token)


async def _origin_id(rig: Rig) -> uuid.UUID:
    async with rig.sessions() as session:
        row = await get_session_origin(
            session,
            tenant_id=rig.tenant_id,
            account_id=rig.account_id,
            platform="discord",
            chat_session_id=rig.turn.grant,
            now=dt.datetime.now(dt.UTC),
        )
    assert row is not None, "the turn's origin exists"
    return row.id


async def _token_revoked(rig: Rig, jti: uuid.UUID) -> bool:
    async with rig.sessions() as session:
        row = await get_mcp_token(session, jti=jti)
    return row is not None and row.revoked_at is not None


async def test_run_confirmed_calls_runs_the_approved_call_once_and_applies_it(rig: Rig) -> None:
    """Approved record, minted credential, one execution, revoked credential, applied record."""
    card_id = await _approved(rig)
    jtis: list[uuid.UUID] = []
    prefix = confirmed_call_prefix(_runner(rig, call_tool=_through_server(rig, jtis)))

    with _in_turn(await _origin_id(rig)):
        first = await prefix()
        again = await prefix()

    card = await _card(rig)
    assert rig.ran == [("delete_allowance", _ARGS, card_id)], "the call executed exactly once"
    assert card.status == "applied", f"record applied: {card.status}"
    assert "delete_allowance done" in first, f"the result reaches the turn: {first}"
    assert again == first, "a recovered send resends the same text and runs nothing"
    assert len(jtis) == 1 and await _token_revoked(rig, jtis[0]), "the credential is revoked"


async def test_run_confirmed_calls_marks_the_call_failed_when_the_tool_fails(rig: Rig) -> None:
    """The tool's refusal ends on the card, and the turn is told it failed."""
    await _approved(rig)
    rig.failure.append(ToolError("The allowance is already gone."))
    jtis: list[uuid.UUID] = []

    with _in_turn(await _origin_id(rig)):
        text = await run_confirmed_calls(_runner(rig, call_tool=_through_server(rig, jtis)))

    card = await _card(rig)
    assert card.status == "failed", f"record failed: {card.status}"
    assert "already gone" in text, f"the turn hears why: {text}"
    assert await _token_revoked(rig, jtis[0]), "the credential is revoked after a failure"


async def test_run_confirmed_calls_says_not_run_when_the_call_never_reaches_the_server(
    rig: Rig,
) -> None:
    """A transport failure never executed anything: failed, didn't run, credential spent."""
    await _approved(rig)
    jtis: list[uuid.UUID] = []

    async def broken(token: str, name: str, args: Mapping[str, object]) -> object:
        jtis.append(
            uuid.UUID(
                pyjwt.decode(token, _SECRET, algorithms=["HS256"], options={"verify_exp": False})[
                    "jti"
                ]
            )
        )
        raise ConnectionError("no route")

    with _in_turn(await _origin_id(rig)):
        await run_confirmed_calls(_runner(rig, call_tool=broken))

    card = await _card(rig)
    assert card.status == "failed", f"record failed: {card.status}"
    assert card.outcome == host_calls.NOT_RUN_TEXT, f"says it didn't run: {card.outcome}"
    assert rig.ran == [], "nothing executed"
    assert await _token_revoked(rig, jtis[0]), "the unused credential is revoked"


async def test_a_confirmed_call_carries_its_turns_flags(rig: Rig) -> None:
    """The one-shot credential is as sealed and Slack-bound as the wake turn running it,
    with its built-ins and workflow step."""
    await _approved(rig)
    seen: list[dict[str, Any]] = []
    slack = uuid.uuid4()

    async def capture(token: str, name: str, args: Mapping[str, object]) -> object:
        seen.append(
            pyjwt.decode(token, _SECRET, algorithms=["HS256"], options={"verify_exp": False})
        )
        raise ConnectionError("captured only")

    flags = ExecutionFlags(
        slack_turn_context_id=slack, seal_ids=frozenset({"seal-1"}), host_builtins=True
    )
    step = WorkflowExecution(uuid.uuid4(), uuid.uuid4())
    token = current_intake_execution.set(step)
    try:
        with execution_origin(await _origin_id(rig), flags):
            await run_confirmed_calls(_runner(rig, call_tool=capture))
    finally:
        current_intake_execution.reset(token)

    [claims] = seen
    assert claims.get(SEAL_CLAIM) == ["seal-1"], f"the turn's seal travels: {claims}"
    assert claims.get("slack_turn_context_id") == str(slack), f"and its Slack context: {claims}"
    assert claims.get(HOST_BUILTINS_CLAIM) is True, f"and its built-ins: {claims}"
    assert claims.get("workflow_run_id") == str(step.run_id), f"and its step: {claims}"
    assert claims.get("execution_id") == str(step.execution_id), claims


async def test_run_confirmed_calls_fails_closed_outside_a_live_turn(rig: Rig) -> None:
    """With no turn origin there is no person or credential: nothing runs or is spent."""
    await _approved(rig)
    jtis: list[uuid.UUID] = []

    with _in_turn(None):
        text = await run_confirmed_calls(_runner(rig, call_tool=_through_server(rig, jtis)))

    card = await _card(rig)
    assert card.status == "approved", f"left for its own wake or the sweep: {card.status}"
    assert text == "" and rig.ran == [] and jtis == [], "no credential was minted, nothing ran"
