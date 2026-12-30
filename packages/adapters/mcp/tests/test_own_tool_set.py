"""Each caller has one set of Daimon's own tools: the reshaped ones or the older ones.

The composition tests build a server the way `server.py` does (the search collapse, then
the identity middleware's per-request rules), so listing, search, pinning and calls,
direct and through `call_tool`, all go through FastMCP's own visibility. The wiring tests
go through the real app and a minted chat credential.
"""

from __future__ import annotations

import ast
import datetime as dt
import uuid
from pathlib import Path
from typing import Any

import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.auth.verifier import SCOPES_CLAIM, TOKEN_KIND_CLAIM
from daimon.adapters.mcp.middleware.mcp_identity import IdentityMiddleware
from daimon.adapters.mcp.middleware.own_tool_set import narrow_to_own_tool_set, own_tool_set_refusal
from daimon.adapters.mcp.search_transform import AgentChatAwareBM25SearchTransform
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.config import AnthropicSettings, DatabaseSettings, McpSettings, Settings
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_chat_mcp_token
from daimon.core.mcp_hold import HOLD_CLAIM, hold_claim
from daimon.core.operator_tokens import scope_tag
from daimon.core.own_tools import NEW_OWN_TOOLS, REPLACED_OWN_TOOLS, has_new_own_tools
from daimon.core.session_snapshot import session_tools
from daimon.core.stores.agent_daimon_tools import record_enabled_daimon_tools
from daimon.core.stores.domain import Role
from daimon.core.stores.security_audit import SecurityAuditEntry
from daimon.core.tool_safety import DAIMON_SERVER_NAME, OPEN_TOOL_SAFETY
from daimon.core.turn_hold import TurnHold
from daimon.testing.asgi import mcp_session
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma import no_agents
from daimon.testing.ma_models import ma_agent
from daimon.testing.mcp_server import MCPTestServer
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.auth import AccessToken
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.server.transforms.search.base import serialize_tools_for_output_markdown
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import auth_identity, production_identity_middleware

_OLD = ["send_message", "create_thread", "list_routines"]
_NEW = ["post", "schedules", "delete_post"]
_NEITHER = "list_agents"


class _Identity(Middleware):
    """Stands in for `IdentityMiddleware`: the identity, the call refusal, then the hide."""

    def __init__(self, identity: AuthIdentity) -> None:
        self._identity = identity

    async def on_request(self, context: MiddlewareContext, call_next: CallNext) -> object:
        ctx = context.fastmcp_context
        assert ctx is not None
        await ctx.set_state("auth", self._identity, serializable=False)
        if context.method == "tools/call":
            refusal = own_tool_set_refusal(self._identity, str(context.message.name))
            if refusal is not None:
                raise ToolError(refusal[0])
        await narrow_to_own_tool_set(ctx, self._identity)
        return await call_next(context)


def _server(identity: AuthIdentity) -> FastMCP:
    mcp = MCPTestServer("test")
    mcp.calls = []  # pyright: ignore[reportAttributeAccessIssue]

    def register(name: str) -> None:
        def tool() -> str:
            mcp.calls.append(name)  # pyright: ignore[reportAttributeAccessIssue]
            return name

        mcp.tool(tool, name=name, description=f"{name.replace('_', ' ')} tool")

    for name in [
        *_OLD,
        *_NEW,
        _NEITHER,
        "report_routine_problem",
        "read_window",
        "artifact_db_query",
    ]:
        register(name)
    # `delete_post` waits for a card, so the search collapse pins it like an approval tool.
    mcp.add_transform(
        AgentChatAwareBM25SearchTransform(
            max_results=20,
            always_visible=["delete_post"],
            search_result_serializer=serialize_tools_for_output_markdown,
        )
    )
    mcp.add_middleware(_Identity(identity))
    return mcp


def _agent(daimon_tools: frozenset[str] | None, **fields: object) -> AuthIdentity:
    return auth_identity(
        uuid.uuid4(),
        uuid.uuid4(),
        role=Role.USER,
        chat_agent_id=uuid.uuid4(),
        daimon_tools=daimon_tools,
        new_own_tools=has_new_own_tools(daimon_tools),
        **fields,
    )


_NEW_SET = frozenset({*_NEW, "search_tools", "call_tool"})


async def _seen(identity: AuthIdentity) -> tuple[set[str], set[str]]:
    """What `identity` is listed, and what `search_tools` finds for it."""
    async with Client(_server(identity)) as client:
        listed = {tool.name for tool in await client.list_tools()}
        found = set[str]()
        if "search_tools" in listed:
            result = await client.call_tool("search_tools", {"query": "tool"})
            text = " ".join(getattr(item, "text", "") for item in result.content)
            found = {line[4:].strip() for line in text.splitlines() if line.startswith("### ")}
    return listed, found


async def test_the_new_set_neither_lists_nor_finds_a_replaced_tool() -> None:
    listed, found = await _seen(_agent(_NEW_SET))
    assert listed == _NEW_SET
    assert not found & set(_OLD), "search finds no replaced tool"
    assert {"post", "schedules", _NEITHER} <= found


async def test_the_old_set_neither_lists_nor_finds_a_new_tool_and_pins_none() -> None:
    listed, found = await _seen(_agent(None))
    assert listed == {"search_tools", "call_tool"}, "a waiting new tool is not pinned either"
    assert found == {*_OLD, _NEITHER, "report_routine_problem", "artifact_db_query"}


async def test_a_list_naming_both_sets_gets_the_new_one() -> None:
    listed, _ = await _seen(_agent(_NEW_SET | {"send_message"}))
    assert listed == _NEW_SET


@pytest.mark.parametrize(
    ("daimon_tools", "name", "refusal"),
    [
        (_NEW_SET, "send_message", "call post instead"),
        (_NEW_SET, "list_routines", "call schedules instead"),
        (None, "post", "Unknown tool: 'post'"),
        (None, "delete_post", "Unknown tool: 'delete_post'"),
    ],
)
@pytest.mark.parametrize("proxied", [False, True])
async def test_a_call_to_the_other_set_is_refused_directly_and_through_call_tool(
    daimon_tools: frozenset[str] | None, name: str, refusal: str, proxied: bool
) -> None:
    mcp = _server(_agent(daimon_tools))
    async with Client(mcp) as client:
        with pytest.raises(ToolError, match=refusal):
            if proxied:
                await client.call_tool("call_tool", {"name": name, "arguments": {}})
            else:
                await client.call_tool(name, {})
        await client.call_tool("call_tool", {"name": _NEITHER, "arguments": {}})
    assert mcp.calls == [_NEITHER], "a refused call never reaches its tool"  # pyright: ignore[reportAttributeAccessIssue]


async def test_the_new_set_is_shown_report_routine_problem_only_inside_a_routine_run() -> None:
    run = _agent(_NEW_SET, routine_id=uuid.uuid4(), execution_id=uuid.uuid4())
    _, found_in_run = await _seen(run)
    _, found_outside = await _seen(_agent(_NEW_SET))
    _, found_by_old_set = await _seen(_agent(None))
    assert "report_routine_problem" in found_in_run
    assert "report_routine_problem" not in found_outside
    assert "report_routine_problem" in found_by_old_set, "the older set keeps it, as today"
    with pytest.raises(ToolError, match="Only a running routine"):
        async with Client(_server(_agent(_NEW_SET))) as client:
            await client.call_tool("report_routine_problem", {})


def _run() -> dict[str, object]:
    return {"routine_id": uuid.uuid4(), "execution_id": uuid.uuid4()}


def _step(**fields: object) -> dict[str, object]:
    return {"workflow_run_id": uuid.uuid4(), "execution_id": uuid.uuid4(), **fields}


_NO_WINDOW = "Only a scheduled routine or a workflow's Action step"
_KEPT_IN = "This routine is kept to the room it posts in"

#: Who calls, and what `read_window` says to them: None is a caller that may read one.
_WINDOW_CALLERS: dict[str, tuple[dict[str, object], str | None]] = {
    "routine run": (_run(), None),
    "Action step": (_step(action_step=True), None),
    "chat": ({}, _NO_WINDOW),
    "other workflow step": (_step(), _NO_WINDOW),
    "a run and a step at once": ({**_run(), "workflow_run_id": uuid.uuid4()}, _NO_WINDOW),
    "held run": ({**_run(), "hold": TurnHold("discord", "c", client=False)}, _KEPT_IN),
    "outsider's run": ({**_run(), "foreign_home_id": "T-OTHER"}, _KEPT_IN),
}


@pytest.mark.parametrize("caller", _WINDOW_CALLERS)
@pytest.mark.parametrize(
    "daimon_tools",
    [_NEW_SET, frozenset({"post", "read_channel"}), None, _NEW_SET | {"read_window"}],
    ids=["new set", "new set without search", "older set", "a list naming it"],
)
async def test_only_a_routine_run_or_an_action_step_lists_finds_or_calls_read_window(
    caller: str, daimon_tools: frozenset[str] | None
) -> None:
    fields, refusal = _WINDOW_CALLERS[caller]
    identity = _agent(daimon_tools, **fields)
    listed, found = await _seen(identity)
    assert ("read_window" in listed) is (refusal is None), "listed by name, search or not"
    # An Action step lists no search; every other caller that may read one finds it too.
    searches = "search_tools" in listed
    assert ("read_window" in found) is (refusal is None and searches)
    mcp = _server(identity)
    async with Client(mcp) as client:
        for name, arguments in (
            ("read_window", {}),
            ("call_tool", {"name": "read_window", "arguments": {}}),
        ):
            if refusal is None:
                await client.call_tool(name, arguments)
            else:
                with pytest.raises(ToolError, match=refusal):
                    await client.call_tool(name, arguments)
    ran = ["read_window"] * 2 if refusal is None else []
    assert mcp.calls == ran, "a refused call never reaches the tool"  # pyright: ignore[reportAttributeAccessIssue]


@pytest.mark.parametrize("daimon_tools", [frozenset[str](), frozenset({"post"})])
async def test_a_run_whose_agents_list_reads_no_room_is_listed_no_read_window(
    daimon_tools: frozenset[str],
) -> None:
    listed, found = await _seen(_agent(daimon_tools, **_run()))
    assert (listed, found) == (daimon_tools, set()), "as its session shows it none"


async def test_an_actions_page_tools_stay_a_chats() -> None:
    listed, found = await _seen(_agent(None))
    assert "artifact_db_query" in listed | found


def test_every_replaced_name_is_a_registered_tool() -> None:
    tools = Path(__file__).resolve().parents[1] / "daimon" / "adapters" / "mcp" / "tools"
    registered: set[str] = set()
    for path in tools.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.AsyncFunctionDef) and any(
                "tool" in ast.unparse(d) and "mcp" in ast.unparse(d) for d in node.decorator_list
            ):
                registered.add(node.name)
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "tool"
                and node.args
                and isinstance(node.args[0], ast.Name)
            ):
                registered.add(node.args[0].id)
    assert registered >= REPLACED_OWN_TOOLS, sorted(REPLACED_OWN_TOOLS - registered)
    assert not NEW_OWN_TOOLS & REPLACED_OWN_TOOLS


_SECRET = b"a" * 32
_SETTINGS = Settings(
    database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
    anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
    mcp=McpSettings(
        legacy_token_cutoff=dt.datetime.now(dt.UTC) + dt.timedelta(hours=1),
        allow_legacy_tokens=True,
        jwt_secret=SecretStr(_SECRET.decode()),
        public_url=HttpUrl("https://x/mcp"),
    ),
)


async def _chat_token(
    sessionmaker: async_sessionmaker[AsyncSession], enabled: list[str] | None
) -> str:
    async with sessionmaker() as s, s.begin():
        tenant = await make_tenant(s, platform="slack", workspace_id=f"T-{uuid.uuid4().hex[:8]}")
        account = await make_account(s, tenant=tenant)
        await make_platform_principal(
            s, platform="slack", external_id="U-SYN", tenant=tenant, account=account
        )
        agent_id = uuid.uuid4()
        token, _, _ = await mint_chat_mcp_token(
            s, account_id=account.id, agent_id=agent_id, secret=_SECRET, now=dt.datetime.now(dt.UTC)
        )
    if enabled is not None:
        # Recorded as a session build records it: the toolset off by default, naming these.
        toolset = {
            "type": "mcp_toolset",
            "mcp_server_name": DAIMON_SERVER_NAME,
            "default_config": {"enabled": False},
            "configs": [{"name": name, "enabled": True} for name in enabled],
        }
        await record_enabled_daimon_tools(
            sessionmaker, tenant_id=tenant.id, agent_id=agent_id, tools=[toolset]
        )
    return token


@pytest.mark.parametrize(
    ("enabled", "name", "refusal"),
    [
        (["post", "search_tools", "call_tool"], "send_message", "call post instead"),
        (None, "post", "Unknown tool: 'post'"),
    ],
)
@pytest.mark.parametrize("proxied", [False, True])
async def test_the_identity_middleware_refuses_the_other_set(
    sessionmaker: async_sessionmaker[AsyncSession],
    enabled: list[str] | None,
    name: str,
    refusal: str,
    proxied: bool,
) -> None:
    token = await _chat_token(sessionmaker, enabled)
    app = create_mcp_app(settings=_SETTINGS, sessionmaker=sessionmaker, anthropic=no_agents())
    params = (
        {"name": "call_tool", "arguments": {"name": name, "arguments": {}}}
        if proxied
        else {"name": name, "arguments": {}}
    )
    result = await mcp_session(app, token=token, method="tools/call", params=params)
    assert refusal in str(result), result


_PUBLIC = "https://mcp.example.com/mcp"
_ASK, _ALLOW = {"type": "always_ask"}, {"type": "always_allow"}


class _Session:
    """The tools a session was built with: what Managed Agents lets it call, and pauses on."""

    def __init__(self, tools: list[dict[str, Any]]) -> None:
        [self._daimon] = [t for t in tools if t.get("mcp_server_name") == DAIMON_SERVER_NAME]

    def policy(self, name: str) -> tuple[bool, dict[str, str]]:
        """Whether the session may call `name`, and its permission policy there."""
        default = self._daimon.get("default_config") or {}
        config = next((c for c in self._daimon.get("configs") or [] if c["name"] == name), {})
        return (
            config.get("enabled", default.get("enabled", True)),
            config.get("permission_policy") or default.get("permission_policy") or _ALLOW,
        )


class _Agent:
    """One agent of a real tenant, served by the real identity middleware.

    Its sessions are built by the real session builder and all carry the same chat
    credential's agent, so the server tells them apart only by the names they call:
    a session built before a toolset change still calls the names its frozen list has.
    """

    def __init__(
        self, sessionmaker: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID
    ) -> None:
        self.sessionmaker = sessionmaker
        self.tenant_id = tenant_id
        self.agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="agent-a")
        self.ran: list[str] = []
        self.denials: list[str] = []
        self.audit: list[tuple[str, str, str]] = []
        self.monkeypatch: pytest.MonkeyPatch
        self.sub = str(uuid.uuid4())

    async def build_session(self, version: int, *names: str) -> _Session:
        """A session built from `version` of the agent, as `create_session` builds it:
        its daimon toolset off by default with `names`, or on when there are none; it
        asks before publishing and on the reach card."""
        definition = ma_agent(
            id="agent-a",
            tools=[
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": DAIMON_SERVER_NAME,
                    "default_config": {"enabled": not names, "permission_policy": _ALLOW},
                    "configs": [
                        {"name": name, "enabled": True, "permission_policy": _ALLOW}
                        for name in names
                    ],
                }
            ],
            mcp_servers=[{"name": DAIMON_SERVER_NAME, "type": "url", "url": _PUBLIC}],
        )
        tools = [
            tool.model_dump(mode="json")
            for tool in session_tools(
                definition,
                frozenset(),
                tool_safety=OPEN_TOOL_SAFETY,
                public_url=_PUBLIC,
                asks_before_publishing=True,
                confirmed_tools=frozenset({"approve_reach"}),
            )
        ]
        await record_enabled_daimon_tools(
            self.sessionmaker,
            tenant_id=self.tenant_id,
            agent_id=self.agent_id,
            tools=tools,
            agent_version=version,
        )
        return _Session(tools)

    def app(self) -> FastMCP:
        mcp = MCPTestServer(name="test")
        mcp.add_middleware(production_identity_middleware(self.sessionmaker))
        # Tagged so an agent key's and an operator's narrowed views still hold them.
        tags = {"agent-chat", scope_tag("tenant:read")}
        for name in (
            "publish_report",
            "publish",
            "approve_reach",
            "send_message",
            "post",
            _NEITHER,
        ):

            async def tool(name: str = name) -> str:
                self.ran.append(name)
                return name

            mcp.tool(tool, name=name, tags=tags)
        mcp.add_transform(
            AgentChatAwareBM25SearchTransform(
                max_results=5, search_result_serializer=serialize_tools_for_output_markdown
            )
        )
        return mcp

    async def listed(self) -> set[str]:
        async with Client(self.app()) as client:
            return {tool.name for tool in await client.list_tools()}

    async def found(self, query: str = "publish post send message report") -> set[str]:
        """What `search_tools` finds, through the real middleware and transform."""
        async with Client(self.app()) as client:
            result = await client.call_tool("search_tools", {"query": query})
        text = " ".join(getattr(item, "text", "") for item in result.content)
        return {line[4:].strip() for line in text.splitlines() if line.startswith("### ")}

    def use(self, **claims: object) -> None:
        """Calls from now on carry a credential with these claims, on this tenant."""
        claims = {"sub": self.sub, "role": "user", "tenant_id": str(self.tenant_id), **claims}
        token = AccessToken(token="t", client_id="c", scopes=[], claims=claims)
        self.monkeypatch.setattr(
            "daimon.adapters.mcp.middleware.mcp_identity.get_access_token", lambda: token
        )

    async def call(self, name: str, *, proxied: bool = False) -> str:
        async with Client(self.app()) as client:
            if proxied:
                result = await client.call_tool("call_tool", {"name": name, "arguments": {}})
            else:
                result = await client.call_tool(name, {})
        return str(result.data)


@pytest.fixture
async def agent(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> _Agent:
    async with sessionmaker() as session, session.begin():
        tenant_id = (await make_tenant(session)).id
    agent = _Agent(sessionmaker, tenant_id)
    agent.monkeypatch = monkeypatch
    agent.use(chat_agent_id=str(agent.agent_id))
    original = IdentityMiddleware._queue_audit  # pyright: ignore[reportPrivateUsage]

    def spy(self: IdentityMiddleware, event: SecurityAuditEntry) -> None:
        agent.audit.append((event.tool_name, event.outcome, event.reason))
        if event.outcome == "denied":
            agent.denials.append(event.reason)
        original(self, event)

    monkeypatch.setattr(IdentityMiddleware, "_queue_audit", spy)
    return agent


async def _refused(agent: _Agent, name: str, text: str, *, denial: str = "own_tool_set") -> None:
    """`name` is refused with `text`, directly and through `call_tool`, never runs, and
    each refusal is audited as `denial`: this filter's own, or an unknown tool's, as for
    any name the server does not have."""
    ran, denials = list(agent.ran), list(agent.denials)
    for proxied in (False, True):
        with pytest.raises(ToolError, match=text):
            await agent.call(name, proxied=proxied)
    assert agent.ran == ran
    assert agent.denials == [*denials, denial, denial]


async def _answer(
    agent: _Agent, name: str, *, proxied: bool
) -> tuple[str, list[tuple[str, str, str]]]:
    """The refusal `name` gets and the audit rows the call writes, `name` blanked out."""
    agent.audit.clear()
    with pytest.raises(ToolError) as refused:
        await agent.call(name, proxied=proxied)

    def blank(text: str) -> str:
        return text.replace(name, "<name>")

    return blank(str(refused.value)), [(blank(t), o, r) for t, o, r in agent.audit]


async def _answered_as_unknown(agent: _Agent, name: str) -> None:
    """`name` gets exactly what a made-up name gets, directly and through `call_tool`:
    the same text and the same audit rows. It never runs."""
    ran = list(agent.ran)
    for proxied in (False, True):
        assert await _answer(agent, name, proxied=proxied) == await _answer(
            agent, "no_such_tool", proxied=proxied
        )
    assert agent.ran == ran


async def test_a_hidden_approval_tool_through_call_tool_names_its_replacement(
    agent: _Agent,
) -> None:
    await agent.build_session(1, "publish", "search_tools", "call_tool")
    # The proxy refuses an approval tool by name before re-entering the middleware, so
    # the set filter must answer first, with the replacement and an audited denial.
    await _refused(agent, "publish_report", "call publish instead")


async def test_sessions_across_a_switch_and_a_rollback(agent: _Agent) -> None:
    """Each approval tool a session may call is listed under its own name with its
    approval policy, and runs when called; a stale session's call of the other set is
    refused and never runs. The card itself is Managed Agents'; this covers the session
    configuration Daimon builds and sends, and the server's answer to each call."""
    old = await agent.build_session(1)
    assert old.policy("publish_report") == (True, _ASK)
    assert old.policy("approve_reach") == (True, _ASK)
    assert {"publish_report", "approve_reach"} <= await agent.listed()
    assert await agent.call("publish_report") == "publish_report"

    # Switch: a session rebuilt from version 2 has the new set.
    new = await agent.build_session(2, "publish", "approve_reach", "search_tools", "call_tool")
    assert new.policy("approve_reach") == (True, _ASK), "a kept approval tool still asks"
    assert new.policy("publish_report")[0] is False, "the rebuilt session cannot call it"
    assert await agent.listed() == {"publish", "approve_reach", "search_tools", "call_tool"}
    assert await agent.call("approve_reach") == "approve_reach"
    assert await agent.call("publish") == "publish"
    # The session still on version 1 asks on the old name, and the server refuses it.
    assert old.policy("publish_report") == (True, _ASK)
    await _refused(agent, "publish_report", "call publish instead")
    # Its late rebuild from version 1 does not take the agent back.
    await agent.build_session(1)
    assert await agent.call("publish") == "publish"

    # Rollback: version 3 turns the default back on.
    rolled_back = await agent.build_session(3)
    assert rolled_back.policy("publish_report") == (True, _ASK)
    assert "publish_report" in await agent.listed()
    assert await agent.call("publish_report") == "publish_report"
    # The session still on version 2 cannot call the old name directly, and the server
    # refuses what its list does name.
    assert new.policy("publish_report")[0] is False
    # The older set is answered about a new tool as before the new tools existed.
    await _answered_as_unknown(agent, "publish")
    await agent.build_session(2, "publish", "approve_reach", "search_tools", "call_tool")
    assert await agent.call("publish_report") == "publish_report", "a late newer-list build"


_NEW_LIST = ("publish", "post", "approve_reach", "search_tools", "call_tool")


async def test_listing_and_search_through_the_real_middleware(agent: _Agent) -> None:
    await agent.build_session(1)
    assert not await agent.listed() & {"publish", "post"}
    assert not await agent.found() & {"publish", "post"}, "the older set never finds a new tool"
    await agent.build_session(2, *_NEW_LIST)
    assert await agent.listed() == set(_NEW_LIST)
    assert not await agent.found() & {"publish_report", "send_message"}, (
        "nor the new set an old one"
    )


@pytest.mark.parametrize("new_set", [False, True])
async def test_an_operator_token_follows_its_agents_set(agent: _Agent, new_set: bool) -> None:
    await agent.build_session(1, *_NEW_LIST) if new_set else await agent.build_session(1)
    agent.use(
        chat_agent_id=str(agent.agent_id),
        **{TOKEN_KIND_CLAIM: "operator", SCOPES_CLAIM: ["tenant:read"]},
    )
    hidden, shown = ("send_message", "post") if new_set else ("post", "send_message")
    listed = await agent.listed()
    assert hidden not in listed and shown in listed
    assert await agent.call(shown) == shown
    if new_set:
        await _refused(agent, "send_message", "call post instead")
    else:
        await _answered_as_unknown(agent, "post")


async def test_an_agent_key_follows_its_agents_set(agent: _Agent) -> None:
    await agent.build_session(1, *_NEW_LIST)
    agent.use(agent_id=str(agent.agent_id), **{TOKEN_KIND_CLAIM: "agent"})
    listed = await agent.listed()
    assert "post" in listed and "send_message" not in listed
    await _refused(agent, "send_message", "call post instead")


async def test_a_credential_naming_no_agent_has_the_older_set(agent: _Agent) -> None:
    await agent.build_session(1, *_NEW_LIST)
    agent.use()
    assert await agent.call("send_message") == "send_message"
    await _answered_as_unknown(agent, "post")


async def test_a_held_turn_of_the_new_set_posts_with_post_and_reaches_no_replaced_tool(
    agent: _Agent,
) -> None:
    await agent.build_session(1, *_NEW_LIST)
    hold = TurnHold(platform="slack", channel_id="C-SYN-1", client=True)
    agent.use(chat_agent_id=str(agent.agent_id), **{HOLD_CLAIM: hold_claim(hold)})
    # The held allowlist names `send_message`; the new set still hides it, and posts
    # with `post`, which the allowlist names too.
    listed = await agent.listed()
    assert "send_message" not in listed and "post" in listed
    assert await agent.call("post") == "post"
    await _refused(agent, "send_message", "call post instead")
