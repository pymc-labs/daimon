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

import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.own_tool_set import narrow_to_own_tool_set, own_tool_set_refusal
from daimon.adapters.mcp.search_transform import AgentChatAwareBM25SearchTransform
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core._models import AgentDaimonToolAllowlist
from daimon.core.config import AnthropicSettings, DatabaseSettings, McpSettings, Settings
from daimon.core.mcp_auth import mint_chat_mcp_token
from daimon.core.own_tools import NEW_OWN_TOOLS, REPLACED_OWN_TOOLS
from daimon.core.stores.domain import Role
from daimon.testing.asgi import mcp_session
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.server.transforms.search.base import serialize_tools_for_output_markdown
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import auth_identity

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
                raise ToolError(refusal)
        await narrow_to_own_tool_set(ctx, self._identity)
        return await call_next(context)


def _server(identity: AuthIdentity) -> FastMCP:
    mcp = FastMCP("test")
    mcp.calls = []  # pyright: ignore[reportAttributeAccessIssue]

    def register(name: str) -> None:
        def tool() -> str:
            mcp.calls.append(name)  # pyright: ignore[reportAttributeAccessIssue]
            return name

        mcp.tool(tool, name=name, description=f"{name.replace('_', ' ')} tool")

    for name in [*_OLD, *_NEW, _NEITHER, "report_routine_problem"]:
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
    assert found == {"post", "schedules", _NEITHER}, "search finds no replaced tool"


async def test_the_old_set_neither_lists_nor_finds_a_new_tool_and_pins_none() -> None:
    listed, found = await _seen(_agent(None))
    assert listed == {"search_tools", "call_tool"}, "a waiting new tool is not pinned either"
    assert found == {*_OLD, _NEITHER, "report_routine_problem"}


async def test_a_list_naming_both_sets_gets_the_new_one() -> None:
    listed, _ = await _seen(_agent(_NEW_SET | {"send_message"}))
    assert listed == _NEW_SET


@pytest.mark.parametrize(
    ("daimon_tools", "name", "refusal"),
    [
        (_NEW_SET, "send_message", "call post instead"),
        (_NEW_SET, "list_routines", "call schedules instead"),
        (None, "post", "post isn't available to this agent"),
        (None, "delete_post", "delete_post isn't available to this agent"),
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


def test_every_replaced_name_is_a_registered_tool() -> None:
    tools = Path(__file__).resolve().parents[1] / "daimon" / "adapters" / "mcp" / "tools"
    registered = {
        node.name
        for path in tools.rglob("*.py")
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.AsyncFunctionDef)
        and any("tool" in ast.unparse(d) and "mcp" in ast.unparse(d) for d in node.decorator_list)
    }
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
        if enabled is not None:
            s.add(
                AgentDaimonToolAllowlist(tenant_id=tenant.id, agent_id=agent_id, tool_names=enabled)
            )
        token, _, _ = await mint_chat_mcp_token(
            s, account_id=account.id, agent_id=agent_id, secret=_SECRET, now=dt.datetime.now(dt.UTC)
        )
    return token


@pytest.mark.parametrize(
    ("enabled", "name", "refusal"),
    [
        (["post", "search_tools", "call_tool"], "send_message", "call post instead"),
        (None, "post", "post isn't available to this agent"),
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
    app = create_mcp_app(settings=_SETTINGS, sessionmaker=sessionmaker)
    params = (
        {"name": "call_tool", "arguments": {"name": name, "arguments": {}}}
        if proxied
        else {"name": name, "arguments": {}}
    )
    result = await mcp_session(app, token=token, method="tools/call", params=params)
    assert refusal in str(result), result
