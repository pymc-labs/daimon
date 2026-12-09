"""Executable record of the add-on tools a native turn is deliberately not offered.

"Native" means a provider turn (OpenAI or Gemini) or a self-hosted harness's turn, never a
Claude chat turn. Such a turn's list of tools is captured when it is set up
(`captured_tool_list`), and a provider turn's credential is refused when the server lists it
anything else (`catalogue_holds`, which `TemplateMCPCredential.mint` runs). Whether an add-on
family is on can change between the two (a file revision, a binding), and the bot process
that sets the turn up registers no tools, so it cannot know which add-on tools the server
accepted. So the server offers a native turn no add-on tool, and the captured check holds with
the family on and off. A Claude chat turn lists what the server offers when it calls: the
family's tools while it is on, none once it is off.

One rule, `captured_tool_list`, says which turns are captured: `AuthIdentity.native_turn`
calls it, and the surface a template turn mints its credential with is one it captures, so
`mint` checks every such credential. Minting and listing over HTTP are proven in
`packages/core/tests/turn/test_gemini_template_mcp.py`.
"""

from __future__ import annotations

import ast
import inspect
import textwrap
import uuid
from collections.abc import Callable, Mapping
from dataclasses import replace

from anthropic import AsyncAnthropic
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.config import Settings
from daimon.core.extend import installed
from daimon.core.ids import TenantId
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import captured_tool_list
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.addon_bindings import OperatorBinding, set_binding
from daimon.core.stores.domain import McpTokenSurface, Role
from daimon.core.stores.workspace_file_revisions import NewRevision, add_revision
from daimon.core.turn.template_mcp import SURFACE, catalogue_holds
from daimon.testing.addon_server import addon_server
from daimon.testing.factories import make_account, make_tenant
from fastmcp import Client
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

ON = Settings.model_validate(
    {
        "database": {"url": "postgresql+asyncpg://u:p@localhost/d"},
        "data_store": {"url": "postgresql+asyncpg://data:p@localhost/d"},
        "features": {"demo_workspace": "on"},
    }
)


#: Each kind of turn: the surface its credential's row carries, whether it is self-hosted,
#: and whether its list of tools is captured when it is set up.
TURNS: Mapping[str, tuple[McpTokenSurface | None, bool, bool]] = {
    "Claude chat": (None, False, False),
    "a provider turn (OpenAI or Gemini)": (SURFACE, False, True),
    "a self-hosted turn": (None, True, True),
}


def _called(function: Callable[..., object]) -> frozenset[str]:
    """The names ``function``'s body calls."""
    tree = ast.parse(textwrap.dedent(inspect.getsource(function)))
    return frozenset(
        node.func.id
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    )


def test_the_servers_flag_and_the_template_read_the_captured_tool_list_rule() -> None:
    """`AuthIdentity.native_turn` calls `captured_tool_list`, and a template turn's credential
    carries a surface it captures: the server's flag and the check `mint` runs read one rule."""
    native_turn = AuthIdentity.native_turn.fget
    assert native_turn is not None
    assert "captured_tool_list" in _called(native_turn)
    assert captured_tool_list(surface=SURFACE, anthropic_disabled=False)


async def test_a_native_turn_is_listed_no_add_on_tool_with_the_family_on_or_off(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Each kind of turn lists its tools with the notes family on, then off. The captured check
    a provider turn's credential runs, against the listing it consented to with the family off,
    holds for both native kinds either way. A Claude chat turn's listing gains the family's
    tool while it is on, which that check would refuse: so it is not captured."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    addon_tools = {tool.name for family in installed().families for tool in family.tools}
    assert addon_tools, "the made-up notes add-on is installed in the dev group"
    chat = AuthIdentity(
        account_id=account.id, tenant_id=tenant.id, role=Role.USER,
        chat_agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agt_daimon"),
        token_jti=uuid.uuid4(),
    )  # fmt: skip
    turns = {
        turn: replace(
            chat, no_confirmation_surface=surface == "provider_turn", anthropic_disabled=hosted
        )
        for turn, (surface, hosted, _) in TURNS.items()
    }
    # The listing reads main alone; the store is never reached.
    nowhere = create_async_engine(
        "postgresql+asyncpg://nobody@127.0.0.1:1/none", poolclass=NullPool
    )
    runtime = McpRuntime(
        session_factory=db_session_factory, client=AsyncAnthropic(api_key="test"), settings=ON,
        deployment_default=DeploymentDefault(), data_engine=nowhere,
    )  # fmt: skip
    async with db_session_factory.begin() as db:
        settings: dict[str, JsonValue] = {"endpoint": "notes://demo"}
        await set_binding(
            db, OperatorBinding(TenantId(tenant.id), "notes-demo", "notes", settings), set_by="test"
        )  # fmt: skip
    listed: dict[tuple[str, bool], frozenset[str]] = {}
    for revision, on in enumerate((False, True), start=1):
        families: list[JsonValue] = [{"key": "notes", "connection": "notes-demo"}] if on else []
        async with db_session_factory.begin() as db:
            assert await add_revision(db, NewRevision(
                tenant_id=TenantId(tenant.id), revision=revision, parent=revision - 1 or None,
                body={"tool_families": families}, groups={}, readers={}, people={},
                digest=f"d{revision}", applied_by="test",
            ))  # fmt: skip
        for turn, auth in turns.items():
            async with Client(addon_server(runtime, auth)) as client:
                listed[turn, on] = frozenset(tool.name for tool in await client.list_tools())
    await nowhere.dispose()
    for turn, (_, _, captured) in TURNS.items():
        consented, hidden = listed[turn, False], frozenset[str]()
        holds = [catalogue_holds(listed[turn, on], consented, hidden) for on in (True, False)]
        assert turns[turn].native_turn is captured, turn
        assert holds == [captured, True], turn
        assert bool(listed[turn, True] & addon_tools) is not captured, turn
