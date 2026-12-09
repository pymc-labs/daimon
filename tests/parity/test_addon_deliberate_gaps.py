"""Executable record of the add-on tools a native turn is deliberately not offered.

A native turn (a provider turn's credential, or a self-hosted harness's) checks the tools the
server lists it against the catalogue its turn was set up with, less the tools a feature Off
there hides, and refuses the credential when they differ
(`TemplateMCPCredential`, `daimon.core.turn.template_mcp`). Whether an add-on family is on
can change between the two (a file revision, a binding), and the bot process that sets the
turn up registers no tools, so it cannot know which add-on tools the server accepted. So the
server offers a native turn no add-on tool: its listing is the same with the family on and
off, and the check holds either way. A Claude chat session is offered the family's tools
while it is on, and none once it is off.

The listing is what that check compares; the check itself, minting and listing over HTTP, is
proven in `packages/core/tests/turn/test_gemini_template_mcp.py`.
"""

from __future__ import annotations

import uuid
from dataclasses import replace

from anthropic import AsyncAnthropic
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.config import Settings
from daimon.core.extend import installed
from daimon.core.ids import TenantId
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.addon_bindings import OperatorBinding, set_binding
from daimon.core.stores.domain import Role
from daimon.core.stores.workspace_file_revisions import NewRevision, add_revision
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


async def test_a_native_turn_is_listed_no_add_on_tool_with_the_family_on_or_off(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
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
        "claude chat": chat,
        "provider turn": replace(chat, no_confirmation_surface=True),
        "self-hosted turn": replace(chat, anthropic_disabled=True),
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
    listed: dict[tuple[str, bool], set[str]] = {}
    for revision, on in enumerate((True, False), start=1):
        families: list[JsonValue] = [{"key": "notes", "connection": "notes-demo"}] if on else []
        async with db_session_factory.begin() as db:
            assert await add_revision(db, NewRevision(
                tenant_id=TenantId(tenant.id), revision=revision, parent=revision - 1 or None,
                body={"tool_families": families}, groups={}, readers={}, people={},
                digest=f"d{revision}", applied_by="test",
            ))  # fmt: skip
        for turn, auth in turns.items():
            async with Client(addon_server(runtime, auth)) as client:
                listed[turn, on] = {tool.name for tool in await client.list_tools()}
    await nowhere.dispose()
    for turn in ("provider turn", "self-hosted turn"):
        assert listed[turn, True] == listed[turn, False], "the native check holds either way"
        assert not listed[turn, True] & addon_tools
    assert addon_tools <= listed["claude chat", True]
    assert not listed["claude chat", False] & addon_tools
