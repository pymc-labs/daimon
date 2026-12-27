"""An agent's servers are its definition's and the connections it was given, read one way."""

from __future__ import annotations

import uuid

import pytest
from daimon.core.agent_servers import AgentServer, reached_by, usable_by
from daimon.core.channel_settings import ChannelChangeRefused, tool_server_url
from daimon.core.config import SignedIdentityServer
from daimon.core.connections import review
from daimon.core.connections.model import Reach
from daimon.core.evals.agents import server_lookup
from daimon.core.mcp_connection_names import definition_may_hold
from daimon.core.stores import connection_approvals
from daimon.core.stores import connections as store
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.shared_helpers import settings as make_settings
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from pydantic import HttpUrl
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

AGENT = "agent_01Helper"


@pytest.mark.parametrize(
    ("url", "may"),
    [
        ("https://daimon.example.com/mcp", True),
        (f"https://daimon.example.com/mcp?daimon_session={uuid.UUID(int=1)}", True),
        ("https://daimon.example.com/github/mcp", True),
        ("https://api.githubcopilot.com/mcp", True),
        ("https://daimon.example.com/mcp-identity/orders", True),
        ("https://daimon.example.com/mcp-identity/unknown", False),
        ("https://orders.example.com/mcp", False),
        ("https://docs.example.com/mcp", False),
    ],
)
def test_definition_may_hold_when_built_in_or_the_operators(url: str, may: bool) -> None:
    settings = make_settings()
    settings.mcp.public_url = HttpUrl("https://daimon.example.com/mcp")
    settings.mcp_identity.servers = [
        SignedIdentityServer(
            name="orders",
            url="https://orders.example.com/mcp",
            issuer="https://daimon.example.com",
            audience="orders",
        )
    ]
    assert definition_may_hold(url, settings) is may, url


async def test_a_connection_offers_the_tools_it_has_in_chat_once_its_person_said_yes(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """The workflow editor, watches and polls read `allows`; chat runs what `offered` lists."""
    listed = [
        {"name": "search", "annotations": {"readOnlyHint": True}},
        {"name": "save", "annotations": {}},
        {"name": "drop", "annotations": {}},
    ]
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        adder, other = [await make_account(session, tenant=tenant) for _ in range(2)]
        for who, account in (("u1", adder), ("u2", other)):
            await make_platform_principal(
                session, platform=tenant.platform, external_id=who, tenant=tenant, account=account
            )
        conn = await store.create_connection(
            session, tenant_id=tenant.id, key="docs", name="Docs", sign_in="none",
            url="https://docs.example.com/mcp", signed_server=None, added_by=adder.id,
        )  # fmt: skip
        await review.note_listing(session, conn, listed)
        await store.add_share(
            session, tenant_id=tenant.id, connection_id=conn.id, audience="everyone",
            requested_by=adder.id,
        )  # fmt: skip
        await store.set_level(
            session, tenant_id=tenant.id, connection_id=conn.id, name="drop", level="none"
        )
        rows = await store.list_tools(session, tenant_id=tenant.id, connection_id=conn.id)

    async def allowed(account_id: uuid.UUID) -> set[str]:
        (docs,) = await reached_by(
            committing_sessionmaker, tenant_id=tenant.id, account_id=account_id
        )
        return {name for name in ("search", "save", "drop", "unlisted") if docs.allows(name)}

    in_chat = {tool.name for tool in review.offered(Reach(conn), listed, rows, app=False)}
    assert await allowed(adder.id) == in_chat == {"search", "save"}
    assert await allowed(other.id) == set(), "not before their yes"
    async with committing_sessionmaker.begin() as session:
        await connection_approvals.approve(
            session, tenant_id=tenant.id, account_id=other.id, connection_id=conn.id
        )
    assert await allowed(other.id) == in_chat


async def test_an_agent_has_its_definitions_servers_and_what_its_person_reaches(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        adder, stranger = [await make_account(session, tenant=tenant) for _ in range(2)]
        for who, account in (("u1", adder), ("u2", stranger)):
            await make_platform_principal(
                session, platform=tenant.platform, external_id=who, tenant=tenant, account=account
            )
        made = [
            await store.create_connection(
                session, tenant_id=tenant.id, key=key, name=key, sign_in="none",
                url=f"https://{key}.example.com/mcp", signed_server=None, added_by=adder.id,
            )
            for key in ("docs", "tracker")
        ]  # fmt: skip
        ids = {"tenant_id": tenant.id, "connection_id": made[0].id}
        await review.note_listing(
            session, made[0], [{"name": name} for name in ("search", "save", "drop", "old")]
        )
        await store.add_share(
            session, **ids, audience="person", person_id=adder.id,
            requested_by=adder.id,
        )  # fmt: skip
        for name, level in (("search", "full"), ("save", "ask"), ("drop", "none")):
            await store.set_level(session, **ids, name=name, level=level)
    agent = ma_agent(
        id=AGENT,
        tenant_id=tenant.id,
        mcp_servers=[
            {"name": "tracker", "type": "url", "url": "https://own.example.com/mcp"},
            {"name": "bare", "type": "url", "url": "https://bare.example.com/mcp"},
        ],
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "tracker",
                "default_config": {
                    "enabled": True,
                    "permission_policy": {"type": "always_allow"},
                },
                "configs": [
                    {
                        "name": "wipe",
                        "enabled": False,
                        "permission_policy": {"type": "always_allow"},
                    }
                ],
            }
        ],
    )

    async def reached(account: uuid.UUID | None) -> list[AgentServer]:
        return await reached_by(committing_sessionmaker, tenant_id=tenant.id, account_id=account)

    tracker, bare, docs = usable_by(agent, await reached(adder.id))
    assert tracker.allows("find") and not tracker.allows("wipe"), "the toolset's own choices"
    assert tracker.connection is None, "a name the definition uses means its server"
    assert not bare.allows("find"), "a server with no toolset has no tool on"
    assert (docs.name, docs.address) == ("docs", "https://docs.example.com/mcp")
    assert docs.allows("search"), "an approved read"
    assert docs.allows("save"), "and a change that asks first"
    assert not docs.allows("drop"), "but none with no access"
    assert docs.allows("old") and not docs.allows("new"), "nothing it does not list"
    for account in (stranger.id, None):
        assert await reached(account) == [], "who reaches none has only the definition's"

    async with committing_sessionmaker() as session:
        who = {"tenant_id": tenant.id, "agent": agent}
        url = await tool_server_url(session, **who, tool_key="docs/search")
        assert url == docs.address, "a tool rule may name any connection of the workspace"
        own = await tool_server_url(session, **who, tool_key="tracker/find")
        assert own == "https://own.example.com/mcp", "but the definition's name comes first"
        with pytest.raises(ChannelChangeRefused):
            await tool_server_url(session, **who, tool_key="unknown/search")
    client = build_fake_anthropic(
        make_fake_ma_handler(FakeMAState(agents={AGENT: agent.model_dump(mode="json")}))
    )
    live = await server_lookup(committing_sessionmaker, client)(tenant.id)
    assert docs.address in live, "an eval may not use a connection's live address"
