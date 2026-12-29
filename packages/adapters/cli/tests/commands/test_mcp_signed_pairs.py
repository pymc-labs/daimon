"""`daimon mcp signed-pairs`: which agents reach which signed server off Claude."""

from __future__ import annotations

import ast
import datetime as dt
import inspect
import io
import json
import uuid
from typing import Any

import httpx
import pytest
from daimon.adapters.cli.commands.mcp_signed_pairs import (
    show_pairs,
    signed_pairs,
    signed_pairs_for_agent,
)
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core.backend_check import (
    CheckContext,
    CheckIdentity,
    accepted_items,
    check_backend,
    check_blocks,
)
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    McpIdentitySettings,
    McpSettings,
    Settings,
    SignedIdentityServer,
)
from daimon.core.db import read_only_snapshot
from daimon.core.defaults.ma_index import list_agents_by_tenants
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
    MA_METADATA_KEY_TENANT,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import ResolverCache
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.agent_backends import current as current_backend_revision
from daimon.core.stores.agent_backends import put_revision, revision_view
from daimon.core.stores.domain import AgentBackendRevision
from daimon.core.stores.tenants import list_tenants_by_platform
from daimon.testing.factories import make_tenant
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from pydantic import HttpUrl, PostgresDsn, SecretStr
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

PUBLIC = "https://daimon.example.com/mcp"


def _server(
    name: str,
    *,
    workspaces: tuple[str, ...],
    agents: tuple[str, ...],
    key: bool = False,
    scoped: bool = False,
) -> SignedIdentityServer:
    return SignedIdentityServer(
        name=name,
        url=f"https://{name}.example.com/mcp",
        auth="bearer" if key else "signed",
        issuer="" if key else "daimon",
        audience="" if key else name,
        workspaces=frozenset(workspaces),
        agents=agents,
        channel_scoped=scoped,
    )


def _agent(tenant_id: uuid.UUID, name: str, servers: list[str], **metadata: str) -> dict[str, Any]:
    now = dt.datetime(2026, 6, 1, tzinfo=dt.UTC).isoformat()
    return {
        "id": f"agent_{name.replace(' ', '')}",
        "type": "agent",
        "name": name,
        "model": {"id": "claude-sonnet-4-6"},
        "metadata": {
            MA_METADATA_KEY_TENANT: str(tenant_id), MA_METADATA_KEY_NAME: name, **metadata
        },
        "description": None, "archived_at": None, "created_at": now, "updated_at": now,
        "version": 1, "skills": [], "system": "Help.",
        "mcp_servers": [
            # What the agent calls it is not what the server is called.
            {"type": "url", "name": f"my-{s}", "url": f"https://daimon.example.com/mcp-identity/{s}"}
            for s in servers
        ],
        "tools": [
            {
                "type": "mcp_toolset", "mcp_server_name": f"my-{s}", "configs": [],
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            }
            for s in servers
        ],
    }  # fmt: skip


async def _runtime(
    sessions: async_sessionmaker[AsyncSession], *, relay: str = "on"
) -> tuple[CliRuntime, list[httpx.Request]]:
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="guild-1")
        await put_revision(
            session,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_Researcher"),
            local=1,
            backend="openai",
            digest="0" * 64,
            previous_local=None,
            agent_name="Researcher",
            preview_digest="0" * 64,
        )
    agents = [
        _agent(tenant.id, "Researcher", ["records", "ledger", "open", "elsewhere", "gone"]),
        _agent(tenant.id, "Writer", ["records", "byid"]),
        _agent(tenant.id, "default", ["seeded"], **{MA_METADATA_KEY_MANAGED: "true"}),
        _agent(tenant.id, "Plain", []),
        _agent(tenant.id, "Mixed", ["notes", "scoped"]),
    ]
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"data": agents, "has_more": False})

    here = ("discord:guild-1",)
    settings = Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
        mcp=McpSettings(public_url=HttpUrl(PUBLIC)),
        features={"mcp_connector_relay": relay},
        mcp_identity=McpIdentitySettings(
            servers=[
                _server("records", workspaces=here, agents=("Researcher",)),
                _server("ledger", workspaces=here, agents=("Researcher",), key=True),
                _server("open", workspaces=here, agents=()),
                _server("elsewhere", workspaces=("slack:T1",), agents=("Researcher",)),
                _server("seeded", workspaces=here, agents=("daimon",)),
                _server("notes", workspaces=here, agents=("Mixed",)),
                _server("scoped", workspaces=here, agents=("Mixed",), scoped=True),
                # An agent listed by id stays open under whatever name it has.
                _server(
                    "byid",
                    workspaces=here,
                    agents=(str(derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_Writer")),),
                ),
            ]
        ),
    )  # fmt: skip
    return (
        CliRuntime(
            settings=settings,
            anthropic=build_fake_anthropic(handler),
            sessionmaker=sessions,
            deployment_default=DeploymentDefault(),
            resolver_cache=ResolverCache(),
        ),
        seen,
    )


async def test_every_pair_is_listed_with_why_it_opens_or_not(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    rt, seen = await _runtime(schema_sessionmaker)
    pairs = await signed_pairs(rt)
    assert {(p.agent, p.server): (p.auth, p.closed) for p in pairs} == {
        ("Researcher", "records"): ("signed", None),
        ("Researcher", "ledger"): ("bearer", None),
        ("Researcher", "open"): ("signed", "agent_list_missing"),
        ("Researcher", "elsewhere"): ("signed", "workspace_not_allowed"),
        ("Researcher", "gone"): ("unknown", "unknown_server"),
        ("Writer", "records"): ("signed", "agent_not_allowed"),
        ("Writer", "byid"): ("signed", None),
        ("default", "seeded"): ("signed", None),
        ("Mixed", "notes"): ("signed", None),
        ("Mixed", "scoped"): ("signed", None),
    }
    # One channel-scoped server, or one this deployment has not, holds every room turn of its
    # agent, so none of them opens there.
    assert {(p.agent, p.server) for p in pairs if p.private_only} == {
        ("Researcher", "records"),
        ("Researcher", "ledger"),
        ("Mixed", "notes"),
        ("Mixed", "scoped"),
    }
    assert {p.agent: p.answers_on for p in pairs} == {
        "Researcher": "openai",
        "Writer": "default",
        "default": "default",
        "Mixed": "default",
    }
    assert {p.workspace for p in pairs} == {"discord:guild-1"}
    writer = next(p for p in pairs if (p.agent, p.server) == ("Writer", "byid"))
    byid = next(x for x in rt.settings.mcp_identity.ordinary_servers if x.name == "byid")
    assert writer.list_id == byid.agents[0], (
        "the id to put in a server's agents list, not the provider id"
    )
    assert writer.agent_id == "agent_Writer"
    assert {r.method for r in seen} == {"GET"}, "it only reads"
    assert {r.url.host for r in seen} == {"api.anthropic.com"}, "no signed server is asked"


async def test_one_agent_reader_agrees_with_the_existing_inventory(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    rt, _ = await _runtime(schema_sessionmaker)
    all_pairs = await signed_pairs(rt)
    tenant = (await list_tenants_by_platform(rt.sessionmaker))[0]
    agents = await list_agents_by_tenants(
        rt.anthropic, tenant_ids=[tenant.id], records=rt.sessionmaker
    )
    for agent in agents[tenant.id]:
        assert await signed_pairs_for_agent(rt, tenant, agent) == [
            pair for pair in all_pairs if pair.agent_id == agent.id
        ]


def test_workspace_inventory_uses_one_snapshot_and_bulk_revision_read() -> None:
    tree = ast.parse(inspect.getsource(signed_pairs))
    calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call)]
    names = [
        node.func.id if isinstance(node.func, ast.Name) else node.func.attr
        for node in calls
        if isinstance(node.func, (ast.Name, ast.Attribute))
    ]
    assert names.count("read_only_snapshot") == 1
    assert names.count("current_many") == 1
    reader = next(
        node
        for node in calls
        if isinstance(node.func, ast.Name) and node.func.id == "signed_pairs_for_agent"
    )
    assert {keyword.arg for keyword in reader.keywords} == {"revisions"}


async def test_one_agent_reader_uses_the_callers_snapshot_and_revision_view(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    rt, _ = await _runtime(schema_sessionmaker)
    tenant = (await list_tenants_by_platform(rt.sessionmaker))[0]
    agents = await list_agents_by_tenants(
        rt.anthropic, tenant_ids=[tenant.id], records=rt.sessionmaker
    )
    agent = next(agent for agent in agents[tenant.id] if agent.name == "Researcher")
    proposed = AgentBackendRevision(
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id),
        local=2,
        backend="gemini",
        agent_name=agent.name,
        digest="1" * 64,
        previous_local=1,
        preview_digest="1" * 64,
        created_at=dt.datetime.now(dt.UTC),
    )
    async with read_only_snapshot(rt.sessionmaker) as session:
        before = await signed_pairs_for_agent(rt, tenant, agent, session=session)
        async with revision_view(session, proposed):
            after = await signed_pairs_for_agent(rt, tenant, agent, session=session)
        current = await current_backend_revision(
            session, tenant.id, derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id)
        )
        inventory = await check_backend(
            session,
            CheckContext(
                platform=tenant.platform,
                identity=CheckIdentity.of(
                    tenant.id, routing_name=agent.name, agent_id=agent.id, names=(agent.name,)
                ),
                current=current,
                planned=proposed,
                signed_pairs=tuple(after),
                settings=rt.settings,
            ),
            tenant_id=tenant.id,
            target="gemini",
        )
    assert {pair.answers_on for pair in before} == {"openai"}
    assert {pair.answers_on for pair in after} == {"gemini"}
    assert [pair.closed for pair in after] == [pair.closed for pair in before]
    signed = [item for item in inventory if item.section == "signed_servers"]
    assert any(item.ref == "elsewhere" and item.verdict == "breaks" for item in signed)
    assert any(item.ref == "records" and item.verdict == "listed" for item in signed)
    assert any(item.ref == "gone" and item.verdict == "unknown" for item in signed)
    closed = next(item for item in signed if item.ref == "elsewhere")
    assert "answers on gemini" in closed.reason
    assert not accepted_items([closed], {"signed_server"})[0].accepted
    assert check_blocks(accepted_items(signed, {"signed_server"}))


async def test_one_agent_reader_refuses_session_and_bulk_revisions_together(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    rt, _ = await _runtime(schema_sessionmaker)
    tenant = (await list_tenants_by_platform(rt.sessionmaker))[0]
    agents = await list_agents_by_tenants(
        rt.anthropic, tenant_ids=[tenant.id], records=rt.sessionmaker
    )
    agent = next(agent for agent in agents[tenant.id] if agent.name == "Researcher")
    async with read_only_snapshot(rt.sessionmaker) as session:
        with pytest.raises(ValueError, match="session and revisions cannot be combined"):
            await signed_pairs_for_agent(rt, tenant, agent, session=session, revisions={})


async def test_nothing_opens_while_the_connector_relay_is_off(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    rt, _ = await _runtime(schema_sessionmaker, relay="off")
    assert None not in {p.closed for p in await signed_pairs(rt)}


async def test_the_list_prints_as_a_table_and_as_json(
    schema_sessionmaker: async_sessionmaker[AsyncSession], capsys: pytest.CaptureFixture[str]
) -> None:
    rt, _ = await _runtime(schema_sessionmaker)
    pairs = await signed_pairs(rt)
    out = io.StringIO()
    show_pairs(pairs, console=Console(file=out, width=200, highlight=False), as_json=False)
    assert "6 of 10 pairs open, 4 of them in private chats only." in out.getvalue()
    assert out.getvalue().count("private chats only") == 5
    assert "closed: the server names no agents" in out.getvalue()
    assert "id to list" in out.getvalue()
    narrow = io.StringIO()
    show_pairs(pairs, console=Console(file=narrow, width=80, highlight=False), as_json=False)
    assert all(p.list_id in out.getvalue() and p.list_id in narrow.getvalue() for p in pairs)
    show_pairs(pairs, console=Console(file=out), as_json=True)
    rows = json.loads(capsys.readouterr().out)
    assert len(rows) == 10
    assert all(uuid.UUID(row["list_id"]) for row in rows)
