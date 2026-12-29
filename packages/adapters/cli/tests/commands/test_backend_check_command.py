"""The backend check command's preview rows use the same names as the preview."""

from __future__ import annotations

import asyncio
import re
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import cast

import httpx
import pytest
from daimon.adapters.cli.commands.agents import preview_check_items, unreadable_signed_mounts
from daimon.adapters.cli.main import app
from daimon.core.config import DoorServer
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.signed_server_access import mounted_signed_servers
from daimon.core.stores.domain import BackendAgent, CompatibilityItem, CompatibilityPreview
from daimon.core.stores.identity import get_or_create_cli_principal
from daimon.testing.db import DatabasePreflight
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.selfhosted_offer import offer_hosted_agent, offer_hosted_models
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec
from mux.testing.drivers.anthropic.ma import MARouter, list_response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool
from typer.testing import CliRunner


def test_backend_check_command_uses_skill_display_name_once_and_keeps_shared_note_informational() -> (
    None
):
    tenant_id = uuid.uuid4()
    agent_id = uuid.uuid4()
    agent = BackendAgent(
        tenant_id=tenant_id,
        agent_id=agent_id,
        name="example",
        configuration_digest="source",
        skills=(CompatibilityItem(name="skill_01ABC", requires=("skills_bundle",)),),
    )
    preview = CompatibilityPreview(
        tenant_id=tenant_id,
        agent_id=agent_id,
        target_backend="openai",
        setting_revision=1,
        policy_revision="one",
        unsupported_skills=("big-pack",),
        unsupported_mcps=(),
        unsupported_capabilities=(),
        shared_thread_limits=("Shared threads stay per caller wherever a channel pins them.",),
        cost_line="",
        allowed=True,
        digest="preview",
        skill_names={"skill_01ABC": "big-pack"},
    )
    items = preview_check_items(agent, preview, "openai")
    assert [(item.kind, item.ref, item.verdict) for item in items] == [
        ("skill", "big-pack", "unknown")
    ]


def test_backend_check_command_reads_only_mounted_signed_servers() -> None:
    public_url = "https://example.test/mcp"
    spec = AgentSpec(
        name="example",
        model=ModelRef(provider="anthropic", id="claude-sonnet-4-5"),
        mcp_servers=(
            MCPConnection(name="mounted", url="https://example.test/mcp-identity/mounted"),
        ),
        tools=(ToolSpec(name="mounted", kind="mcp_toolset", permission="auto"),),
    )
    servers = tuple(
        DoorServer.model_validate(
            {
                "name": name,
                "url": f"https://{name}.example/mcp",
                "issuer": "issuer",
                "audience": name,
                "agents": ["example"] if name == "mounted" else ["someone-else"],
                "workspaces": ["discord:example"],
                "channel_scoped": False,
                "door": {"tools": [["read_record", "read"]]},
            }
        )
        for name in ("mounted", "unmounted")
    )
    assert [server.name for server in mounted_signed_servers(spec, public_url, servers)] == [
        "mounted"
    ]
    missing = unreadable_signed_mounts(
        spec, public_url=public_url, servers=servers[1:], agent_name="example"
    )
    assert [(item.kind, item.ref, item.verdict) for item in missing] == [
        ("pack", "mounted", "unknown")
    ]
    unreadable = unreadable_signed_mounts(
        spec, public_url=None, servers=servers, agent_name="example"
    )
    assert {item.ref for item in unreadable} == {"mounted", "unmounted", "example"}
    assert all("rehearse on staging" in item.reason for item in unreadable)


@pytest.mark.no_cli_local_seed
async def test_real_backend_check_cli_accepts_each_target_and_canonical_name(
    db_preflight: DatabasePreflight,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = create_async_engine(db_preflight.url, poolclass=NullPool)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions.begin() as db:
        await db.execute(
            text("DELETE FROM tenants WHERE id = :id"),
            {"id": derive_tenant_uuid(platform="cli", workspace_id="local")},
        )
        tenant = await make_tenant(db, platform="cli", workspace_id="local")
        await get_or_create_cli_principal(db, tenant_id=tenant.id, os_user="operator")
        await offer_hosted_models(
            db,
            tenant.id,
            {"gateway/a": [{"slug": "acme-ai", "name": "Acme", "no_retention": True}]},
        )
    agent = ma_agent(
        tenant_id=tenant.id,
        name="Research",
        mcp_servers=[{"type": "url", "name": "records", "url": "https://records.example/mcp"}],
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "records",
                "configs": [],
                "default_config": {
                    "enabled": True,
                    "permission_policy": {"type": "always_ask"},
                },
            }
        ],
    )
    agent.metadata["daimon_name"] = "Research"
    built_in = ma_agent(tenant_id=tenant.id, name="default", id="agent_built_in")
    built_in.metadata["daimon_name"] = "default"
    built_in.metadata["daimon_managed"] = "true"
    environment = ma_environment(tenant_id=tenant.id, name="default")
    environment.metadata["daimon_name"] = "default"
    router = MARouter()

    def agent_reply(_request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        return httpx.Response(200, json=agent.model_dump(mode="json"))

    def built_in_reply(_request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        return httpx.Response(200, json=built_in.model_dump(mode="json"))

    def environment_reply(_request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        return httpx.Response(200, json=environment.model_dump(mode="json"))

    def agents_reply(_request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        return list_response([agent.model_dump(mode="json"), built_in.model_dump(mode="json")])

    def environments_reply(_request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        return list_response([environment.model_dump(mode="json")])

    router.add("GET", rf"/v1/agents/{agent.id}", agent_reply)
    router.add("GET", rf"/v1/agents/{built_in.id}", built_in_reply)
    router.add("GET", rf"/v1/environments/{environment.id}", environment_reply)
    router.add("GET", r"/v1/agents", agents_reply)
    router.add("GET", r"/v1/environments", environments_reply)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            port = cast(ThreadingHTTPServer, self.server).server_port
            request = httpx.Request("GET", f"http://127.0.0.1:{port}{self.path}")
            response = router.dispatch(request)
            self.send_response(response.status_code)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(response.content)

        def log_message(self, format: str, *args: object) -> None:
            return None

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    worker = threading.Thread(target=server.serve_forever, daemon=True)
    worker.start()
    try:
        monkeypatch.setenv("DAIMON_DATABASE__URL", db_preflight.url)
        monkeypatch.setenv("DAIMON_ANTHROPIC__BASE_URL", f"http://127.0.0.1:{server.server_port}")
        monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "offline-owned")
        monkeypatch.setenv("DAIMON_CLI__LOCAL_USER", "operator")
        monkeypatch.setenv("DAIMON_CRYPTO__ALLOW_PLAINTEXT", "true")
        monkeypatch.setenv("DAIMON_TURN__CHANNEL_BACKENDS", "true")
        monkeypatch.setenv("DAIMON_TURN__AGENT_BACKENDS", "true")
        for target in ("anthropic", "openai", "gemini", "selfhosted"):
            args = [
                "agents",
                "--tenant",
                str(tenant.id),
                "backend",
                "check",
                "Research",
                "--to",
                target,
                "--json",
            ]
            if target == "selfhosted":
                args.extend(("--model", "gateway/a"))
            result = await asyncio.to_thread(CliRunner().invoke, app, args)
            assert result.exit_code in (0, 1), (target, result.output, result.exception)
            assert "provider_storage" in result.output, (target, result.output)
        alias = await asyncio.to_thread(
            CliRunner().invoke,
            app,
            [
                "agents",
                "--tenant",
                str(tenant.id),
                "backend",
                "check",
                "DEFAULT",
                "--to",
                "anthropic",
                "--json",
            ],
        )
        assert alias.exit_code in (0, 1), (alias.output, alias.exception)
        assert "provider_storage" in alias.output, alias.output
        async with sessions.begin() as db:
            await offer_hosted_agent(
                db,
                tenant.id,
                AgentSpec(name="Research", model=ModelRef(provider="selfhosted", id="gateway/a")),
            )
        monkeypatch.delenv("DAIMON_ANTHROPIC__API_KEY", raising=False)
        no_key = await asyncio.to_thread(
            CliRunner().invoke,
            app,
            [
                "agents",
                "--tenant",
                str(tenant.id),
                "backend",
                "check",
                "Research",
                "--to",
                "selfhosted",
                "--model",
                "gateway/a",
                "--json",
            ],
        )
        assert no_key.exit_code in (0, 1), (no_key.output, no_key.exception)
        assert "provider_storage" in no_key.output, no_key.output
    finally:
        server.shutdown()
        server.server_close()
        worker.join(timeout=2)
        async with sessions.begin() as db:
            await db.execute(text("DELETE FROM tenants WHERE id = :id"), {"id": tenant.id})
        await engine.dispose()
