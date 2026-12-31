"""The backend check command's preview rows use the same names as the preview."""

from __future__ import annotations

import asyncio
import inspect
import json
import re
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import cast

import httpx
import pytest
from daimon.adapters.cli.commands.agents import agents_backend_check_command
from daimon.adapters.cli.main import app
from daimon.core.backend_check import (
    CHECK_SECTION_TITLES,
    SECTIONS,
    CheckContext,
    CheckIdentity,
    accepted_items,
    check_blocks,
    target_rows,
)
from daimon.core.channel_backend import NO_CAPTURE, BackendAgent, make_backend_service
from daimon.core.config import TurnSettings
from daimon.core.db import read_only_session_factory
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores import agent_backends, workflows
from daimon.testing.db import DatabasePreflight
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.selfhosted_offer import offer_hosted_agent, offer_hosted_models
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec
from mux.profiles import PERSISTENT_WORKSPACE, offered_models
from mux.testing.drivers.anthropic.ma import MARouter, list_response
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool
from typer.testing import CliRunner


def test_target_refusal_is_one_break() -> None:
    tenant_id = uuid.uuid4()
    context = CheckContext(
        platform="cli",
        identity=CheckIdentity.of(
            tenant_id, routing_name="example", agent_id="agent-example", names=("example",)
        ),
        target_refusal="model_not_offered",
    )
    rows = target_rows(context, "openai")
    assert [(item.kind, item.verdict, item.reason) for item in rows] == [
        (
            "target",
            "breaks",
            "The proposed model provider change was refused (model_not_offered).",
        )
    ]
    assert not accepted_items(rows, {"target"})[0].accepted
    assert check_blocks(rows)


def test_plain_titles_cover_every_saved_work_section() -> None:
    assert set(CHECK_SECTION_TITLES) == {section.name for section in SECTIONS}
    assert CHECK_SECTION_TITLES["backend"] == "Current model provider"


async def test_read_only_factory_rejects_writes(db_preflight: DatabasePreflight) -> None:
    engine = create_async_engine(db_preflight.url, poolclass=NullPool)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with read_only_session_factory(sessions)() as session:
            with pytest.raises(DBAPIError):
                await session.execute(
                    text("UPDATE tenants SET external_id = external_id WHERE false")
                )
    finally:
        await engine.dispose()


async def test_backend_preview_uses_the_check_read_only_factory(
    db_preflight: DatabasePreflight,
) -> None:
    engine = create_async_engine(db_preflight.url, poolclass=NullPool)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as session:
            tenant = await make_tenant(session)
        agent = BackendAgent(
            tenant_id=tenant.id,
            agent_id=uuid.uuid4(),
            name="Research",
            configuration_digest="read-only-preview",
        )
        readonly = read_only_session_factory(sessions)
        service = make_backend_service(
            readonly,
            TurnSettings(channel_backends=True, agent_backends=True),
            capture_source=NO_CAPTURE,
        )
        async with readonly() as session:
            assert await session.scalar(text("SELECT 1")) == 1
            preview = await service.preview(agent, "anthropic")
        assert preview.target_backend == "anthropic"
    finally:
        await engine.dispose()


def test_check_command_uses_only_read_only_sessions() -> None:
    source = inspect.getsource(agents_backend_check_command)
    assert source.count("rt.sessionmaker") == 1
    assert "readonly = read_only_session_factory(rt.sessionmaker)" in source
    assert "load_backend_agent(" in source and "readonly," in source
    assert "find_agent_or_builtin(" in source and "records=readonly" in source
    assert "capture_source=channel_backend.NO_CAPTURE" in source
    assert "preview = await service.preview(agent, target, model)" in source
    assert "planned = await service.plan_revision(" in source
    assert source.index("await service.preview(agent, target, model)") < source.index(
        "planned = await service.plan_revision("
    )
    assert source.index("await service.preview(agent, target, model)") < source.index(
        "async with readonly() as session:\n                current ="
    )
    assert "_require_offered_backend_model(target, model)" in source
    assert "channel_backend.BackendUnsupported," in source
    assert "target_refusal=refusal" in source
    assert "service.enabled" not in source
    assert "feature_disabled" not in source
    assert "async with revision_view(session, planned):" in source
    assert "signed_pairs_for_agent(" in source and "session=session" in source
    assert "async with readonly() as session" in source
    assert "_cli_backend_service(" not in source
    assert "preview_with_source" not in source
    assert "get_or_create_cli_principal" not in source


@pytest.mark.no_cli_local_seed
async def test_backend_check_cli_reads_each_target_and_agent_alias(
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
    remote_calls: list[tuple[str, str]] = []
    deny_agent_reads = [False]

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            remote_calls.append(("GET", self.path))
            if deny_agent_reads[0] and self.path.startswith("/v1/agents"):
                self.send_response(403)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(
                    b'{"type":"error","error":{"type":"permission_error","message":"refused"}}'
                )
                return
            port = cast(ThreadingHTTPServer, self.server).server_port
            request = httpx.Request("GET", f"http://127.0.0.1:{port}{self.path}")
            response = router.dispatch(request)
            self.send_response(response.status_code)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(response.content)

        def do_POST(self) -> None:
            remote_calls.append(("POST", self.path))
            self.send_error(500, "read-only check attempted a provider write")

        def log_message(self, format: str, *args: object) -> None:
            return None

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    worker = threading.Thread(target=server.serve_forever, daemon=True)
    worker.start()
    reader_role = "check_reader_" + uuid.uuid4().hex[:12]
    reader_role_created = False
    database_name = make_url(db_preflight.url).database
    assert database_name is not None and database_name.replace("_", "").isalnum()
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
            assert result.exit_code == (0 if target == "anthropic" else 1), (
                target,
                result.output,
                result.exception,
            )
            payload = json.loads(result.output[result.output.index('{\n  "sections"') :])
            assert payload["notes"][-1].startswith("This check may miss other rules")
            assert payload["sections"]["target"][0]["verdict"] == (
                "listed" if target in ("anthropic", "selfhosted") else "breaks"
            ), payload["sections"]["target"]
            assert set(payload["sections"]) == {
                "target",
                "backend",
                "storage",
                "jobs",
                "private_job_creation",
                "opt_ins",
                "pins_and_picks",
                "pending_wakes",
                "watches",
                "workflow_steps",
                "signed_servers",
                "shared_conversations",
                "conversations",
                "claimed_work",
                "running_replies",
            }
            storage = payload["sections"]["storage"]
            if target == "anthropic":
                assert storage == []
            elif target == "selfhosted":
                assert storage[0]["verdict"] == "changes"
            else:
                assert storage[0]["verdict"] == "listed"
                assert storage[0]["reason"] == "Not checked because the target was refused."
        plain = await asyncio.to_thread(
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
                "anthropic",
            ],
        )
        assert plain.exit_code == 0, (plain.output, plain.exception)
        assert "Target:" in plain.output
        plain_words = " ".join(plain.output.split())
        assert "listed: proposed model provider anthropic:" in plain_words
        assert "Proposed settings read; rehearse on staging." in plain_words
        assert " ".join(plain.output.split()).endswith(
            "Rehearse on staging and watch the first jobs run."
        )
        invalid = await asyncio.to_thread(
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
                "anthropic",
                "--accept",
                "bogus",
            ],
        )
        assert invalid.exit_code != 0
        assert "Cannot accept bogus" in invalid.output
        assert "kinds that can be accepted:" in invalid.output
        assert "timer-wake" in invalid.output
        async with sessions() as db:
            assert (
                await db.scalar(
                    text(
                        "SELECT count(*) FROM cli_principals "
                        "WHERE tenant_id = :tenant AND os_user = 'operator'"
                    ),
                    {"tenant": tenant.id},
                )
            ) == 0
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
        assert alias.exit_code == 0, (alias.output, alias.exception)
        assert json.loads(alias.output[alias.output.index('{\n  "sections"') :])["sections"]
        monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "offline-owned")
        accepted = await asyncio.to_thread(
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
                "openai",
                "--accept",
                "private-job-create",
                "--json",
            ],
        )
        assert accepted.exit_code == 1, (accepted.output, accepted.exception)
        accepted_rows = json.loads(accepted.output[accepted.output.index('{\n  "sections"') :])[
            "sections"
        ]
        assert accepted_rows["private_job_creation"][0]["verdict"] == "breaks"
        assert accepted_rows["private_job_creation"][0]["accepted"] is True
        assert accepted_rows["signed_servers"][0]["verdict"] == "unknown"
        monkeypatch.setenv("DAIMON_MCP__PUBLIC_URL", "https://daimon.example.com/mcp")
        accepted_with_address = await asyncio.to_thread(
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
                "openai",
                "--accept",
                "private-job-create",
                "--json",
            ],
        )
        assert accepted_with_address.exit_code == 0, (
            accepted_with_address.output,
            accepted_with_address.exception,
        )
        invalid_model = "gemini-4-argon"
        checked_model = await asyncio.to_thread(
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
                "gemini",
                "--model",
                invalid_model,
                "--json",
            ],
        )
        assert checked_model.exit_code == 1, (checked_model.output, checked_model.exception)
        model_rows = json.loads(
            checked_model.output[checked_model.output.index('{\n  "sections"') :]
        )["sections"]
        assert model_rows["target"][0]["verdict"] == "breaks"
        assert "--model must be one of:" in model_rows["target"][0]["reason"]
        set_model = await asyncio.to_thread(
            CliRunner().invoke,
            app,
            [
                "agents",
                "--tenant",
                str(tenant.id),
                "backend",
                "set",
                "Research",
                "gemini",
                "--model",
                invalid_model,
                "--yes",
            ],
        )
        assert set_model.exit_code != 0
        assert "--model must be one of:" in set_model.output

        async with sessions.begin() as db:
            await db.execute(
                text(
                    "INSERT INTO thread_sessions "
                    "(tenant_id, platform, thread_id, ma_session_id, ma_agent_id) "
                    "SELECT :tenant, 'cli', 'overflow-thread-' || n, 'overflow-session-' || n, :agent "
                    "FROM generate_series(1, 501) AS n"
                ),
                {"tenant": tenant.id, "agent": agent.id},
            )
        unknown = await asyncio.to_thread(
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
                "anthropic",
                "--json",
            ],
        )
        assert unknown.exit_code == 1, (unknown.output, unknown.exception)
        assert '{\n  "sections"' in unknown.output, (unknown.output, unknown.exception)
        unknown_payload = json.loads(unknown.output[unknown.output.index('{\n  "sections"') :])
        unknown_rows = unknown_payload["sections"]
        assert unknown_payload["notes"][-1].startswith("This check may miss other rules")
        assert unknown_rows["conversations"][0]["verdict"] == "unknown"
        async with sessions.begin() as db:
            await db.execute(
                text(
                    "DELETE FROM thread_sessions WHERE tenant_id = :tenant AND "
                    "thread_id LIKE 'overflow-thread-%'"
                ),
                {"tenant": tenant.id},
            )
        async with sessions.begin() as db:
            await db.execute(
                text(f"CREATE ROLE {reader_role} LOGIN PASSWORD 'reader-test' BYPASSRLS")
            )
            await db.execute(text(f"GRANT CONNECT ON DATABASE {database_name} TO {reader_role}"))
            await db.execute(text(f"GRANT USAGE ON SCHEMA public TO {reader_role}"))
            await db.execute(text(f"GRANT SELECT ON ALL TABLES IN SCHEMA public TO {reader_role}"))
            await db.execute(
                text(f"ALTER ROLE {reader_role} SET default_transaction_read_only = on")
            )
        reader_role_created = True
        monkeypatch.setenv(
            "DAIMON_DATABASE__URL",
            make_url(db_preflight.url)
            .set(username=reader_role, password="reader-test")
            .render_as_string(hide_password=False),
        )
        read_only_role = await asyncio.to_thread(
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
                "anthropic",
                "--json",
            ],
        )
        assert read_only_role.exit_code == 0, (read_only_role.output, read_only_role.exception)
        async with sessions.begin() as db:
            await db.execute(text(f"REVOKE SELECT ON agent_chat_conversation FROM {reader_role}"))
        unreadable_chat_count = await asyncio.to_thread(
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
                "anthropic",
                "--json",
            ],
        )
        assert unreadable_chat_count.exit_code == 1, unreadable_chat_count.output
        chat_rows = json.loads(
            unreadable_chat_count.output[unreadable_chat_count.output.index('{\n  "sections"') :]
        )["sections"]["conversations"]
        assert [item["verdict"] for item in chat_rows] == ["unknown"]
        async with sessions.begin() as db:
            await db.execute(text(f"GRANT SELECT ON agent_chat_conversation TO {reader_role}"))
        async with sessions.begin() as db:
            await db.execute(text(f"REVOKE SELECT ON watches FROM {reader_role}"))
        unreadable = await asyncio.to_thread(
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
                "anthropic",
                "--accept",
                "watch",
                "--json",
            ],
        )
        assert unreadable.exit_code == 1, (unreadable.output, unreadable.exception)
        unreadable_payload = json.loads(
            unreadable.output[unreadable.output.index('{\n  "sections"') :]
        )
        assert unreadable_payload["complete"] is False
        unreadable_rows = unreadable_payload["sections"]
        assert unreadable_rows["target"][0]["verdict"] == "listed"
        assert unreadable_rows["watches"][0]["verdict"] == "unknown"
        assert "watches" in unreadable_rows["watches"][0]["reason"]
        assert unreadable_rows["claimed_work"][0]["verdict"] == "unknown"
        async with sessions.begin() as db:
            await db.execute(text(f"REVOKE SELECT ON tenants FROM {reader_role}"))
        missing_workspace = await asyncio.to_thread(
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
                "anthropic",
                "--json",
            ],
        )
        assert missing_workspace.exit_code == 1, missing_workspace.output
        missing_payload = json.loads(
            missing_workspace.output[missing_workspace.output.index('{\n  "sections"') :]
        )
        assert missing_payload["complete"] is False
        assert all(rows[0]["verdict"] == "unknown" for rows in missing_payload["sections"].values())
        monkeypatch.setenv("DAIMON_DATABASE__URL", db_preflight.url)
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
        assert no_key.exit_code == 1, (no_key.output, no_key.exception)
        assert json.loads(no_key.output[no_key.output.index('{\n  "sections"') :])["sections"]
        monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "offline-owned")
        async with sessions.begin() as db:
            owner = await make_account(db, tenant=tenant)
            spec = {
                "schema": "daimon.workflow/v1",
                "name": "Legacy route",
                "start": "a",
                "nodes": {
                    "a": {"kind": "agent", "agent": "daimon", "instructions": "Read", "next": "f"},
                    "f": {"kind": "finish", "output": "done"},
                },
            }
            flow = await workflows.create_workflow(
                db, tenant_id=tenant.id, owner_account_id=owner.id, name="Legacy route", spec=spec
            )
            await workflows.publish_version(
                db,
                tenant_id=tenant.id,
                workflow_id=flow.id,
                spec=spec,
                spec_hash="legacy-route",
                source="web",
                published_by=owner.id,
            )
            run_id = await db.scalar(
                text(
                    "INSERT INTO workflow_runs "
                    "(tenant_id, workflow_id, version, number, status, triggered_by, "
                    "trigger_kind, trigger_key, budget_usd) "
                    "VALUES (:tenant, :workflow, 1, 1, 'running', "
                    "jsonb_build_object('kind', 'person', 'account_id', CAST(:owner AS text)), "
                    "'manual', 'manual', 5) RETURNING id"
                ),
                {"tenant": tenant.id, "workflow": flow.id, "owner": str(owner.id)},
            )
            step_id = str(
                await db.scalar(
                    text(
                        "INSERT INTO workflow_steps (tenant_id, run_id, node_id, status) "
                        "VALUES (:tenant, :run, 'a', 'running') RETURNING id"
                    ),
                    {"tenant": tenant.id, "run": run_id},
                )
            )
        alias_sections = []
        for checked_name in ("default", "daimon"):
            result = await asyncio.to_thread(
                CliRunner().invoke,
                app,
                [
                    "agents",
                    "--tenant",
                    str(tenant.id),
                    "backend",
                    "check",
                    checked_name,
                    "--to",
                    "anthropic",
                    "--json",
                ],
            )
            assert result.exit_code == 1, (checked_name, result.output, result.exception)
            sections = json.loads(result.output[result.output.index('{\n  "sections"') :])[
                "sections"
            ]
            assert any(
                row["ref"] == step_id and row["verdict"] == "breaks"
                for row in sections["claimed_work"]
            )
            assert any(
                row["ref"] == "Legacy route/a" and row["verdict"] == "listed"
                for row in sections["workflow_steps"]
            )
            alias_sections.append((sections["claimed_work"], sections["workflow_steps"]))
        assert alias_sections[0] == alias_sections[1]
        require_capability = await asyncio.to_thread(
            CliRunner().invoke,
            app,
            [
                "agents",
                "--tenant",
                str(tenant.id),
                "backend",
                "settings",
                "Research",
                "--require",
                "multiagent",
                "--yes",
            ],
        )
        assert require_capability.exit_code == 0, (
            require_capability.output,
            require_capability.exception,
        )
        capability_check = await asyncio.to_thread(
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
                "openai",
                "--json",
            ],
        )
        assert capability_check.exit_code == 1, (
            capability_check.output,
            capability_check.exception,
        )
        capability_rows = json.loads(
            capability_check.output[capability_check.output.index('{\n  "sections"') :]
        )["sections"]
        assert capability_rows["target"][0]["verdict"] == "breaks"
        assert "multiagent" in capability_rows["target"][0]["reason"]
        assert "gpt-5.5" not in offered_models("openai")
        async with sessions.begin() as db:
            saved_identity = (
                await db.execute(
                    text(
                        "SELECT agent_id FROM agent_backend_revision "
                        "WHERE tenant_id = :tenant AND agent_name = 'Research' "
                        "ORDER BY local DESC LIMIT 1"
                    ),
                    {"tenant": tenant.id},
                )
            ).scalar_one()
            saved = await agent_backends.current(db, tenant.id, saved_identity)
            assert saved is not None
            await agent_backends.put_revision(
                db,
                tenant_id=tenant.id,
                agent_id=saved_identity,
                local=saved.local + 1,
                backend="openai",
                model="gpt-5.5",
                profile=PERSISTENT_WORKSPACE.profile_id,
                digest="old-model",
                previous_local=saved.local,
                agent_name="Research",
                preview_digest="old-model",
            )
        historical_model = await asyncio.to_thread(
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
                "anthropic",
                "--json",
            ],
        )
        assert '{\n  "sections"' in historical_model.output, (
            historical_model.output,
            historical_model.exception,
        )
        historical_rows = json.loads(
            historical_model.output[historical_model.output.index('{\n  "sections"') :]
        )["sections"]
        assert historical_rows["target"][0]["verdict"] == "listed"
        assert "gpt-5.5" in historical_rows["backend"][0]["reason"]
        historical_switch = await asyncio.to_thread(
            CliRunner().invoke,
            app,
            [
                "agents",
                "--tenant",
                str(tenant.id),
                "backend",
                "set",
                "Research",
                "anthropic",
                "--dry-run",
            ],
        )
        assert historical_switch.exit_code == 0, (
            historical_switch.output,
            historical_switch.exception,
        )
        deny_agent_reads[0] = True
        denied_lookup = await asyncio.to_thread(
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
                "anthropic",
                "--json",
            ],
        )
        assert denied_lookup.exit_code == 1, denied_lookup.output
        denied_rows = json.loads(
            denied_lookup.output[denied_lookup.output.index('{\n  "sections"') :]
        )
        assert denied_rows["complete"] is False
        assert denied_rows["sections"]["target"][0]["verdict"] == "unknown"
        assert remote_calls and all(method == "GET" for method, _ in remote_calls)
        assert all(path.startswith(("/v1/agents", "/v1/environments")) for _, path in remote_calls)
    finally:
        server.shutdown()
        server.server_close()
        worker.join(timeout=2)
        async with sessions.begin() as db:
            await db.execute(text("DELETE FROM tenants WHERE id = :id"), {"id": tenant.id})
            if reader_role_created:
                await db.execute(text(f"DROP OWNED BY {reader_role}"))
                await db.execute(text(f"DROP ROLE {reader_role}"))
        await engine.dispose()
