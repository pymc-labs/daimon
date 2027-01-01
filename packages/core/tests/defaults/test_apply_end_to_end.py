from __future__ import annotations

import io
import json
import re
import shutil
import uuid
import zipfile
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any

import httpx
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import (
    BetaManagedAgentsModelConfig,
)
from daimon.core.config import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.defaults import apply_defaults
from daimon.core.defaults.report import Action
from daimon.core.errors import DefaultsError
from daimon.testing.builders import skill_listed
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.shared_helpers import door_settings
from mux.testing.drivers.anthropic.ma import MARouter, json_body, list_response
from mux.testing.drivers.anthropic.ma import build_fake_anthropic as build_fake_anthropic_http
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_apply_defaults = partial(apply_defaults, dry_run=False, run_preflight=False, settings=None)


_CREATED_AT = datetime(2026, 4, 21, 0, 0, 0, tzinfo=UTC)
_AGENT_MODEL = BetaManagedAgentsModelConfig(id="claude-opus-4-7")


def _write_tree(root: Path) -> None:
    (root / "agents").mkdir(parents=True)
    (root / "environments").mkdir(parents=True)

    (root / "agents" / "daimon.yaml").write_text("name: daimon\nmodel: claude-sonnet-4-6\n")
    (root / "environments" / "default.yaml").write_text("name: default\n")


def _full_router(
    *,
    skills: list[dict[str, Any]] | None = None,
    environments: list[dict[str, Any]] | None = None,
    agents: list[dict[str, Any]] | None = None,
) -> MARouter:
    """Build a router with GET list routes for all three resource kinds.

    Also registers a per-id agent retrieve route: `reconcile_agent`'s update
    path goes through `update_agent_with_version_retry`, which retrieves the
    agent by id before applying the update, in addition to the list call.
    """
    router = MARouter()
    router.add("GET", r"/v1/skills", lambda req, _m: list_response(list(skills or [])))
    router.add("GET", r"/v1/environments", lambda req, _m: list_response(list(environments or [])))
    agents_list = list(agents or [])
    router.add("GET", r"/v1/agents", lambda req, _m: list_response(agents_list))

    def _retrieve_agent(req: httpx.Request, match: re.Match[str]) -> httpx.Response:
        agent_id = match.group(1)
        for agent in agents_list:
            if agent["id"] == agent_id:
                return httpx.Response(200, json=agent)
        return httpx.Response(
            404,
            json={"type": "error", "error": {"type": "not_found_error", "message": "not found"}},
        )

    router.add("GET", r"/v1/agents/([^/]+)", _retrieve_agent)
    return router


async def _get_tenant_id(session_factory: async_sessionmaker[AsyncSession]) -> str:
    """Helper to retrieve the bootstrapped tenant_id as a string."""
    from daimon.core._models import Tenant
    from sqlalchemy import select

    async with session_factory() as s:
        tenant = (await s.execute(select(Tenant).limit(1))).scalar_one()
    return str(tenant.id)


async def test_skill_pass_lists_workspace_once_for_multiple_skills(
    tmp_path: Path, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    for name in ("one", "two", "three"):
        skill_dir = tmp_path / "skills" / name
        skill_dir.mkdir(parents=True)
        (skill_dir / "SKILL.md").write_text(f"---\nname: {name}\ndescription: test\n---\nbody\n")
    calls = 0
    router = _full_router()

    def on_list(req: httpx.Request, _match: object) -> httpx.Response:
        nonlocal calls
        calls += 1
        return list_response([])

    router.routes.insert(0, ("GET", re.compile(r"/v1/skills"), on_list))
    client = build_fake_anthropic_http(router.dispatch)
    report = await apply_defaults(db_session_factory, client, tmp_path, dry_run=True, settings=None)

    assert not report.is_failure()
    assert calls == 1, "skill reconcile and sweep should share one complete workspace view"


async def test_apply_creates_all_on_fresh_db(
    tmp_path: Path, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    _write_tree(tmp_path)
    router = _full_router()
    agent_payload: dict[str, Any] = {}

    router.add(
        "POST",
        r"/v1/environments",
        lambda req, _m: httpx.Response(
            200,
            json=ma_environment(id="env_1", name="default").model_dump(mode="json"),
        ),
    )

    def on_agent_create(req: httpx.Request, _m: object) -> httpx.Response:
        agent_payload.update(json.loads(req.content))
        return httpx.Response(
            200,
            json=ma_agent(
                id="ag_1", name="daimon", model=_AGENT_MODEL, created_at=_CREATED_AT
            ).model_dump(mode="json"),
        )

    router.add("POST", r"/v1/agents", on_agent_create)
    client = build_fake_anthropic_http(router.dispatch)

    report = await _apply_defaults(db_session_factory, client, tmp_path)

    assert report.skills == []
    assert [o.action for o in report.environments] == [Action.CREATED]
    assert [o.action for o in report.agents] == [Action.CREATED]
    assert agent_payload.get("skills") == []


@pytest.mark.parametrize("owned", [False, True])
@pytest.mark.parametrize("dry_run", [False, True])
async def test_defaults_apply_leaves_out_a_server_an_agent_may_not_hold_on_both_agent_paths(
    tmp_path: Path,
    db_session_factory: async_sessionmaker[AsyncSession],
    owned: bool,
    dry_run: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if owned:
        monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "test-key")
    _write_tree(tmp_path)
    (tmp_path / "agents" / "daimon.yaml").write_text(
        "name: daimon\nmodel: claude-sonnet-4-6\n"
        "tools:\n  - type: mcp_toolset\n    mcp_server_name: orchard-ledger\n"
        "mcp_servers:\n  - type: url\n    name: orchard-ledger\n"
        "    url: https://unrelated.example/mcp\n"
    )
    router = _full_router()
    router.add(
        "POST",
        r"/v1/environments",
        lambda req, _m: httpx.Response(
            200, json=ma_environment(id="env_1", name="default").model_dump(mode="json")
        ),
    )
    created: list[str] = []

    def create(request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        created.append(request.content.decode())
        return httpx.Response(200, json=ma_agent(id="ag_1", name="daimon").model_dump(mode="json"))

    router.add("POST", r"/v1/agents", create)
    client = (
        AsyncAnthropic(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER)
        if owned
        else build_fake_anthropic_http(router.dispatch)
    )
    report = await _apply_defaults(
        db_session_factory,
        client,
        tmp_path,
        settings=door_settings("orchard-ledger"),
        dry_run=dry_run,
    )
    assert [outcome.action for outcome in report.agents] == [Action.CREATED], report.agents
    assert not report.is_failure(), "a start never fails on such a server"
    assert not any("orchard-ledger" in body for body in created), created


async def test_apply_second_run_skips_everything(
    tmp_path: Path, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    _write_tree(tmp_path)

    # --- first run: create everything ---
    router1 = _full_router()
    router1.add(
        "POST",
        r"/v1/environments",
        lambda req, _m: httpx.Response(
            200,
            json=ma_environment(id="env_1", name="default").model_dump(mode="json"),
        ),
    )
    router1.add(
        "POST",
        r"/v1/agents",
        lambda req, _m: httpx.Response(
            200,
            json=ma_agent(
                id="ag_1", name="daimon", model=_AGENT_MODEL, created_at=_CREATED_AT
            ).model_dump(mode="json"),
        ),
    )
    first = await _apply_defaults(
        db_session_factory, build_fake_anthropic_http(router1.dispatch), tmp_path
    )
    assert first.skills == []
    assert [o.action for o in first.environments] == [Action.CREATED]
    assert [o.action for o in first.agents] == [Action.CREATED]

    # --- second run: lists return the created resources; no writes expected ---
    tenant_id_str = await _get_tenant_id(db_session_factory)
    existing_env = ma_environment(id="env_1", name="default", tenant_id=tenant_id_str).model_dump(
        mode="json"
    )
    existing_agent = ma_agent(
        id="ag_1",
        name="daimon",
        model=_AGENT_MODEL,
        tenant_id=tenant_id_str,
        created_at=_CREATED_AT,
    ).model_dump(mode="json")
    # No write handlers registered — router raises if anything tries to write.
    # 2-state design: always update when resource found on MA.
    router2 = _full_router(
        environments=[existing_env],
        agents=[existing_agent],
    )
    router2.add(
        "POST",
        r"/v1/environments/env_1",
        lambda req, _m: httpx.Response(200, json=existing_env),
    )
    router2.add(
        "POST",
        r"/v1/agents/ag_1",
        lambda req, _m: httpx.Response(200, json=existing_agent),
    )
    client2 = build_fake_anthropic_http(router2.dispatch)

    second = await _apply_defaults(db_session_factory, client2, tmp_path)

    assert second.skills == []
    assert [o.action for o in second.environments] == [Action.UPDATED]
    assert [o.action for o in second.agents] == [Action.UPDATED]


async def test_apply_hard_fails_when_agent_references_unknown_skill(
    tmp_path: Path, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    (tmp_path / "agents").mkdir(parents=True)
    (tmp_path / "agents" / "daimon.yaml").write_text(
        "name: daimon\nmodel: m\nskills:\n  - type: custom\n    skill_id: missing\n"
    )
    (tmp_path / "environments").mkdir(parents=True)
    (tmp_path / "skills").mkdir(parents=True)
    # Validation (step 3) fires before any network call; router can be empty.
    client = build_fake_anthropic_http(MARouter().dispatch)

    with pytest.raises(DefaultsError, match="unknown skill 'missing'") as refused:
        await _apply_defaults(db_session_factory, client, tmp_path)

    assert "restore skills/missing/SKILL.md" in str(refused.value)
    assert "drop the skill from the agent file" in str(refused.value)


async def test_apply_dry_run_reports_actions_without_writes(
    tmp_path: Path, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    _write_tree(tmp_path)
    # Dry run still checks lists (to determine CREATED vs ADOPTED) but must not write.
    router = _full_router()
    # No create handlers — router raises if anything tries to write.
    client = build_fake_anthropic_http(router.dispatch)

    report = await apply_defaults(db_session_factory, client, tmp_path, dry_run=True, settings=None)

    assert report.skills == []
    assert [o.action for o in report.environments] == [Action.CREATED], (
        "fresh dry run reports environment would be created"
    )
    assert [o.action for o in report.agents] == [Action.CREATED], (
        "fresh dry run reports agent would be created"
    )


async def test_apply_without_config_yaml_reports_empty_system_config(
    tmp_path: Path, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """No config.yaml -> system_config is always empty (no seeding behavior)."""
    _write_tree(tmp_path)  # no config.yaml
    router = _full_router()
    router.add(
        "POST",
        r"/v1/environments",
        lambda req, _m: httpx.Response(
            200,
            json=ma_environment(id="env_1", name="default").model_dump(mode="json"),
        ),
    )
    router.add(
        "POST",
        r"/v1/agents",
        lambda req, _m: httpx.Response(
            200,
            json=ma_agent(
                id="ag_1", name="daimon", model=_AGENT_MODEL, created_at=_CREATED_AT
            ).model_dump(mode="json"),
        ),
    )
    client = build_fake_anthropic_http(router.dispatch)

    report = await _apply_defaults(db_session_factory, client, tmp_path)

    assert report.system_config == []


async def test_apply_reports_failed_without_traceback_when_reconcile_raises_daimon_error(
    tmp_path: Path,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Expected failures (DaimonError / APIError): WARNING log, no exc_info,
    FAILED outcome carrying str(err). Apply must continue past the failing
    resource so later resources still run."""
    import structlog.testing
    from daimon.core.defaults import _reconcile as reconcile_mod
    from daimon.core.errors import DefaultsError

    _write_tree(tmp_path)

    async def boom(*args: object, **kwargs: object) -> object:
        raise DefaultsError("environment blew up on purpose")

    monkeypatch.setattr(reconcile_mod, "reconcile_environment", boom)

    router = _full_router()
    router.add(
        "POST",
        r"/v1/agents",
        lambda req, _m: httpx.Response(
            200,
            json=ma_agent(
                id="ag_1", name="daimon", model=_AGENT_MODEL, created_at=_CREATED_AT
            ).model_dump(mode="json"),
        ),
    )
    client = build_fake_anthropic_http(router.dispatch)

    with structlog.testing.capture_logs() as logs:
        report = await _apply_defaults(db_session_factory, client, tmp_path)

    assert [o.action for o in report.environments] == [Action.FAILED]
    assert report.environments[0].error == "environment blew up on purpose"

    assert [o.action for o in report.agents] == [Action.CREATED]

    matching = [
        r
        for r in logs
        if r.get("event") == "defaults.reconcile_failed" and r.get("kind") == "environment"
    ]
    assert len(matching) == 1, f"expected one environment WARNING log, got {matching}"
    assert matching[0]["log_level"] == "warning"
    assert matching[0]["name"] == "default"
    assert matching[0]["error"] == "environment blew up on purpose"
    assert "exc_info" not in matching[0], "expected failures should not log a traceback"


async def test_apply_reports_failed_with_scrubbed_error_when_reconcile_raises_typeerror(
    tmp_path: Path,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unexpected exceptions (anything not APIError/DaimonError) must not
    abort the whole apply. They surface as FAILED with a scrubbed error
    field (type name only); full traceback goes to stderr via _log.exception."""
    import structlog.testing
    from daimon.core.defaults import _reconcile as reconcile_mod

    _write_tree(tmp_path)

    async def boom(*args: object, **kwargs: object) -> object:
        raise TypeError("internal shape bug")

    monkeypatch.setattr(reconcile_mod, "reconcile_environment", boom)

    router = _full_router()
    router.add(
        "POST",
        r"/v1/agents",
        lambda req, _m: httpx.Response(
            200,
            json=ma_agent(
                id="ag_1", name="daimon", model=_AGENT_MODEL, created_at=_CREATED_AT
            ).model_dump(mode="json"),
        ),
    )
    client = build_fake_anthropic_http(router.dispatch)

    with structlog.testing.capture_logs() as logs:
        report = await _apply_defaults(db_session_factory, client, tmp_path)

    assert [o.action for o in report.environments] == [Action.FAILED]
    assert report.environments[0].error == "internal error: TypeError"

    assert [o.action for o in report.agents] == [Action.CREATED]

    matching = [r for r in logs if r.get("event") == "defaults.reconcile_unexpected"]
    assert len(matching) == 1, f"expected one ERROR log, got {matching}"
    assert matching[0]["log_level"] == "error"
    assert matching[0]["kind"] == "environment"
    assert matching[0]["name"] == "default"
    assert matching[0].get("exc_info") is True, "unexpected exceptions must log with traceback"


@pytest.mark.parametrize("holder", ["published workflow", "self-hosted agent record"])
async def test_a_skill_that_leaves_the_defaults_stays_in_the_library(
    tmp_path: Path, db_session_factory: async_sessionmaker[AsyncSession], holder: str
) -> None:
    """An upgrade never deletes a skill: these two hold one where no agent list shows it."""
    from daimon.core import mux_compat
    from daimon.core.defaults.owned import owned_scope
    from daimon.core.defaults.provisioning import verify_tenant_defaults
    from daimon.core.defaults.report import classify_verification
    from daimon.core.ma_identity import derive_tenant_uuid
    from daimon.core.stores import workflows
    from daimon.testing.factories import make_account, make_tenant
    from mux.contracts.ids import ModelRef, SkillRef
    from mux.contracts.resources import AgentSpec

    skills: list[dict[str, Any]] = []
    versions: list[str] = []
    router = MARouter()
    router.add("GET", r"/v1/skills", lambda _r, _m: list_response(list(skills)))
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([]))
    router.add("GET", r"/v1/environments", lambda _r, _m: list_response([]))

    def create_skill(request: httpx.Request, _m: object) -> httpx.Response:
        title = re.search(rb'name="display_title"\r\n\r\n([^\r]+)', request.content)
        assert title is not None
        skills.append(
            skill_listed(id="sk_a", display_title=title[1].decode()).model_dump(mode="json")
        )
        versions.append("1")
        return httpx.Response(200, json=skills[-1])

    def version_row(version: str) -> dict[str, str]:
        texts = {"name": "a", "description": "t", "directory": "a", "skill_id": "sk_a"}
        row = {"id": f"v{version}", "version": version, "type": "skill_version"}
        return texts | row | {"created_at": _CREATED_AT.isoformat()}

    def publish(_r: httpx.Request, _m: object) -> httpx.Response:
        versions.append(str(len(versions) + 1))
        return httpx.Response(200, json=version_row(versions[-1]))

    def delete_version(_r: httpx.Request, match: re.Match[str]) -> httpx.Response:
        versions.remove(match[1])
        return httpx.Response(200, json={"id": match[1], "type": "skill_version_deleted"})

    def delete_skill(_r: httpx.Request, _m: object) -> httpx.Response:
        skills.clear()
        return httpx.Response(200, json={"id": "sk_a", "type": "skill_deleted"})

    def download(_r: httpx.Request, _m: object) -> httpx.Response:
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w") as zipped:
            zipped.writestr("a/SKILL.md", (folder / "SKILL.md").read_text())
        return httpx.Response(200, content=archive.getvalue())

    router.add("POST", r"/v1/skills", create_skill)
    router.add("POST", r"/v1/skills/sk_a/versions", publish)
    router.add("GET", r"/v1/skills/sk_a/versions/v1/content", download)
    router.add(
        "GET",
        r"/v1/skills/sk_a/versions",
        lambda _r, _m: list_response([version_row(v) for v in versions]),
    )
    router.add("DELETE", r"/v1/skills/sk_a/versions/([^/]+)", delete_version)
    router.add("DELETE", r"/v1/skills/sk_a", delete_skill)
    client = build_fake_anthropic_http(router.dispatch)

    folder = tmp_path / "skills" / "a"

    def add_folder() -> None:
        folder.mkdir(parents=True)
        (folder / "SKILL.md").write_text("---\nname: a\ndescription: t\n---\nb\n")

    tenant_id = derive_tenant_uuid(platform="cli", workspace_id="local")
    async with db_session_factory() as session, session.begin():
        tenant = await make_tenant(session, platform="cli", workspace_id="local", id=tenant_id)
        account = await make_account(session, tenant=tenant)
    apply = partial(_apply_defaults, db_session_factory, client, tmp_path)
    add_folder()
    assert not (await apply()).is_failure()

    if holder == "published workflow":
        async with db_session_factory() as session, session.begin():
            workflow = await workflows.create_workflow(
                session,
                tenant_id=tenant_id,
                owner_account_id=account.id,
                name="weekly",
                spec={},
            )
            await workflows.publish_version(
                session,
                tenant_id=tenant_id,
                workflow_id=workflow.id,
                spec={},
                spec_hash="h",
                source="chat",
                published_by=account.id,
                skills={"step": {"sk_a": "1"}},
            )
    else:
        await mux_compat.create_owned_agent(
            client,
            AgentSpec(
                name="record",
                model=ModelRef(provider="selfhosted", id="gpt-6-luna"),
                skills=(SkillRef(id="sk_a", version="1", source="custom"),),
            ),
            scope=owned_scope(tenant_id, None),
            records=db_session_factory,
        )

    shutil.rmtree(folder)
    verified = await verify_tenant_defaults(
        client, db_session_factory, tmp_path, tenant_id=tenant_id, settings=None
    )
    assert not (await apply()).is_failure()

    assert [row["id"] for row in skills] == ["sk_a"] and versions == ["1"]
    assert classify_verification(verified).status == "in_sync"

    add_folder()
    again = await apply()

    assert [(o.name, o.anthropic_id) for o in again.skills] == [("a", "sk_a")]
    assert [row["id"] for row in skills] == ["sk_a"]


async def test_a_skill_that_leaves_the_defaults_stays_on_the_agents_that_hold_it(
    tmp_path: Path, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    from daimon.core.session_snapshot import hash_skills
    from daimon.core.stores.seeded_skills import list_seeded_skill_names

    (tmp_path / "agents").mkdir()
    (tmp_path / "environments").mkdir()
    (tmp_path / "environments" / "default.yaml").write_text("name: default\n")

    def write_tree(*names: str) -> None:
        refs = "".join(f"  - type: custom\n    skill_id: {name}\n" for name in names)
        (tmp_path / "agents" / "daimon.yaml").write_text(
            f"name: daimon\nmodel: claude-sonnet-4-6\nskills:\n{refs}"
        )
        for name in ("a", "b", "c"):
            folder = tmp_path / "skills" / name
            shutil.rmtree(folder, ignore_errors=True)
            if name in names:
                folder.mkdir(parents=True)
                (folder / "SKILL.md").write_text(f"---\nname: {name}\ndescription: t\n---\nb\n")

    # A provider that remembers what apply writes; a delete has no route and raises.
    skills: list[dict[str, Any]] = []
    agents: list[dict[str, Any]] = []
    environments: list[dict[str, Any]] = []
    router = MARouter()
    router.add("GET", r"/v1/skills", lambda _r, _m: list_response(list(skills)))
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response(list(agents)))
    router.add("GET", r"/v1/environments", lambda _r, _m: list_response(list(environments)))
    router.add("GET", r"/v1/agents/ag_1", lambda _r, _m: httpx.Response(200, json=agents[0]))

    def create_skill(request: httpx.Request, _m: object) -> httpx.Response:
        title = re.search(rb'name="display_title"\r\n\r\n([^\r]+)', request.content)
        assert title is not None
        name = title[1].decode()
        row = skill_listed(id=f"sk_{name.rsplit('-', 1)[-1]}", display_title=name)
        skills.append(row.model_dump(mode="json"))
        return httpx.Response(200, json=skills[-1])

    def save_agent(request: httpx.Request, _m: object) -> httpx.Response:
        body = json_body(request)
        before = agents[0] if agents else ma_agent(id="ag_1", name="daimon").model_dump(mode="json")
        after = before | {k: v for k, v in body.items() if k not in ("model", "metadata")}
        after["metadata"] = (before["metadata"] if agents else {}) | body.get("metadata", {})
        after["skills"] = [
            {"version": "latest"} | skill for skill in body.get("skills", before["skills"])
        ]
        after["model"] = _AGENT_MODEL.model_dump(mode="json")
        after["version"] = before["version"] + 1 if agents else 1
        agents[:] = [after]
        return httpx.Response(200, json=after)

    def save_environment(request: httpx.Request, _m: object) -> httpx.Response:
        row = ma_environment(id="env_1", name="default").model_dump(mode="json")
        row["metadata"] = json_body(request).get("metadata", {})
        environments[:] = [row]
        return httpx.Response(200, json=row)

    router.add("POST", r"/v1/skills", create_skill)
    router.add("POST", r"/v1/agents", save_agent)
    router.add("POST", r"/v1/agents/ag_1", save_agent)
    router.add("POST", r"/v1/environments", save_environment)
    router.add("POST", r"/v1/environments/env_1", save_environment)
    client = build_fake_anthropic_http(router.dispatch)

    write_tree("a", "b", "c")
    first = await _apply_defaults(db_session_factory, client, tmp_path)
    assert not first.is_failure(), first
    held_before = hash_skills(ma_agent(id="ag_1", skills=agents[0]["skills"]).skills)

    write_tree("a", "c")
    second = await _apply_defaults(db_session_factory, client, tmp_path)

    assert not second.is_failure(), second
    assert [outcome.action for outcome in second.agents] == [Action.UPDATED]
    assert [skill["skill_id"] for skill in agents[0]["skills"]] == ["sk_a", "sk_c", "sk_b"]
    # Claude conversations compare the set, not the order.
    assert hash_skills(ma_agent(id="ag_1", skills=agents[0]["skills"]).skills) == held_before
    tenant_id = uuid.UUID(await _get_tenant_id(db_session_factory))
    async with db_session_factory() as session:
        assert set(await list_seeded_skill_names(session, tenant_id=tenant_id)) == {"a", "c"}

    third = await _apply_defaults(db_session_factory, client, tmp_path)

    assert [o.action for o in (*third.skills, *third.environments, *third.agents)] == [
        Action.SKIPPED
    ] * 4, third
