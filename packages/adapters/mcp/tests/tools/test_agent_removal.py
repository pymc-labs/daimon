from __future__ import annotations

import re
import uuid
from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import SkillListResponse
from daimon.adapters.mcp.auth.resolver import AuthIdentity, Role
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.agent_removal import (
    _detach_mcp_server_impl,
    _list_agent_keys_impl,
    _remove_agent_key_impl,
    _remove_skill_impl,
)
from daimon.adapters.mcp.tools.agents import AgentInfo
from daimon.core.defaults.mcp_merge import DAIMON_MCP_SERVER_NAME
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import DeploymentDefault, TenantScopeRef
from daimon.core.space_reads import Switch
from daimon.core.stores.agent_files import put_agent_file
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.user_skills import load_user_skill, upsert_user_skill
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent, ma_agent_payload
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    build_no_retry_anthropic,
    json_body,
    list_response,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import auth_identity

_ALLOW_ALL: dict[str, Any] = {"enabled": True, "permission_policy": {"type": "always_allow"}}


def _keys_identity(
    account_id: uuid.UUID, tenant_id: uuid.UUID, role: Role = Role.ADMIN, **fields: Any
) -> AuthIdentity:
    """An identity whose request read the `spaces` switch Off: today's keys by agent."""
    return auth_identity(account_id, tenant_id, role, spaces=Switch(False), **fields)


def _make_settings() -> MagicMock:
    settings = MagicMock()
    settings.mcp.public_url = None
    return settings


def _runtime(
    client: AsyncAnthropic,
    *,
    session_factory: async_sessionmaker[AsyncSession] | MagicMock | None = None,
) -> McpRuntime:
    return McpRuntime(
        session_factory=session_factory if session_factory is not None else MagicMock(),
        client=client,  # type: ignore[arg-type]
        settings=_make_settings(),  # type: ignore[arg-type]
        deployment_default=DeploymentDefault(),
        fernet=None,
    )


def _conflict_response() -> httpx.Response:
    """MA's 409 stale-version conflict shape (mirrors test_agents.py)."""
    return httpx.Response(
        409,
        json={
            "type": "error",
            "error": {
                "type": "invalid_request_error",
                "message": "Concurrent modification detected. Please fetch the latest version and retry.",
            },
        },
    )


def _spec_agent_router(
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID | None,
    agent_name: str,
    agent_id: str = "ag_removal",
    mcp_servers: list[dict[str, Any]] | None = None,
    tools: list[dict[str, Any]] | None = None,
    skills: list[dict[str, Any]] | None = None,
    managed: bool = False,
    vaults: dict[str, list[str]] | None = None,
) -> tuple[dict[str, Any], list[str], AsyncAnthropic]:
    """MARouter + fake client for one agent; captures the PATCH body and a
    request log (method+path) so tests can assert zero requests were issued.
    `managed` stamps the reconciler's provenance marker, i.e. a seeded agent.
    `vaults` maps each vault's display name to the URLs of its static
    credentials; a credential delete removes its URL from the list."""
    held = vaults if vaults is not None else {}
    names = list(held)
    listed: dict[str, tuple[str, str]] = {}
    captured: dict[str, Any] = {}
    request_log: list[str] = []
    metadata = {"daimon_tenant": str(tenant_id), "daimon_name": agent_name}
    if account_id is not None:
        metadata["daimon_account"] = str(account_id)
    if managed:
        metadata["daimon_managed"] = "true"

    def _agent_payload() -> dict[str, Any]:
        return ma_agent_payload(
            id=agent_id,
            name=agent_name,
            mcp_servers=mcp_servers or [],
            tools=tools or [],
            skills=skills or [],
            metadata=metadata,
        )

    def on_list(_req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        request_log.append("GET /v1/agents")
        return list_response([_agent_payload()])

    def on_retrieve(_req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        request_log.append("GET /v1/agents/{id}")
        return httpx.Response(200, json=_agent_payload())

    def on_update(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        request_log.append("POST /v1/agents/{id}")
        captured.update(json_body(req))
        return httpx.Response(200, json=ma_agent_payload(id=agent_id, name=agent_name))

    def on_list_vaults(_req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        rows = [
            {
                "id": f"vlt_{index}",
                "type": "vault",
                "display_name": name,
                "metadata": {},
                "archived_at": None,
                "created_at": "2026-10-01T00:00:00Z",
                "updated_at": "2026-10-01T00:00:00Z",
            }
            for index, name in enumerate(names)
        ]
        return list_response(rows)

    def on_list_credentials(_req: httpx.Request, m: re.Match[str]) -> httpx.Response:
        name = names[int(m["index"])]
        for slot, url in enumerate(held[name]):
            listed[f"vcrd_{m['index']}_{slot}"] = (name, url)
        rows = [
            {
                "id": f"vcrd_{m['index']}_{slot}",
                "type": "vault_credential",
                "vault_id": f"vlt_{m['index']}",
                "display_name": None,
                "metadata": {},
                "created_at": "2026-10-01T00:00:00Z",
                "updated_at": "2026-10-01T00:00:00Z",
                "auth": {"type": "static_bearer", "mcp_server_url": url},
            }
            for slot, url in enumerate(held[name])
        ]
        return list_response(rows)

    def on_delete_credential(_req: httpx.Request, m: re.Match[str]) -> httpx.Response:
        request_log.append("DELETE /v1/vaults/{id}/credentials/{id}")
        name, url = listed.pop(m["cid"])
        held[name].remove(url)
        return httpx.Response(200, json={"id": m["cid"], "type": "vault_credential_deleted"})

    router = MARouter()
    router.add("GET", r"/v1/agents", on_list)
    router.add("GET", r"/v1/agents/([^/]+)", on_retrieve)
    router.add("POST", r"/v1/agents/([^/]+)", on_update)
    router.add("GET", r"/v1/vaults$", on_list_vaults)
    router.add("GET", r"/v1/vaults/vlt_(?P<index>\d+)/credentials$", on_list_credentials)
    router.add(
        "DELETE",
        r"/v1/vaults/vlt_\d+/credentials/(?P<cid>[^/]+)$",
        on_delete_credential,
    )
    return captured, request_log, build_fake_anthropic(router.dispatch)


async def _make_tenant_with_default_agent(
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    agent_name: str | None,
) -> uuid.UUID:
    async with db_session_factory() as session, session.begin():
        tenant = await make_tenant(session, platform="discord")
        if agent_name is not None:
            await set_fields(
                session,
                scope=TenantScopeRef(tenant_id=tenant.id),
                tenant_id=tenant.id,
                agent_name=agent_name,
                mode="agent",
            )
    return tenant.id


# ---------------------------------------------------------------------------
# detach_mcp_server
# ---------------------------------------------------------------------------


async def test_detach_mcp_server_impl_removes_server_and_matching_toolset(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name=None)
    account_id = uuid.uuid4()
    captured, _log, client = _spec_agent_router(
        tenant_id=tenant_id,
        account_id=account_id,
        agent_name="demo",
        mcp_servers=[{"name": "ctx7", "type": "url", "url": "https://ctx7.example/mcp"}],
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "ctx7",
                "configs": [],
                "default_config": _ALLOW_ALL,
            },
            {
                "type": "agent_toolset_20260401",
                "configs": [],
                "default_config": _ALLOW_ALL,
            },
        ],
    )

    auth = auth_identity(account_id, tenant_id, token_kind="cli")
    result = await _detach_mcp_server_impl(
        _runtime(client, session_factory=db_session_factory),
        auth,
        agent_name="demo",
        server_name="ctx7",
    )

    assert isinstance(result, AgentInfo)
    assert captured.get("mcp_servers") == [], "the detached server must be gone from mcp_servers"
    tool_types_and_names = [
        (t.get("type"), t.get("mcp_server_name")) for t in captured.get("tools", [])
    ]
    assert ("mcp_toolset", "ctx7") not in tool_types_and_names, (
        "the matching mcp_toolset entry must be removed alongside the server"
    )
    assert ("agent_toolset_20260401", None) in tool_types_and_names, "other tools must be preserved"


async def test_detach_mcp_server_impl_raises_when_not_attached_and_issues_no_update(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = uuid.uuid4()
    account_id = uuid.uuid4()
    _captured, request_log, client = _spec_agent_router(
        tenant_id=tenant_id,
        account_id=account_id,
        agent_name="demo",
        mcp_servers=[{"name": "other", "type": "url", "url": "https://other.example/mcp"}],
    )

    auth = auth_identity(account_id, tenant_id, token_kind="cli")
    with pytest.raises(ToolError, match="other"):
        await _detach_mcp_server_impl(
            _runtime(client, session_factory=db_session_factory),
            auth,
            agent_name="demo",
            server_name="ctx7",
        )
    assert "POST /v1/agents/{id}" not in request_log, (
        "a typo'd server name must not issue an update"
    )


async def test_detach_mcp_server_impl_rejects_reserved_server_before_any_request() -> None:
    _captured, request_log, client = _spec_agent_router(
        tenant_id=uuid.uuid4(), account_id=uuid.uuid4(), agent_name="demo"
    )

    auth = auth_identity(uuid.uuid4(), uuid.uuid4(), token_kind="cli")
    with pytest.raises(ToolError, match="reserved"):
        await _detach_mcp_server_impl(
            _runtime(client), auth, agent_name="demo", server_name=DAIMON_MCP_SERVER_NAME
        )
    assert request_log == [], "the reserved-name guard must fire before any agent lookup"


async def test_detach_mcp_server_impl_lets_an_admin_detach_from_the_seeded_agent(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The token form attaches to built-in Daimon for any member, so the undo
    must reach it too: an admin can disconnect a server from the seeded agent
    (the case a rejected Notion token left stuck)."""
    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name="daimon")
    captured, _log, client = _spec_agent_router(
        tenant_id=tenant_id,
        account_id=None,
        agent_name="daimon",
        mcp_servers=[{"name": "notion", "type": "url", "url": "https://mcp.notion.com/mcp"}],
        managed=True,
    )

    auth = auth_identity(uuid.uuid4(), tenant_id, token_kind="cli")
    await _detach_mcp_server_impl(
        _runtime(client, session_factory=db_session_factory),
        auth,
        agent_name="daimon",
        server_name="notion",
    )
    assert captured.get("mcp_servers") == [], "an admin's detach reaches the seeded agent"


async def test_detach_mcp_server_impl_refuses_non_admin_on_the_seeded_agent(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name=None)
    _captured, request_log, client = _spec_agent_router(
        tenant_id=tenant_id,
        account_id=None,
        agent_name="daimon",
        mcp_servers=[{"name": "notion", "type": "url", "url": "https://mcp.notion.com/mcp"}],
        managed=True,
    )

    auth = auth_identity(uuid.uuid4(), tenant_id, role=Role.USER)
    with pytest.raises(ToolError, match="needs an admin"):
        await _detach_mcp_server_impl(
            _runtime(client, session_factory=db_session_factory),
            auth,
            agent_name="daimon",
            server_name="notion",
        )
    assert "POST /v1/agents/{id}" not in request_log, "a refused detach issues no update"


async def test_detach_mcp_server_impl_forgets_the_shared_token_for_that_url(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A re-attach at the same URL must not silently reuse a token that was
    just rejected, so the agent-scoped credential row goes with the server."""
    from cryptography.fernet import Fernet, MultiFernet
    from daimon.core.agent_mcp_credentials import (
        resolve_agent_mcp_credentials,
        save_agent_mcp_credential,
    )

    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name=None)
    account_id = uuid.uuid4()
    _captured, _log, client = _spec_agent_router(
        tenant_id=tenant_id,
        account_id=account_id,
        agent_name="demo",
        mcp_servers=[{"name": "notion", "type": "url", "url": "https://mcp.notion.com/mcp/"}],
    )
    fernet = MultiFernet([Fernet(Fernet.generate_key())])
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_removal")
    await save_agent_mcp_credential(
        sessionmaker=db_session_factory,
        fernet=fernet,
        tenant_id=tenant_id,
        agent_id=agent_id,
        mcp_server_url="https://mcp.notion.com/mcp",
        plaintext_token="ntn_rejected",
    )

    auth = auth_identity(account_id, tenant_id, token_kind="cli")
    await _detach_mcp_server_impl(
        _runtime(client, session_factory=db_session_factory),
        auth,
        agent_name="demo",
        server_name="notion",
    )

    remaining = await resolve_agent_mcp_credentials(
        sessionmaker=db_session_factory, fernet=fernet, tenant_id=tenant_id, agent_id=agent_id
    )
    assert remaining == (), "the stored token for the detached URL must be gone"


async def test_detach_mcp_server_impl_removes_the_tokens_copies_from_callers_vaults(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Every caller's vault holds a copy of a bridge key, mirrored in at
    session create. Detaching the key's server must remove those copies, and
    leave another agent's own key for the same server where it is."""
    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name=None)
    account_id, caller = uuid.uuid4(), uuid.uuid4()
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_removal")
    other_agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_other")
    bridge = "https://bridge.internal.example/mcp"
    daimon_url = "https://daimon.example/mcp"
    vaults = {
        f"daimon-mcp:{account_id}:{agent_id}": [daimon_url, bridge],
        f"daimon-mcp:{caller}:{agent_id}": [daimon_url, bridge],
        f"daimon-mcp:{caller}:{other_agent_id}": [daimon_url, bridge],
    }
    _captured, request_log, client = _spec_agent_router(
        tenant_id=tenant_id,
        account_id=account_id,
        agent_name="demo",
        mcp_servers=[{"name": "bridge", "type": "url", "url": bridge}],
        vaults=vaults,
    )
    auth = auth_identity(account_id, tenant_id, token_kind="cli")

    await _detach_mcp_server_impl(
        _runtime(client, session_factory=db_session_factory),
        auth,
        agent_name="demo",
        server_name="bridge",
    )

    assert vaults == {
        f"daimon-mcp:{account_id}:{agent_id}": [daimon_url],
        f"daimon-mcp:{caller}:{agent_id}": [daimon_url],
        f"daimon-mcp:{caller}:{other_agent_id}": [daimon_url, bridge],
    }, "the detached agent's copies go; another agent's own key stays"
    assert request_log.count("DELETE /v1/vaults/{id}/credentials/{id}") == 2


async def test_detach_mcp_server_impl_rejects_non_admin_when_agent_reachable(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    account_id = uuid.uuid4()
    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name="scoped-agent")
    _captured, _log, client = _spec_agent_router(
        tenant_id=tenant_id,
        account_id=account_id,
        agent_name="scoped-agent",
        mcp_servers=[{"name": "ctx7", "type": "url", "url": "https://ctx7.example/mcp"}],
    )

    auth = auth_identity(account_id, tenant_id, role=Role.USER)
    with pytest.raises(ToolError, match="needs an admin"):
        await _detach_mcp_server_impl(
            _runtime(client, session_factory=db_session_factory),
            auth,
            agent_name="scoped-agent",
            server_name="ctx7",
        )


async def test_detach_mcp_server_impl_refuses_non_admin_when_agent_unreachable(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    account_id = uuid.uuid4()
    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name=None)
    captured, _log, client = _spec_agent_router(
        tenant_id=tenant_id,
        account_id=account_id,
        agent_name="unscoped-agent",
        mcp_servers=[{"name": "ctx7", "type": "url", "url": "https://ctx7.example/mcp"}],
    )

    auth = auth_identity(account_id, tenant_id, role=Role.USER)
    with pytest.raises(ToolError, match="admin"):
        await _detach_mcp_server_impl(
            _runtime(client, session_factory=db_session_factory),
            auth,
            agent_name="unscoped-agent",
            server_name="ctx7",
        )
    assert captured == {}, "refusal precedes the agent update"


async def test_detach_mcp_server_impl_retries_once_on_version_conflict(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name=None)
    account_id = uuid.uuid4()
    metadata = {
        "daimon_tenant": str(tenant_id),
        "daimon_name": "demo",
        "daimon_account": str(account_id),
    }
    update_calls: list[int] = []

    def on_list(_req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        return list_response(
            [
                ma_agent_payload(
                    id="ag_conflict",
                    name="demo",
                    mcp_servers=[
                        {"name": "ctx7", "type": "url", "url": "https://ctx7.example/mcp"}
                    ],
                    metadata=metadata,
                )
            ]
        )

    def on_retrieve(_req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        return httpx.Response(
            200,
            json=ma_agent_payload(
                id="ag_conflict",
                name="demo",
                mcp_servers=[{"name": "ctx7", "type": "url", "url": "https://ctx7.example/mcp"}],
                version=1,
                metadata=metadata,
            ),
        )

    def on_update(_req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        update_calls.append(len(update_calls) + 1)
        if len(update_calls) == 1:
            return _conflict_response()
        return httpx.Response(
            200,
            json=ma_agent_payload(id="ag_conflict", name="demo", version=2),
        )

    router = MARouter()
    router.add("GET", r"/v1/agents", on_list)
    router.add("GET", r"/v1/agents/([^/]+)", on_retrieve)
    router.add("POST", r"/v1/agents/([^/]+)", on_update)
    router.add("GET", r"/v1/vaults$", lambda _r, _m: list_response([]))
    client = build_no_retry_anthropic(router)

    auth = auth_identity(account_id, tenant_id, token_kind="cli")
    result = await _detach_mcp_server_impl(
        _runtime(client, session_factory=db_session_factory),
        auth,
        agent_name="demo",
        server_name="ctx7",
    )
    assert isinstance(result, AgentInfo)
    assert len(update_calls) == 2, "must retry exactly once after a version conflict"


# ---------------------------------------------------------------------------
# remove_skill
# ---------------------------------------------------------------------------


async def test_remove_skill_impl_detaches_by_raw_skill_id_preserving_others(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = uuid.uuid4()
    account_id = uuid.uuid4()
    captured, _log, client = _spec_agent_router(
        tenant_id=tenant_id,
        account_id=account_id,
        agent_name="demo",
        skills=[
            {"type": "anthropic", "skill_id": "skill_x", "version": "1"},
            {"type": "anthropic", "skill_id": "skill_y", "version": "1"},
        ],
    )

    auth = auth_identity(account_id, tenant_id, token_kind="cli")
    result = await _remove_skill_impl(
        _runtime(client, session_factory=db_session_factory),
        auth,
        agent_name="demo",
        skill_id="skill_x",
    )

    assert isinstance(result, AgentInfo)
    assert captured.get("skills") == [{"skill_id": "skill_y", "type": "anthropic"}]
    assert "tools" not in captured, "remove_skill must not touch the base tool set"


async def test_remove_skill_impl_detaches_by_resolved_display_name(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = uuid.uuid4()
    account_id = uuid.uuid4()
    metadata = {
        "daimon_tenant": str(tenant_id),
        "daimon_name": "demo",
        "daimon_account": str(account_id),
    }

    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response(
            [
                ma_agent_payload(
                    id="ag_removal",
                    name="demo",
                    skills=[{"type": "custom", "skill_id": "skill_build", "version": "1"}],
                    metadata=metadata,
                )
            ]
        ),
    )
    router.add(
        "GET",
        r"/v1/skills",
        lambda _r, _m: list_response(
            [
                SkillListResponse(
                    id="skill_build",
                    type="custom",
                    display_title=f"{str(tenant_id)[:8]}-build-models",
                    latest_version="1",
                    created_at="2026-04-21T00:00:00Z",
                    updated_at="2026-04-21T00:00:00Z",
                    source="custom",
                ).model_dump(mode="json")
            ]
        ),
    )
    captured: dict[str, Any] = {}

    def on_update(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        captured.update(json_body(req))
        return httpx.Response(200, json=ma_agent_payload(id="ag_removal", name="demo"))

    router.add(
        "GET",
        r"/v1/agents/([^/]+)",
        lambda _r, _m: httpx.Response(
            200,
            json=ma_agent_payload(
                id="ag_removal",
                name="demo",
                skills=[{"type": "custom", "skill_id": "skill_build", "version": "1"}],
                metadata=metadata,
            ),
        ),
    )
    router.add("POST", r"/v1/agents/([^/]+)", on_update)
    client = build_fake_anthropic(router.dispatch)

    auth = auth_identity(account_id, tenant_id, token_kind="cli")
    result = await _remove_skill_impl(
        _runtime(client, session_factory=db_session_factory),
        auth,
        agent_name="demo",
        skill_id="build-models",
    )
    assert isinstance(result, AgentInfo)
    assert captured.get("skills") == [], "resolved display name must match and detach the skill"


async def test_remove_skill_impl_refuses_a_name_two_attached_skills_share(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = uuid.uuid4()
    account_id = uuid.uuid4()
    metadata = {
        "daimon_tenant": str(tenant_id),
        "daimon_name": "demo",
        "daimon_account": str(account_id),
    }
    skills = [
        {"type": "custom", "skill_id": "skill_own", "version": "1"},
        {"type": "custom", "skill_id": "skill_legacy", "version": "latest"},
    ]
    agent = ma_agent(id="ag_removal", name="demo", skills=skills, metadata=metadata)
    titles = {"skill_own": f"{str(tenant_id)[:8]}-build-models", "skill_legacy": "x/build-models"}
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([agent.model_dump(mode="json")]))
    router.add(
        "GET",
        r"/v1/skills",
        lambda _r, _m: list_response(
            [
                SkillListResponse(
                    id=skill_id,
                    type="custom",
                    display_title=title,
                    latest_version="1",
                    created_at="2026-04-21T00:00:00Z",
                    updated_at="2026-04-21T00:00:00Z",
                    source="custom",
                ).model_dump(mode="json")
                for skill_id, title in titles.items()
            ]
        ),
    )
    router.add(
        "GET",
        r"/v1/agents/([^/]+)",
        lambda _r, _m: httpx.Response(200, json=agent.model_dump(mode="json")),
    )
    client = build_fake_anthropic(router.dispatch)

    auth = auth_identity(account_id, tenant_id, is_platform_admin=False)
    with pytest.raises(ToolError, match="more than one skill"):
        await _remove_skill_impl(
            _runtime(client, session_factory=db_session_factory),
            auth,
            agent_name="demo",
            skill_id="build-models",
        )


async def test_remove_skill_impl_raises_when_nothing_matches_listing_attached(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = uuid.uuid4()
    account_id = uuid.uuid4()
    _captured, _log, client = _spec_agent_router(
        tenant_id=tenant_id,
        account_id=account_id,
        agent_name="demo",
        skills=[{"type": "anthropic", "skill_id": "skill_x", "version": "1"}],
    )

    auth = auth_identity(account_id, tenant_id, token_kind="cli")
    with pytest.raises(ToolError, match="skill_x"):
        await _remove_skill_impl(
            _runtime(client, session_factory=db_session_factory),
            auth,
            agent_name="demo",
            skill_id="does-not-exist",
        )


async def test_remove_skill_impl_rejects_system_agent_no_daimon_account(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = uuid.uuid4()
    _captured, _log, client = _spec_agent_router(
        tenant_id=tenant_id,
        account_id=None,
        agent_name="daimon",
        skills=[{"type": "anthropic", "skill_id": "skill_x", "version": "1"}],
    )

    auth = auth_identity(uuid.uuid4(), tenant_id, token_kind="cli")
    with pytest.raises(ToolError, match="system agent"):
        await _remove_skill_impl(
            _runtime(client, session_factory=db_session_factory),
            auth,
            agent_name="daimon",
            skill_id="skill_x",
        )


async def test_remove_skill_impl_rejects_non_admin_when_agent_reachable(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    account_id = uuid.uuid4()
    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name="scoped-agent")
    _captured, _log, client = _spec_agent_router(
        tenant_id=tenant_id,
        account_id=account_id,
        agent_name="scoped-agent",
        skills=[{"type": "anthropic", "skill_id": "skill_x", "version": "1"}],
    )

    auth = auth_identity(account_id, tenant_id, role=Role.USER)
    with pytest.raises(ToolError, match="needs its owner or an admin"):
        await _remove_skill_impl(
            _runtime(client, session_factory=db_session_factory),
            auth,
            agent_name="scoped-agent",
            skill_id="skill_x",
        )


async def test_remove_skill_impl_refuses_non_admin_when_agent_unreachable(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    account_id = uuid.uuid4()
    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name=None)
    captured, _log, client = _spec_agent_router(
        tenant_id=tenant_id,
        account_id=account_id,
        agent_name="unscoped-agent",
        skills=[{"type": "anthropic", "skill_id": "skill_x", "version": "1"}],
    )

    auth = auth_identity(account_id, tenant_id, role=Role.USER)
    with pytest.raises(ToolError, match="admin"):
        await _remove_skill_impl(
            _runtime(client, session_factory=db_session_factory),
            auth,
            agent_name="unscoped-agent",
            skill_id="skill_x",
        )
    assert captured == {}, "refusal precedes the agent update"


async def test_remove_skill_impl_refuses_a_built_in_agent_even_for_an_admin(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = uuid.uuid4()
    _captured, request_log, client = _spec_agent_router(
        tenant_id=tenant_id,
        account_id=uuid.uuid4(),
        agent_name="daimon",
        skills=[{"type": "anthropic", "skill_id": "skill_x", "version": "1"}],
        managed=True,
    )
    auth = auth_identity(uuid.uuid4(), tenant_id, token_kind="cli")
    with pytest.raises(ToolError, match="fork_agent"):
        await _remove_skill_impl(
            _runtime(client, session_factory=db_session_factory),
            auth,
            agent_name="daimon",
            skill_id="skill_x",
        )
    assert "POST /v1/agents/{id}" not in request_log


async def test_remove_skill_impl_forgets_a_skill_added_by_hand(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name=None)
    account_id = uuid.uuid4()
    _captured, _log, client = _spec_agent_router(
        tenant_id=tenant_id,
        account_id=account_id,
        agent_name="demo",
        # Typed "anthropic" only so the router needs no skills listing.
        skills=[{"type": "anthropic", "skill_id": "skill_up", "version": "1"}],
    )
    ledger = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_removal")
    async with db_session_factory.begin() as session:
        await upsert_user_skill(
            session,
            tenant_id=tenant_id,
            principal_id=ledger,
            agent_name="demo",
            name="notes",
            source_repo_url="",
            source_repo_branch="",
            source_path="",
            content_hash="h",
            anthropic_id="skill_up",
            anthropic_latest_version="1",
            source="upload",
        )

    auth = auth_identity(account_id, tenant_id, token_kind="cli")
    await _remove_skill_impl(
        _runtime(client, session_factory=db_session_factory),
        auth,
        agent_name="demo",
        skill_id="skill_up",
    )

    async with db_session_factory() as session:
        row = await load_user_skill(
            session, tenant_id=tenant_id, principal_id=ledger, agent_name="demo", name="notes"
        )
    assert row is None, "a later skill-repo sync must not attach it again"


# ---------------------------------------------------------------------------
# list_agent_keys / remove_agent_key
# ---------------------------------------------------------------------------


def _agent_only_router(
    *,
    tenant_id: uuid.UUID,
    agent_name: str,
    agent_id: str,
    account_id: uuid.UUID | None,
) -> AsyncAnthropic:
    metadata = {"daimon_tenant": str(tenant_id), "daimon_name": agent_name}
    if account_id is not None:
        metadata["daimon_account"] = str(account_id)
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response(
            [ma_agent_payload(id=agent_id, name=agent_name, metadata=metadata)]
        ),
    )
    return build_fake_anthropic(router.dispatch)


def _multi_agent_router(
    *, tenant_id: uuid.UUID, agents: list[tuple[str, str, uuid.UUID | None]]
) -> AsyncAnthropic:
    """agents: list of (agent_id, agent_name, account_id)."""
    payloads: list[dict[str, Any]] = []
    for agent_id, agent_name, account_id in agents:
        metadata = {"daimon_tenant": str(tenant_id), "daimon_name": agent_name}
        if account_id is not None:
            metadata["daimon_account"] = str(account_id)
        payloads.append(ma_agent_payload(id=agent_id, name=agent_name, metadata=metadata))
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response(payloads))
    return build_fake_anthropic(router.dispatch)


async def test_list_agent_keys_impl_returns_sorted_key_names_only(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = uuid.uuid4()
    agent_id = "ag_env"
    client = _agent_only_router(
        tenant_id=tenant_id, agent_name="demo", agent_id=agent_id, account_id=uuid.uuid4()
    )
    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
    async with db_session_factory() as session, session.begin():
        await make_tenant(session, platform="discord", id=tenant_id)
        await set_fields(
            session,
            scope=TenantScopeRef(tenant_id=tenant_id),
            tenant_id=tenant_id,
            agent_name="demo",
            mode="agent",
        )
        await put_agent_file(
            session,
            tenant_id=tenant_id,
            agent_id=agent_uuid,
            key="ZKEY",
            content="v1",
            set_by_account_id=None,
        )
        await put_agent_file(
            session,
            tenant_id=tenant_id,
            agent_id=agent_uuid,
            key="AKEY",
            content="v2",
            set_by_account_id=None,
        )
        await put_agent_file(
            session,
            tenant_id=tenant_id,
            agent_id=agent_uuid,
            key="MKEY",
            content="v3",
            set_by_account_id=None,
        )

    auth = _keys_identity(
        uuid.uuid4(), tenant_id, role=Role.USER, bound_channel_id="C_KEYS", agent_id=agent_uuid
    )
    result = await _list_agent_keys_impl(
        _runtime(client, session_factory=db_session_factory), auth, agent_name="demo"
    )
    assert result == ["AKEY", "MKEY", "ZKEY"], "must return only the three key names, sorted"


async def test_list_agent_keys_impl_returns_empty_list_when_none_set(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name="demo")
    client = _agent_only_router(
        tenant_id=tenant_id, agent_name="demo", agent_id="ag_empty", account_id=uuid.uuid4()
    )

    auth = _keys_identity(
        uuid.uuid4(),
        tenant_id,
        role=Role.USER,
        bound_channel_id="C_KEYS",
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_empty"),
    )
    result = await _list_agent_keys_impl(
        _runtime(client, session_factory=db_session_factory), auth, agent_name="demo"
    )
    assert result == [], "no variables set must return an empty list, not an error"


async def test_list_agent_keys_impl_raises_when_agent_not_found(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = uuid.uuid4()
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([]))
    client = build_fake_anthropic(router.dispatch)

    auth = _keys_identity(uuid.uuid4(), tenant_id, role=Role.USER)
    with pytest.raises(ToolError, match="not found"):
        await _list_agent_keys_impl(
            _runtime(client, session_factory=db_session_factory), auth, agent_name="ghost"
        )


async def test_list_agent_keys_impl_never_returns_a_stored_value(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = uuid.uuid4()
    agent_id = "ag_secret"
    distinctive_value = "sk-super-secret-distinctive-value-9f2a"
    client = _agent_only_router(
        tenant_id=tenant_id, agent_name="demo", agent_id=agent_id, account_id=uuid.uuid4()
    )
    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
    async with db_session_factory() as session, session.begin():
        await make_tenant(session, platform="discord", id=tenant_id)
        await set_fields(
            session,
            scope=TenantScopeRef(tenant_id=tenant_id),
            tenant_id=tenant_id,
            agent_name="demo",
            mode="agent",
        )
        await put_agent_file(
            session,
            tenant_id=tenant_id,
            agent_id=agent_uuid,
            key="API_KEY",
            content=distinctive_value,
            set_by_account_id=None,
        )

    auth = _keys_identity(
        uuid.uuid4(), tenant_id, role=Role.USER, bound_channel_id="C_KEYS", agent_id=agent_uuid
    )
    result = await _list_agent_keys_impl(
        _runtime(client, session_factory=db_session_factory), auth, agent_name="demo"
    )
    assert result == ["API_KEY"]
    assert distinctive_value not in str(result), (
        "the listing must never surface the stored value under any name"
    )


async def test_list_agent_keys_impl_callable_by_non_admin_on_default_agent(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    account_id = uuid.uuid4()
    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name="scoped-agent")
    client = _agent_only_router(
        tenant_id=tenant_id, agent_name="scoped-agent", agent_id="ag_scoped", account_id=account_id
    )

    auth = _keys_identity(
        account_id, tenant_id, role=Role.USER, bound_channel_id="C_KEYS", agent_id=uuid.uuid4()
    )
    result = await _list_agent_keys_impl(
        _runtime(client, session_factory=db_session_factory), auth, agent_name="scoped-agent"
    )
    assert result == [], "a member can list keys of the responder at its verified location"


async def test_remove_agent_key_impl_removes_existing_key(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = uuid.uuid4()
    agent_id = "ag_env"
    client = _agent_only_router(
        tenant_id=tenant_id, agent_name="demo", agent_id=agent_id, account_id=uuid.uuid4()
    )
    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
    async with db_session_factory() as session, session.begin():
        await make_tenant(session, platform="discord", id=tenant_id)
        await put_agent_file(
            session,
            tenant_id=tenant_id,
            agent_id=agent_uuid,
            key="API_KEY",
            content="v1",
            set_by_account_id=None,
        )

    auth = _keys_identity(uuid.uuid4(), tenant_id, token_kind="cli")
    runtime = _runtime(client, session_factory=db_session_factory)
    result = await _remove_agent_key_impl(runtime, auth, agent_name="demo", key="API_KEY")
    assert result.removed is True
    assert result.agent_name == "demo"
    assert result.key == "API_KEY"

    admin = _keys_identity(auth.account_id, tenant_id, token_kind="cli")
    remaining = await _list_agent_keys_impl(runtime, admin, agent_name="demo")
    assert remaining == [], "a follow-up listing must no longer contain the removed key"


def _nowhere(tenant_id: uuid.UUID) -> Any:
    """`place_for` for a call Daimon cannot place."""
    from daimon.core import space_reads
    from daimon.core.call_place import CallPlace

    def place_for(_runtime: object, _auth: object) -> Any:
        return space_reads.at(CallPlace.unknown(tenant_id))

    return place_for


@pytest.mark.parametrize("on", [True, None], ids=["on", "no value"])
async def test_list_and_remove_agent_key_never_reach_the_agents_own_rows_unless_off(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    on: bool | None,
) -> None:
    """Spaces On, the list and the removal are where the call is (`key_saves`): a place with
    no Space lists none of the agent's own keys and removes nothing. With no value for the
    switch both refuse in the one wording, and nothing is removed."""
    from daimon.adapters.mcp.tools import agent_removal
    from daimon.core import space_reads
    from daimon.core.stores.agent_files import list_agent_files

    tenant_id = uuid.uuid4()
    client = _agent_only_router(
        tenant_id=tenant_id, agent_name="demo", agent_id="ag_env", account_id=uuid.uuid4()
    )
    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_env")
    async with db_session_factory() as session, session.begin():
        await make_tenant(session, platform="discord", id=tenant_id)
        await put_agent_file(
            session,
            tenant_id=tenant_id,
            agent_id=agent_uuid,
            key="API_KEY",
            content="v1",
            set_by_account_id=None,
        )
    monkeypatch.setattr(agent_removal, "place_for", _nowhere(tenant_id))
    auth = auth_identity(uuid.uuid4(), tenant_id, token_kind="cli", spaces=Switch(on))
    runtime = _runtime(client, session_factory=db_session_factory)
    if on:
        assert await _list_agent_keys_impl(runtime, auth, agent_name="demo") == []
        removed = await _remove_agent_key_impl(runtime, auth, agent_name="demo", key="API_KEY")
        assert removed.removed is False
    else:
        for call, held in (
            (_list_agent_keys_impl(runtime, auth, agent_name="demo"), "the list of saved keys"),
            (_remove_agent_key_impl(runtime, auth, agent_name="demo", key="API_KEY"), "API_KEY"),
        ):
            with pytest.raises(ToolError) as refused:
                await call
            assert str(refused.value) == space_reads.unknown_key_text(held)
    async with db_session_factory() as session:
        kept = await list_agent_files(session, tenant_id=tenant_id, agent_id=agent_uuid)
    assert [row.key for row in kept] == ["API_KEY"], "the agent's own row is untouched"


async def test_remove_agent_key_removes_only_the_copy_the_list_showed(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Spaces On, a removal acts on the copy `list_agent_keys` last showed at that place,
    kept server side while the tools' answers stay names only: a copy replaced since the list
    is refused, and a key the list showed as one only an admin changes is refused with the
    list's own line. Neither reaches the store."""
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from daimon.adapters.mcp.tools import agent_removal
    from daimon.core import key_saves

    tenant_id = uuid.uuid4()
    client = _agent_only_router(
        tenant_id=tenant_id, agent_name="demo", agent_id="ag_seen", account_id=uuid.uuid4()
    )
    async with db_session_factory() as session, session.begin():
        await make_tenant(session, platform="discord", id=tenant_id)
    monkeypatch.setattr(agent_removal, "place_for", _nowhere(tenant_id))
    space, at = uuid.uuid4(), datetime.now(UTC)
    shown = [
        key_saves.Listed("API_KEY", at, "listed@1", space, True),
        key_saves.Listed("SHARED", at, "listed@2", space, False, key_saves.SHARED_NOTE),
    ]
    asked: list[tuple[str, str | None]] = []

    async def here_at(*_a: object, **_k: object) -> Any:
        return SimpleNamespace(admin=False)

    async def listed(*_a: object, **_k: object) -> list[key_saves.Listed]:
        return shown

    async def remove(_sessions: object, _here: object, *, key: str, version: str | None) -> bool:
        asked.append((key, version))
        raise key_saves.KeySaveRefused("replaced", "since", kind="stale")

    monkeypatch.setattr(key_saves, "here_at", here_at)
    monkeypatch.setattr(key_saves, "listed", listed)
    monkeypatch.setattr(key_saves, "remove", remove)
    auth = auth_identity(uuid.uuid4(), tenant_id, token_kind="cli", spaces=Switch(True))
    runtime = _runtime(client, session_factory=db_session_factory)
    assert await _list_agent_keys_impl(runtime, auth, agent_name="demo") == ["API_KEY", "SHARED"]
    with pytest.raises(ToolError) as stale:
        await _remove_agent_key_impl(runtime, auth, agent_name="demo", key="API_KEY")
    assert str(stale.value) == (
        "API_KEY changed after the keys were listed, so it was not removed. "
        "List the keys again and check with them before removing it."
    )
    assert asked == [("API_KEY", "listed@1")], "the removal names the version listed"
    with pytest.raises(ToolError) as shared:
        await _remove_agent_key_impl(runtime, auth, agent_name="demo", key="SHARED")
    assert str(shared.value) == (
        f"SHARED: {key_saves.SHARED_NOTE} The key is unchanged. Do not retry."
    )
    assert asked == [("API_KEY", "listed@1")], "a shared key never reaches the store"


async def test_remove_agent_key_impl_is_idempotent_when_key_absent(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = uuid.uuid4()
    client = _agent_only_router(
        tenant_id=tenant_id, agent_name="demo", agent_id="ag_env2", account_id=uuid.uuid4()
    )

    auth = _keys_identity(uuid.uuid4(), tenant_id, token_kind="cli")
    result = await _remove_agent_key_impl(
        _runtime(client, session_factory=db_session_factory),
        auth,
        agent_name="demo",
        key="NEVER_SET",
    )
    assert result.removed is False, "removing an absent key must succeed idempotently"


async def test_remove_agent_key_impl_raises_when_agent_not_found(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = uuid.uuid4()
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([]))
    client = build_fake_anthropic(router.dispatch)

    auth = _keys_identity(uuid.uuid4(), tenant_id, role=Role.USER)
    with pytest.raises(ToolError, match="not found"):
        await _remove_agent_key_impl(
            _runtime(client, session_factory=db_session_factory),
            auth,
            agent_name="ghost",
            key="API_KEY",
        )


async def _seed_key_on_default_agent(
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    agent_id: str,
    key: str,
) -> uuid.UUID:
    """A tenant whose default agent is `scoped-agent`, holding one stored key."""
    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name="scoped-agent")
    async with db_session_factory() as session, session.begin():
        await put_agent_file(
            session,
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id),
            key=key,
            content="v1",
            set_by_account_id=None,
        )
    return tenant_id


async def test_remove_agent_key_impl_refuses_non_admin_on_default_agent_and_deletes_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Adding a key is open; taking one away from everyone is not. The key has
    to survive the refusal — a gate that refuses after deleting is no gate."""
    account_id = uuid.uuid4()
    tenant_id = await _seed_key_on_default_agent(
        db_session_factory, agent_id="ag_scoped2", key="SHARED_KEY"
    )
    client = _agent_only_router(
        tenant_id=tenant_id, agent_name="scoped-agent", agent_id="ag_scoped2", account_id=account_id
    )

    auth = _keys_identity(account_id, tenant_id, role=Role.USER)
    runtime = _runtime(client, session_factory=db_session_factory)
    with pytest.raises(ToolError, match="needs an admin"):
        await _remove_agent_key_impl(runtime, auth, agent_name="scoped-agent", key="SHARED_KEY")

    admin = _keys_identity(account_id, tenant_id, token_kind="cli")
    assert await _list_agent_keys_impl(runtime, admin, agent_name="scoped-agent") == [
        "SHARED_KEY"
    ], "a refused removal must leave the stored key exactly where it was"


async def test_remove_agent_key_impl_allows_admin_on_default_agent(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    account_id = uuid.uuid4()
    tenant_id = await _seed_key_on_default_agent(
        db_session_factory, agent_id="ag_scoped3", key="SHARED_KEY"
    )
    client = _agent_only_router(
        tenant_id=tenant_id, agent_name="scoped-agent", agent_id="ag_scoped3", account_id=account_id
    )

    auth = _keys_identity(account_id, tenant_id, token_kind="cli")
    result = await _remove_agent_key_impl(
        _runtime(client, session_factory=db_session_factory),
        auth,
        agent_name="scoped-agent",
        key="SHARED_KEY",
    )
    assert result.removed is True, (
        "the gate exists to route removal through an admin, not to stop it"
    )


async def test_remove_agent_key_impl_refuses_non_admin_when_agent_unreachable(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An agent nobody has scoped has a blast radius of one agent, so its owner
    can still clean up their own keys without finding an admin."""
    account_id = uuid.uuid4()
    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name=None)
    agent_id = "ag_unscoped_key"
    async with db_session_factory() as session, session.begin():
        await put_agent_file(
            session,
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id),
            key="MY_KEY",
            content="v1",
            set_by_account_id=None,
        )
    client = _agent_only_router(
        tenant_id=tenant_id,
        agent_name="unscoped-agent",
        agent_id=agent_id,
        account_id=account_id,
    )

    auth = _keys_identity(account_id, tenant_id, role=Role.USER)
    with pytest.raises(ToolError, match="admin"):
        await _remove_agent_key_impl(
            _runtime(client, session_factory=db_session_factory),
            auth,
            agent_name="unscoped-agent",
            key="MY_KEY",
        )


async def test_remove_agent_key_impl_succeeds_against_seeded_agent_with_no_daimon_account(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = uuid.uuid4()
    agent_id = "ag_seeded"
    client = _agent_only_router(
        tenant_id=tenant_id, agent_name="daimon", agent_id=agent_id, account_id=None
    )
    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
    async with db_session_factory() as session, session.begin():
        await make_tenant(session, platform="discord", id=tenant_id)
        await put_agent_file(
            session,
            tenant_id=tenant_id,
            agent_id=agent_uuid,
            key="SEEDED_KEY",
            content="v1",
            set_by_account_id=None,
        )

    auth = _keys_identity(uuid.uuid4(), tenant_id, token_kind="cli")
    result = await _remove_agent_key_impl(
        _runtime(client, session_factory=db_session_factory),
        auth,
        agent_name="daimon",
        key="SEEDED_KEY",
    )
    assert result.removed is True, "the system-agent guard must not apply to env-variable removal"


async def test_remove_agent_key_impl_isolates_between_agents_in_same_tenant(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = uuid.uuid4()
    agent_a_id, agent_b_id = "ag_a", "ag_b"
    client = _multi_agent_router(
        tenant_id=tenant_id,
        agents=[
            (agent_a_id, "agent-a", uuid.uuid4()),
            (agent_b_id, "agent-b", uuid.uuid4()),
        ],
    )
    agent_a_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_a_id)
    agent_b_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_b_id)
    async with db_session_factory() as session, session.begin():
        await make_tenant(session, platform="discord", id=tenant_id)
        await put_agent_file(
            session,
            tenant_id=tenant_id,
            agent_id=agent_a_uuid,
            key="SHARED",
            content="a-value",
            set_by_account_id=None,
        )
        await put_agent_file(
            session,
            tenant_id=tenant_id,
            agent_id=agent_b_uuid,
            key="SHARED",
            content="b-value",
            set_by_account_id=None,
        )

    auth = _keys_identity(uuid.uuid4(), tenant_id, token_kind="cli")
    runtime = _runtime(client, session_factory=db_session_factory)
    result = await _remove_agent_key_impl(runtime, auth, agent_name="agent-a", key="SHARED")
    assert result.removed is True

    admin = _keys_identity(auth.account_id, tenant_id, token_kind="cli")
    remaining = await _list_agent_keys_impl(runtime, admin, agent_name="agent-b")
    assert remaining == ["SHARED"], "removing from agent-a must not affect agent-b's SHARED key"


# --- remove-then-add on a shared agent (every name, bindings, personal defaults) ---


def _named_agent_router(
    *, tenant_id: uuid.UUID, display_name: str, routing_name: str, agent_id: str
) -> tuple[AsyncAnthropic, Any]:
    agent = ma_agent(
        id=agent_id,
        name=display_name,
        metadata={"daimon_tenant": str(tenant_id), "daimon_name": routing_name},
    )
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([agent.model_dump(mode="json")]))
    return build_fake_anthropic(router.dispatch), agent


async def _assert_remove_then_add_refused(
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    client: AsyncAnthropic,
    agent: Any,
    agent_name: str,
) -> None:
    """The remove is refused, so the follow-up add is a REPLACEMENT, which is refused too."""
    from daimon.adapters.mcp.tools.credential_requests import (
        _require_key_replacement_allowed,  # pyright: ignore[reportPrivateUsage]
    )
    from daimon.core.stores.agent_files import get_agent_file

    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
    async with db_session_factory() as session, session.begin():
        await put_agent_file(
            session,
            tenant_id=tenant_id,
            agent_id=agent_uuid,
            key="GITLAB_TOKEN",
            content="the-value-in-use",
            set_by_account_id=None,
        )
    runtime = _runtime(client, session_factory=db_session_factory)
    auth = _keys_identity(uuid.uuid4(), tenant_id, role=Role.USER)

    with pytest.raises(ToolError, match="needs an admin"):
        await _remove_agent_key_impl(runtime, auth, agent_name=agent_name, key="GITLAB_TOKEN")
    async with db_session_factory() as session:
        row = await get_agent_file(
            session, tenant_id=tenant_id, agent_id=agent_uuid, key="GITLAB_TOKEN"
        )
    assert row is not None and row.content == "the-value-in-use", "nothing was removed"
    with pytest.raises(ToolError, match="needs (an|a server or workspace) admin"):
        await _require_key_replacement_allowed(runtime, auth, ma_agent=agent, key="GITLAB_TOKEN")


async def test_remove_agent_key_refused_when_the_agent_is_another_accounts_personal_default(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.scope import UserScopeRef
    from daimon.core.stores.tenants import get_tenant
    from daimon.testing.factories import make_account

    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name=None)
    async with db_session_factory() as session, session.begin():
        tenant = await get_tenant(session, tenant_id)
        assert tenant is not None
        other = await make_account(session, tenant=tenant)
        await set_fields(
            session,
            scope=UserScopeRef(account_id=other.id),
            tenant_id=tenant_id,
            agent_name="acme",
        )
    client, agent = _named_agent_router(
        tenant_id=tenant_id, display_name="acme", routing_name="acme", agent_id="ag_acme"
    )
    await _assert_remove_then_add_refused(
        db_session_factory,
        tenant_id=tenant_id,
        agent_id="ag_acme",
        client=client,
        agent=agent,
        agent_name="acme",
    )


async def test_remove_agent_key_refused_while_a_handoff_thread_is_bound_to_the_agent(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.stores.thread_agent_bindings import create_binding

    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name=None)
    async with db_session_factory() as session, session.begin():
        await create_binding(
            session,
            tenant_id=tenant_id,
            platform="discord",
            parent_channel_id="chan-1",
            thread_id="thread-1",
            responder_ma_agent_id="ag_acme",
            responder_name="acme",
            kind="handoff",
        )
    client, agent = _named_agent_router(
        tenant_id=tenant_id, display_name="acme", routing_name="acme", agent_id="ag_acme"
    )
    await _assert_remove_then_add_refused(
        db_session_factory,
        tenant_id=tenant_id,
        agent_id="ag_acme",
        client=client,
        agent=agent,
        agent_name="acme",
    )


async def test_remove_agent_key_refused_when_display_and_routing_names_differ(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """daimon_name 'acme' (what the caller names), display 'Acme Display' (the default)."""
    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name="Acme Display")
    client, agent = _named_agent_router(
        tenant_id=tenant_id, display_name="Acme Display", routing_name="acme", agent_id="ag_acme"
    )
    await _assert_remove_then_add_refused(
        db_session_factory,
        tenant_id=tenant_id,
        agent_id="ag_acme",
        client=client,
        agent=agent,
        agent_name="acme",
    )


async def test_detach_mcp_server_refused_when_display_and_routing_names_differ(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Same single-name gap on detach: the tenant default names the display name."""
    tenant_id = await _make_tenant_with_default_agent(db_session_factory, agent_name="Acme Display")
    agent = ma_agent(
        id="ag_acme",
        name="Acme Display",
        metadata={"daimon_tenant": str(tenant_id), "daimon_name": "acme"},
        mcp_servers=[{"name": "ctx7", "type": "url", "url": "https://ctx7.example/mcp"}],
    )
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([agent.model_dump(mode="json")]))
    auth = auth_identity(uuid.uuid4(), tenant_id, role=Role.USER)
    with pytest.raises(ToolError, match="needs an admin"):
        await _detach_mcp_server_impl(
            _runtime(build_fake_anthropic(router.dispatch), session_factory=db_session_factory),
            auth,
            agent_name="acme",
            server_name="ctx7",
        )
