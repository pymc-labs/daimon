"""The thin per-tool wrappers in register_hub_tools resolve, delegate, and reject
foreign daimon ids the same way ask does -- driven over the wire, not called directly."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import httpx
import pytest
from daimon.adapters.mcp.hub.app import build_hub_app
from daimon.adapters.mcp.hub.claims import encode_hub_claims
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.defaults.metadata import MA_METADATA_KEY_ACCOUNT
from daimon.core.hub_identity import HubTenant
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.access_policy import set_access_policy
from daimon.testing import AGENT_ID, build_turn_router
from daimon.testing.factories import make_ledger_entry, make_platform_principal, make_tenant
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from mux.testing.drivers.anthropic.ma import (
    build_fake_anthropic,
    json_body,
    list_response,
    make_fake_memory_store_handler,
    session_response,
)
from mux.testing.drivers.anthropic.ma_models import ma_session
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_turn_parity import _call_tool, _runtime

_TOKEN = "tok"
_HANDLE = "ses_wrap_001"
_THEIR_HANDLE = "ses_theirs"
_OTHER_ACCOUNT = str(uuid.uuid4())


def _foreign_daimon_id() -> str:
    """A well-formed daimon_id derived from a tenant that isn't in the caller's
    HubIdentity -- indistinguishable from a nonexistent one to _resolve_daimon."""
    return str(derive_agent_uuid(tenant_id=uuid.uuid4(), ma_agent_id=AGENT_ID))


def _session_payload(session_id: str, *, account_id: str) -> dict[str, Any]:
    return ma_session(
        id=session_id,
        agent_id=AGENT_ID,
        environment_id="env_parity_test",
        metadata={"daimon_agent_chat": "true", MA_METADATA_KEY_ACCOUNT: account_id},
    ).model_dump(mode="json")


async def _hub_app(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    funded: bool = True,
    policy: TenantAccessPolicy | None = None,
    session_requests: list[dict[str, Any]] | None = None,
    personal_memory_requests: list[str] | None = None,
) -> tuple[Any, str, HubTenant]:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="g1")
    principal = await make_platform_principal(
        db_session, platform="discord", external_id="u1", tenant=tenant
    )
    if funded:
        await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    if policy is not None:
        await set_access_policy(db_session, tenant_id=tenant.id, policy=policy)
    await db_session.commit()

    hub_tenant = HubTenant(
        tenant_id=tenant.id,
        account_id=principal.account_id,
        workspace_id="g1",
        workspace_name="PyMC",
    )
    claims = encode_hub_claims(platform="discord", platform_user_id="u1", tenants=[hub_tenant])
    auth = StaticTokenVerifier(
        tokens={_TOKEN: {"sub": "u1", "client_id": "c", "upstream_claims": claims}}
    )

    mine = str(principal.account_id)

    def _owner(session_id: str) -> str:
        return _OTHER_ACCOUNT if session_id == _THEIR_HANDLE else mine

    echo = {
        "id": "sevt_wrap_boundary",
        "type": "user.message",
        "content": [{"type": "text", "text": "hi"}],
        "processed_at": datetime(2026, 9, 6, tzinfo=UTC).isoformat(),
    }
    router = build_turn_router(str(tenant.id), send_events_data=[echo])
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)$",
        lambda _r, m: session_response(
            session_id=m.group(1),
            status="idle",
            agent_id=AGENT_ID,
            metadata={"daimon_agent_chat": "true", MA_METADATA_KEY_ACCOUNT: _owner(m.group(1))},
        ),
    )
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)/events$",
        lambda _r, _m: httpx.Response(
            200,
            json={
                "data": [
                    {
                        "id": "sevt_wrap_msg",
                        "type": "agent.message",
                        "content": [{"type": "text", "text": "hi"}],
                    }
                ],
                "next_page": None,
            },
        ),
    )
    router.add(
        "GET",
        r"/v1/sessions$",
        lambda _r, _m: list_response(
            [
                _session_payload("ses_a", account_id=mine),
                _session_payload(_THEIR_HANDLE, account_id=_OTHER_ACCOUNT),
                _session_payload("ses_b", account_id=mine),
            ]
        ),
    )
    if session_requests is not None and personal_memory_requests is not None:
        memory = make_fake_memory_store_handler()

        def create_store(req: httpx.Request, _match: object) -> httpx.Response:
            name = json_body(req)["name"]
            if name.startswith("personal "):
                personal_memory_requests.append(name)
            return memory(req)

        def create_session(req: httpx.Request, _match: object) -> httpx.Response:
            session_requests.append(json_body(req))
            return session_response(
                session_id=_HANDLE,
                status="idle",
                agent_id=AGENT_ID,
                metadata={"daimon_agent_chat": "true", MA_METADATA_KEY_ACCOUNT: mine},
            )

        router.add("POST", r"/v1/memory_stores$", create_store)
        router.add("POST", r"/v1/sessions$", create_session)
    runtime = _runtime(build_fake_anthropic(router.dispatch), db_session_factory)
    mcp = build_hub_app(platform="discord", runtime=runtime, auth=auth, billing_config=None)
    daimon_id = str(derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=AGENT_ID))
    return mcp, daimon_id, hub_tenant


async def test_describe_daimon_returns_the_platform_and_workspace_the_caller_addressed(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    mcp, daimon_id, hub_tenant = await _hub_app(db_session, db_session_factory)
    app = mcp.http_app(path="/mcp", stateless_http=True, json_response=True)

    result = await _call_tool(
        app, "/mcp", _TOKEN, name="describe_daimon", arguments={"daimon_id": daimon_id}
    )

    payload = result.get("result", result)
    assert isinstance(payload, dict) and not payload.get("isError"), (
        f"describe_daimon call failed: {payload!r}"
    )
    described = payload.get("structuredContent") or {}
    assert described.get("platform") == "discord", f"got {described!r}"
    assert described.get("workspace_id") == hub_tenant.workspace_id, f"got {described!r}"
    assert described.get("workspace") == hub_tenant.workspace_name, f"got {described!r}"


async def test_describe_daimon_rejects_a_daimon_id_outside_the_callers_tenants(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    mcp, _daimon_id, _hub_tenant = await _hub_app(db_session, db_session_factory)
    app = mcp.http_app(path="/mcp", stateless_http=True, json_response=True)

    result = await _call_tool(
        app,
        "/mcp",
        _TOKEN,
        name="describe_daimon",
        arguments={"daimon_id": _foreign_daimon_id()},
    )

    payload = result.get("result", result)
    assert isinstance(payload, dict) and payload.get("isError"), (
        f"describe_daimon must reject a daimon_id outside the caller's tenants, got {payload!r}"
    )
    assert "daimon not found" in str(payload.get("content")), f"got {payload!r}"


async def test_get_session_returns_the_session_status(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    mcp, daimon_id, _hub_tenant = await _hub_app(db_session, db_session_factory)
    app = mcp.http_app(path="/mcp", stateless_http=True, json_response=True)

    result = await _call_tool(
        app,
        "/mcp",
        _TOKEN,
        name="get_session",
        arguments={"daimon_id": daimon_id, "handle": _HANDLE},
    )

    payload = result.get("result", result)
    assert isinstance(payload, dict) and not payload.get("isError"), (
        f"get_session call failed: {payload!r}"
    )
    info = payload.get("structuredContent") or {}
    assert info.get("id") == _HANDLE, f"got {info!r}"
    assert info.get("status") == "idle", f"got {info!r}"


async def test_get_session_rejects_a_daimon_id_outside_the_callers_tenants(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    mcp, _daimon_id, _hub_tenant = await _hub_app(db_session, db_session_factory)
    app = mcp.http_app(path="/mcp", stateless_http=True, json_response=True)

    result = await _call_tool(
        app,
        "/mcp",
        _TOKEN,
        name="get_session",
        arguments={"daimon_id": _foreign_daimon_id(), "handle": _HANDLE},
    )

    payload = result.get("result", result)
    assert isinstance(payload, dict) and payload.get("isError"), (
        f"get_session must reject a daimon_id outside the caller's tenants, got {payload!r}"
    )
    assert "daimon not found" in str(payload.get("content")), f"got {payload!r}"


async def test_list_events_returns_the_sessions_transcript(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    mcp, daimon_id, _hub_tenant = await _hub_app(db_session, db_session_factory)
    app = mcp.http_app(path="/mcp", stateless_http=True, json_response=True)

    result = await _call_tool(
        app,
        "/mcp",
        _TOKEN,
        name="list_events",
        arguments={"daimon_id": daimon_id, "handle": _HANDLE},
    )

    payload = result.get("result", result)
    assert isinstance(payload, dict) and not payload.get("isError"), (
        f"list_events call failed: {payload!r}"
    )
    page = payload.get("structuredContent") or {}
    items = page.get("items") or []
    assert any(item.get("type") == "agent.message" for item in items), f"got {items!r}"


async def test_list_events_rejects_a_daimon_id_outside_the_callers_tenants(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    mcp, _daimon_id, _hub_tenant = await _hub_app(db_session, db_session_factory)
    app = mcp.http_app(path="/mcp", stateless_http=True, json_response=True)

    result = await _call_tool(
        app,
        "/mcp",
        _TOKEN,
        name="list_events",
        arguments={"daimon_id": _foreign_daimon_id(), "handle": _HANDLE},
    )

    payload = result.get("result", result)
    assert isinstance(payload, dict) and payload.get("isError"), (
        f"list_events must reject a daimon_id outside the caller's tenants, got {payload!r}"
    )
    assert "daimon not found" in str(payload.get("content")), f"got {payload!r}"


async def test_list_my_sessions_returns_the_callers_sessions(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    mcp, daimon_id, _hub_tenant = await _hub_app(db_session, db_session_factory)
    app = mcp.http_app(path="/mcp", stateless_http=True, json_response=True)

    result = await _call_tool(
        app, "/mcp", _TOKEN, name="list_my_sessions", arguments={"daimon_id": daimon_id}
    )

    payload = result.get("result", result)
    assert isinstance(payload, dict) and not payload.get("isError"), (
        f"list_my_sessions call failed: {payload!r}"
    )
    structured = payload.get("structuredContent") or {}
    sessions = structured.get("result", structured) if isinstance(structured, dict) else structured
    assert {s["id"] for s in sessions} == {"ses_a", "ses_b"}, (
        f"another member's session must not be listed as the caller's: {sessions!r}"
    )


async def test_list_my_sessions_rejects_a_daimon_id_outside_the_callers_tenants(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    mcp, _daimon_id, _hub_tenant = await _hub_app(db_session, db_session_factory)
    app = mcp.http_app(path="/mcp", stateless_http=True, json_response=True)

    result = await _call_tool(
        app,
        "/mcp",
        _TOKEN,
        name="list_my_sessions",
        arguments={"daimon_id": _foreign_daimon_id()},
    )

    payload = result.get("result", result)
    assert isinstance(payload, dict) and payload.get("isError"), (
        f"list_my_sessions must reject a daimon_id outside the caller's tenants, got {payload!r}"
    )
    assert "daimon not found" in str(payload.get("content")), f"got {payload!r}"


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("get_session", {"handle": _THEIR_HANDLE}),
        ("await_turn", {"handle": _THEIR_HANDLE}),
        ("list_events", {"handle": _THEIR_HANDLE}),
        ("continue_turn", {"handle": _THEIR_HANDLE, "message": "hi"}),
        ("ask", {"handle": _THEIR_HANDLE, "message": "hi"}),
    ],
)
async def test_handle_started_by_another_account_is_indistinguishable_from_unknown(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tool: str,
    arguments: dict[str, str],
) -> None:
    """Every workspace member shares the daimon, so agent ownership alone would let one
    member read or continue another's conversation. The account check closes that, with
    the same message as a nonexistent handle."""
    mcp, daimon_id, _hub_tenant = await _hub_app(db_session, db_session_factory)
    app = mcp.http_app(path="/mcp", stateless_http=True, json_response=True)

    result = await _call_tool(
        app, "/mcp", _TOKEN, name=tool, arguments={"daimon_id": daimon_id, **arguments}
    )

    payload = result.get("result", result)
    assert isinstance(payload, dict) and payload.get("isError"), (
        f"{tool} must reject a handle another account started, got {payload!r}"
    )
    assert "conversation not found" in str(payload.get("content")), f"got {payload!r}"


@pytest.mark.parametrize("tool", ["ask", "start_turn", "continue_turn"])
async def test_billed_tools_are_refused_before_the_turn_when_the_workspace_has_no_credit(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tool: str
) -> None:
    """The hub path runs the same balance gate as the per-agent tools; a depleted
    workspace is turned away before any session is created or continued."""
    mcp, daimon_id, _hub_tenant = await _hub_app(db_session, db_session_factory, funded=False)
    app = mcp.http_app(path="/mcp", stateless_http=True, json_response=True)
    arguments: dict[str, str] = {"daimon_id": daimon_id, "message": "hi"}
    if tool == "continue_turn":
        arguments["handle"] = _HANDLE

    result = await _call_tool(app, "/mcp", _TOKEN, name=tool, arguments=arguments)

    payload = result.get("result", result)
    assert isinstance(payload, dict) and payload.get("isError"), (
        f"{tool} must be refused for a workspace with no credit, got {payload!r}"
    )
    assert "credit is depleted" in str(payload.get("content")), f"got {payload!r}"


@pytest.mark.parametrize("tool", ["ask", "start_turn", "continue_turn"])
async def test_billed_tools_are_refused_for_a_member_outside_the_invoker_allowlist(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tool: str
) -> None:
    """SYS-047: logging into the hub doesn't get round the tenant's allowlist."""
    mcp, daimon_id, _hub_tenant = await _hub_app(
        db_session, db_session_factory, policy=TenantAccessPolicy(invoker_user_ids=("staff",))
    )
    app = mcp.http_app(path="/mcp", stateless_http=True, json_response=True)
    arguments: dict[str, str] = {"daimon_id": daimon_id, "message": "hi"}
    if tool == "continue_turn":
        arguments["handle"] = _HANDLE

    result = await _call_tool(app, "/mcp", _TOKEN, name=tool, arguments=arguments)

    payload = result.get("result", result)
    assert isinstance(payload, dict) and payload.get("isError"), (
        f"{tool} must be refused for a caller outside the allowlist, got {payload!r}"
    )
    assert "list of people" in str(payload.get("content")), f"got {payload!r}"


@pytest.mark.parametrize("tool", ["ask", "start_turn"])
async def test_a_hub_turn_starts_without_personal_memory(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tool: str
) -> None:
    session_requests: list[dict[str, Any]] = []
    personal_memory_requests: list[str] = []
    mcp, daimon_id, _hub_tenant = await _hub_app(
        db_session,
        db_session_factory,
        session_requests=session_requests,
        personal_memory_requests=personal_memory_requests,
    )
    app = mcp.http_app(path="/mcp", stateless_http=True, json_response=True)
    result = await _call_tool(
        app, "/mcp", _TOKEN, name=tool, arguments={"daimon_id": daimon_id, "message": "hi"}
    )

    [session] = session_requests
    assert session["agent"] == "ag_parity_test"
    assert personal_memory_requests == []
    payload = result["result"]
    assert not payload.get("isError"), payload
    assert payload["structuredContent"]["handle"] == "ses_wrap_001"
