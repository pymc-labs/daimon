"""What the holder of an agent owner's coding key can reach, and whom they act as.

The key's subject is the owner who made it. The holder sees only the agent-chat
tools, and a session the key starts runs on the owner's own chat credential: the
owner's ordinary member powers, never an admin's.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import re
import uuid

import httpx
import pytest
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_agent_mcp_token, mint_chat_mcp_token
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.accounts import set_role
from daimon.core.stores.agent_owners import set_owner
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workspace_members import upsert_member
from daimon.testing.asgi import mcp_session
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    MARouter,
    build_fake_anthropic,
    json_body,
    list_response,
    make_fake_ma_handler,
)
from mux.testing.drivers.anthropic.ma_models import ma_session
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_chat_session_tool_reachability import SECRET, _build_client, _make_app

AGENT_CHAT_TOOLS = {
    "ask",
    "await_turn",
    "deliver_turn_charts",
    "describe_agent",
    "list_my_sessions",
    "start_turn",
    "continue_turn",
    "get_my_session",
    "list_events",
    "archive_my_session",
    "cancel_turn",
    "get_turn_cost",
    "self_write_file",
    "self_read_file",
    "self_list_files",
    "self_delete_file",
    "list_credentials",
}


async def coding_key_surface(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    token: str,
    tenant_id: uuid.UUID,
    owner_id: uuid.UUID,
    other_id: uuid.UUID,
    provider_agent_id: str,
) -> dict[str, object]:
    agent = ma_agent(
        id=provider_agent_id,
        name="move-agent",
        tenant_id=tenant_id,
    )
    mine = ma_session(
        id="ses_mine",
        agent=agent,
        metadata={
            "daimon_account": str(owner_id),
            "daimon_agent_chat": "true",
        },
    )
    theirs = ma_session(
        id="ses_theirs",
        agent=agent,
        metadata={
            "daimon_account": str(other_id),
            "daimon_agent_chat": "true",
        },
    )
    seen_agent_ids: list[str] = []

    def sessions(request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        seen_agent_ids.append(request.url.params.get("agent_id", ""))
        return list_response(
            [
                mine.model_dump(mode="json"),
                theirs.model_dump(mode="json"),
            ]
        )

    router = MARouter()
    router.add_agent_list(agent)
    router.add_agent(agent)
    router.add("GET", r"/v1/sessions", sessions)

    async with build_fake_anthropic(router.dispatch) as client:
        listing = await mcp_session(
            _make_app(sessionmaker, client),
            token=token,
            method="tools/list",
            path="/mcp",
        )

    assert "error" not in listing
    listed = listing["result"]
    assert isinstance(listed, dict)
    tools = listed["tools"]
    assert isinstance(tools, list)
    assert {tool["name"] for tool in tools} == AGENT_CHAT_TOOLS
    assert len(tools) == len(AGENT_CHAT_TOOLS)
    schemas = {tool["name"]: tool["inputSchema"] for tool in tools}
    assert "list_company_data" not in schemas
    assert "check_company_data" not in schemas

    async with build_fake_anthropic(router.dispatch) as client:
        answer = await mcp_session(
            _make_app(sessionmaker, client),
            token=token,
            method="tools/call",
            params={"name": "list_my_sessions", "arguments": {}},
            path="/mcp",
        )

    assert "error" not in answer
    result = answer["result"]
    assert isinstance(result, dict)
    assert not result.get("isError", False)
    assert result.get("content")
    structured = result["structuredContent"]
    rows = structured.get("result", structured) if isinstance(structured, dict) else structured
    assert isinstance(rows, list)
    assert [(row["id"], row["agent_id"]) for row in rows] == [("ses_mine", provider_agent_id)]
    assert "ses_theirs" not in str(result)
    assert seen_agent_ids == [provider_agent_id]
    return schemas


async def _owner_key(
    sessionmaker: async_sessionmaker[AsyncSession], *, provider_agent_id: str = "agent_move"
) -> tuple[str, uuid.UUID, uuid.UUID, uuid.UUID]:
    """An owner's registered coding key: (token, tenant, owner account, agent)."""
    async with sessionmaker.begin() as s:
        tenant = await make_tenant(s, platform="discord", workspace_id="owner-coding-key")
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=provider_agent_id)
        owner = await make_account(s, tenant=tenant)
        await make_platform_principal(
            s, platform="discord", external_id="u-owner", tenant=tenant, account=owner
        )
        await set_owner(
            s,
            tenant_id=tenant.id,
            agent_id=agent_id,
            owner_account_id=owner.id,
            source="admin_assigned",
        )
        token = await mint_agent_mcp_token(
            s,
            account_id=owner.id,
            tenant_id=tenant.id,
            agent_id=agent_id,
            label="agent",
            secret=SECRET.encode(),
            now=dt.datetime.now(dt.UTC),
            ttl_days=30,
        )
    return token, tenant.id, owner.id, agent_id


async def test_the_holder_of_an_owners_key_sees_only_the_agent_chat_tools(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    token, *_ = await _owner_key(sessionmaker)

    result = await mcp_session(
        _make_app(sessionmaker, _build_client()), token=token, method="tools/list"
    )

    payload = result.get("result", result)
    assert {t["name"] for t in payload.get("tools", [])} == AGENT_CHAT_TOOLS  # type: ignore[union-attr]


async def test_an_owners_key_acts_as_the_owner_who_is_not_an_admin(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Subject, role and billing identity are the owner's own: a member, never an admin."""
    token, tenant_id, owner_id, _ = await _owner_key(sessionmaker)

    access = await DaimonJWTVerifier(
        secret=SECRET.encode(), sessionmaker=sessionmaker
    ).verify_token(token)

    assert access is not None
    assert access.claims["sub"] == str(owner_id), "the key's account is the owner, who made it"
    assert access.claims["tenant_id"] == str(tenant_id)
    assert access.claims["role"] == "user", "an owner is a member, not an admin"
    assert access.claims["platform_user_id"] == "u-owner", (
        "turns are billed and capped against the owner's platform user"
    )


async def _discovered(
    sessionmaker: async_sessionmaker[AsyncSession], *, account_id: uuid.UUID, agent_id: uuid.UUID
) -> str:
    """What `search_tools` lists to an in-session chat credential for this account."""
    async with sessionmaker.begin() as s:
        chat_token, _, _ = await mint_chat_mcp_token(
            s,
            account_id=account_id,
            agent_id=agent_id,
            secret=SECRET.encode(),
            now=dt.datetime.now(dt.UTC),
        )
    result = await mcp_session(
        _make_app(sessionmaker, _build_client()),
        token=chat_token,
        method="tools/call",
        params={"name": "search_tools", "arguments": {"query": "sync skills archive agent"}},
    )
    return " ".join(
        item.get("text", "") for item in result.get("result", result).get("content", [])
    )


async def test_the_session_a_key_starts_runs_on_the_owners_member_credential(
    sessionmaker: async_sessionmaker[AsyncSession], platform_admin_edge: None
) -> None:
    """The in-session credential is the owner's chat credential: no admin-only tool."""
    _token, tenant_id, owner_id, agent_id = await _owner_key(sessionmaker)
    async with sessionmaker.begin() as s:
        tenant = await get_tenant(s, tenant_id)
        admin = await make_account(s, tenant=tenant)
        await make_platform_principal(
            s, platform="discord", external_id="u-admin", tenant=tenant, account=admin
        )
        await set_role(s, admin.id, Role.ADMIN)

    as_owner = await _discovered(sessionmaker, account_id=owner_id, agent_id=agent_id)
    as_admin = await _discovered(sessionmaker, account_id=admin.id, agent_id=agent_id)

    assert "### sync_skills" in as_admin, "the search does surface admin tools to an admin"
    assert "### sync_skills" not in as_owner, "and not to the owner"
    assert "### archive_agent" not in as_owner


async def _hold_outside_people(
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    roles: tuple[str, ...] | None,
) -> None:
    """The server holds people from outside; `roles` is what the owner has now."""
    async with sessionmaker.begin() as s:
        await set_access_policy(
            s, tenant_id=tenant_id, policy=TenantAccessPolicy(internal_role_ids=("710",))
        )
        await set_feature_value(
            s,
            tenant_id=tenant_id,
            target=FeatureTarget("workspace"),
            key="audience_hold",
            value="on",
            set_by=None,
            surface="cli",
        )
        if roles is not None:
            await upsert_member(
                s,
                tenant_id=tenant_id,
                platform_user_id="u-owner",
                is_admin=False,
                now=dt.datetime.now(dt.UTC),
                role_ids=roles,
            )


async def test_an_owners_key_goes_on_working_once_they_lost_the_role(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Passes on the base too. The key verifies, lists its tools and calls one."""
    token, tenant_id, owner_id, _ = await _owner_key(sessionmaker)
    await _hold_outside_people(sessionmaker, tenant_id, ("720",))

    await coding_key_surface(
        sessionmaker,
        token=token,
        tenant_id=tenant_id,
        owner_id=owner_id,
        other_id=uuid.uuid4(),
        provider_agent_id="agent_move",
    )


_ALL_ON = {"enabled": True, "permission_policy": {"type": "always_allow"}}


class _Logged(logging.Handler):
    """What FastMCP logs. It keeps its records from the root logger, so `caplog` has none."""

    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@pytest.mark.parametrize(
    ("roles", "refusal"),
    [
        (("710",), None),
        (
            ("720",),
            "Only the team here can create an agent. Ask someone on the team.",
        ),
        (None, "I couldn't check your access just now."),
    ],
    ids=["on-the-team", "lost-the-role", "roles-not-known"],
)
async def test_a_session_an_old_key_starts_makes_an_agent_only_for_the_team(
    sessionmaker: async_sessionmaker[AsyncSession],
    roles: tuple[str, ...] | None,
    refusal: str | None,
) -> None:
    """The key was made while its owner was on the team. What it starts runs on its owner's
    chat credential, which has both tools."""
    _, tenant_id, owner_id, agent_id = await _owner_key(sessionmaker)
    await _hold_outside_people(sessionmaker, tenant_id, roles)
    async with sessionmaker.begin() as s:
        session_token, _, _ = await mint_chat_mcp_token(
            s,
            account_id=owner_id,
            agent_id=agent_id,
            secret=SECRET.encode(),
            now=dt.datetime.now(dt.UTC),
        )
    state = FakeMAState()
    source = ma_agent(id="agent_move", name="move-agent", tenant_id=tenant_id)
    state.agents["agent_move"] = source.model_dump(mode="json")
    provider = make_fake_ma_handler(state)

    def answer(request: httpx.Request) -> httpx.Response:
        """The real API fills in what a created agent's toolset leaves out; the stand-in does not."""
        if request.method == "POST":
            body = json_body(request)
            for tool in body.get("tools", []):
                tool.setdefault("default_config", _ALL_ON)
            request = httpx.Request(request.method, request.url, json=body)
        return provider(request)

    app = _make_app(sessionmaker, build_fake_anthropic(answer))

    async def call(tool: str, /, **arguments: object) -> str:
        told = await mcp_session(
            app,
            token=session_token,
            method="tools/call",
            params={"name": "call_tool", "arguments": {"name": tool, "arguments": arguments}},
        )
        return json.dumps(told.get("result", told), ensure_ascii=False)

    logged = _Logged()
    logging.getLogger("fastmcp").addHandler(logged)
    try:
        answers = [
            await call("create_agent", name="scout", model="claude-sonnet-5-6"),
            await call(
                "fork_agent",
                source_name="move-agent",
                new_name="move-copy",
                expected_ma_agent_id="agent_move",
            ),
        ]
    finally:
        logging.getLogger("fastmcp").removeHandler(logged)

    made = {str(agent["name"]) for agent in state.agents.values()} - {"move-agent"}
    assert made == ({"scout", "move-copy"} if refusal is None else set()), answers
    assert refusal is None or all(refusal in answer for answer in answers), answers
    # An expected refusal is no error in the log.
    assert [r.getMessage() for r in logged.records if r.levelno > logging.INFO] == []
