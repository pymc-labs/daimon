"""An agent shared with a member shows up in their hub and answers there, only while shared.

An agent kept to some channels is not the member's responder, so the hub lists it only
through an approved share. The share never opens a channel's own agent or a role-limited one,
and a workspace without connections shows nothing.
"""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from anthropic.types.beta.sessions.beta_managed_agents_text_block import BetaManagedAgentsTextBlock
from anthropic.types.beta.sessions.beta_managed_agents_user_message_event import (
    BetaManagedAgentsUserMessageEvent,
)
from daimon.adapters.mcp.hub.app import build_hub_app
from daimon.adapters.mcp.hub.claims import encode_hub_claims
from daimon.core.access_policy import AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.defaults.loader import DeploymentDefault
from daimon.core.hub_identity import HubTenant
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.connections import add_share, drop_share
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing import AGENT_ID, build_turn_router
from daimon.testing.factories import make_ledger_entry, make_platform_principal, make_tenant
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from mux.testing.drivers.anthropic.ma import build_fake_anthropic, session_response
from mux.testing.drivers.anthropic.ma_models import DEFAULT_AGENT_NAME, ma_session
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_turn_parity import _TOKEN, _call_tool, _runtime  # pyright: ignore[reportPrivateUsage]

_CHANNELS = TenantAccessPolicy(agent_rules={DEFAULT_AGENT_NAME: AgentRule(runs_in=("c1",))})
_HOME = TenantAccessPolicy(
    channel_rules={"c1": ChannelRule(readers="own", writers="own")},
    agent_rules={DEFAULT_AGENT_NAME: AgentRule(runs_in=("c1",))},
)
_ROLES = TenantAccessPolicy(
    agent_rules={DEFAULT_AGENT_NAME: AgentRule(runs_in=("c1",), invoker_role_ids=("123",))}
)


class _Member:
    def __init__(
        self,
        db_session: AsyncSession,
        sessionmaker: async_sessionmaker[AsyncSession],
        tenant_id: uuid.UUID,
        account_id: uuid.UUID,
    ) -> None:
        self.db, self.sessionmaker = db_session, sessionmaker
        self.tenant_id, self.account_id = tenant_id, account_id
        self.daimon_id = str(derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=AGENT_ID))
        self.create = AsyncMock(
            side_effect=lambda *a, **kw: ma_session(
                id="ses_shared", agent_id=AGENT_ID, environment_id="env_parity_test"
            )
        )

    async def share(self) -> uuid.UUID:
        row = await add_share(
            self.db,
            tenant_id=self.tenant_id,
            agent_id=uuid.UUID(self.daimon_id),
            audience="person",
            person_id=self.account_id,
            state="approved",
            requested_by=self.account_id,
            decided_by=self.account_id,
            now=datetime.now(UTC),
        )
        await self.db.commit()
        return row.id

    async def unshare(self, share_id: uuid.UUID) -> None:
        await drop_share(self.db, tenant_id=self.tenant_id, share_id=share_id)
        await self.db.commit()

    async def call(self, name: str, **arguments: Any) -> dict[str, Any]:
        router = build_turn_router(
            str(self.tenant_id),
            send_events_data=[
                BetaManagedAgentsUserMessageEvent(
                    id="sevt_shared",
                    content=[BetaManagedAgentsTextBlock(type="text", text="hi")],
                    type="user.message",
                    processed_at=datetime(2026, 10, 1, tzinfo=UTC),
                ).model_dump(mode="json")
            ],
        )
        router.add(
            "GET",
            r"/v1/sessions/([^/]+)$",
            lambda _r, m: session_response(
                session_id=m.group(1),
                status="idle",
                agent_id=AGENT_ID,
                metadata={"daimon_agent_chat": "true", "daimon_account": str(self.account_id)},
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
                            "id": "sevt_answer",
                            "type": "agent.message",
                            "content": [{"type": "text", "text": "Hello from the agent!"}],
                        }
                    ],
                    "next_page": None,
                },
            ),
        )
        # Not the responder, so a member's hub lists this agent only through a share.
        runtime = replace(
            _runtime(build_fake_anthropic(router.dispatch), self.sessionmaker),
            deployment_default=DeploymentDefault(agent_name="other", environment_name="test-env"),
        )
        claims = encode_hub_claims(
            platform="discord",
            platform_user_id="u1",
            tenants=[
                HubTenant(
                    tenant_id=self.tenant_id,
                    account_id=self.account_id,
                    workspace_id="g1",
                    workspace_name="Example",
                )
            ],
        )
        auth = StaticTokenVerifier(
            tokens={_TOKEN: {"sub": "u1", "client_id": "c", "upstream_claims": claims}}
        )
        mcp = build_hub_app(platform="discord", runtime=runtime, auth=auth, billing_config=None)
        with patch("daimon.adapters.mcp.tools.agent_chat.create_session", new=self.create):
            result = await _call_tool(
                mcp.http_app(path="/mcp", stateless_http=True, json_response=True),
                "/mcp",
                _TOKEN,
                name=name,
                arguments=arguments,
            )
        return result["result"]

    async def listed(self) -> list[str]:
        result = await self.call("list_daimons")
        return [d["id"] for d in result["structuredContent"]["result"]]


async def _member(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    policy: TenantAccessPolicy,
    *,
    connections: bool = True,
) -> _Member:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="g1")
    principal = await make_platform_principal(
        db_session, platform="discord", external_id="u1", tenant=tenant
    )
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await set_access_policy(db_session, tenant_id=tenant.id, policy=policy)
    if not connections:
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="connections",
            value="off",
            set_by=None,
            surface="chat",
        )
    await db_session.commit()
    return _Member(db_session, sessionmaker, tenant.id, principal.account_id)


async def test_a_shared_channel_only_agent_answers_on_the_hub_until_the_share_is_dropped(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    member = await _member(db_session, db_session_factory, _CHANNELS)
    ask = {"daimon_id": member.daimon_id, "message": "status?"}
    assert await member.listed() == []
    refused = await member.call("ask", **ask)
    assert refused["isError"], "an agent kept to channels is not the member's until it is shared"

    share_id = await member.share()
    assert await member.listed() == [member.daimon_id]
    answered = await member.call("ask", **ask)
    assert not answered.get("isError"), answered
    member.create.assert_awaited_once()

    await member.unshare(share_id)
    assert await member.listed() == []
    refused = await member.call("ask", **ask)
    assert refused["isError"], "a dropped share is read fresh on the next ask"
    member.create.assert_awaited_once()


@pytest.mark.parametrize(
    ("policy", "connections"),
    [(_HOME, True), (_ROLES, True), (_CHANNELS, False)],
    ids=["a channel's own agent", "a role-limited agent", "connections off"],
)
async def test_a_share_shows_nothing_that_cannot_answer(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    policy: TenantAccessPolicy,
    connections: bool,
) -> None:
    member = await _member(db_session, db_session_factory, policy, connections=connections)
    await member.share()
    assert await member.listed() == []
    refused = await member.call("ask", daimon_id=member.daimon_id, message="status?")
    assert refused["isError"]
    member.create.assert_not_awaited()
