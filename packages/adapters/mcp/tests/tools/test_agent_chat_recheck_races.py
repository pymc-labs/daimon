"""A re-check must read policy after its agent-name lookup finishes."""

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.tools.agent_chat import register_agent_chat_tools
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.access_policy import load_access_policy, set_access_policy
from daimon.core.turn.outcomes import drain_outcomes
from daimon.testing import AGENT_ID, build_turn_router
from daimon.testing.asgi import call_mcp_tool
from daimon.testing.factories import make_account, make_tenant
from fastmcp import FastMCP
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from fastmcp.server.transforms import Visibility
from mux.testing.drivers.anthropic.ma import session_response
from mux.testing.drivers.anthropic.ma_models import DEFAULT_AGENT_NAME
from sqlalchemy import text

from ..harness import production_identity_middleware
from .test_agent_chat import _runtime


@pytest.mark.parametrize("tool", ["continue_turn", "ask"])
async def test_pin_changed_during_recheck_agent_lookup_prevents_send(
    db_session, pooled_sessionmaker, db_engine, db_schema, tool
):
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(agent_channel_pins={"unrelated-agent": ("elsewhere",)}),
    )
    await db_session.commit()
    sent = []
    router = build_turn_router(
        str(tenant.id),
        sent_event_bodies=sent,
        send_events_data=[
            {
                "id": "sevt_review",
                "type": "user.message",
                "content": [{"type": "text", "text": "hello"}],
                "processed_at": "2026-10-01T12:00:00Z",
            }
        ],
    )
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)$",
        lambda _r, m: session_response(
            session_id=m.group(1),
            status=("terminated" if sent and tool == "ask" else "idle"),
            agent_id=AGENT_ID,
            metadata={"daimon_agent_chat": "true", "daimon_account": str(account.id)},
        ),
    )
    lookups = 0
    changed = False

    async def changing(req):
        nonlocal lookups, changed
        # The first lookup lists the org; the recheck retrieves the now-known agent.
        if req.method == "GET" and req.url.path in ("/v1/agents", f"/v1/agents/{AGENT_ID}"):
            lookups += 1
            if lookups == 2:
                async with pooled_sessionmaker.begin() as session:
                    await set_access_policy(
                        session,
                        tenant_id=tenant.id,
                        policy=TenantAccessPolicy(
                            agent_channel_pins={DEFAULT_AGENT_NAME: ("elsewhere",)}
                        ),
                    )
                changed = True
        return router.dispatch(req)

    client = AsyncAnthropic(
        api_key="test", http_client=httpx.AsyncClient(transport=httpx.MockTransport(changing))
    )
    token = "sol-review-token"
    claims = {
        "sub": str(account.id),
        "tenant_id": str(tenant.id),
        "role": "user",
        "agent_id": str(derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=AGENT_ID)),
        "client_id": "test",
    }
    mcp = FastMCP(name="sol-review", auth=StaticTokenVerifier(tokens={token: claims}))
    identity = production_identity_middleware(pooled_sessionmaker)
    mcp.add_middleware(identity)
    mcp.add_transform(Visibility(False, tags={"agent-chat"}))
    register_agent_chat_tools(
        mcp, _runtime(client, session_factory=pooled_sessionmaker), billing_config=None
    )
    try:
        result = await call_mcp_tool(
            mcp.http_app(),
            token=token,
            name=tool,
            arguments={"handle": "ses_existing", "message": "hello"},
        )
    finally:
        # This direct FastMCP server has no production lifespan to drain its audit writer.
        await identity.drain_audit()
        await drain_outcomes()
    assert changed, (lookups, result)
    assert sent == [], f"user event sent after pin changed: count={len(sent)}, result={result}"
    assert result["result"].get("isError"), result
    # The policy writer must commit on a different connection from the send's fence.
    async with pooled_sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=tenant.id)
    assert policy.agent_rules[DEFAULT_AGENT_NAME].runs_in == ("elsewhere",)
    async with db_engine.connect() as conn:
        remaining = (
            await conn.execute(
                text(
                    "SELECT pid, state FROM pg_stat_activity AS a "
                    "WHERE application_name = :schema AND pid <> pg_backend_pid() "
                    "AND (xact_start IS NOT NULL OR EXISTS ("
                    "SELECT 1 FROM pg_locks AS l WHERE l.pid = a.pid "
                    "AND l.granted AND l.locktype <> 'virtualxid'))"
                ),
                {"schema": db_schema},
            )
        ).all()
    assert remaining == [], f"a test connection kept a transaction or lock: {remaining}"
