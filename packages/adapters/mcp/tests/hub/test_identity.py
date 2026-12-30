"""HubIdentityMiddleware turns proxy token claims into a HubIdentity in request state."""

from __future__ import annotations

import json
import uuid

from daimon.adapters.mcp.hub.app import build_hub_app
from daimon.adapters.mcp.hub.claims import (
    INLINE_CLAIMS_MAX_BYTES,
    compact_hub_claims,
    decode_hub_claims,
    encode_hub_claims,
    expand_hub_claims,
)
from daimon.adapters.mcp.hub.identity import HubIdentity, HubIdentityMiddleware, _hub_auth
from daimon.core.hub_identity import HubTenant
from daimon.testing.asgi import call_mcp_tool
from daimon.testing.mcp_server import MCPTestServer
from fastmcp import Context, FastMCP
from fastmcp.server.auth.jwt_issuer import JWTIssuer
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from key_value.aio.stores.memory import MemoryStore
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_app import _runtime

_TENANT = HubTenant(
    tenant_id=uuid.uuid4(), account_id=uuid.uuid4(), workspace_id="g1", workspace_name="PyMC"
)


def test_claims_round_trip() -> None:
    claims = encode_hub_claims(platform="discord", platform_user_id="u1", tenants=[_TENANT])
    identity = decode_hub_claims({"sub": "u1", "upstream_claims": claims})
    assert identity == HubIdentity(platform="discord", platform_user_id="u1", tenants=(_TENANT,)), (
        f"round trip changed the identity: {identity!r}"
    )


def test_decode_returns_none_without_upstream_claims() -> None:
    assert decode_hub_claims({"sub": "u1"}) is None, "missing upstream_claims must decode to None"


def test_decode_returns_none_on_malformed_tenant() -> None:
    bad = {"platform": "discord", "platform_user_id": "u1", "tenants": [{"tenant_id": "nope"}]}
    assert decode_hub_claims({"upstream_claims": bad}) is None, "malformed tenant must fail closed"


async def test_claims_stay_in_the_token_up_to_the_limit_and_the_token_verifies() -> None:
    store = MemoryStore()
    issuer = JWTIssuer(
        issuer="https://a-long-host-name.example.com/base/discord",
        audience="https://a-long-host-name.example.com/base/discord/mcp",
        signing_key=b"0" * 32,
    )
    empty = encode_hub_claims(platform="discord", platform_user_id="", tenants=[_TENANT])
    used = len(json.dumps(empty, separators=(",", ":")))
    for extra, inline in ((0, True), (1, False)):
        user = "é" * ((INLINE_CLAIMS_MAX_BYTES - used) // 2)
        user += "u" * (INLINE_CLAIMS_MAX_BYTES - used - len(user.encode()) + extra)
        claims = encode_hub_claims(platform="discord", platform_user_id=user, tenants=[_TENANT])
        carried = await compact_hub_claims(claims, store=store, ttl=60)
        assert (carried == claims) is inline
        token = issuer.issue_access_token(
            "https://client.example.com/oauth/client-metadata.json",
            ["identify", "guilds"],
            "j" * 43,
            upstream_claims=carried,
        )
        verified = issuer.verify_token(token)
        assert (decode_hub_claims(verified) is not None) is inline
        expanded = await expand_hub_claims(verified, store=store)
        assert expanded is not None and expanded["upstream_claims"] == claims


def _app_with_tokens(tokens: dict[str, dict[str, object]]) -> FastMCP:
    mcp = MCPTestServer(name="hub-test", auth=StaticTokenVerifier(tokens=tokens))
    mcp.add_middleware(HubIdentityMiddleware("slack"))

    @mcp.tool
    async def whoami(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        return (await _hub_auth(ctx)).platform_user_id

    return mcp


async def test_middleware_exposes_identity_to_tools() -> None:
    claims = encode_hub_claims(platform="slack", platform_user_id="U1", tenants=[_TENANT])
    mcp = _app_with_tokens({"tok": {"sub": "U1", "client_id": "c", "upstream_claims": claims}})
    result = await call_mcp_tool(mcp.http_app(), token="tok", name="whoami")
    payload = result.get("result", result)
    assert isinstance(payload, dict), f"unexpected tools/call shape: {result!r}"
    assert not payload.get("isError"), (
        f"whoami should succeed for a hub-claims token; got {payload!r}"
    )
    content = payload.get("content") or []
    text = content[0]["text"] if content else None  # type: ignore[index]
    assert text == "U1", f"tool must see the login identity, got {payload!r}"


async def test_middleware_rejects_token_without_hub_claims() -> None:
    mcp = _app_with_tokens({"tok": {"sub": "U1", "client_id": "c"}})
    result = await call_mcp_tool(mcp.http_app(), token="tok", name="whoami")
    # The middleware raises AuthorizationError before the tool is dispatched, so
    # the request fails at the JSON-RPC level rather than surfacing as a tool
    # result with isError=True.
    assert "error" in result, f"token without hub claims must be rejected; got {result!r}"


async def test_middleware_rejects_a_token_issued_for_another_platform(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    claims = encode_hub_claims(platform="slack", platform_user_id="U1", tenants=[_TENANT])
    auth = StaticTokenVerifier(
        tokens={"tok": {"sub": "U1", "client_id": "c", "upstream_claims": claims}}
    )
    mcp = build_hub_app(
        platform="discord", runtime=_runtime(sessionmaker), auth=auth, billing_config=None
    )

    result = await call_mcp_tool(
        mcp.http_app(path="/mcp", stateless_http=True, json_response=True),
        token="tok",
        name="list_daimons",
    )

    payload = result.get("result", result)
    assert isinstance(payload, dict), f"unexpected tools/call shape: {result!r}"
    assert payload.get("isError"), (
        f"a Slack login must not be accepted by the Discord mount: {result!r}"
    )
