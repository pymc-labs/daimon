"""Tests for DaimonJWTVerifier.

Failure modes (bad sig, malformed/missing sub, unknown account) collapse
to None → HTTP 401 via RequireAuthMiddleware.

jti-revocation tests:
- Revoked jti → verify_token returns None (401).
- Un-revoked agent token → still verifies.
- No jti claim → obeys the explicitly configured legacy cutoff.
- Malformed jti string → verify_token returns None (fail-closed).
"""

from __future__ import annotations

import ast
import datetime as dt
import json
import uuid
from pathlib import Path

import httpx
import jwt as pyjwt
import pytest
from daimon.adapters.mcp.auth.verifier import (
    CONTAINED_GRANT_KEY,
    REFUSAL_AUDIT_TOOL,
    SCOPES_CLAIM,
    TOKEN_JTI_CLAIM,
    TOKEN_KIND_CLAIM,
    DaimonJWTVerifier,
    would_coding_key_pass,
)
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.config import AnthropicSettings, DatabaseSettings, McpSettings, Settings
from daimon.core.contained_run import ContainedGrant
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import (
    CONTAINED_CLAIM,
    mint_agent_mcp_token,
    mint_chat_mcp_token,
    mint_cli_mcp_token,
    mint_operator_mcp_token,
)
from daimon.core.operator_tokens import OperatorScope
from daimon.core.routine_approval import revision_now
from daimon.core.stores.accounts import get_account, set_role
from daimon.core.stores.agent_owners import clear_owner, set_owner
from daimon.core.stores.domain import Role, WorkspaceMoveMapRow
from daimon.core.stores.mcp_tokens import get_mcp_token, revoke_mcp_token
from daimon.core.stores.routines import get_routine
from daimon.core.stores.security_audit import list_events
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workspace_move import id_map_from_rows, rewrite_stored_ids, upsert_map_entry
from daimon.core.turn_hold import TurnHold
from daimon.testing.asgi import mcp_session
from daimon.testing.builders import new_routine, new_routine_execution, set_routine_private
from daimon.testing.factories import (
    make_account,
    make_cli_principal,
    make_platform_principal,
    make_tenant,
)
from daimon.testing.shared_helpers import door_settings
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import seed_server_admin, seed_tenant_and_account
from .test_owner_coding_key import coding_key_surface

SECRET = b"a" * 32
LEGACY_CUTOFF = dt.datetime.now(dt.UTC) + dt.timedelta(hours=1)


def test_server_routes_classify_contained_bearers(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    settings = door_settings("records").model_copy(
        update={
            "mcp": McpSettings(
                jwt_secret=SecretStr(SECRET.decode()), public_url=HttpUrl("https://x/mcp")
            )
        }
    )
    app = create_mcp_app(settings=settings, sessionmaker=sessionmaker)
    routes = {route.path for route in app.routes}
    disposition = {
        "/mcp": "covered: tool calls and listings",
        "/mcp/connectors/{server_key}": "covered: connector calls and listings",
        "/bundles": "refused: a contained claim cannot upload a bundle",
        "/mcp-identity/{name}": "refused: its relay claim is absent from contained mints",
        "/eval-mcp/{item}/{server}": "refused: it reads a separate item token",
        "/coding-keys/claim": "form code, not a bearer credential",
        "/uploads/{token}": "path token",
        "/helper-files/{token}/{name}": "path token",
        "/skill-files/{token}": "path token",
        "/avatars/{token}/{sha12}.png": "path token",
        "/web/daimon-face.png": "public asset",
        "/web": "public assets",
        "/healthz": "public health",
        "/readyz": "public health",
    }
    assert routes == disposition.keys(), "classify each new route before it accepts a bearer"


def test_every_server_route_declaration_classifies_its_credential() -> None:
    source = Path(__file__).parents[1] / "daimon/adapters/mcp/server.py"
    tree = ast.parse(source.read_text())
    declared = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not node.args:
            continue
        if (
            isinstance(node.func, ast.Attribute)
            and node.func.attr == "add_route"
            or isinstance(node.func, ast.Name)
            and node.func.id == "Route"
        ):
            path = node.args[0]
            declared.append(path.value if isinstance(path, ast.Constant) else ast.unparse(path))
    bearer = {
        "/bundles": "refuses contained claims before upload",
        "/billing/checkout": "refuses execution-bound credentials",
        "RELAY_ROUTE": "requires a relay claim absent from contained mints",
        "RELAY_ROUTE + '/'": "requires a relay claim absent from contained mints",
        "prefix + CONNECTOR_ROUTE": "connector call and listing policy entrance",
        "EVAL_MCP_ROUTE": "requires a separate item token",
        "GITHUB_ROUTER_ROUTE": "requires a separate router token",
    }
    other = {
        "/web/daimon-face.png",
        "/uploads/{token}",
        "/helper-files/{token}/{name}",
        "/skill-files/{token}",
        "/coding-keys/claim",
        "/healthz",
        "/readyz",
        "/avatars/{token}/{sha12}.png",
        "/webhooks/stripe",
        "/billing/success",
        "/billing/cancel",
        "/oauth/slack/install",
        "/oauth/slack/callback",
        "/oauth/slack/connect",
        "/oauth/mcp/start",
        "/oauth/mcp/callback",
        "/oauth/microsoft/start",
        "/oauth/microsoft/callback",
        "/oauth/github/connect/{token}",
        "/oauth/github/callback",
        "/oauth/github/setup",
        "/oauth/github/confirm",
        "/oauth/github/link/platform-callback",
        "/oauth/github/link/{token}",
        "/webhooks/github",
        "/slack/file/{token}",
    }
    assert len(declared) == len(bearer) + len(other)
    assert set(declared) == bearer.keys() | other


async def test_contained_claim_requires_its_rows_exact_grant(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    now = dt.datetime.now(dt.UTC)
    grant = ContainedGrant(
        "future_step",
        frozenset({"now"}),
        frozenset(),
        (),
        (),
        (),
        "agent_one",
        "https://example.test/mcp",
    )
    async with sessionmaker.begin() as s:
        tenant_id, account_id = await seed_tenant_and_account(s)
        token = await mint_agent_mcp_token(
            s,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=grant.agent_id),
            label="turn",
            secret=SECRET,
            now=now,
            ttl_days=120 / 86400,
            chat_execution=True,
            surface="provider_turn",
            contained_grant=grant,
            contained_id=uuid.uuid4(),
        )
    verifier = DaimonJWTVerifier(secret=SECRET, sessionmaker=sessionmaker)
    access = await verifier.verify_token(token)
    assert access is not None
    verified = access.claims[CONTAINED_GRANT_KEY]
    assert isinstance(verified, ContainedGrant)
    assert verified.to_record() == grant.to_record()
    assert verified.binding is not None
    assert CONTAINED_CLAIM in access.claims
    claims = pyjwt.decode(token, SECRET, algorithms=["HS256"])
    async with sessionmaker.begin() as s:
        with pytest.raises(IntegrityError):
            async with s.begin_nested():
                await s.execute(
                    text("UPDATE mcp_tokens SET surface = NULL WHERE jti = :jti"),
                    {"jti": uuid.UUID(claims["jti"])},
                )
    other = ContainedGrant(
        "future_step",
        frozenset({"convert"}),
        frozenset(),
        (),
        (),
        (),
        grant.agent_id,
        grant.own_url,
    )
    async with sessionmaker.begin() as s:
        await s.execute(
            text("UPDATE mcp_tokens SET contained = CAST(:grant AS jsonb) WHERE jti = :jti"),
            {"grant": json.dumps(other.to_record()), "jti": uuid.UUID(claims["jti"])},
        )
    assert await verifier.verify_token(token) is None
    async with sessionmaker.begin() as s:
        await s.execute(
            text("UPDATE mcp_tokens SET contained = NULL WHERE jti = :jti"),
            {"jti": uuid.UUID(claims["jti"])},
        )
    assert await verifier.verify_token(token) is None


@pytest.mark.parametrize("admin", [False, True], ids=["owner", "admin"])
async def test_contained_credential_reaches_real_tool_listing(
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    admin: bool,
) -> None:
    from daimon.adapters.mcp import contained_access

    evaluations = {"authority": 0, "ceiling": 0}
    original_authority = contained_access.authority
    original_ceiling = contained_access.ceiling_now

    async def counted_authority(*args: object, **kwargs: object) -> bool:
        evaluations["authority"] += 1
        return await original_authority(*args, **kwargs)  # type: ignore[arg-type]

    async def counted_ceiling(*args: object, **kwargs: object) -> object:
        evaluations["ceiling"] += 1
        return await original_ceiling(*args, **kwargs)  # type: ignore[arg-type]

    # patch-ok: pass-through counters measure complete-list evaluations.
    monkeypatch.setattr(contained_access, "authority", counted_authority)
    monkeypatch.setattr(contained_access, "ceiling_now", counted_ceiling)
    settings = Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
        mcp=McpSettings(jwt_secret=SecretStr(SECRET.decode()), public_url=HttpUrl("https://x/mcp")),
    )
    grant = ContainedGrant(
        "private_job",
        frozenset({"now"}),
        frozenset(),
        (),
        (),
        (),
        "agent_one",
        str(settings.mcp.public_url),
    )
    now = dt.datetime.now(dt.UTC)
    async with sessionmaker.begin() as s:
        tenant = await make_tenant(s)
        account = await make_account(s, tenant=tenant)
        if admin:
            await set_role(s, account.id, Role.ADMIN)
        await make_platform_principal(
            s, platform=tenant.platform, external_id="42", tenant=tenant, account=account
        )
        routine = await new_routine(
            s, tenant, agent_id=grant.agent_id, created_by_user_id="42", destination_kind="dm"
        )
        await set_routine_private(s, routine.id)
        live = await get_routine(s, routine.id, tenant_id=tenant.id)
        assert live is not None
        execution = await new_routine_execution(
            s,
            tenant_id=tenant.id,
            routine_id=routine.id,
            revision=await revision_now(s, live),
            expires_at=now + dt.timedelta(minutes=5),
        )
        token = await mint_agent_mcp_token(
            s,
            account_id=account.id,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=grant.agent_id),
            label="turn",
            secret=SECRET,
            now=now,
            ttl_days=120 / 86400,
            chat_execution=True,
            surface="provider_turn",
            platform=tenant.platform,
            channel_id="dm:contained-run",
            contained_grant=grant,
            contained_id=execution,
        )
    app = create_mcp_app(settings=settings, sessionmaker=sessionmaker)
    listing = await mcp_session(app, token=token, method="tools/list")
    tools = {tool["name"] for tool in listing["result"]["tools"]}  # type: ignore[index]
    assert tools == {"now"}
    assert evaluations == {"authority": 1, "ceiling": 1}
    admitted = await mcp_session(
        app, token=token, method="tools/call", params={"name": "now", "arguments": {}}
    )
    assert admitted["result"]["isError"] is False  # type: ignore[index]
    refused = await mcp_session(
        app, token=token, method="tools/call", params={"name": "list_routines", "arguments": {}}
    )
    assert refused["result"]["isError"] is True  # type: ignore[index]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://x"
    ) as client:
        bundle = await client.put("/bundles", headers={"Authorization": f"Bearer {token}"})
    assert bundle.status_code == 403


async def test_provider_dm_credential_is_refused_off_and_accepted_on(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.config import Settings

    now = dt.datetime.now(dt.UTC)
    agent_id = uuid.uuid4()
    async with sessionmaker.begin() as s:
        tenant_id, account_id = await seed_tenant_and_account(s)
        token = await mint_agent_mcp_token(
            s,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=agent_id,
            label="turn",
            secret=SECRET,
            now=now,
            ttl_days=60 / 86400,
            chat_execution=True,
            surface="provider_turn",
            routine_fire=(uuid.uuid4(), uuid.uuid4()),
        )
    claims = pyjwt.decode(token, SECRET, algorithms=["HS256"], options={"verify_exp": False})
    facts = {"owner": "person", "channel": "123", "revision": now.isoformat()}
    dm_token = pyjwt.encode(
        {**claims, "dm_routine": facts, "session_kind": "private"}, SECRET, algorithm="HS256"
    )
    off = Settings.model_validate(
        {"database": {"url": "postgresql+asyncpg://example.invalid/example"}}
    )
    on = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "features": {"provider_dm_signing": "on"},
        }
    )
    off_verifier = DaimonJWTVerifier(secret=SECRET, sessionmaker=sessionmaker, settings=off)
    on_verifier = DaimonJWTVerifier(secret=SECRET, sessionmaker=sessionmaker, settings=on)
    assert await off_verifier.verify_token(token) is not None
    assert await on_verifier.verify_token(token) is not None
    assert await off_verifier.verify_token(dm_token) is None
    assert await on_verifier.verify_token(dm_token) is not None
    malformed = pyjwt.encode(
        {**claims, "execution_id": None, "dm_routine": facts, "session_kind": "private"},
        SECRET,
        algorithm="HS256",
    )
    assert await on_verifier.verify_token(malformed) is None


async def test_verifier_accepts_known_account(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with sessionmaker() as s, s.begin():
        _tenant_id, account_id = await seed_tenant_and_account(s)
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )
    token = pyjwt.encode({"sub": str(account_id), "iat": 0}, SECRET, algorithm="HS256")

    result = await verifier.verify_token(token)

    assert result is not None, "known account must accept"
    assert result.claims["sub"] == str(account_id), "claims should carry sub"


async def test_verifier_stashes_tenant_id_in_claims(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with sessionmaker() as s, s.begin():
        tenant_id, account_id = await seed_tenant_and_account(s)
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )
    token = pyjwt.encode({"sub": str(account_id), "iat": 0}, SECRET, algorithm="HS256")

    result = await verifier.verify_token(token)

    assert result is not None
    assert result.claims["tenant_id"] == str(tenant_id), (
        "verifier must stash tenant_id from account row into claims"
    )


async def test_verifier_rejects_bad_signature(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )
    token = pyjwt.encode({"sub": str(uuid.uuid4()), "iat": 0}, b"b" * 32, algorithm="HS256")
    assert await verifier.verify_token(token) is None


async def test_verifier_rejects_missing_sub(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )
    token = pyjwt.encode({"iat": 0}, SECRET, algorithm="HS256")
    assert await verifier.verify_token(token) is None


async def test_verifier_rejects_malformed_uuid_sub(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )
    token = pyjwt.encode({"sub": "not-a-uuid", "iat": 0}, SECRET, algorithm="HS256")
    assert await verifier.verify_token(token) is None


async def test_verifier_rejects_unknown_account(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )
    token = pyjwt.encode({"sub": str(uuid.uuid4()), "iat": 0}, SECRET, algorithm="HS256")
    assert await verifier.verify_token(token) is None


# ---------------------------------------------------------------------------
# jti-revocation tests
# ---------------------------------------------------------------------------


async def test_verifier_rejects_revoked_jti_with_none(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A token whose jti is revoked makes verify_token return None (→ HTTP 401).

    mint_agent_mcp_token writes the jti row; revoke_mcp_token marks it
    revoked; the verifier must then reject the still-signed token.
    """
    # Use a future now so the exp claim (now + 90d) is not yet expired.
    now = dt.datetime(2099, 1, 1, tzinfo=dt.UTC)
    async with sessionmaker() as s, s.begin():
        tenant_id, account_id = await seed_tenant_and_account(s)
        agent_id = uuid.uuid4()
        token = await mint_agent_mcp_token(
            s,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=agent_id,
            label="test",
            secret=SECRET,
            now=now,
            ttl_days=90,
        )
        # Decode to get jti without verifying sig (just claim extraction)
        claims = pyjwt.decode(token, SECRET, algorithms=["HS256"])
        jti = uuid.UUID(claims["jti"])
        await revoke_mcp_token(s, jti=jti, now=now)

    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )
    result = await verifier.verify_token(token)
    assert result is None, (
        "verify_token must return None (→ HTTP 401) for a token whose jti is revoked"
    )


async def test_verifier_accepts_unrevoked_agent_token(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A freshly minted (un-revoked) agent token with a jti claim still verifies."""
    # Use a future now so the exp claim (now + 90d) is not yet expired.
    now = dt.datetime(2099, 1, 1, tzinfo=dt.UTC)
    async with sessionmaker() as s, s.begin():
        tenant_id, account_id = await seed_server_admin(s)
        agent_id = uuid.uuid4()
        token = await mint_agent_mcp_token(
            s,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=agent_id,
            label="test",
            secret=SECRET,
            now=now,
            ttl_days=90,
        )

    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )
    result = await verifier.verify_token(token)
    assert result is not None, (
        "verify_token must return a valid AccessToken for an un-revoked agent token"
    )
    assert result.claims["sub"] == str(account_id), (
        "un-revoked agent token must carry the correct sub claim"
    )


@pytest.mark.parametrize("marker", ["old", None, "other"])
async def test_verifier_admits_a_token_signed_for_the_agents_pre_conversion_id(
    sessionmaker: async_sessionmaker[AsyncSession], marker: str | None
) -> None:
    """A converted agent's token keeps working only through its own conversion marker."""
    now = dt.datetime(2099, 1, 1, tzinfo=dt.UTC)
    old_id, new_id = uuid.uuid4(), uuid.uuid4()
    async with sessionmaker() as s, s.begin():
        tenant_id, account_id = await seed_server_admin(s)
        token = await mint_agent_mcp_token(
            s,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=old_id,
            label="test",
            secret=SECRET,
            now=now,
            ttl_days=90,
        )
        # The conversion rekeys the token row to the new id; the signed claim keeps the old.
        await s.execute(
            text("UPDATE mcp_tokens SET agent_id = :new WHERE agent_id = :old"),
            {"new": str(new_id), "old": str(old_id)},
        )
    stored = {"old": str(old_id), "other": str(uuid.uuid4()), None: None}[marker]
    seen: list[str] = []

    async def converted_from(_tenant: uuid.UUID, agent_id: str) -> str | None:
        seen.append(agent_id)
        return stored

    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
        converted_from=converted_from,
    )
    result = await verifier.verify_token(token)
    assert seen == [str(new_id)], "the marker is read for the row's current agent id"
    if marker == "old":
        assert result is not None, "a token for the id the agent was converted from verifies"
        assert result.claims["agent_id"] == str(new_id), "it then acts as the current agent"
    else:
        assert result is None, f"marker {marker!r} must not admit a token for another id"


async def test_conversion_lookup_does_not_turn_database_failure_into_missing_marker(monkeypatch):
    from daimon.adapters.mcp.auth.verifier import agent_converted_from
    from daimon.testing.db import fail_agent_checkout
    from sqlalchemy.exc import TimeoutError as PoolTimeoutError

    error = PoolTimeoutError()
    checkouts = fail_agent_checkout(monkeypatch, "owns", error)
    read = agent_converted_from(None, async_sessionmaker())

    with pytest.raises(PoolTimeoutError) as raised:
        await read(uuid.uuid4(), "dm_agent_converted")

    assert checkouts == ["owns"]
    assert raised.value is error


async def test_verifier_accepts_no_jti_token_at_explicit_legacy_cutoff(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A token at the explicitly configured cutoff remains compatible.

    The jti check branch only fires when a jti claim is present — existing
    The default cutoff and old-bearer rejection have dedicated tests below.
    """
    async with sessionmaker() as s, s.begin():
        _tenant_id, account_id = await seed_tenant_and_account(s)
    # mint_jwt produces {sub, iat} — no jti, no exp
    token = pyjwt.encode({"sub": str(account_id), "iat": 0}, SECRET, algorithm="HS256")

    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )
    result = await verifier.verify_token(token)
    assert result is not None, "a legacy token at the configured cutoff remains admitted"


async def test_verifier_rejects_malformed_jti_string(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A jti claim that is present but not a valid UUID makes verify_token return None.

    Fail-closed: a bad jti string is rejected rather than silently skipped,
    so a crafted token with a non-UUID jti claim cannot bypass the revocation check.
    """
    async with sessionmaker() as s, s.begin():
        _tenant_id, account_id = await seed_tenant_and_account(s)
    token = pyjwt.encode(
        {"sub": str(account_id), "jti": "not-a-uuid", "iat": 0},
        SECRET,
        algorithm="HS256",
    )

    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )
    result = await verifier.verify_token(token)
    assert result is None, (
        "verify_token must return None (fail-closed) when jti is present but not a valid UUID"
    )


async def test_verifier_rejects_a_hub_login_token_signed_with_the_same_secret(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A hub mount's token carries no account subject, only the login's tenant map, so
    even one signed with this verifier's secret must not open the per-agent surface."""
    token = pyjwt.encode(
        {
            "iss": "https://example.test/slack",
            "aud": "https://example.test/slack/mcp",
            "iat": 0,
            "upstream_claims": {"platform": "slack", "platform_user_id": "U1", "tenants": []},
        },
        SECRET,
        algorithm="HS256",
    )

    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )
    result = await verifier.verify_token(token)
    assert result is None, "a token without an account sub must be rejected by the /mcp verifier"


async def _mint_operator(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    scopes: frozenset[OperatorScope] = frozenset({"tenant:read"}),
    platform_user_id: str | None = "u-admin",
) -> tuple[uuid.UUID, str]:
    async with sessionmaker() as s, s.begin():
        tenant_id, account_id = await seed_server_admin(s, platform_user_id=platform_user_id)
        token = await mint_operator_mcp_token(
            s,
            account_id=account_id,
            tenant_id=tenant_id,
            scopes=scopes,
            label=None,
            secret=SECRET,
            now=dt.datetime.now(dt.UTC),
            ttl_days=30,
        )
    return account_id, token


_SET_SCOPES = text("UPDATE mcp_tokens SET scopes = :scopes WHERE jti = :jti")


def _jti(token: str) -> uuid.UUID:
    return uuid.UUID(pyjwt.decode(token, options={"verify_signature": False})["jti"])


async def test_verifier_accepts_operator_token_and_stashes_its_row(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    _account_id, token = await _mint_operator(sessionmaker)
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )

    result = await verifier.verify_token(token)

    assert result is not None, "a live operator token for a server admin verifies"
    assert result.claims[TOKEN_KIND_CLAIM] == "operator", "the kind comes from the row"
    assert result.claims[TOKEN_JTI_CLAIM] == str(_jti(token)), "the jti comes from the row"
    assert result.claims[SCOPES_CLAIM] == ["tenant:read"], "scopes come from the row"
    assert result.claims["platform_user_id"] == "u-admin", "the account's platform user is set"


async def test_verifier_reads_operator_scopes_live_from_the_row(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    _account_id, token = await _mint_operator(
        sessionmaker, scopes=frozenset({"tenant:read", "channels:write"})
    )
    async with sessionmaker() as s, s.begin():
        await s.execute(_SET_SCOPES, {"scopes": ["tenant:read"], "jti": _jti(token)})
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )

    result = await verifier.verify_token(token)

    assert result is not None and result.claims[SCOPES_CLAIM] == ["tenant:read"], (
        "narrowing the row's scopes applies to the next request"
    )


async def test_verifier_refuses_operator_token_once_its_admin_is_demoted(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    account_id, token = await _mint_operator(sessionmaker)
    async with sessionmaker() as s, s.begin():
        await set_role(s, account_id, Role.USER)
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )

    assert await verifier.verify_token(token) is None, "a demoted admin's token gets a 401"


async def test_verifier_refuses_revoked_operator_token(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    _account_id, token = await _mint_operator(sessionmaker)
    async with sessionmaker() as s, s.begin():
        await revoke_mcp_token(s, jti=_jti(token), now=dt.datetime.now(dt.UTC))
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )

    assert await verifier.verify_token(token) is None, "a revoked token gets a 401"


async def test_verifier_refuses_operator_token_whose_row_expired(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    _account_id, token = await _mint_operator(sessionmaker)
    async with sessionmaker() as s, s.begin():
        await s.execute(
            text("UPDATE mcp_tokens SET expires_at = :at WHERE jti = :jti"),
            {"at": dt.datetime.now(dt.UTC) - dt.timedelta(seconds=1), "jti": _jti(token)},
        )
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )

    assert await verifier.verify_token(token) is None, "the row's expiry is enforced"


async def test_verifier_refuses_operator_token_past_its_exp_claim(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with sessionmaker() as s, s.begin():
        tenant_id, account_id = await seed_server_admin(s)
        token = await mint_operator_mcp_token(
            s,
            account_id=account_id,
            tenant_id=tenant_id,
            scopes=frozenset({"tenant:read"}),
            label=None,
            secret=SECRET,
            now=dt.datetime.now(dt.UTC) - dt.timedelta(days=31),
            ttl_days=30,
        )
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )

    assert await verifier.verify_token(token) is None, "an expired token gets a 401"


async def test_verifier_refuses_operator_token_without_a_platform_user(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    _account_id, token = await _mint_operator(sessionmaker, platform_user_id=None)
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )

    assert await verifier.verify_token(token) is None, (
        "without a platform user the token would read as the unbilled operator path"
    )


async def test_verifier_refuses_operator_token_with_no_scopes_left(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    _account_id, token = await _mint_operator(sessionmaker)
    async with sessionmaker() as s, s.begin():
        await s.execute(_SET_SCOPES, {"scopes": [], "jti": _jti(token)})
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )

    assert await verifier.verify_token(token) is None, "an emptied token grants nothing"


@pytest.mark.parametrize("kind", ["operator", "cli"])
async def test_verifier_refuses_kind_claim_without_a_registered_jti(
    sessionmaker: async_sessionmaker[AsyncSession], kind: str
) -> None:
    async with sessionmaker() as s, s.begin():
        _tenant_id, account_id = await seed_server_admin(s)
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )
    token = pyjwt.encode(
        {"sub": str(account_id), "iat": 0, "kind": kind, SCOPES_CLAIM: ["promo:create"]},
        SECRET,
        algorithm="HS256",
    )

    assert await verifier.verify_token(token) is None, "only registered tokens carry a kind"


async def test_verifier_accepts_registered_cli_token(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with sessionmaker() as s, s.begin():
        tenant_id, account_id = await seed_tenant_and_account(s)
        token = await mint_cli_mcp_token(
            s,
            account_id=account_id,
            tenant_id=tenant_id,
            secret=SECRET,
            now=dt.datetime.now(dt.UTC),
            ttl_days=90,
        )
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )

    result = await verifier.verify_token(token)

    assert result is not None and result.claims[TOKEN_KIND_CLAIM] == "cli", (
        "a registered CLI token verifies"
    )
    assert SCOPES_CLAIM not in result.claims, "only operator tokens carry scopes"


@pytest.mark.parametrize("reason", ["revoked", "expired", "not_admin", "kind_mismatch"])
async def test_verifier_audits_each_refusal_of_a_registered_token(
    sessionmaker: async_sessionmaker[AsyncSession], reason: str
) -> None:
    """A refused row leaves an audit row with its tenant, kind, jti and reason, never the token."""
    account_id, token = await _mint_operator(sessionmaker)
    jti = _jti(token)
    async with sessionmaker() as s, s.begin():
        if reason == "revoked":
            await revoke_mcp_token(s, jti=jti, now=dt.datetime.now(dt.UTC))
        elif reason == "expired":
            await s.execute(
                text("UPDATE mcp_tokens SET expires_at = :at WHERE jti = :jti"),
                {"at": dt.datetime.now(dt.UTC) - dt.timedelta(seconds=1), "jti": jti},
            )
        elif reason == "not_admin":
            await set_role(s, account_id, Role.USER)
    if reason == "kind_mismatch":
        claims = pyjwt.decode(token, options={"verify_signature": False})
        token = pyjwt.encode({**claims, "kind": "cli"}, SECRET, algorithm="HS256")
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )

    assert await verifier.verify_token(token) is None, f"a {reason} token gets a 401"

    async with sessionmaker() as s:
        row = await get_mcp_token(s, jti=jti)
        assert row is not None, "the refused token's row stays"
        events = await list_events(s, tenant_id=row.tenant_id)
    assert [
        (e.tool_name, e.outcome, e.reason, e.token_kind, e.token_jti, e.account_id) for e in events
    ] == [(REFUSAL_AUDIT_TOOL, "denied", reason, "operator", jti, account_id)], (
        "the refusal is audited under the token's tenant"
    )
    assert token not in events[0].model_dump_json(), "the token value is never stored"


async def _agent_token(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    platform: str | None,
    channel_id: str | None,
    admin: bool = False,
) -> str:
    async with sessionmaker() as s, s.begin():
        tenant_id, account_id = await (seed_server_admin if admin else seed_tenant_and_account)(s)
        return await mint_agent_mcp_token(
            s,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=uuid.uuid4(),
            label="test",
            secret=SECRET,
            now=dt.datetime(2099, 1, 1, tzinfo=dt.UTC),
            platform=platform,
            channel_id=channel_id,
        )


async def test_verifier_refuses_nonadmin_bound_token(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    token = await _agent_token(sessionmaker, platform="discord", channel_id="c-1")
    result = await DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    ).verify_token(token)
    assert result is None


async def test_verifier_drops_a_bound_channel_claimed_in_the_jwt(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Only the registry row binds a token; a signed claim of its own does not."""
    unbound = await _agent_token(sessionmaker, platform=None, channel_id=None, admin=True)
    claims = pyjwt.decode(unbound, SECRET, algorithms=["HS256"])
    forged = pyjwt.encode({**claims, "bound_channel_id": "c-1"}, SECRET, algorithm="HS256")
    async with sessionmaker() as s, s.begin():
        _tenant_id, account_id = await seed_tenant_and_account(s)
    no_jti = pyjwt.encode(
        {"sub": str(account_id), "iat": 0, "bound_channel_id": "c-1"}, SECRET, algorithm="HS256"
    )
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )
    for token in (forged, no_jti):
        result = await verifier.verify_token(token)
        assert result is not None
        assert "bound_channel_id" not in result.claims


async def test_verifier_rejects_a_binding_on_another_platform(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    token = await _agent_token(sessionmaker, platform="slack", channel_id="C1")
    verifier = DaimonJWTVerifier(
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
        secret=SECRET,
        sessionmaker=sessionmaker,
    )
    assert await verifier.verify_token(token) is None, (
        "a Discord account's key binds no Slack channel"
    )
    async with sessionmaker() as s:
        row = await get_mcp_token(s, jti=_jti(token))
        assert row is not None
        events = await list_events(s, tenant_id=row.tenant_id)
    assert [(e.reason, e.token_kind) for e in events] == [("platform_mismatch", "agent")], (
        "the refusal is audited like every other registry refusal"
    )


@pytest.mark.parametrize(
    "corruption",
    [
        None,
        "unknown",
        "revoked",
        "expired",
        "foreign_account",
        "foreign_agent",
        "missing_jti",
        "missing_exp",
        "external_agent_claim",
    ],
)
async def test_vault_chat_jwt_requires_its_live_bound_registry_row(sessionmaker, corruption):
    from daimon.core.mcp_auth import mint_chat_mcp_token

    now = dt.datetime.now(dt.UTC)
    async with sessionmaker() as db, db.begin():
        _tenant, account = await seed_tenant_and_account(db)
        token, jti, _expiry = await mint_chat_mcp_token(
            db, account_id=account, agent_id=uuid.uuid4(), secret=SECRET, now=now
        )
        if corruption == "revoked":
            await revoke_mcp_token(db, jti=jti, now=now)
        if corruption == "foreign_account":
            _, other = await seed_tenant_and_account(db)
    claims = pyjwt.decode(token, SECRET, algorithms=["HS256"])
    if corruption == "unknown":
        claims["jti"] = str(uuid.uuid4())
    if corruption == "expired":
        claims["exp"] = int((now - dt.timedelta(seconds=1)).timestamp())
    if corruption == "foreign_account":
        claims["sub"] = str(other)
    if corruption == "foreign_agent":
        claims["chat_agent_id"] = str(uuid.uuid4())
    if corruption == "missing_jti":
        claims.pop("jti")
    if corruption == "missing_exp":
        claims.pop("exp")
    if corruption == "external_agent_claim":
        claims["agent_id"] = claims.pop("chat_agent_id")
    candidate = pyjwt.encode(claims, SECRET, algorithm="HS256")
    verifier = DaimonJWTVerifier(
        secret=SECRET,
        sessionmaker=sessionmaker,
    )
    result = await verifier.verify_token(candidate)
    assert (result is not None) == (corruption is None)
    if result is not None:
        assert result.claims["chat_agent_id"] == claims["chat_agent_id"]
        assert "agent_id" not in result.claims
        assert result.claims["daimon_token_jti"] == str(jti)


async def test_external_agent_key_label_does_not_select_chat_authentication(sessionmaker):
    """A person's existing human label is not a token-kind discriminator."""
    now = dt.datetime.now(dt.UTC)
    agent_id = uuid.uuid4()
    async with sessionmaker() as db, db.begin():
        tenant_id, account_id = await seed_server_admin(db)
        token = await mint_agent_mcp_token(
            db,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=agent_id,
            label="vault-chat",
            secret=SECRET,
            now=now,
        )
    result = await DaimonJWTVerifier(
        secret=SECRET,
        sessionmaker=sessionmaker,
    ).verify_token(token)
    assert result is not None and result.claims["agent_id"] == str(agent_id)
    assert "chat_agent_id" not in result.claims


@pytest.mark.parametrize("issued", [0, None, "0", True])
async def test_verifier_default_cutoff_rejects_old_or_missing_legacy_iat(
    sessionmaker: async_sessionmaker[AsyncSession],
    issued: object,
) -> None:
    async with sessionmaker.begin() as session:
        _, account_id = await seed_tenant_and_account(session)
    claims: dict[str, object] = {"sub": str(account_id)}
    if issued is not None:
        claims["iat"] = issued
    verifier = DaimonJWTVerifier(secret=SECRET, sessionmaker=sessionmaker)
    token = pyjwt.encode(claims, SECRET, algorithm="HS256")
    assert await verifier.verify_token(token) is None


async def test_verifier_cutoff_boundary_registered_tokens_and_internal_refusal(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    now = dt.datetime.now(dt.UTC).replace(microsecond=0)
    async with sessionmaker.begin() as session:
        tenant_id, account_id = await seed_tenant_and_account(session)
        registered = await mint_cli_mcp_token(
            session,
            account_id=account_id,
            tenant_id=tenant_id,
            secret=SECRET,
            now=now - dt.timedelta(minutes=1),
            ttl_days=1,
        )
    verifier = DaimonJWTVerifier(secret=SECRET, sessionmaker=sessionmaker, legacy_token_cutoff=now)

    def legacy(issued: int, **extra: object) -> str:
        return pyjwt.encode(
            {"sub": str(account_id), "iat": issued, **extra}, SECRET, algorithm="HS256"
        )

    assert await verifier.verify_token(legacy(int(now.timestamp()) - 1)) is None
    assert await verifier.verify_token(legacy(int(now.timestamp()))) is None
    assert await verifier.verify_token(legacy(int(now.timestamp()) + 600)) is None
    assert await verifier.verify_token(legacy(0, internal=True, is_admin=True)) is None
    assert await verifier.verify_token(legacy(0, internal="true")) is None
    assert await verifier.verify_token(legacy(int(now.timestamp()), jti=12)) is None
    assert await verifier.verify_token(registered) is not None


async def test_temporary_minter_window_closes_for_every_unregistered_token(
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.adapters.mcp.auth import verifier as verifier_module

    base = dt.datetime.now(dt.UTC).replace(microsecond=0)
    async with sessionmaker.begin() as session:
        _, account_id = await seed_tenant_and_account(session)
    cutoff = base + dt.timedelta(minutes=30)
    instance = DaimonJWTVerifier(
        secret=SECRET,
        sessionmaker=sessionmaker,
        allow_legacy_tokens=True,
        legacy_token_cutoff=cutoff,
    )
    clock = [base]

    class Clock(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return clock[0]

    monkeypatch.setattr(verifier_module, "datetime", Clock)

    def token(issued: int, **extra: object) -> str:
        return pyjwt.encode(
            {"sub": str(account_id), "iat": issued, **extra}, SECRET, algorithm="HS256"
        )

    old = token(0)
    chat = token(0, chat_agent_id=str(uuid.uuid4()))
    assert await instance.verify_token(old) is not None
    assert await instance.verify_token(chat) is not None
    for internal in [True, False, "true", None]:
        assert await instance.verify_token(token(0, internal=internal, is_admin=True)) is None
    assert await instance.verify_token(token(0, jti=None)) is None
    assert await instance.verify_token(token(0, jti=str(uuid.uuid4()))) is None
    clock[0] = cutoff
    for issued in [0, int(cutoff.timestamp()), int(cutoff.timestamp()) + 60]:
        assert await instance.verify_token(token(issued)) is None
        assert await instance.verify_token(token(issued, chat_agent_id=str(uuid.uuid4()))) is None


@pytest.mark.parametrize("rollout", [False, True])
@pytest.mark.parametrize(
    ("days", "bucket"),
    [(0, "<1d"), (2, "1-7d"), (8, "7-30d"), (31, "30-90d"), (91, ">90d"), (-1, "future")],
)
async def test_internal_legacy_refusals_log_only_age_and_shape(
    sessionmaker: async_sessionmaker[AsyncSession], rollout: bool, days: int, bucket: str
) -> None:
    from daimon.testing.legacy_mcp_tokens import mint_internal_mcp_token
    from structlog.testing import capture_logs

    now = dt.datetime.now(dt.UTC)
    async with sessionmaker.begin() as session:
        _, account_id = await seed_tenant_and_account(session)
    verifier = DaimonJWTVerifier(
        secret=SECRET,
        sessionmaker=sessionmaker,
        allow_legacy_tokens=rollout,
        legacy_token_cutoff=now + dt.timedelta(hours=1),
    )
    token = mint_internal_mcp_token(
        account_id=account_id, secret=SECRET, now=now - dt.timedelta(days=days)
    )
    with capture_logs() as logs:
        assert await verifier.verify_token(token) is None
    events = [event for event in logs if event.get("event") == "mcp.token_rejected"]
    assert len(events) == 1
    event = events[0]
    assert event["reason"] == "unregistered_internal"
    assert event["age_bucket"] == bucket
    assert event["internal_true"] is True
    assert event["has_jti"] is False
    assert event["has_exp"] is False
    assert event["has_sub"] is True
    assert all(
        isinstance(value, bool)
        for key, value in event.items()
        if key not in {"reason", "event", "log_level", "age_bucket"}
    )
    assert not {"sub", "token", "secret", "jti", "iat", "exp"} & event.keys()
    rendered = repr(logs)
    assert token not in rendered
    assert str(account_id) not in rendered
    assert SECRET.decode() not in rendered


async def test_untrusted_rejection_does_not_log_unverified_claim_values(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    from structlog.testing import capture_logs

    verifier = DaimonJWTVerifier(secret=SECRET, sessionmaker=sessionmaker)
    account = str(uuid.uuid4())
    token = pyjwt.encode(
        {"sub": account, "iat": 0, "internal": True, "secret": "never-log-this-value"},
        b"b" * 32,
        algorithm="HS256",
    )
    with capture_logs() as logs:
        assert await verifier.verify_token(token) is None
    events = [event for event in logs if event.get("event") == "mcp.token_rejected"]
    assert len(events) == 1
    assert events[0]["reason"] == "signature_or_expiry"
    assert events[0]["age_bucket"] == "unknown"
    assert events[0]["has_sub"] is False
    assert account not in repr(logs)
    assert token not in repr(logs)
    assert "never-log-this-value" not in repr(logs)


async def test_expired_token_rejection_never_logs_the_dependency_subject(
    sessionmaker: async_sessionmaker[AsyncSession], caplog: pytest.LogCaptureFixture
) -> None:
    import logging

    from structlog.testing import capture_logs

    account = str(uuid.uuid4())
    now = dt.datetime.now(dt.UTC)
    token = pyjwt.encode(
        {"sub": account, "iat": int(now.timestamp()) - 7200, "exp": int(now.timestamp()) - 3600},
        SECRET,
        algorithm="HS256",
    )
    verifier = DaimonJWTVerifier(secret=SECRET, sessionmaker=sessionmaker)
    with caplog.at_level(logging.DEBUG), capture_logs() as logs:
        assert await verifier.verify_token(token) is None
    assert account not in caplog.text + repr(logs)
    assert token not in caplog.text + repr(logs)
    assert logs[-1]["event"] == "mcp.token_rejected"
    assert logs[-1]["reason"] == "signature_or_expiry"
    assert logs[-1]["age_bucket"] == "unknown"


def test_refusal_diagnostics_survive_the_production_redaction_processor() -> None:
    from daimon.adapters.mcp.auth.verifier import _token_diagnostics
    from daimon.core.observability import redact_log_event

    diagnostics = _token_diagnostics({"iat": 0, "sub": "must-not-log", "internal": True})
    event = {"event": "mcp.token_rejected", "reason": "unregistered_internal", **diagnostics}
    assert redact_log_event(None, "warning", event) == event
    assert event["age_bucket"] == ">90d"
    assert "must-not-log" not in repr(event)


@pytest.mark.parametrize(
    "corruption",
    [
        None,
        "revoked",
        "foreign_agent",
        "foreign_account",
        "missing_jti",
        "missing_exp",
        "extra_agent",
        "extra_internal",
        "extra_iat",
        "extra_role",
        "expiry_mismatch",
        "overlong_registry",
        "future_registry",
        "system_label",
    ],
)
async def test_registered_remote_chat_credential_reaches_real_verifier(sessionmaker, corruption):
    now = dt.datetime.now(dt.UTC)
    agent_id = uuid.uuid4()
    async with sessionmaker() as db, db.begin():
        tenant, account = await seed_tenant_and_account(db)
        token = await mint_agent_mcp_token(
            db,
            account_id=account,
            tenant_id=tenant,
            agent_id=agent_id,
            label="source chat",
            secret=SECRET,
            now=now,
            ttl_days=900 / 86400,
            chat_execution=True,
        )
        claims = pyjwt.decode(token, SECRET, algorithms=["HS256"])
        jti = uuid.UUID(claims["jti"])
        if corruption == "revoked":
            await revoke_mcp_token(db, jti=jti, now=now)
        if corruption == "foreign_account":
            _, other = await seed_tenant_and_account(db)
            claims["sub"] = str(other)
        if corruption == "overlong_registry":
            await db.execute(
                text(
                    "UPDATE mcp_tokens SET created_at = created_at - interval '1 second' WHERE jti = :jti"
                ),
                {"jti": jti},
            )
        if corruption == "future_registry":
            await db.execute(
                text(
                    "UPDATE mcp_tokens SET created_at = created_at + interval '1 minute' WHERE jti = :jti"
                ),
                {"jti": jti},
            )
        if corruption == "system_label":
            from daimon.core.mcp_auth import chat_token_label

            await db.execute(
                text("UPDATE mcp_tokens SET label = :label WHERE jti = :jti"),
                {"jti": jti, "label": chat_token_label(jti)},
            )
    if corruption == "foreign_agent":
        claims["chat_agent_id"] = str(uuid.uuid4())
    if corruption == "missing_jti":
        claims.pop("jti")
    if corruption == "missing_exp":
        claims.pop("exp")
    if corruption == "extra_agent":
        claims["agent_id"] = str(agent_id)
    if corruption == "extra_internal":
        claims["internal"] = False
    if corruption == "extra_iat":
        claims["iat"] = int(now.timestamp())
    if corruption == "extra_role":
        claims["role"] = "admin"
    if corruption == "expiry_mismatch":
        claims["exp"] -= 1
    candidate = pyjwt.encode(claims, SECRET, algorithm="HS256")
    result = await DaimonJWTVerifier(secret=SECRET, sessionmaker=sessionmaker).verify_token(
        candidate
    )
    assert (result is not None) == (corruption is None)
    if result is not None:
        assert result.claims["chat_agent_id"] == str(agent_id)
        assert "agent_id" not in result.claims
        assert result.claims[TOKEN_JTI_CLAIM] == str(jti)
        assert result.claims["role"] == "user"


# ---- coding keys: held to the holder's admin role or ownership of the key's agent ----


class _KeyWorld:
    """A tenant with an agent, its owner, a plain member and an admin, all on Discord."""

    def __init__(self, sessionmaker: async_sessionmaker[AsyncSession]) -> None:
        self.sessionmaker = sessionmaker
        self.verifier = DaimonJWTVerifier(secret=SECRET, sessionmaker=sessionmaker)

    async def build(self) -> None:
        async with self.sessionmaker.begin() as s:
            tenant = await make_tenant(s, platform="discord")
            self.tenant_id = tenant.id
            self.agent_id = uuid.uuid4()
            self.owner = (await make_account(s, tenant=tenant)).id
            self.member = (await make_account(s, tenant=tenant)).id
            self.admin = (await make_account(s, tenant=tenant)).id
            await set_role(s, self.admin, Role.ADMIN)
            operator = await make_account(s, tenant=tenant)
            await make_cli_principal(s, tenant=tenant, account=operator)
            self.cli_operator = operator.id
            await set_owner(
                s,
                tenant_id=tenant.id,
                agent_id=self.agent_id,
                owner_account_id=self.owner,
                source="admin_assigned",
            )

    async def mint(self, account_id: uuid.UUID, *, bound: bool = False, **kwargs: object) -> str:
        async with self.sessionmaker.begin() as s:
            return await mint_agent_mcp_token(
                s,
                account_id=account_id,
                tenant_id=self.tenant_id,
                agent_id=self.agent_id,
                label="k",
                secret=SECRET,
                now=dt.datetime.now(dt.UTC),
                platform="discord" if bound else None,
                channel_id="c-1" if bound else None,
                **kwargs,  # pyright: ignore[reportArgumentType]
            )

    async def verifies(self, token: str) -> bool:
        return await self.verifier.verify_token(token) is not None

    async def reasons(self) -> list[str | None]:
        async with self.sessionmaker() as s:
            return [e.reason for e in await list_events(s, tenant_id=self.tenant_id)]


async def test_coding_key_follows_one_workspace_move(
    pooled_sessionmaker: async_sessionmaker[AsyncSession],
    subtests,
) -> None:
    sessionmaker = pooled_sessionmaker
    world = _KeyWorld(sessionmaker)
    await world.build()
    move = WorkspaceMoveMapRow(
        kind="agent", old_id="agent_01" + "A" * 22, new_id="agent_01" + "B" * 22, source_version="1"
    )
    old = derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id=move.old_id)
    new = derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id=move.new_id)
    world.agent_id = old

    async with sessionmaker.begin() as s:
        tenant = await get_tenant(s, world.tenant_id)
        owner = await get_account(s, world.owner)
        assert tenant is not None
        assert owner is not None
        await make_platform_principal(
            s,
            platform="discord",
            external_id="u-owner",
            tenant=tenant,
            account=owner,
        )
        await set_owner(
            s,
            tenant_id=world.tenant_id,
            agent_id=old,
            owner_account_id=world.owner,
            source="admin_assigned",
        )

    token = await world.mint(world.owner, bound=True)
    report = await world.mint(world.admin, purpose="report")
    assert await world.verifies(token)

    async def exercise(bearer: str, agent_id: str) -> dict[str, object]:
        return await coding_key_surface(
            sessionmaker,
            token=bearer,
            tenant_id=world.tenant_id,
            owner_id=world.owner,
            other_id=world.member,
            provider_agent_id=agent_id,
        )

    before = await exercise(token, move.old_id)

    async with sessionmaker.begin() as s:
        await upsert_map_entry(s, move)
        await s.execute(text("UPDATE workspace_move_map SET copied_at = now() + interval '1 day'"))
        await rewrite_stored_ids(s, id_map_from_rows([move], tenant_ids=[world.tenant_id]))

    with subtests.test("pre_switch_coding_key_keeps_the_same_tools_after_the_move"):
        after = await exercise(token, move.new_id)
        assert after == before

    with subtests.test("bound_owner_key_keeps_its_permitted_session_read"):
        result = await world.verifier.verify_token(token)
        assert result is not None
        assert result.claims["agent_id"] == str(new)
        assert result.claims["bound_channel_id"] == "c-1"

    assert not await world.verifies(report)
    world.agent_id = new

    with subtests.test("new_coding_key_works_after_the_move"):
        fresh = await world.mint(world.owner)
        assert await world.verifies(fresh)
        assert await exercise(fresh, move.new_id) == before

    async with sessionmaker.begin() as s:
        await clear_owner(s, tenant_id=world.tenant_id, agent_id=new)
    assert not await world.verifies(token)

    async with sessionmaker() as s:
        refusals = await list_events(
            s,
            tenant_id=world.tenant_id,
            tool_name=REFUSAL_AUDIT_TOOL,
        )
    assert [event.reason for event in refusals] == [
        "agent_mismatch",
        "not_admin_or_owner",
    ]


@pytest.mark.parametrize("bound", [False, True], ids=["unbound", "bound"])
async def test_an_owners_coding_key_works_and_stops_when_ownership_is_removed(
    sessionmaker: async_sessionmaker[AsyncSession], bound: bool
) -> None:
    world = _KeyWorld(sessionmaker)
    await world.build()
    token = await world.mint(world.owner, bound=bound)

    assert await world.verifies(token), "an owner's key, bound or not, works"

    async with sessionmaker.begin() as s:
        await clear_owner(s, tenant_id=world.tenant_id, agent_id=world.agent_id)
    assert not await world.verifies(token), "removing ownership stops the key on the next request"
    assert await world.reasons() == ["not_admin_or_owner"], "the refusal is audited"


async def test_a_coding_key_for_a_member_who_owns_nothing_is_refused(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = _KeyWorld(sessionmaker)
    await world.build()

    assert not await world.verifies(await world.mint(world.member))
    assert not await world.verifies(await world.mint(world.member, bound=True))


async def test_an_owner_of_another_agent_cannot_use_a_key_for_this_one(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = _KeyWorld(sessionmaker)
    await world.build()
    async with sessionmaker.begin() as s:
        await set_owner(
            s,
            tenant_id=world.tenant_id,
            agent_id=uuid.uuid4(),
            owner_account_id=world.member,
            source="admin_assigned",
        )

    assert not await world.verifies(await world.mint(world.member))


@pytest.mark.parametrize("bound", [False, True], ids=["unbound", "bound"])
async def test_an_admins_coding_key_stops_when_their_stored_role_is_demoted(
    sessionmaker: async_sessionmaker[AsyncSession], bound: bool
) -> None:
    """The unbound-key gap: a demoted admin's key used to keep working until it expired."""
    world = _KeyWorld(sessionmaker)
    await world.build()
    token = await world.mint(world.admin, bound=bound)
    assert await world.verifies(token)

    async with sessionmaker.begin() as s:
        await set_role(s, world.admin, Role.USER)

    assert not await world.verifies(token)


async def test_an_admin_who_owns_nothing_keeps_a_working_key(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = _KeyWorld(sessionmaker)
    await world.build()
    assert await world.verifies(await world.mint(world.admin))


async def test_a_members_published_report_token_still_verifies(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A report's seam token is minted for its publisher, often a plain member."""
    world = _KeyWorld(sessionmaker)
    await world.build()
    assert await world.verifies(await world.mint(world.member, purpose="report"))
    assert (
        await world.verifies(await world.mint(world.member, purpose="report", bound=True)) is False
    ), "a report token that is channel-bound keeps the older admin rule"


async def test_short_internal_credentials_for_a_member_still_verify(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = _KeyWorld(sessionmaker)
    await world.build()
    chat_execution = await world.mint(world.member, chat_execution=True, ttl_days=600 / 86400)
    provider_turn = await world.mint(
        world.member, chat_execution=True, surface="provider_turn", ttl_days=600 / 86400
    )
    assert await world.verifies(chat_execution)
    assert await world.verifies(provider_turn)


async def test_in_session_chat_credentials_are_not_held_to_the_coding_key_rule(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """An ordinary member's turn credential, held or not, verifies exactly as before."""
    world = _KeyWorld(sessionmaker)
    await world.build()
    now = dt.datetime.now(dt.UTC)
    async with sessionmaker.begin() as s:
        plain, _, _ = await mint_chat_mcp_token(
            s, account_id=world.member, agent_id=world.agent_id, secret=SECRET, now=now
        )
        held, _, _ = await mint_chat_mcp_token(
            s,
            account_id=world.member,
            agent_id=world.agent_id,
            secret=SECRET,
            now=now,
            hold=TurnHold(platform="discord", channel_id="c-held", client=False),
        )

    assert await world.verifies(plain)
    result = await world.verifier.verify_token(held)
    assert result is not None and result.claims["role"] == "user"


async def test_a_registered_agent_keys_own_admin_claims_are_ignored(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Admin comes only from the stored role, never from claims a hand-made key signs."""
    world = _KeyWorld(sessionmaker)
    await world.build()
    token = await world.mint(world.owner)
    claims = pyjwt.decode(token, SECRET, algorithms=["HS256"])
    forged = pyjwt.encode({**claims, "is_admin": True, "internal": True}, SECRET, algorithm="HS256")

    result = await world.verifier.verify_token(forged)

    assert result is not None, "the key keeps working, as a non-admin"
    assert "is_admin" not in result.claims and "internal" not in result.claims
    assert result.claims["role"] == "user"


async def test_would_coding_key_pass_reads_the_same_rule_without_writing(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    world = _KeyWorld(sessionmaker)
    await world.build()
    tokens = {
        "owner": await world.mint(world.owner),
        "admin": await world.mint(world.admin),
        "member": await world.mint(world.member),
        "report": await world.mint(world.member, purpose="report"),
        "cli": await world.mint(world.cli_operator),
    }
    async with sessionmaker() as s:
        passes = {
            name: await would_coding_key_pass(
                s,
                (
                    await get_mcp_token(
                        s, jti=uuid.UUID(pyjwt.decode(t, SECRET, algorithms=["HS256"])["jti"])
                    )
                ),  # pyright: ignore[reportArgumentType]
            )
            for name, t in tokens.items()
        }
    assert passes == {
        "owner": True,
        "admin": True,
        "member": False,
        "report": True,
        "cli": True,
    }


async def test_a_coding_key_minted_from_the_cli_keeps_working(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """`daimon mcp mint-agent-token` mints for the CLI operator's own account, which
    is neither an admin by role nor an owner: the operator still counts."""
    world = _KeyWorld(sessionmaker)
    await world.build()
    assert await world.verifies(await world.mint(world.cli_operator))


@pytest.mark.parametrize("restriction", ["both", "label", "claim", "legacy", "coding"])
async def test_receiver_discriminators_refuse_ordinary_mcp_even_independently(
    sessionmaker: async_sessionmaker[AsyncSession], restriction: str
) -> None:
    from daimon.core.config import Settings
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.mcp_auth import DoorAuthority
    from daimon.core.mcp_identity import DOOR_CLAIM, RelayBinding

    from packages.core.tests.test_mcp_auth import historical_receiver_credential

    now = dt.datetime.now(dt.UTC)
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "mcp": {"public_url": "https://app.example/mcp"},
            "mcp_identity": {
                "servers": [
                    {
                        "name": "receiver-a",
                        "audience": "receiver-a",
                        "issuer": "example",
                        "url": "https://first.example/mcp",
                        "agents": ["example-agent"],
                        "workspaces": ["discord:example"],
                        "door": {"tools": [["summary", "read"]]},
                    }
                ]
            },
        }
    )
    (registration,) = eligible_door_registrations(settings)
    async with sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="example")
        account = await make_account(session, tenant=tenant)
        await set_role(session, account_id=account.id, role=Role.ADMIN)
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_example")
        authority = DoorAuthority(
            registration,
            tenant.id,
            account.id,
            agent_id,
            RelayBinding("example-agent", session_key=uuid.uuid4(), grant=str(uuid.uuid4())),
            None,
            frozenset(),
        )
        token, jti, expiry = await historical_receiver_credential(
            session,
            authority=authority,
            secret=SECRET,
            now=now,
        )
        claims: dict[str, object] = {
            "sub": str(account.id),
            "agent_id": str(agent_id),
            "jti": str(jti),
            "exp": int(expiry.timestamp()),
        }
        if restriction in {"claim", "coding"}:
            coding_jti = uuid.uuid4()
            token = await mint_agent_mcp_token(
                session,
                account_id=account.id,
                tenant_id=tenant.id,
                agent_id=agent_id,
                secret=SECRET,
                label="vault-door:example",
                now=now,
                jti=coding_jti,
                purpose="coding",
            )
            claims.update(jti=str(coding_jti), exp=int((now + dt.timedelta(days=90)).timestamp()))
        if restriction in {"claim", "legacy"}:
            claims[DOOR_CLAIM] = {"receiver-a": registration.digest}
        if restriction == "legacy":
            claims.pop("jti")
            claims["iat"] = 0
        if restriction in {"label", "claim", "legacy"}:
            token = pyjwt.encode(claims, SECRET, algorithm="HS256")

    verifier = DaimonJWTVerifier(
        secret=SECRET,
        sessionmaker=sessionmaker,
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=True,
    )
    accepted = await verifier.verify_token(token)
    allowed = accepted is not None
    assert allowed is (restriction == "coding")


@pytest.mark.parametrize("registered", [True, False])
async def test_personal_signed_kind_is_refused_before_account_lookup(
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    registered: bool,
) -> None:
    from daimon.adapters.mcp.auth import verifier as verification

    async with sessionmaker.begin() as s:
        tenant_id, account_id = await seed_tenant_and_account(s)
        ordinary = await mint_cli_mcp_token(
            s,
            account_id=account_id,
            tenant_id=tenant_id,
            secret=SECRET,
            now=dt.datetime.now(dt.UTC),
            ttl_days=30,
        )
    claims = pyjwt.decode(ordinary, SECRET, algorithms=["HS256"])
    claims["kind"] = "personal_read"
    if not registered:
        del claims["jti"]
    reasons = []
    original_reject = verification._reject_token

    def reject(reason, claims):
        reasons.append(reason)
        return original_reject(reason, claims)

    async def unexpected_lookup(*args, **kwargs):
        pytest.fail("the personal kind reached ordinary account lookup")

    monkeypatch.setattr(verification, "_reject_token", reject)
    monkeypatch.setattr(verification, "get_account_with_tenant", unexpected_lookup)
    verifier = DaimonJWTVerifier(
        secret=SECRET,
        sessionmaker=sessionmaker,
        legacy_token_cutoff=LEGACY_CUTOFF,
        allow_legacy_tokens=not registered,
    )
    token = pyjwt.encode(claims, SECRET, algorithm="HS256")
    assert await verifier.verify_token(token) is None
    assert reasons == ["personal_read_credential"]


async def test_ordinary_cli_claims_over_a_personal_row_are_refused_and_audited(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.adapters.mcp.auth.verifier import token_row_refusal
    from daimon.core.stores.accounts import get_account_with_tenant
    from daimon.core.stores.mcp_tokens import create_mcp_token_row

    now = dt.datetime.now(dt.UTC).replace(microsecond=0)
    expiry = now + dt.timedelta(days=30)
    jti = uuid.uuid4()
    async with sessionmaker.begin() as s:
        tenant_id, account_id = await seed_tenant_and_account(s)
        await create_mcp_token_row(
            s,
            jti=jti,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=None,
            kind="cli",
            purpose="internal",
            label="company-data-read",
            created_at=now,
            expires_at=expiry,
        )
        row = await get_mcp_token(s, jti=jti)
        identity = await get_account_with_tenant(s, account_id=account_id)
    assert row is not None and identity is not None
    claims = {
        "sub": str(account_id),
        "iat": int(now.timestamp()),
        "jti": str(jti),
        "exp": int(expiry.timestamp()),
        "kind": "cli",
    }
    verifier = DaimonJWTVerifier(secret=SECRET, sessionmaker=sessionmaker)
    admitted = (
        await verifier.verify_token(pyjwt.encode(claims, SECRET, algorithm="HS256")) is not None
    )
    assert not admitted, "ordinary claims must never authenticate the reserved row"
    assert token_row_refusal(row, claims=claims, identity=identity, now=now) == (
        "personal_read_credential"
    )
    async with sessionmaker() as s:
        events = await list_events(s, tenant_id=tenant_id)
    assert [
        (e.tool_name, e.outcome, e.reason, e.token_kind, e.token_jti, e.account_id) for e in events
    ] == [("auth/verify", "denied", "personal_read_credential", "cli", jti, account_id)]


@pytest.mark.parametrize("family", ["cli", "billing", "agent", "operator"])
async def test_row_refusal_rejects_personal_kind_even_over_ordinary_rows(
    sessionmaker: async_sessionmaker[AsyncSession],
    family: str,
) -> None:
    from daimon.adapters.mcp.auth.verifier import token_row_refusal
    from daimon.core.stores.accounts import get_account_with_tenant
    from daimon.core.stores.mcp_tokens import create_mcp_token_row

    now = dt.datetime.now(dt.UTC)
    jti = uuid.uuid4()
    async with sessionmaker.begin() as s:
        tenant_id, account_id = await seed_tenant_and_account(s)
        await create_mcp_token_row(
            s,
            jti=jti,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id="example" if family == "agent" else None,
            kind="cli" if family == "billing" else family,
            label="billing-panel" if family == "billing" else None,
            created_at=now,
        )
        row = await get_mcp_token(s, jti=jti)
        identity = await get_account_with_tenant(s, account_id=account_id)
    assert row is not None and identity is not None
    assert token_row_refusal(row, claims={"kind": "personal_read"}, identity=identity, now=now) == (
        "personal_read_credential"
    )
