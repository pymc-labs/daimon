"""Tests for daimon.core.mcp_auth mint functions.

The verifier side is covered in the MCP adapter test suite (DaimonJWTVerifier
integration); here we assert the pure shape: sub=account_uuid, iat injected,
no other claims, HS256 signature round-trips with PyJWT.

Extends with mint_agent_mcp_token round-trip,
A1 exact-claim-set assertion, and store-row-readable verification.
"""

from __future__ import annotations

import datetime as dt
import uuid
from decimal import Decimal

import jwt as pyjwt
import pytest
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import AgentRef, build_subject, origin_ids
from daimon.core.mcp_auth import (
    HOST_BUILTINS_CLAIM,
    authorize_coding_token,
    coding_key_ttl_days,
    coding_token_channel,
    mint_agent_mcp_token,
    mint_cli_mcp_token,
    mint_jwt,
    mint_operator_mcp_token,
    registered_agent_claims_match,
)
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.testing.legacy_mcp_tokens import mint_internal_mcp_token
from sqlalchemy.ext.asyncio import AsyncSession

# Agent tokens are minted with a TTL, and the tests below mint them at a fixed
# `now` so the claims are deterministic. That makes each token's exp a real
# deadline: once it passes, a verifying decode starts failing on a suite nobody
# touched. The assertions are about what was minted, not about whether it is
# still valid, so they decode with the expiry check off.
_NO_EXP = {"verify_exp": False}


def test_mint_jwt_shape() -> None:
    account_id = uuid.uuid4()
    secret = b"a" * 32
    now = dt.datetime(2026, 4, 24, 12, 0, 0, tzinfo=dt.UTC)

    token = mint_jwt(account_id=account_id, secret=secret, now=now)

    decoded = pyjwt.decode(token, secret, algorithms=["HS256"])
    assert decoded == {
        "sub": str(account_id),
        "iat": int(now.timestamp()),
    }, "mint_jwt should emit exactly sub + iat, no other claims"


def test_mint_jwt_omits_agent_id_claim_when_not_passed() -> None:
    """Backward compat — no agent_id kwarg → no agent_id claim."""
    account_id = uuid.uuid4()
    secret = b"a" * 32
    now = dt.datetime(2026, 4, 24, 12, 0, 0, tzinfo=dt.UTC)

    token = mint_jwt(account_id=account_id, secret=secret, now=now)

    decoded = pyjwt.decode(token, secret, algorithms=["HS256"])
    assert "agent_id" not in decoded, "absent agent_id kwarg must not add the claim"


def test_mint_jwt_includes_agent_id_claim_when_passed() -> None:
    """mint_jwt encodes the optional agent_id claim."""
    account_id = uuid.uuid4()
    agent_id = uuid.uuid4()
    secret = b"a" * 32
    now = dt.datetime(2026, 4, 24, 12, 0, 0, tzinfo=dt.UTC)

    token = mint_jwt(account_id=account_id, secret=secret, now=now, agent_id=agent_id)

    decoded = pyjwt.decode(token, secret, algorithms=["HS256"])
    assert decoded.get("agent_id") == str(agent_id), (
        "agent_id kwarg should land in the JWT body as a string"
    )
    assert decoded == {
        "sub": str(account_id),
        "iat": int(now.timestamp()),
        "agent_id": str(agent_id),
    }, "no other claims should appear when agent_id is supplied"


def test_mint_jwt_never_emits_platform_or_guild_id_claims() -> None:
    """Minted tokens must carry no platform or guild_id wire claims."""
    account_id = uuid.uuid4()
    secret = b"a" * 32
    now = dt.datetime(2026, 4, 24, 12, 0, 0, tzinfo=dt.UTC)

    token = mint_jwt(account_id=account_id, secret=secret, now=now)

    decoded = pyjwt.decode(token, secret, algorithms=["HS256"])
    assert "platform" not in decoded, "minted token must carry no platform wire claim"
    assert "guild_id" not in decoded, "minted token must carry no guild_id wire claim"


def test_mint_jwt_agent_id_does_not_introduce_platform_or_guild_id_claims() -> None:
    """agent_id claim is orthogonal; no platform/guild_id appears alongside it."""
    account_id = uuid.uuid4()
    agent_id = uuid.uuid4()
    secret = b"a" * 32
    now = dt.datetime(2026, 4, 24, 12, 0, 0, tzinfo=dt.UTC)

    token = mint_jwt(
        account_id=account_id,
        secret=secret,
        now=now,
        agent_id=agent_id,
    )

    decoded = pyjwt.decode(token, secret, algorithms=["HS256"])
    assert decoded["agent_id"] == str(agent_id), "agent_id claim must be present"
    assert "platform" not in decoded, "minted token must carry no platform wire claim"
    assert "guild_id" not in decoded, "minted token must carry no guild_id wire claim"


# ---- is_admin claim ----


def test_mint_jwt_emits_is_admin_claim_when_true() -> None:
    """mint_jwt should emit is_admin claim when admin."""
    account_id = uuid.uuid4()
    secret = b"a" * 32
    now = dt.datetime(2026, 5, 29, 12, 0, 0, tzinfo=dt.UTC)

    token = mint_jwt(account_id=account_id, secret=secret, now=now, is_admin=True)

    decoded = pyjwt.decode(token, secret, algorithms=["HS256"])
    assert decoded["is_admin"] is True, "mint_jwt should emit is_admin claim when admin"


def test_mint_jwt_omits_is_admin_claim_when_false() -> None:
    """mint_jwt should omit is_admin claim for non-admin to keep token minimal."""
    account_id = uuid.uuid4()
    secret = b"a" * 32
    now = dt.datetime(2026, 5, 29, 12, 0, 0, tzinfo=dt.UTC)

    token_explicit = mint_jwt(account_id=account_id, secret=secret, now=now, is_admin=False)
    token_default = mint_jwt(account_id=account_id, secret=secret, now=now)

    decoded_explicit = pyjwt.decode(token_explicit, secret, algorithms=["HS256"])
    decoded_default = pyjwt.decode(token_default, secret, algorithms=["HS256"])
    assert "is_admin" not in decoded_explicit, (
        "mint_jwt should omit is_admin claim for non-admin to keep token minimal"
    )
    assert "is_admin" not in decoded_default, (
        "mint_jwt should omit is_admin claim when kwarg absent (default non-admin)"
    )


def test_mint_internal_mcp_token_emits_is_admin_true() -> None:
    """headless/routine token is admin per D-50b."""
    account_id = uuid.uuid4()
    secret = b"a" * 32
    now = dt.datetime(2026, 5, 29, 12, 0, 0, tzinfo=dt.UTC)

    token = mint_internal_mcp_token(
        account_id=account_id,
        secret=secret,
        now=now,
    )

    decoded = pyjwt.decode(token, secret, algorithms=["HS256"])
    assert decoded["is_admin"] is True, "headless/routine token is admin per D-50b"


# ---- internal discriminator on mint_internal_mcp_token ----


def test_mint_jwt_default_omits_exp() -> None:
    """Default mint_jwt produces no exp claim (long-lived, no expiry)."""
    account_id = uuid.uuid4()
    secret = b"a" * 32
    now = dt.datetime(2026, 5, 29, 12, 0, 0, tzinfo=dt.UTC)

    token = mint_jwt(account_id=account_id, secret=secret, now=now)

    decoded = pyjwt.decode(token, secret, algorithms=["HS256"])
    assert "exp" not in decoded, (
        "default mint_jwt must omit exp — long-lived vault credentials have no expiry"
    )
    assert "is_admin" not in decoded, (
        "default mint_jwt must omit is_admin — token is non-admin by default"
    )


def test_mint_internal_mcp_token_has_no_exp() -> None:
    """Regression: mint_internal_mcp_token must NOT gain an exp claim.

    Changes to mint_jwt must not touch mint_internal_mcp_token
    Headless/routine tokens are trusted-context, per-invocation,
    and long-lived by design — no exp.
    """
    account_id = uuid.uuid4()
    secret = b"a" * 32
    now = dt.datetime(2026, 5, 29, 12, 0, 0, tzinfo=dt.UTC)

    token = mint_internal_mcp_token(account_id=account_id, secret=secret, now=now)

    decoded = pyjwt.decode(token, secret, algorithms=["HS256"])
    assert decoded["is_admin"] is True, (
        "mint_internal_mcp_token must still emit is_admin=True (D-50b regression)"
    )
    assert "exp" not in decoded, "mint_internal_mcp_token must NOT carry exp — it is unchanged"


def test_mint_internal_mcp_token_emits_internal_claim() -> None:
    """ADMIN-02: mint_internal_mcp_token emits internal=True as the trusted-token discriminator.

    This is the positive discriminator that separates an internal (CLI/scheduler/headless)
    token from a Discord vault token minted by mint_jwt. The MCP admin gate keys on this
    claim (along with is_admin) to grant admin elevation to internal tokens without trusting
    baked is_admin from Discord vault creds.
    """
    account_id = uuid.uuid4()
    secret = b"a" * 32
    now = dt.datetime(2026, 5, 29, 12, 0, 0, tzinfo=dt.UTC)

    token = mint_internal_mcp_token(account_id=account_id, secret=secret, now=now)

    decoded = pyjwt.decode(token, secret, algorithms=["HS256"])
    assert decoded.get("internal") is True, (
        "mint_internal_mcp_token must emit internal=True as the trusted-token discriminator "
        "(ADMIN-02); the MCP gate keys on is_admin AND internal together — never on is_admin alone"
    )


def test_mint_jwt_never_emits_internal_claim() -> None:
    """ADMIN-01: mint_jwt (Discord/CLI path) must NEVER emit the internal claim.

    A Discord vault token carrying is_admin=True but no internal claim cannot
    elevate a non-admin caller even if the is_admin baking was stale/incorrect.
    This test proves the gate is closed without relying on the 88-06 sweep.
    """
    account_id = uuid.uuid4()
    secret = b"a" * 32
    now = dt.datetime(2026, 5, 29, 12, 0, 0, tzinfo=dt.UTC)

    token_default = mint_jwt(account_id=account_id, secret=secret, now=now)
    token_is_admin = mint_jwt(account_id=account_id, secret=secret, now=now, is_admin=True)

    for label, token in [("default", token_default), ("is_admin=True", token_is_admin)]:
        decoded = pyjwt.decode(token, secret, algorithms=["HS256"])
        assert "internal" not in decoded, (
            f"mint_jwt ({label}) must NEVER emit the internal claim — "
            "only mint_internal_mcp_token is trusted; a Discord vault token with is_admin=True "
            "and no internal claim is denied admin elevation at the gate (ADMIN-01/closes #162)"
        )


# ---- mint_agent_mcp_token (A1 claim shape + store round-trip) ----


async def _seed_tenant_and_account(session: AsyncSession) -> tuple[uuid.UUID, uuid.UUID]:
    from daimon.core._models import Account, Tenant
    from daimon.core.ma_identity import derive_tenant_uuid

    guild_id = str(uuid.uuid4())
    tenant = Tenant(
        id=derive_tenant_uuid(platform="discord", workspace_id=guild_id),
        platform="discord",
        external_id=guild_id,
    )
    session.add(tenant)
    await session.flush()
    account = Account(tenant_id=tenant.id)
    session.add(account)
    await session.flush()
    await session.refresh(account)
    return tenant.id, account.id


async def test_mint_agent_mcp_token_claim_set_is_exactly_sub_agent_id_jti_exp(
    db_session: AsyncSession,
) -> None:
    """A1: minted token must carry exactly {sub, agent_id, jti, exp} — no role, no tenant_id."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    agent_id = uuid.uuid4()
    secret = b"a" * 32
    now = dt.datetime(2026, 6, 23, 12, 0, 0, tzinfo=dt.UTC)

    token = await mint_agent_mcp_token(
        db_session,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=agent_id,
        label="test-agent",
        secret=secret,
        now=now,
    )

    # The mint time is fixed, so the token's exp is a wall-clock deadline that
    # passes while the test stays correct. These tests assert on claim
    # contents, not on validity: decode without the expiry check.
    decoded = pyjwt.decode(token, secret, algorithms=["HS256"], options=_NO_EXP)
    assert set(decoded.keys()) == {"sub", "agent_id", "jti", "exp"}, (
        "A1: minted agent token must carry exactly {sub, agent_id, jti, exp} — "
        "role and tenant_id must NOT be minted (verifier re-derives both from DB)"
    )
    assert "role" not in decoded, "role must not appear in the minted agent token (A1)"
    assert "tenant_id" not in decoded, "tenant_id must not appear in the minted agent token (A1)"


async def test_mint_agent_mcp_token_sub_and_agent_id_claims_match_inputs(
    db_session: AsyncSession,
) -> None:
    """sub = str(account_id), agent_id = str(agent_id UUID), jti is a valid UUID string."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    agent_id = uuid.uuid4()
    secret = b"b" * 32
    now = dt.datetime(2026, 6, 23, 12, 0, 0, tzinfo=dt.UTC)

    token = await mint_agent_mcp_token(
        db_session,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=agent_id,
        label=None,
        secret=secret,
        now=now,
    )

    decoded = pyjwt.decode(token, secret, algorithms=["HS256"], options=_NO_EXP)
    assert decoded["sub"] == str(account_id), "sub must be the stringified account_id"
    assert decoded["agent_id"] == str(agent_id), "agent_id claim must be str(agent_id UUID)"
    # jti must be a valid UUID
    jti_claim = decoded["jti"]
    parsed_jti = uuid.UUID(jti_claim)
    assert str(parsed_jti) == jti_claim, "jti claim must be a valid UUID string"


async def test_mint_agent_mcp_token_exp_is_ttl_days_from_now(
    db_session: AsyncSession,
) -> None:
    """exp = int((now + ttl_days).timestamp()); default ttl_days=90."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    secret = b"c" * 32
    now = dt.datetime(2026, 6, 23, 12, 0, 0, tzinfo=dt.UTC)
    expected_exp = int((now + dt.timedelta(days=90)).timestamp())

    token = await mint_agent_mcp_token(
        db_session,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=uuid.uuid4(),
        label=None,
        secret=secret,
        now=now,
    )

    decoded = pyjwt.decode(token, secret, algorithms=["HS256"], options=_NO_EXP)
    assert decoded["exp"] == expected_exp, (
        "exp must equal int((now + 90d).timestamp()) — default ttl_days=90"
    )


async def test_mint_agent_mcp_token_writes_row_readable_by_get_mcp_token(
    db_session: AsyncSession,
) -> None:
    """mint_agent_mcp_token writes a row; get_mcp_token returns it by jti."""
    from daimon.core.stores.mcp_tokens import get_mcp_token

    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    agent_id = uuid.uuid4()
    secret = b"d" * 32
    now = dt.datetime(2026, 6, 23, 12, 0, 0, tzinfo=dt.UTC)

    token = await mint_agent_mcp_token(
        db_session,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=agent_id,
        label="my-agent",
        secret=secret,
        now=now,
    )

    decoded = pyjwt.decode(token, secret, algorithms=["HS256"], options=_NO_EXP)
    jti = uuid.UUID(decoded["jti"])

    row = await get_mcp_token(db_session, jti=jti)
    assert row is not None, "mint_agent_mcp_token must write a row readable by get_mcp_token"
    assert row.agent_id == str(agent_id), (
        "row.agent_id must equal str(agent_id) (A2 — stringified derived UUID)"
    )
    assert row.revoked_at is None, "freshly minted token row must not be revoked"


async def test_mint_agent_mcp_token_binds_the_row_not_the_jwt(db_session: AsyncSession) -> None:
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    secret = b"e" * 32
    token = await mint_agent_mcp_token(
        db_session,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=uuid.uuid4(),
        label=None,
        secret=secret,
        now=dt.datetime(2026, 6, 23, 12, 0, 0, tzinfo=dt.UTC),
        platform="discord",
        channel_id="c-1",
    )

    decoded = pyjwt.decode(token, secret, algorithms=["HS256"], options=_NO_EXP)
    assert set(decoded) == {"sub", "agent_id", "jti", "exp"}, "the binding is never a claim"
    row = await get_mcp_token(db_session, jti=uuid.UUID(decoded["jti"]))
    assert row is not None
    assert (row.platform, row.channel_id) == ("discord", "c-1")


_PINS = TenantAccessPolicy(
    agent_channel_pins={"acme": ("c-acme",)}, sealed_channel_ids=("c-sealed",)
)


@pytest.mark.parametrize(
    ("names", "channel_id", "expected"),
    [
        (("acme",), "c-acme", "c-acme"),
        (("acme",), "c-other", None),
        (("other",), "c-sealed", "c-sealed"),
        (("acme",), "c-sealed", "c-sealed"),
        (("other",), "c-acme", None),
        (("acme",), None, None),
    ],
    ids=["pinned-inside", "pinned-outside", "sealed", "sealed-outside-pin", "unpinned", "dm"],
)
def test_coding_token_channel_binds_only_sealed_or_pinned_channels(
    names: tuple[str | None, ...], channel_id: str | None, expected: str | None
) -> None:
    assert (
        coding_token_channel(_PINS, agent=AgentRef.of(*names), channel_id=channel_id) == expected
    ), "a token binds only to a sealed channel or one inside its agent's pin"


@pytest.mark.parametrize("channel_id", ["c-acme", "c-other", "c-sealed", None])
@pytest.mark.parametrize("names", [("acme",), ("other",)])
def test_authorize_coding_token_leaves_a_server_admin_unchanged(
    names: tuple[str | None, ...], channel_id: str | None
) -> None:
    """A server admin mints everywhere, bound exactly where `coding_token_channel` binds."""
    agent = AgentRef.of(*names)
    decision, bound = authorize_coding_token(
        _PINS,
        subject=build_subject(
            is_admin=True, platform_user_id="u-admin", origin_channel_ids=origin_ids(channel_id)
        ),
        agent=agent,
        channel_id=channel_id,
    )

    assert decision, "a server admin may mint from inside the channel"
    assert bound == coding_token_channel(_PINS, agent=agent, channel_id=channel_id), (
        "the binding is unchanged for a server admin"
    )


@pytest.mark.parametrize("channel_id", ["c-acme", "c-other", "c-sealed", None])
def test_authorize_coding_token_lets_the_agents_owner_mint_but_not_a_member(
    channel_id: str | None,
) -> None:
    """An owner mints for their own agent, bound exactly as an admin's would be."""
    agent = AgentRef.of("acme")
    member = build_subject(is_admin=False, platform_user_id="u-member")

    owner_decision, bound = authorize_coding_token(
        _PINS, subject=member, agent=agent, channel_id=channel_id, owned_by_caller=True
    )
    member_decision, _ = authorize_coding_token(
        _PINS, subject=member, agent=agent, channel_id=channel_id
    )

    assert owner_decision, "the agent's owner may mint for it"
    assert bound == coding_token_channel(_PINS, agent=agent, channel_id=channel_id)
    assert not member_decision, "a member who does not own the agent is refused"


def test_authorize_coding_token_refuses_a_client_even_when_owning() -> None:
    client = build_subject(is_admin=False, platform_user_id="u-client", client=True)
    decision, _ = authorize_coding_token(
        _PINS, subject=client, agent=AgentRef.of("acme"), channel_id=None, owned_by_caller=True
    )
    assert not decision, "a client or foreign principal never mints"


def test_coding_key_lifetime_is_ninety_days_for_an_admin_and_thirty_for_an_owner() -> None:
    admin = build_subject(is_admin=True, platform_user_id="u-admin")
    owner = build_subject(is_admin=False, platform_user_id="u-owner")
    assert coding_key_ttl_days(admin) == 90
    assert coding_key_ttl_days(owner) == 30


async def test_mint_agent_mcp_token_records_what_the_key_is_for(db_session: AsyncSession) -> None:
    """A coding key is the default; chat-execution and provider-turn credentials are internal."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    secret = b"e" * 32
    now = dt.datetime(2026, 6, 23, 12, 0, 0, tzinfo=dt.UTC)

    async def purpose_of(**kwargs: object) -> str | None:
        token = await mint_agent_mcp_token(
            db_session,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=uuid.uuid4(),
            label=None,
            secret=secret,
            now=now,
            **kwargs,  # pyright: ignore[reportArgumentType]
        )
        claims = pyjwt.decode(token, secret, algorithms=["HS256"], options=_NO_EXP)
        row = await get_mcp_token(db_session, jti=uuid.UUID(claims["jti"]))
        assert row is not None
        return row.purpose

    assert await purpose_of() == "coding"
    assert await purpose_of(purpose="report") == "report"
    assert await purpose_of(chat_execution=True, ttl_days=600 / 86400) == "internal"
    with pytest.raises(ValueError, match="internal"):
        await purpose_of(chat_execution=True, ttl_days=600 / 86400, purpose="coding")


# ---- mint_operator_mcp_token / mint_cli_mcp_token ----


async def test_mint_operator_mcp_token_claims_and_row_carry_kind_scopes_and_expiry(
    db_session: AsyncSession,
) -> None:
    """Claims are exactly {sub, jti, exp, kind}; the scopes and ceiling live on the row."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    secret = b"c" * 32
    now = dt.datetime(2026, 6, 23, 12, 0, 0, tzinfo=dt.UTC)

    token = await mint_operator_mcp_token(
        db_session,
        account_id=account_id,
        tenant_id=tenant_id,
        scopes=frozenset({"tenant:read", "promo:create"}),
        label="integration",
        secret=secret,
        now=now,
        ttl_days=7,
        max_issued_usd=Decimal("250"),
    )

    claims = pyjwt.decode(token, secret, algorithms=["HS256"], options=_NO_EXP)
    assert set(claims) == {"sub", "jti", "exp", "kind"}, "no scopes or role in the token"
    assert claims["kind"] == "operator", "the kind claim names the token kind"
    assert claims["exp"] == int((now + dt.timedelta(days=7)).timestamp()), "exp is now + ttl"
    row = await get_mcp_token(db_session, jti=uuid.UUID(claims["jti"]))
    assert row is not None, "the jti has a registry row"
    assert row.kind == "operator" and row.agent_id is None, "an operator token names no agent"
    assert row.scopes == ("promo:create", "tenant:read"), "scopes are stored sorted"
    assert row.expires_at == now + dt.timedelta(days=7), "the row mirrors exp"
    assert row.max_issued_usd == Decimal("250") and row.issued_usd == 0, "ceiling starts unused"


async def test_mint_cli_mcp_token_registers_an_expiring_row(db_session: AsyncSession) -> None:
    """CLI tokens now carry a jti and exp, so they expire and can be revoked."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    secret = b"d" * 32
    now = dt.datetime(2026, 6, 23, 12, 0, 0, tzinfo=dt.UTC)

    token = await mint_cli_mcp_token(
        db_session,
        account_id=account_id,
        tenant_id=tenant_id,
        secret=secret,
        now=now,
        ttl_days=90,
    )

    claims = pyjwt.decode(token, secret, algorithms=["HS256"], options=_NO_EXP)
    assert claims["kind"] == "cli" and "jti" in claims and "exp" in claims, "cli claim set"
    row = await get_mcp_token(db_session, jti=uuid.UUID(claims["jti"]))
    assert row is not None and row.kind == "cli", "a cli registry row exists"
    assert row.scopes == () and row.max_issued_usd is None, "cli tokens carry no scopes"


@pytest.mark.parametrize("ttl_s", [0, -1, 901, 90 * 86400])
async def test_registered_chat_execution_refuses_unbounded_or_expanded_lifetime(
    db_session: AsyncSession, ttl_s: int
) -> None:
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    with pytest.raises(ValueError, match="at most 900 seconds"):
        await mint_agent_mcp_token(
            db_session,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=uuid.uuid4(),
            label="chat",
            secret=b"s" * 32,
            now=dt.datetime.now(dt.UTC),
            ttl_days=ttl_s / 86400,
            chat_execution=True,
        )


async def test_registered_chat_execution_claims_and_registry_share_exact_agent(
    db_session: AsyncSession,
) -> None:
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    agent_id, secret, now = uuid.uuid4(), b"s" * 32, dt.datetime.now(dt.UTC)
    token = await mint_agent_mcp_token(
        db_session,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=agent_id,
        label="chat",
        secret=secret,
        now=now,
        ttl_days=900 / 86400,
        chat_execution=True,
    )
    claims = pyjwt.decode(token, secret, algorithms=["HS256"])
    assert set(claims) == {"sub", "chat_agent_id", "jti", "exp"}
    assert claims["sub"] == str(account_id) and claims["chat_agent_id"] == str(agent_id)
    row = await get_mcp_token(db_session, jti=uuid.UUID(claims["jti"]))
    assert row is not None and row.kind == "agent" and row.agent_id == str(agent_id)
    assert row.account_id == account_id and row.tenant_id == tenant_id
    assert claims["exp"] == int((now + dt.timedelta(seconds=900)).timestamp())


async def test_native_chat_credential_grant_keeps_source_expiry_and_revocation(
    db_session_factory, tmp_path, monkeypatch
):
    from unittest.mock import AsyncMock

    from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.mcp_auth import resolve_agent_mcp_credential
    from daimon.core.mux_backend import resource_scope
    from daimon.core.stores.domain import Role
    from daimon.core.stores.mcp_tokens import revoke_mcp_token
    from daimon.core.stores.turn_origins import get_active_origin
    from daimon.core.turn_origin import execution_origin, turn_origin
    from daimon.testing.factories import make_account, make_tenant

    now = dt.datetime.now(dt.UTC)
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db, platform="discord")
        account = await make_account(db, tenant=tenant)
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_native")
        source = await mint_agent_mcp_token(
            db,
            account_id=account.id,
            tenant_id=tenant.id,
            agent_id=agent_id,
            label="native-source",
            secret=b"s" * 32,
            now=now,
            ttl_days=900 / 86400,
            chat_execution=True,
        )
    path = tmp_path / "credential"
    path.write_text(source)
    path.chmod(0o600)
    monkeypatch.setattr(
        "daimon.core.mcp_oauth.discovery.list_mcp_tools",
        AsyncMock(return_value=frozenset({"hand_off_task"})),
    )
    async with turn_origin(
        db_session_factory,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="discord",
        parent_channel_id="parent",
        thread_id="native",
        responder_ma_agent_id="agent_native",
        responder_name="native",
        role=Role.USER,
        sender_foreign=False,
        shared_channel=False,
    ) as origin:
        # Ambient rendering context alone cannot authorize native origin use.
        with execution_origin(None):
            unbound = await resolve_agent_mcp_credential(
                db_session_factory,
                path=path,
                secret=b"s" * 32,
                scope=resource_scope(
                    tenant_id=str(tenant.id),
                    account_id=str(account.id),
                    authorization_id="native-test",
                ),
                agent_id=agent_id,
                destination="https://daimon.example/mcp",
                tools=("hand_off_task",),
                now=now,
                chat_execution=True,
            )
        assert unbound == source
        with execution_origin(origin.id):
            derived = await resolve_agent_mcp_credential(
                db_session_factory,
                path=path,
                secret=b"s" * 32,
                scope=resource_scope(
                    tenant_id=str(tenant.id),
                    account_id=str(account.id),
                    authorization_id="native-test",
                ),
                agent_id=agent_id,
                destination="https://daimon.example/mcp",
                tools=("hand_off_task",),
                now=now,
                chat_execution=True,
            )

        import jwt

        original = jwt.decode(source, b"s" * 32, algorithms=["HS256"])
        claims = jwt.decode(derived, b"s" * 32, algorithms=["HS256"])
        assert claims == {**original, "chat_session_id": str(origin.id)}
        verifier = DaimonJWTVerifier(secret=b"s" * 32, sessionmaker=db_session_factory)
        verified = await verifier.verify_token(derived)
        assert verified is not None and verified.claims["chat_session_id"] == str(origin.id)
        async with db_session_factory.begin() as db:
            bound = await get_active_origin(
                db,
                origin_id=origin.id,
                tenant_id=tenant.id,
                account_id=account.id,
                platform="discord",
                now=now,
            )
            assert bound is not None and bound.chat_session_id == str(origin.id)
            await revoke_mcp_token(db, jti=uuid.UUID(original["jti"]), now=now)
        assert await verifier.verify_token(derived) is None


async def test_selfhosted_chat_credential_keeps_no_anthropic_flag_without_resource_row(
    db_session: AsyncSession,
) -> None:
    from daimon.core.mcp_auth import mint_chat_mcp_token
    from daimon.testing.factories import make_account, make_tenant

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    secret = b"selfhosted-test-signing-key-32bytes"
    token, _, _ = await mint_chat_mcp_token(
        db_session,
        account_id=account.id,
        agent_id=uuid.uuid4(),
        secret=secret,
        now=dt.datetime.now(dt.UTC),
        anthropic_disabled=True,
    )
    claims = pyjwt.decode(token, secret, algorithms=["HS256"])
    assert claims["anthropic_disabled"] is True


async def test_a_provider_turn_surface_is_registry_only_and_needs_chat_execution(
    db_session: AsyncSession,
) -> None:
    """The surface lives on the row the verifier reads, never in the token's claims."""
    from daimon.core.stores.mcp_tokens import get_mcp_token

    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    secret = b"a" * 32
    now = dt.datetime(2026, 6, 23, 12, 0, 0, tzinfo=dt.UTC)
    token = await mint_agent_mcp_token(
        db_session,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=uuid.uuid4(),
        label="any label",
        secret=secret,
        now=now,
        ttl_days=600 / 86400,  # pyright: ignore[reportArgumentType]
        chat_execution=True,
        surface="provider_turn",
    )
    decoded = pyjwt.decode(token, secret, algorithms=["HS256"], options=_NO_EXP)
    assert set(decoded) == {"sub", "chat_agent_id", "jti", "exp"}
    row = await get_mcp_token(db_session, jti=uuid.UUID(decoded["jti"]))
    assert row is not None and row.surface == "provider_turn"
    with pytest.raises(ValueError, match="chat-execution"):
        await mint_agent_mcp_token(
            db_session,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=uuid.uuid4(),
            label="external key",
            secret=secret,
            now=now,
            surface="provider_turn",
        )


async def test_host_builtins_claim_is_a_provider_turns_only(db_session: AsyncSession) -> None:
    """Unattended host web_fetch and memory need this signed leave (A-M2)."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    secret = b"a" * 32
    now = dt.datetime.now(dt.UTC)

    async def mint(surface: str | None) -> str:
        return await mint_agent_mcp_token(
            db_session,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=uuid.uuid4(),
            label="turn",
            secret=secret,
            now=now,
            ttl_days=600 / 86400,  # pyright: ignore[reportArgumentType]
            chat_execution=True,
            surface=surface,
            host_builtins=True,
        )

    decoded = pyjwt.decode(await mint("provider_turn"), secret, algorithms=["HS256"])
    assert decoded.get(HOST_BUILTINS_CLAIM) is True, "provider turn must carry the claim"
    row = await get_mcp_token(db_session, jti=uuid.UUID(decoded["jti"]))
    assert row is not None, "row must be registered"
    assert registered_agent_claims_match(row, decoded, now=now, chat_execution=True), (
        "the verifier must admit the claim on a provider turn"
    )
    with pytest.raises(ValueError):
        await mint(None)


@pytest.mark.parametrize("minted", ["provider_turn", None])
async def test_a_provider_turn_resolves_only_a_provider_turn_credential(
    db_engine, db_session: AsyncSession, tmp_path, monkeypatch, minted
) -> None:
    """A pinned OpenAI/Gemini credential without the surface would skip the server gate."""
    from daimon.core.mcp_auth import resolve_agent_mcp_credential
    from daimon.core.mcp_oauth import discovery
    from mux.contracts.ids import Scope
    from sqlalchemy.ext.asyncio import async_sessionmaker

    sessions = async_sessionmaker(bind=db_engine, expire_on_commit=False)
    secret = b"a" * 32
    now = dt.datetime.now(dt.UTC)
    agent_id = uuid.uuid4()
    async with sessions.begin() as session:
        tenant_id, account_id = await _seed_tenant_and_account(session)
        token = await mint_agent_mcp_token(
            session,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=agent_id,
            label="F2-owned-session-boundary",
            secret=secret,
            now=now,
            ttl_days=600 / 86400,  # pyright: ignore[reportArgumentType]
            chat_execution=True,
            surface=minted,
        )
    path = tmp_path / "caller.token"
    path.write_text(token)
    path.chmod(0o600)

    async def listed(_url, _token):
        return frozenset({"search_tools", "call_tool"})

    monkeypatch.setattr(discovery, "list_mcp_tools", listed)
    scope = Scope(
        tenant_id=str(tenant_id),
        account_id=str(account_id),
        principal_id="caller",
        authorization_id="admitted",
    )

    async def resolve(surface):
        return await resolve_agent_mcp_credential(
            sessions,
            path=path,
            secret=secret,
            scope=scope,
            agent_id=agent_id,
            destination="https://mcp.invalid/mcp",
            tools=("search_tools", "call_tool"),
            now=now,
            chat_execution=True,
            surface=surface,
        )

    if minted == "provider_turn":
        assert await resolve("provider_turn") == token
    else:
        with pytest.raises(ValueError, match="invalid scoped agent token"):
            await resolve("provider_turn")
        # Callers that require no surface are unchanged.
        assert await resolve(None) == token


@pytest.mark.parametrize("platform", ["cli", "web"])
async def test_a_turn_started_off_the_teams_chat_app_binds_its_own_origin(
    db_session_factory, platform
):
    """An operator's CLI run or a web app turn has an origin on its own platform, not the
    team's chat app; the credential its provider turn mints names that origin."""
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.mcp_auth import bind_execution_session
    from daimon.core.stores.domain import Role
    from daimon.core.turn_origin import execution_origin, turn_origin
    from daimon.testing.factories import make_account, make_tenant
    from mux.contracts.ids import Scope

    now = dt.datetime.now(dt.UTC)
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db, platform="slack")
        account = await make_account(db, tenant=tenant)
    token = mint_jwt(account_id=account.id, secret=b"s" * 32, now=now)
    scope = Scope(
        tenant_id=str(tenant.id),
        account_id=str(account.id),
        principal_id="operator",
        authorization_id="turn",
    )
    async with turn_origin(
        db_session_factory,
        tenant_id=tenant.id,
        account_id=account.id,
        platform=platform,
        parent_channel_id="chat",
        thread_id="chat",
        responder_ma_agent_id="sh_agent_own",
        responder_name="own",
        role=Role.USER,
        sender_foreign=False,
        shared_channel=False,
    ) as origin:
        with execution_origin(origin.id):
            bound = await bind_execution_session(
                db_session_factory,
                token=token,
                secret=b"s" * 32,
                scope=scope,
                agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="sh_agent_own"),
                now=now,
            )
    claims = pyjwt.decode(bound, b"s" * 32, algorithms=["HS256"], options={"verify_exp": False})
    assert claims["chat_session_id"] == str(origin.id)
