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
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING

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
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.config import Settings
    from daimon.core.door_registration import DoorRegistration
    from daimon.core.mcp_auth import IssuedDoorToken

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


async def _issue_receiver(
    db_session: AsyncSession, *, held: bool = False, sealed: bool | None = None
) -> tuple[Settings, DoorRegistration, IssuedDoorToken, dt.datetime, bytes]:
    from daimon.core.config import Settings
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.mcp_auth import DoorAuthority, current_eval_item, mint_door_mcp_token
    from daimon.core.mcp_identity import RelayBinding
    from daimon.core.turn_hold import TurnHold
    from daimon.testing.factories import make_account, make_tenant

    tenant = await make_tenant(db_session, platform="discord", workspace_id="example")
    account = await make_account(db_session, tenant=tenant)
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
    authority = DoorAuthority(
        registration,
        tenant.id,
        account.id,
        derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_example"),
        RelayBinding("example-agent", session_key=uuid.uuid4(), grant=str(uuid.uuid4())),
        TurnHold(platform="discord", channel_id="channel-1", client=False) if held else None,
        frozenset({"channel-1", "thread-1"})
        if (held if sealed is None else sealed)
        else frozenset(),
    )
    now = dt.datetime(2026, 12, 19, 0, 0, 0, 123, tzinfo=dt.UTC)
    secret = b"example synthetic signing secret"
    eval_context = current_eval_item.set(uuid.uuid4())
    try:
        issued = await mint_door_mcp_token(
            db_session,
            settings=settings,
            authority=authority,
            jti=uuid.uuid4(),
            secret=secret,
            now=now,
        )
    finally:
        current_eval_item.reset(eval_context)
    return settings, registration, issued, now, secret


@pytest.mark.parametrize("held", [False, True])
@pytest.mark.parametrize("sealed", [False, True])
async def test_receiver_token_requires_exact_signed_authority_and_a_live_row(
    db_session: AsyncSession, held: bool, sealed: bool
) -> None:
    from daimon.core.mcp_auth import read_door_token_row, verify_door_mcp_token
    from daimon.core.stores.mcp_tokens import revoke_mcp_token

    settings, registration, issued, now, secret = await _issue_receiver(
        db_session, held=held, sealed=sealed
    )
    jti = issued.facts.jti
    row = await get_mcp_token(db_session, jti=jti)
    assert row is not None
    assert row.eval_item_id is None
    assert row.label == f"vault-door:{jti}"
    assert row.created_at == dt.datetime(2026, 12, 19, tzinfo=dt.UTC)
    assert row.expires_at == dt.datetime(2026, 12, 19, 1, tzinfo=dt.UTC)

    async def verify(token: str, *, at: dt.datetime = now) -> object:
        return await verify_door_mcp_token(
            db_session,
            settings=settings,
            registration=registration,
            token=token,
            secret=secret,
            now=at,
        )

    verified = await verify(issued.token)
    assert verified == issued.facts
    expired = await verify(issued.token, at=issued.facts.expires_at)
    assert expired is None
    observed = await read_door_token_row(
        db_session,
        settings=settings,
        authority=issued.facts.authority,
        jti=jti,
        now=issued.facts.expires_at,
    )
    assert observed == issued.facts
    await revoke_mcp_token(db_session, jti=jti, now=now)
    revoked = await verify(issued.token)
    assert revoked is None


async def test_receiver_token_tracks_current_read_permissions(db_session: AsyncSession) -> None:
    from daimon.core.config import Settings
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.mcp_auth import mint_door_mcp_token, verify_door_mcp_token

    original_settings, original, issued, now, secret = await _issue_receiver(db_session)
    (declaration,) = original_settings.mcp_identity.doors
    for permissions, accepts_original in (
        ((False, False, False), True),
        ((True, False, False), True),
        ((False, True, False), False),
        ((False, False, True), False),
        ((True, True, True), False),
    ):
        erasure, personal, private = permissions
        raw = declaration.model_dump(mode="json")
        raw["door"].update(erasure=erasure, personal_claims=personal, private_answers=private)
        settings = Settings.model_validate(
            {
                "database": original_settings.database,
                "mcp": original_settings.mcp,
                "mcp_identity": {"servers": [raw]},
            }
        )
        (current,) = eligible_door_registrations(settings)
        expected = issued.facts if accepts_original else None
        for registration in (current, original):
            verified = await verify_door_mcp_token(
                db_session,
                settings=settings,
                registration=registration,
                token=issued.token,
                secret=secret,
                now=now,
            )
            assert verified == expected, permissions

        if permissions == (False, True, False):
            fresh = await mint_door_mcp_token(
                db_session,
                settings=settings,
                authority=replace(issued.facts.authority, registration=current),
                jti=uuid.uuid4(),
                secret=secret,
                now=now,
            )
            assert (
                await verify_door_mcp_token(
                    db_session,
                    settings=settings,
                    registration=current,
                    token=fresh.token,
                    secret=secret,
                    now=now,
                )
                == fresh.facts
            )
            for registration in (original, current):
                assert (
                    await verify_door_mcp_token(
                        db_session,
                        settings=original_settings,
                        registration=registration,
                        token=fresh.token,
                        secret=secret,
                        now=now,
                    )
                    is None
                )


@pytest.fixture
async def issued_receiver(db_committing_engine, db_clean):
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False, autoflush=True)
    async with sessions.begin() as writer:
        settings, _, issued, _, _ = await _issue_receiver(writer)
    return sessions, settings, issued.facts


_REGISTRY_START = dt.datetime(2026, 12, 19, tzinfo=dt.UTC)
_REGISTRY_LIVE = _REGISTRY_START + dt.timedelta(seconds=1)


@pytest.mark.parametrize(
    ("elapsed", "monotonic_end", "expected"),
    [
        (dt.timedelta(seconds=1), 100.0, 3699.0),
        (dt.timedelta(minutes=59, seconds=59, microseconds=999999), 100.0, 100.000001),
        (dt.timedelta(minutes=59, seconds=59, microseconds=999999), 100.000001, None),
        (dt.timedelta(hours=1), 100.0, None),
        (dt.timedelta(hours=1, microseconds=1), 100.0, None),
        (dt.timedelta(microseconds=-1), 100.0, None),
    ],
    ids=["live", "last-microsecond", "elapsed", "expiry", "expired", "before-issuance"],
)
async def test_confirm_door_token_in_uses_live_database_expiry(
    issued_receiver, origin_clock, monkeypatch, elapsed, monotonic_end, expected
):
    from daimon.core import mcp_auth
    from sqlalchemy import text

    sessions, settings, facts = issued_receiver
    confirm = mcp_auth.confirm_door_token_in
    samples = iter((100.0, monotonic_end))
    monkeypatch.setattr(mcp_auth, "_monotonic", lambda: next(samples))
    async with origin_clock(_REGISTRY_START + elapsed), sessions() as reader:
        await reader.begin()
        assert await confirm(reader, settings=settings, facts=facts) == expected
        assert reader.in_transaction()
        assert await reader.scalar(text("SELECT 1")) == 1
        await reader.rollback()


@pytest.mark.parametrize("operation", ["update", "delete", "insert", "unrelated"])
async def test_confirm_door_token_in_refuses_unflushed_tokens_without_sql(
    issued_receiver, origin_clock, monkeypatch, operation
):
    from daimon.core import mcp_auth
    from daimon.core._models import McpToken, Tenant
    from daimon.core.stores import UnflushedReadState
    from daimon.testing.db import statements
    from sqlalchemy import event

    sessions, settings, facts = issued_receiver
    confirm = mcp_auth.confirm_door_token_in
    monkeypatch.setattr(mcp_auth, "_monotonic", lambda: 100.0)
    async with origin_clock(_REGISTRY_LIVE), sessions() as reader:
        original = await reader.get(McpToken, facts.jti)
        assert original is not None
        original_label = original.label
        other_jti = uuid.uuid4()
        match operation:
            case "update":
                original.label = "changed"
                pending, state = original, "dirty"
            case "delete":
                await reader.delete(original)
                pending, state = original, "deleted"
            case "insert":
                pending = McpToken(
                    jti=other_jti,
                    account_id=original.account_id,
                    tenant_id=original.tenant_id,
                    agent_id=original.agent_id,
                )
                reader.add(pending)
                state = "new"
            case _:
                pending = Tenant(id=uuid.uuid4(), platform="discord", external_id="other")
                reader.add(pending)
                state = "new"
        flushes = []

        def observe_flush(*_args):
            flushes.append(True)

        event.listen(reader.sync_session, "before_flush", observe_flush)
        try:
            with statements(sessions.kw["bind"]) as sql:
                if operation == "unrelated":
                    assert await confirm(reader, settings=settings, facts=facts) == 3699.0
                    assert not any(
                        stmt.lstrip().startswith(("INSERT", "UPDATE", "DELETE")) for stmt in sql
                    ), sql
                else:
                    with pytest.raises(UnflushedReadState) as error:
                        await confirm(reader, settings=settings, facts=facts)
                    assert (
                        str(error.value)
                        == f"unflushed {operation} on mcp_tokens before a persisted read"
                    )
                    assert sql == []
            assert not flushes
            assert pending in getattr(reader, state) and reader.in_transaction()
        finally:
            event.remove(reader.sync_session, "before_flush", observe_flush)
        await reader.rollback()
        async with sessions() as independent:
            committed = await get_mcp_token(independent, jti=facts.jti)
            assert committed is not None and committed.label == original_label
            assert await get_mcp_token(independent, jti=other_jti) is None
            if operation == "unrelated":
                assert await independent.get(Tenant, pending.id) is None


@pytest.mark.parametrize("commit", [True, False], ids=["commit", "rollback"])
async def test_confirm_door_token_in_locks_before_reading_authority(
    issued_receiver, origin_clock, monkeypatch, commit
):
    import asyncio

    from daimon.core import mcp_auth
    from daimon.core._models import McpToken
    from daimon.testing.db import statements
    from sqlalchemy import text, update

    from .conftest import wait_for_origin_lock

    sessions, settings, facts = issued_receiver
    confirm = mcp_auth.confirm_door_token_in
    monkeypatch.setattr(mcp_auth, "_monotonic", lambda: 100.0)
    async with origin_clock(_REGISTRY_LIVE), sessions() as writer, sessions() as reader:
        pid = text("SELECT pg_backend_pid()")
        writer_pid = await writer.scalar(pid)
        reader_pid = await reader.scalar(pid)
        await writer.execute(
            update(McpToken).where(McpToken.jti == facts.jti).values(revoked_at=_REGISTRY_LIVE)
        )
        with statements(sessions.kw["bind"]) as sql:
            async with asyncio.TaskGroup() as tasks:
                confirmation = tasks.create_task(confirm(reader, settings=settings, facts=facts))
                try:
                    await wait_for_origin_lock(sessions, blocker=writer_pid, waiter=reader_pid)
                    observed = [stmt for stmt in sql if "pg_blocking_pids" not in stmt]
                    assert len(observed) == 1, observed
                    assert "FROM mcp_tokens" in observed[0] and "FOR SHARE" in observed[0], observed
                    projection = observed[0].removeprefix("SELECT ").split("\nFROM ", 1)[0].strip()
                    assert projection.replace("mcp_tokens.", "").split(", ") == [
                        "jti",
                        "account_id",
                        "tenant_id",
                        "kind",
                        "agent_id",
                        "scopes",
                        "label",
                        "created_at",
                        "expires_at",
                        "revoked_at",
                        "max_issued_usd",
                        "issued_usd",
                        "platform",
                        "channel_id",
                        "surface",
                        "purpose",
                        "client",
                        "renewal_root",
                        "eval_item_id",
                    ], observed

                finally:
                    if commit:
                        await writer.commit()
                    else:
                        await writer.rollback()
        assert confirmation.result() == (None if commit else 3699.0)


async def test_confirm_door_token_in_ignores_a_stale_orm_object(
    issued_receiver, origin_clock, monkeypatch
):
    from daimon.core import mcp_auth
    from daimon.core._models import McpToken
    from daimon.core.stores.mcp_tokens import revoke_mcp_token

    sessions, settings, facts = issued_receiver
    confirm = mcp_auth.confirm_door_token_in
    monkeypatch.setattr(mcp_auth, "_monotonic", lambda: 100.0)
    async with origin_clock(_REGISTRY_LIVE), sessions() as reader:
        cached = await reader.get(McpToken, facts.jti)
        assert cached is not None and cached.revoked_at is None
        async with sessions.begin() as writer:
            assert await revoke_mcp_token(writer, jti=facts.jti, now=_REGISTRY_LIVE) is not None
        assert await confirm(reader, settings=settings, facts=facts) is None
        assert cached.revoked_at is None


async def test_confirm_door_token_in_shares_the_lock_until_the_caller_finishes(
    issued_receiver, origin_clock, monkeypatch
):
    import asyncio

    from daimon.core import mcp_auth
    from daimon.core.stores.mcp_tokens import revoke_mcp_token
    from sqlalchemy import text

    from .conftest import wait_for_origin_lock

    sessions, settings, facts = issued_receiver
    confirm = mcp_auth.confirm_door_token_in
    monkeypatch.setattr(mcp_auth, "_monotonic", lambda: 100.0)
    async with (
        origin_clock(_REGISTRY_LIVE),
        sessions() as first,
        sessions() as second,
        sessions() as writer,
    ):
        pid = text("SELECT pg_backend_pid()")
        first_pid = await first.scalar(pid)
        second_pid = await second.scalar(pid)
        writer_pid = await writer.scalar(pid)
        assert await confirm(first, settings=settings, facts=facts) == 3699.0
        try:
            async with asyncio.timeout(1):
                assert await confirm(second, settings=settings, facts=facts) == 3699.0
        except TimeoutError:
            pytest.fail("the second reader blocked on the first reader's lock")
        async with asyncio.TaskGroup() as tasks:
            revoker = tasks.create_task(revoke_mcp_token(writer, jti=facts.jti, now=_REGISTRY_LIVE))
            try:
                try:
                    await wait_for_origin_lock(sessions, blocker=first_pid, waiter=writer_pid)
                except TimeoutError:
                    assert not revoker.done(), (
                        "the revoker completed while both readers held their transactions"
                    )
                    raise
                await first.rollback()
                await wait_for_origin_lock(sessions, blocker=second_pid, waiter=writer_pid)

            finally:
                await first.rollback()
                await second.rollback()
        assert revoker.result() is not None
        await writer.commit()
        async with sessions() as reader:
            await reader.begin()
            assert await confirm(reader, settings=settings, facts=facts) is None


@pytest.mark.parametrize(
    ("claim", "replacement"),
    [
        ("aud", "https://wrong.example/mcp-identity/receiver-a"),
        ("daimon_door", {"receiver-a": "wrong"}),
        ("aud", ["https://app.example/mcp-identity/receiver-a"]),
        ("aud", ["https://app.example/mcp-identity/receiver-a", "https://wrong.example/mcp"]),
        ("aud", None),
        ("daimon_door", {"receiver-b": "wrong"}),
        ("daimon_door", None),
        ("sub", "EXAMPLE"),
        ("chat_agent_id", "EXAMPLE"),
        ("jti", "EXAMPLE"),
        ("iat", True),
        ("exp", "1797642000"),
        ("daimon_relay", {"agent_name": "example-agent"}),
        ("daimon_hold", None),
        ("daimon_hold", {"platform": "discord", "channel_id": "wrong", "client": False}),
        ("seal_ids", None),
        ("seal_ids", []),
        ("seal_ids", ["thread-1", "channel-1"]),
        ("seal_ids", ["channel-1", "channel-1"]),
        ("internal", True),
    ],
)
async def test_receiver_token_refuses_substituted_claim(
    db_session: AsyncSession, claim: str, replacement: object
) -> None:
    from daimon.core.mcp_auth import verify_door_mcp_token

    settings, registration, issued, now, secret = await _issue_receiver(db_session)
    claims = pyjwt.decode(
        issued.token,
        secret,
        algorithms=["HS256"],
        options={"verify_aud": False, "verify_exp": False},
    )
    claims[claim] = replacement
    substituted = pyjwt.encode(claims, secret, algorithm="HS256")
    observed = await verify_door_mcp_token(
        db_session,
        settings=settings,
        registration=registration,
        token=substituted,
        secret=secret,
        now=now,
    )
    assert observed is None, f"receiver verification accepted substituted {claim}"


async def test_receiver_token_refuses_missing_claims_and_duplicate_json_keys(
    db_session: AsyncSession,
) -> None:
    import json

    from daimon.core.mcp_auth import verify_door_mcp_token

    settings, registration, issued, now, secret = await _issue_receiver(db_session, held=True)
    claims = pyjwt.decode(
        issued.token,
        secret,
        algorithms=["HS256"],
        options={"verify_aud": False, "verify_exp": False},
    )
    for key in (
        "sub",
        "chat_agent_id",
        "iat",
        "exp",
        "jti",
        "aud",
        "daimon_relay",
        "daimon_door",
        "daimon_hold",
    ):
        payload = claims.copy()
        del payload[key]
        token = pyjwt.encode(payload, secret, algorithm="HS256")
        observed = await verify_door_mcp_token(
            db_session,
            settings=settings,
            registration=registration,
            token=token,
            secret=secret,
            now=now,
        )
        assert observed is None, f"receiver verification accepted missing {key}"

    payload = json.dumps(claims).removeprefix("{")
    duplicate = pyjwt.PyJWS().encode(('{"aud":null,' + payload).encode(), secret, algorithm="HS256")
    observed = await verify_door_mcp_token(
        db_session,
        settings=settings,
        registration=registration,
        token=duplicate,
        secret=secret,
        now=now,
    )
    assert observed is None


async def test_receiver_verifier_rejects_ordinary_credentials(db_session: AsyncSession) -> None:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from daimon.core.mcp_auth import (
        mint_chat_mcp_token,
        mint_panel_mcp_token,
        verify_door_mcp_token,
    )
    from daimon.core.turn_hold import TurnHold

    settings, registration, issued, now, secret = await _issue_receiver(db_session)
    authority = issued.facts.authority
    tokens = [
        await mint_agent_mcp_token(
            db_session,
            account_id=authority.account_id,
            tenant_id=authority.tenant_id,
            now=now,
            secret=secret,
            agent_id=authority.agent_id,
            label="example",
            purpose="coding",
        ),
        await mint_agent_mcp_token(
            db_session,
            account_id=authority.account_id,
            tenant_id=authority.tenant_id,
            now=now,
            secret=secret,
            agent_id=authority.agent_id,
            label=None,
            purpose="internal",
            chat_execution=True,
            surface="provider_turn",
            ttl_days=600 / 86400,  # pyright: ignore[reportArgumentType]  # six hundred seconds
        ),
        await mint_cli_mcp_token(
            db_session,
            account_id=authority.account_id,
            tenant_id=authority.tenant_id,
            now=now,
            secret=secret,
            ttl_days=1,
        ),
        await mint_panel_mcp_token(
            db_session, account_id=authority.account_id, now=now, secret=secret
        ),
        await mint_operator_mcp_token(
            db_session,
            account_id=authority.account_id,
            tenant_id=authority.tenant_id,
            now=now,
            secret=secret,
            label="example",
            scopes=frozenset({"tenant:read"}),
            ttl_days=1,
        ),
        mint_jwt(account_id=authority.account_id, now=now, secret=secret),
        mint_internal_mcp_token(account_id=authority.account_id, now=now, secret=secret),
        pyjwt.encode(
            {
                "iss": "example",
                "aud": "receiver-a",
                "ws": "discord:example",
                "iat": int(now.timestamp()),
                "exp": int(now.timestamp()) + 120,
                "jti": str(uuid.uuid4()),
            },
            Ed25519PrivateKey.generate(),
            algorithm="EdDSA",
            headers={"kid": "example"},
        ),
    ]
    for hold, relay, ttl in (
        (None, None, dt.timedelta(hours=1)),
        (
            TurnHold(platform="discord", channel_id="channel-1", client=False),
            None,
            dt.timedelta(hours=1),
        ),
        (None, authority.relay, dt.timedelta(hours=1)),
        (None, authority.relay, dt.timedelta(seconds=30)),
    ):
        token, _, _ = await mint_chat_mcp_token(
            db_session,
            account_id=authority.account_id,
            now=now,
            secret=secret,
            agent_id=authority.agent_id,
            hold=hold,
            relay=relay,
            ttl=ttl,
        )
        tokens.append(token)
    for token in tokens:
        observed = await verify_door_mcp_token(
            db_session,
            settings=settings,
            registration=registration,
            token=token,
            secret=secret,
            now=now,
        )
        assert observed is None


async def test_receiver_token_cannot_enter_native_credential_resolution(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.mcp_auth import (
        native_mcp_session,
        resolve_agent_mcp_credential,
        validate_agent_mcp_token,
    )
    from daimon.core.mcp_oauth import discovery
    from mux.contracts.ids import Scope

    _, registration, issued, now, secret = await _issue_receiver(db_session)
    authority = issued.facts.authority
    scope = Scope(
        tenant_id=str(authority.tenant_id),
        account_id=str(authority.account_id),
        principal_id=str(authority.account_id),
        authorization_id="example",
    )
    credential = tmp_path / "credential"
    credential.write_text(issued.token)
    credential.chmod(0o600)

    async def forbidden_catalogue(_destination: str, _token: str) -> frozenset[str]:
        pytest.fail("receiver credential reached catalogue access")

    monkeypatch.setattr(discovery, "list_mcp_tools", forbidden_catalogue)
    for chat_execution in (False, True):
        with pytest.raises(ValueError, match="invalid scoped agent token"):
            await validate_agent_mcp_token(
                db_session_factory,
                token=issued.token,
                secret=secret,
                scope=scope,
                agent_id=authority.agent_id,
                now=now,
                chat_execution=chat_execution,
            )
        with (
            native_mcp_session(scope, str(uuid.uuid4())),
            pytest.raises(ValueError, match="invalid scoped agent token"),
        ):
            await resolve_agent_mcp_credential(
                db_session_factory,
                path=credential,
                secret=secret,
                scope=scope,
                agent_id=authority.agent_id,
                destination=registration.local_url,
                tools=("summary",),
                now=now,
                chat_execution=chat_execution,
            )


async def test_active_origin_refuses_receiver_token_before_opening_a_transaction(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.mcp_auth import bind_execution_session
    from daimon.core.turn_origin import current_execution_origin_id
    from mux.contracts.ids import Scope

    _, _, issued, now, secret = await _issue_receiver(db_session)
    authority = issued.facts.authority
    scope = Scope(
        tenant_id=str(authority.tenant_id),
        account_id=str(authority.account_id),
        principal_id=str(authority.account_id),
        authorization_id="example",
    )

    def forbidden_transaction() -> None:
        pytest.fail("receiver credential reached origin lookup")

    monkeypatch.setattr(db_session_factory, "begin", forbidden_transaction)
    passthrough = await bind_execution_session(
        db_session_factory,
        token=issued.token,
        secret=secret,
        scope=scope,
        agent_id=authority.agent_id,
        now=now,
    )
    preserved = passthrough == issued.token
    assert preserved
    context = current_execution_origin_id.set(uuid.uuid4())
    try:
        with pytest.raises(pyjwt.InvalidAudienceError):
            await bind_execution_session(
                db_session_factory,
                token=issued.token,
                secret=secret,
                scope=scope,
                agent_id=authority.agent_id,
                now=now,
            )
    finally:
        current_execution_origin_id.reset(context)


@pytest.mark.parametrize("check", ["verify", "confirm"])
@pytest.mark.parametrize(
    "change",
    [
        "label",
        "purpose",
        "surface",
        "kind",
        "scopes",
        "eval",
        "workspace",
        "agent",
        "tenant",
        "account",
        "time",
        "precision",
        "missing_expiry",
        "long_lived",
        "hold_binding",
        "missing_row",
    ],
)
async def test_receiver_verification_requires_exact_registry_facts(
    db_session: AsyncSession,
    monkeypatch,
    change: str,
    check: str,
) -> None:
    from daimon.core import mcp_auth
    from daimon.core._models import McpToken, Tenant
    from daimon.core.stores import mux_state
    from daimon.testing.eval_world import eval_case, make_running_item
    from daimon.testing.factories import make_account, make_tenant
    from sqlalchemy import delete, update

    settings, registration, issued, now, secret = await _issue_receiver(db_session)
    row = McpToken.jti == issued.facts.jti
    if change == "missing_row":
        await db_session.execute(delete(McpToken).where(row))
    elif change == "workspace":
        await db_session.execute(
            update(Tenant)
            .where(Tenant.id == issued.facts.authority.tenant_id)
            .values(external_id="other")
        )
    else:
        changes: dict[str, object]
        match change:
            case "label":
                changes = {"label": "vault-door:example"}
            case "purpose":
                changes = {"purpose": "report"}
            case "surface":
                changes = {"surface": "provider_turn"}
            case "kind":
                changes = {"kind": "cli", "agent_id": None}
            case "scopes":
                changes = {"kind": "operator", "agent_id": None, "scopes": ["tenant:read"]}
            case "eval":
                item = await make_running_item(
                    db_session, issued.facts.authority.tenant_id, eval_case({})
                )
                changes = {"eval_item_id": item}
            case "agent":
                changes = {"agent_id": str(uuid.uuid4())}
            case "tenant" | "account":
                tenant = await make_tenant(db_session, workspace_id="other")
                account = await make_account(db_session, tenant=tenant)
                changes = (
                    {"tenant_id": tenant.id} if change == "tenant" else {"account_id": account.id}
                )
            case "time":
                changes = {"created_at": now + dt.timedelta(seconds=1)}
            case "precision":
                changes = {"created_at": now, "expires_at": now + dt.timedelta(hours=1)}
            case "missing_expiry":
                changes = {"expires_at": None}
            case "long_lived":
                changes = {"expires_at": issued.facts.expires_at + dt.timedelta(seconds=1)}
            case "hold_binding":
                changes = {"platform": "discord", "channel_id": "channel-1"}
            case _:
                pytest.fail("unknown registry mutation")
        await db_session.execute(update(McpToken).where(row).values(**changes))
    if check == "confirm":
        confirm = mcp_auth.confirm_door_token_in

        async def live_clock(_session):
            return now

        monkeypatch.setattr(mux_state, "database_clock", live_clock)
        assert await confirm(db_session, settings=settings, facts=issued.facts) is None
        return

    observed = await mcp_auth.verify_door_mcp_token(
        db_session,
        settings=settings,
        registration=registration,
        token=issued.token,
        secret=secret,
        now=now,
    )
    assert observed is None


@pytest.mark.parametrize(
    "change", ["root", "shift", "authenticated-expiry", "revoked", "malformed"]
)
async def test_confirm_door_token_in_requires_the_original_registry_facts(
    issued_receiver, origin_clock, monkeypatch, change
):
    from dataclasses import replace

    from daimon.core import mcp_auth
    from daimon.core._models import McpToken
    from pydantic import ValidationError
    from sqlalchemy import update

    sessions, settings, facts = issued_receiver
    confirm = mcp_auth.confirm_door_token_in
    monkeypatch.setattr(mcp_auth, "_monotonic", lambda: 100.0)
    second = dt.timedelta(seconds=1)
    mutations = {
        "root": {"renewal_root": uuid.uuid4()},
        "shift": {"created_at": _REGISTRY_START - second, "expires_at": facts.expires_at - second},
        "revoked": {"revoked_at": _REGISTRY_LIVE},
        "malformed": {"kind": "operator", "agent_id": None, "scopes": [None]},
    }
    if change == "authenticated-expiry":
        facts = replace(facts, expires_at=facts.expires_at + second)
    else:
        async with sessions.begin() as writer:
            await writer.execute(
                update(McpToken).where(McpToken.jti == facts.jti).values(**mutations[change])
            )
    async with origin_clock(_REGISTRY_LIVE), sessions.begin() as reader:
        if change == "malformed":
            with pytest.raises(ValidationError, match=r"scopes"):
                await confirm(reader, settings=settings, facts=facts)
        else:
            assert await confirm(reader, settings=settings, facts=facts) is None


@pytest.mark.parametrize(
    "change", ["unlisted-agent", "alternate-session", "alternate-grant", "extra-null"]
)
async def test_receiver_refuses_a_noncanonical_or_unlisted_relay_binding(
    db_session: AsyncSession,
    change: str,
) -> None:
    from daimon.core.mcp_auth import verify_door_mcp_token

    settings, registration, issued, now, secret = await _issue_receiver(db_session)
    claims = pyjwt.decode(
        issued.token,
        secret,
        algorithms=["HS256"],
        options={"verify_aud": False, "verify_exp": False},
    )
    relay: dict[str, object] = claims["daimon_relay"]
    match change:
        case "unlisted-agent":
            relay["agent_name"] = "Example-Agent"
        case "alternate-session":
            relay["session"] = issued.facts.authority.relay.claim()["session"].replace("-", "")
        case "alternate-grant":
            relay["grant"] = issued.facts.authority.relay.claim()["grant"].replace("-", "")
        case "extra-null":
            relay["watch"] = None
        case _:
            pytest.fail("unknown binding substitution")
    token = pyjwt.encode(claims, secret, algorithm="HS256")
    observed = await verify_door_mcp_token(
        db_session,
        settings=settings,
        registration=registration,
        token=token,
        secret=secret,
        now=now,
    )
    assert observed is None


@pytest.fixture
async def issued_personal_key(db_session, monkeypatch):
    from daimon.core import mcp_auth
    from daimon.core.config import Settings
    from daimon.core.stores import workspace_members
    from daimon.core.stores.domain import PersonalKeyOwner
    from daimon.testing.factories import (
        make_account,
        make_platform_principal,
        make_tenant,
        make_web_person,
    )

    tenant = await make_tenant(db_session, workspace_id="123")
    account = await make_account(db_session, tenant=tenant)
    person = await make_web_person(db_session, tenant=tenant, account=account)
    principal = await make_platform_principal(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        external_id="1001",
    )
    now = dt.datetime.now(dt.UTC).replace(microsecond=0)
    await workspace_members.replace_members(
        db_session,
        tenant_id=tenant.id,
        members={"1001": False},
        workspace_name="Example",
        now=now,
    )
    owner = PersonalKeyOwner(
        account_id=account.id,
        tenant_id=tenant.id,
        person_id=person.id,
        principal_id=principal.id,
        platform="discord",
        workspace_id="123",
        platform_user_id="1001",
    )
    settings = Settings(
        _env_file=None,
        database={"url": "postgresql+asyncpg://u:p@h/db"},
        mcp={
            "jwt_secret": "example-signing-material-at-least-32-bytes",
            "public_url": "https://app.example/prefix/mcp",
        },
    )
    issued = await mcp_auth.mint_personal_read_key(db_session, settings=settings, owner=owner)
    return issued, settings


async def test_personal_key_fails_both_previous_cli_admission_checks(
    db_session, issued_personal_key, subtests
):
    from daimon.core.mcp_auth import personal_key_configuration, verify_personal_read_key
    from daimon.core.stores.mcp_tokens import get_mcp_token

    issued, settings = issued_personal_key
    owner = issued.facts.owner
    with subtests.test("dedicated verification"):
        verified = await verify_personal_read_key(db_session, settings=settings, token=issued.token)
        assert verified == issued.facts

    secret, _ = personal_key_configuration(settings)
    claims = pyjwt.decode(issued.token, secret, algorithms=["HS256"], options={"verify_aud": False})
    row = await get_mcp_token(db_session, jti=issued.facts.jti)
    assert row is not None
    assert row.jti == uuid.UUID(claims["jti"])
    assert (row.account_id, row.tenant_id) == (owner.account_id, owner.tenant_id)
    assert (row.kind, row.purpose) == ("cli", "internal")
    assert (row.label, row.agent_id, row.scopes) == ("company-data-read", None, ())
    assert row.revoked_at is None

    # Either claim can regress on its own, so require each previous CLI check to fail.
    with pytest.raises(ValueError):
        uuid.UUID(claims["sub"])
    assert (claims["kind"] == row.kind) is False

    assert claims["sub"] == (
        f"urn:daimon:personal:{owner.account_id}:{owner.person_id}:{owner.principal_id}:1001"
    )
    assert claims["kind"] == "personal_read"


@pytest.mark.parametrize(
    ("claim", "value"),
    [
        ("extra", True),
        ("sub", None),
        ("sub", 1),
        ("kind", 1),
        ("kind", "cli"),
        ("jti", 1),
        ("jti", "bad"),
        ("jti", "00000000-0000-4000-8000-000000000001"),
        ("aud", ["https://app.example/prefix/personal/discord/mcp-identity/123"]),
        ("aud", "https://other.example/prefix/personal/discord/mcp-identity/123"),
        ("aud", "https://app.example/personal/discord/mcp-identity/123"),
        ("aud", "https://app.example/prefix/personal/teams/mcp-identity/123"),
        ("aud", "https://app.example/prefix/personal/discord/mcp-identity/456"),
        ("iat", True),
        ("iat", 1.0),
        ("exp", False),
        ("exp", 1.0),
    ],
)
async def test_personal_key_rejects_changed_signed_fields(
    db_session, issued_personal_key, claim, value
):
    from daimon.core.mcp_auth import personal_key_configuration, verify_personal_read_key

    issued, settings = issued_personal_key
    secret, _ = personal_key_configuration(settings)
    claims = pyjwt.decode(issued.token, options={"verify_signature": False})
    claims[claim] = value
    updated = pyjwt.encode(claims, secret, algorithm="HS256")
    assert (
        await verify_personal_read_key(db_session, settings=settings, token=issued.token)
        == issued.facts
    )
    assert await verify_personal_read_key(db_session, settings=settings, token=updated) is None


async def test_personal_key_confirmation_carries_the_database_deadline(
    db_session, issued_personal_key, monkeypatch
):
    from daimon.core import mcp_auth
    from daimon.core.stores import mcp_tokens
    from sqlalchemy import text

    issued, settings = issued_personal_key
    # Return the real locked row and independently control the time when the query returns.
    checked_at = dt.datetime(2026, 1, 30, 23, 59, 58, 500000, tzinfo=dt.UTC)
    created = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    expires = dt.datetime(2026, 1, 31, tzinfo=dt.UTC)
    await db_session.execute(
        text("DELETE FROM mcp_tokens WHERE jti = :id"), {"id": issued.facts.jti}
    )

    async def fixed_time(session):
        return created

    monkeypatch.setattr(mcp_tokens, "personal_key_time", fixed_time)
    issued = await mcp_auth.mint_personal_read_key(
        db_session, settings=settings, owner=issued.facts.owner
    )
    row = await get_mcp_token(db_session, jti=issued.facts.jti)
    assert row is not None
    clock = 100.0

    class TestClock:
        def time(self):
            return clock

    async def locked_query(session, *, jti):
        nonlocal clock
        assert jti == issued.facts.jti
        clock = 100.4
        return row, checked_at

    monkeypatch.setattr(mcp_auth, "asyncio", type("Clock", (), {"get_running_loop": TestClock}))
    monkeypatch.setattr(mcp_tokens, "lock_personal_key", locked_query)
    confirmed = await mcp_auth.confirm_personal_read_key(
        db_session,
        settings=settings,
        token=issued.token,
        expected=issued.facts,
    )
    assert confirmed is not None
    assert confirmed.facts == issued.facts
    assert confirmed.facts.expires_at == expires
    assert confirmed.checked_at == checked_at
    assert confirmed.expires_monotonic == 101.5
    assert confirmed.sampled_at == 100.0
    assert confirmed.expires_monotonic > 101.499999
    assert not confirmed.expires_monotonic > 101.5

    checked_at = dt.datetime(2026, 1, 30, 23, 59, 59, tzinfo=dt.UTC)
    second = await mcp_auth.confirm_personal_read_key(
        db_session,
        settings=settings,
        token=issued.token,
        expected=issued.facts,
    )
    assert second is not None
    assert second.facts == confirmed.facts and second.checked_at != confirmed.checked_at

    from dataclasses import replace

    assert (
        await mcp_auth.confirm_personal_read_key(
            db_session,
            settings=settings,
            token=issued.token,
            expected=replace(issued.facts, jti=uuid.uuid4()),
        )
        is None
    )


async def test_personal_key_authenticates_bindings_before_reporting_eligibility(
    db_session,
    issued_personal_key,
):
    from daimon.core._models import PlatformPrincipal
    from daimon.core.mcp_auth import (
        inspect_personal_read_key,
        personal_key_configuration,
        verify_personal_read_key,
    )
    from sqlalchemy import delete, insert, text

    issued, settings = issued_personal_key
    secret, _ = personal_key_configuration(settings)
    claims = pyjwt.decode(issued.token, options={"verify_signature": False})
    owner = issued.facts.owner
    await db_session.execute(text("DELETE FROM workspace_member_syncs"))
    assert (
        await inspect_personal_read_key(db_session, settings=settings, token=issued.token)
        == "membership"
    )
    wrong_subjects = [
        f"urn:daimon:personal:{uuid.uuid4()}:{owner.person_id}:{owner.principal_id}:1001",
        f"urn:daimon:personal:{owner.account_id}:{uuid.uuid4()}:{owner.principal_id}:1001",
        f"urn:daimon:personal:{owner.account_id}:{owner.person_id}:{uuid.uuid4()}:1001",
        f"urn:daimon:personal:{owner.account_id}:{owner.person_id}:{owner.principal_id}:1002",
    ]
    for subject in wrong_subjects:
        token = pyjwt.encode({**claims, "sub": subject}, secret, algorithm="HS256")
        assert await inspect_personal_read_key(db_session, settings=settings, token=token) is None
    for changed in (
        {**claims, "iat": claims["iat"] - 1},
        {**claims, "exp": claims["exp"] - 1},
        {**claims, "exp": claims["exp"] + 1},
        {**claims, "iat": claims["iat"] + 1, "exp": claims["exp"] + 1},
        {**claims, "jti": claims["jti"].upper()},
        {name: value for name, value in claims.items() if name != "aud"},
    ):
        token = pyjwt.encode(changed, secret, algorithm="HS256")
        assert await inspect_personal_read_key(db_session, settings=settings, token=token) is None

    # These IDs sort before the generated version-4 UUID of the original principal.
    await db_session.execute(
        insert(PlatformPrincipal).values(
            [
                dict(
                    id=uuid.UUID(int=index),
                    tenant_id=owner.tenant_id,
                    account_id=owner.account_id,
                    platform="discord",
                    external_id=external_id,
                )
                for index, external_id in enumerate(("1002", "1003"))
            ]
        )
    )
    assert (
        await inspect_personal_read_key(db_session, settings=settings, token=issued.token) == "link"
    )
    assert await verify_personal_read_key(db_session, settings=settings, token=issued.token) is None

    await db_session.execute(
        delete(PlatformPrincipal).where(PlatformPrincipal.id == owner.principal_id)
    )
    assert (
        await inspect_personal_read_key(db_session, settings=settings, token=issued.token) is None
    )


async def test_personal_key_checks_original_signed_json_and_algorithm(
    db_session, issued_personal_key
):
    import json

    from daimon.core.mcp_auth import personal_key_configuration, verify_personal_read_key

    issued, settings = issued_personal_key
    secret, _ = personal_key_configuration(settings)
    claims = pyjwt.decode(issued.token, options={"verify_signature": False})
    encoded = json.dumps(claims).encode()
    assert (
        await verify_personal_read_key(db_session, token=issued.token, settings=settings)
        == issued.facts
    )
    for token in (
        pyjwt.PyJWS().encode(b'{"kind":"personal_read",' + encoded[1:], secret, algorithm="HS256"),
        pyjwt.PyJWS().encode(encoded[:-1], secret, algorithm="HS256"),
        pyjwt.PyJWS().encode(encoded, secret * 2, algorithm="HS512"),
        pyjwt.PyJWS().encode(encoded, b"x" * 32, algorithm="HS256"),
    ):
        assert await verify_personal_read_key(db_session, token=token, settings=settings) is None


@pytest.mark.parametrize(
    "change",
    [
        {"revoked_at": dt.datetime(2026, 1, 1, tzinfo=dt.UTC)},
        {"kind": "operator"},
        {"purpose": None},
        {"purpose": "report"},
        {"label": "example"},
        {"issued_usd": 1},
        {"skill_bytes_read": 1},
        {"skill_calls": 1},
        {"renewal_root": uuid.UUID("00000000-0000-4000-8000-000000000001")},
    ],
)
async def test_personal_key_requires_the_exact_persisted_representation(
    db_session,
    issued_personal_key,
    change,
):
    from daimon.core._models import McpToken
    from daimon.core.mcp_auth import verify_personal_read_key
    from sqlalchemy import update

    issued, settings = issued_personal_key
    assert (
        await verify_personal_read_key(db_session, token=issued.token, settings=settings)
        == issued.facts
    )
    await db_session.execute(
        update(McpToken).where(McpToken.jti == issued.facts.jti).values(**change)
    )
    assert await verify_personal_read_key(db_session, token=issued.token, settings=settings) is None


@pytest.mark.parametrize(
    "invalid",
    [
        {},
        {"jwt_secret": "short", "public_url": "https://app.example/mcp"},
        {"jwt_secret": "x" * 32},
        {"public_url": "https://app.example/mcp"},
        {"jwt_secret": "x" * 32, "public_url": "https://test:pass@app.example/mcp"},
        {"jwt_secret": "x" * 32, "public_url": "https://app.example/mcp?"},
        {"jwt_secret": "x" * 32, "public_url": "https://app.example/mcp#"},
    ],
)
async def test_personal_key_reports_signing_setup_separately(
    db_session, issued_personal_key, invalid
):
    from daimon.core.config import McpSettings
    from daimon.core.mcp_auth import (
        PersonalKeyUnavailable,
        confirm_personal_read_key,
        inspect_personal_read_key,
        mint_personal_read_key,
        verify_personal_read_key,
    )

    issued, settings = issued_personal_key
    settings.mcp = McpSettings.model_validate(invalid)
    with pytest.raises(PersonalKeyUnavailable):
        await mint_personal_read_key(db_session, settings=settings, owner=issued.facts.owner)
    with pytest.raises(PersonalKeyUnavailable):
        await inspect_personal_read_key(db_session, settings=settings, token=issued.token)
    with pytest.raises(PersonalKeyUnavailable):
        await verify_personal_read_key(db_session, settings=settings, token=issued.token)
    with pytest.raises(PersonalKeyUnavailable):
        await confirm_personal_read_key(
            db_session,
            settings=settings,
            token=issued.token,
            expected=issued.facts,
        )


async def test_personal_credential_cannot_be_used_for_an_agent_or_execution(
    issued_personal_key,
    db_session_factory,
    monkeypatch,
):
    from daimon.core.mcp_auth import (
        bind_execution_session,
        personal_key_configuration,
        validate_agent_mcp_token,
    )
    from daimon.core.turn_origin import current_execution_origin_id
    from mux.contracts.ids import Scope

    issued, settings = issued_personal_key
    secret, _ = personal_key_configuration(settings)
    owner = issued.facts.owner
    scope = Scope(
        tenant_id=str(owner.tenant_id),
        account_id=str(owner.account_id),
        principal_id=str(owner.principal_id),
        authorization_id="example",
    )
    agent_id = uuid.uuid4()

    def unexpected_transaction():
        pytest.fail("the personal key reached execution lookup")

    monkeypatch.setattr(db_session_factory, "begin", unexpected_transaction)
    for chat_execution in (False, True):
        with pytest.raises(ValueError, match="^invalid scoped agent token$"):
            await validate_agent_mcp_token(
                db_session_factory,
                token=issued.token,
                secret=secret,
                scope=scope,
                agent_id=agent_id,
                now=issued.facts.created_at,
                chat_execution=chat_execution,
            )

    async def bind():
        return await bind_execution_session(
            db_session_factory,
            token=issued.token,
            secret=secret,
            scope=scope,
            agent_id=agent_id,
            now=issued.facts.created_at,
        )

    assert await bind() == issued.token
    execution = current_execution_origin_id.set(uuid.uuid4())
    try:
        with pytest.raises(pyjwt.InvalidAudienceError):
            await bind()
    finally:
        current_execution_origin_id.reset(execution)
