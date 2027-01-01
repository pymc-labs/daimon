"""Tests for daimon.core.mcp_auth mint functions.

The verifier side is covered in the MCP adapter test suite (DaimonJWTVerifier
integration); here we assert the pure shape: sub=account_uuid, iat injected,
no other claims, HS256 signature round-trips with PyJWT.

Extends with mint_agent_mcp_token round-trip,
A1 exact-claim-set assertion, and store-row-readable verification.
"""

from __future__ import annotations

import ast
import datetime as dt
import uuid
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import jwt as pyjwt
import pytest
from daimon.core._models import McpToken
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import AgentRef, build_subject, origin_ids
from daimon.core.contained_run import (
    ContainedClaim,
    ContainedGrant,
    ContainedRun,
    RunIdentity,
    verified_grant,
)
from daimon.core.execution_grant import (
    WorkflowExecution,
    current_execution,
    current_routine_start_private,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import (
    CONTAINED_CLAIM,
    CONTENT_FREE_CLAIM,
    HOST_BUILTINS_CLAIM,
    TEMPLATE_TURN_LABELS,
    SessionCredential,
    authorize_coding_token,
    coding_key_ttl_days,
    coding_token_channel,
    live_session_token_row,
    mint_agent_mcp_token,
    mint_chat_mcp_token,
    mint_cli_mcp_token,
    mint_jwt,
    mint_operator_mcp_token,
    registered_agent_claims_match,
    token_jti,
)
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.testing.legacy_mcp_tokens import mint_internal_mcp_token
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

# Agent tokens are minted with a TTL, and the tests below mint them at a fixed
# `now` so the claims are deterministic. That makes each token's exp a real
# deadline: once it passes, a verifying decode starts failing on a suite nobody
# touched. The assertions are about what was minted, not about whether it is
# still valid, so they decode with the expiry check off.
_NO_EXP = {"verify_exp": False}


async def test_server_accepts_signed_step_mark_before_workers_mint_it(
    db_session: AsyncSession,
) -> None:
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    secret = b"s" * 32
    now = dt.datetime.now(dt.UTC)
    token = await mint_agent_mcp_token(
        db_session,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=uuid.uuid4(),
        label="turn",
        secret=secret,
        now=now,
        ttl_days=60 / 86400,
        chat_execution=True,
        surface="provider_turn",
        workflow_execution=WorkflowExecution(uuid.uuid4(), uuid.uuid4()),
    )
    claims = pyjwt.decode(token, secret, algorithms=["HS256"])
    assert CONTENT_FREE_CLAIM not in claims, "the worker still sends the old token shape"
    row = await get_mcp_token(db_session, jti=uuid.UUID(claims["jti"]))
    assert row is not None
    marked_claims = pyjwt.decode(
        pyjwt.encode({**claims, CONTENT_FREE_CLAIM: True}, secret, algorithm="HS256"),
        secret,
        algorithms=["HS256"],
    )
    assert registered_agent_claims_match(row, marked_claims, now=now, chat_execution=True)
    for bad in (False, "true", 1, None):
        assert not registered_agent_claims_match(
            row, {**claims, CONTENT_FREE_CLAIM: bad}, now=now, chat_execution=True
        )
    assert not registered_agent_claims_match(
        row.model_copy(update={"surface": None}), marked_claims, now=now, chat_execution=True
    )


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


async def test_mint_agent_mcp_token_marks_only_an_issued_workflow_execution(
    db_session: AsyncSession,
) -> None:
    from daimon.core.execution_grant import WorkflowExecution

    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    secret = b"a" * 32
    agent_id = uuid.uuid4()
    execution = WorkflowExecution(uuid.uuid4(), uuid.uuid4())

    async def mint(
        *, workflow_execution: WorkflowExecution | None = None, content_free: bool = False
    ) -> str:
        return await mint_agent_mcp_token(
            db_session,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=agent_id,
            label="test-agent",
            secret=secret,
            now=dt.datetime(2026, 6, 23, 12, 0, 0, tzinfo=dt.UTC),
            chat_execution=True,
            surface="provider_turn",
            ttl_days=600 / 86400,  # pyright: ignore[reportArgumentType]
            workflow_execution=workflow_execution,
            content_free=content_free,
        )

    with pytest.raises(ValueError, match="a content-free token needs its workflow step"):
        await mint(content_free=True)
    marked = await mint(workflow_execution=execution, content_free=True)
    ordinary = await mint(workflow_execution=execution)
    assert (
        pyjwt.decode(marked, secret, algorithms=["HS256"], options={"verify_exp": False})[
            "content_free"
        ]
        is True
    )
    assert "content_free" not in pyjwt.decode(
        ordinary, secret, algorithms=["HS256"], options={"verify_exp": False}
    )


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


@pytest.mark.parametrize("label", sorted(TEMPLATE_TURN_LABELS))
async def test_only_a_templates_own_turn_is_labelled_as_one(
    db_session: AsyncSession, label: str
) -> None:
    """The relay opens a signed server on this label, so no operator's credential has it."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)

    async def mint(name: str, **kwargs: object) -> str:
        return await mint_agent_mcp_token(
            db_session,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=uuid.uuid4(),
            label=name,
            secret=b"e" * 32,
            now=dt.datetime(2026, 6, 23, 12, 0, 0, tzinfo=dt.UTC),
            **kwargs,  # pyright: ignore[reportArgumentType]
        )

    turn: dict[str, object] = {
        "chat_execution": True, "surface": "provider_turn", "ttl_days": 600 / 86400
    }  # fmt: skip
    assert await mint(label, template_turn=True, **turn)
    for refused in ({}, {"purpose": "report"}, turn):
        with pytest.raises(ValueError, match="template"):
            await mint(label, **refused)
    with pytest.raises(ValueError, match="template"):
        await mint("operator-file", template_turn=True, **turn)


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


@pytest.mark.parametrize("ttl_s", [0, -1, 2761, 90 * 86400])
async def test_registered_chat_execution_refuses_unbounded_or_expanded_lifetime(
    db_session: AsyncSession, ttl_s: int
) -> None:
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    with pytest.raises(ValueError, match="at most 2760 seconds"):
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
            surface="provider_turn",
        )


@pytest.mark.parametrize("ttl_s", [0, -1, 901, 90 * 86400])
async def test_pinned_chat_execution_keeps_fifteen_minute_limit(
    db_session: AsyncSession, ttl_s: int
) -> None:
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    with pytest.raises(ValueError, match="at most 900 seconds"):
        await mint_agent_mcp_token(
            db_session,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=uuid.uuid4(),
            label="pinned",
            secret=b"s" * 32,
            now=dt.datetime.now(dt.UTC),
            ttl_days=ttl_s / 86400,
            chat_execution=True,
        )


async def test_provider_turn_credential_lasts_past_minute_twenty(db_session: AsyncSession) -> None:
    from daimon.core.turn.ceiling import LONGEST_TURN_CEILING_S, PROVIDER_TURN_TOKEN_MAX_TTL_S

    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    now = dt.datetime(2026, 12, 25, tzinfo=dt.UTC)
    agent_id = uuid.uuid4()
    token = await mint_agent_mcp_token(
        db_session,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=agent_id,
        label="turn",
        secret=b"s" * 32,
        now=now,
        ttl_days=2460 / 86400,
        chat_execution=True,
        surface="provider_turn",
    )
    claims = pyjwt.decode(token, b"s" * 32, algorithms=["HS256"], options=_NO_EXP)
    row = await get_mcp_token(db_session, jti=uuid.UUID(claims["jti"]))
    assert row is not None
    assert PROVIDER_TURN_TOKEN_MAX_TTL_S == LONGEST_TURN_CEILING_S + 60
    assert claims["exp"] == int((now + dt.timedelta(minutes=41)).timestamp())
    assert registered_agent_claims_match(
        row, claims, now=now + dt.timedelta(minutes=14), chat_execution=True
    )
    unrenewed = row.model_copy(update={"renewed_until": None})
    assert not registered_agent_claims_match(
        unrenewed, claims, now=now + dt.timedelta(minutes=20), chat_execution=True
    )
    renewed = row.model_copy(update={"renewed_until": now + dt.timedelta(minutes=22, seconds=30)})
    assert registered_agent_claims_match(
        renewed, claims, now=now + dt.timedelta(minutes=20), chat_execution=True
    )
    assert not registered_agent_claims_match(
        renewed, claims, now=now + dt.timedelta(minutes=22, seconds=30), chat_execution=True
    )
    assert not registered_agent_claims_match(
        row, claims, now=now + dt.timedelta(minutes=15), chat_execution=True
    )
    assert not registered_agent_claims_match(
        row, claims, now=now + dt.timedelta(minutes=41), chat_execution=True
    )
    overlong = row.model_copy(update={"expires_at": now + dt.timedelta(seconds=2761)})
    overlong_claims = {**claims, "exp": int((now + dt.timedelta(seconds=2761)).timestamp())}
    assert not registered_agent_claims_match(
        overlong, overlong_claims, now=now, chat_execution=True
    )
    pinned = row.model_copy(update={"surface": None})
    assert not registered_agent_claims_match(pinned, claims, now=now, chat_execution=True)
    confirmed = {**claims, "chat_session_id": "turn", "confirmed_call": str(uuid.uuid4())}
    assert not registered_agent_claims_match(
        row, confirmed, now=now, chat_execution=True, allow_session_grant=True
    )
    assert not registered_agent_claims_match(
        row,
        confirmed,
        now=now + dt.timedelta(minutes=39),
        chat_execution=True,
        allow_session_grant=True,
    )
    one_call = row.model_copy(update={"expires_at": now + dt.timedelta(seconds=120)})
    one_call_claims = {
        **confirmed,
        "exp": int((now + dt.timedelta(seconds=120)).timestamp()),
    }
    assert registered_agent_claims_match(
        one_call, one_call_claims, now=now, chat_execution=True, allow_session_grant=True
    )


async def test_contained_claim_is_provider_only_and_rejects_host_builtins(
    db_session: AsyncSession,
) -> None:
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    now = dt.datetime(2026, 12, 25, tzinfo=dt.UTC)
    run = ContainedRun("future_step", frozenset({"now"}), frozenset(), (), (), agent_id="agent_one")
    grant = ContainedGrant(
        run.kind,
        run.daimon_tools,
        run.builtins,
        run.skills,
        run.servers,
        (),
        run.agent_id,
        "https://example.test/mcp",
    )
    contained = ContainedClaim.of(
        grant,
        RunIdentity(
            grant.kind, uuid.uuid4(), tenant_id, account_id, grant.agent_id, "room-1", "discord"
        ),
    )
    arguments = dict(
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=run.agent_id),
        label="turn",
        secret=b"s" * 32,
        now=now,
        ttl_days=120 / 86400,
        chat_execution=True,
        surface="provider_turn",
        platform="discord",
        channel_id="room-1",
        contained_grant=grant,
        contained_id=contained.id,
    )
    token = await mint_agent_mcp_token(db_session, **arguments)
    claims = pyjwt.decode(token, b"s" * 32, algorithms=["HS256"], options=_NO_EXP)
    assert claims[CONTAINED_CLAIM] == contained.as_dict()
    row = await get_mcp_token(db_session, jti=uuid.UUID(claims["jti"]))
    assert row is not None
    assert row.contained == grant.to_record()
    assert verified_grant(contained, row) is not None
    assert row.expires_at is not None
    credential = SessionCredential(
        tenant_id,
        account_id,
        derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=run.agent_id),
        "origin",
        None,
        row.jti,
        row.expires_at,
        None,
    )
    assert live_session_token_row(row, authority=credential, jti=row.jti, expires_at=row.expires_at)
    assert not live_session_token_row(
        row.model_copy(update={"contained": None}),
        authority=credential,
        jti=row.jti,
        expires_at=row.expires_at,
    )
    for changed in (
        {"account_id": uuid.uuid4()},
        {"platform": "slack"},
        {"channel_id": "room-2"},
        {"tenant_id": uuid.uuid4()},
    ):
        assert verified_grant(contained, row.model_copy(update=changed)) is None
    assert (
        verified_grant(ContainedClaim(contained.kind, contained.digest, uuid.uuid4()), row) is None
    )
    reminted = await mint_agent_mcp_token(db_session, **arguments)
    reminted_claims = pyjwt.decode(reminted, b"s" * 32, algorithms=["HS256"], options=_NO_EXP)
    assert reminted_claims["jti"] != claims["jti"]
    assert reminted_claims[CONTAINED_CLAIM] == claims[CONTAINED_CLAIM]
    reminted_row = await get_mcp_token(db_session, jti=uuid.UUID(reminted_claims["jti"]))
    assert reminted_row is not None and reminted_row.contained == row.contained
    from daimon.core.turn_hold import TurnHold

    held = await mint_agent_mcp_token(
        db_session,
        **{**arguments, "platform": None, "channel_id": None},
        hold=TurnHold("discord", "room-2", False),
    )
    held_claims = pyjwt.decode(held, b"s" * 32, algorithms=["HS256"], options=_NO_EXP)
    held_row = await get_mcp_token(db_session, jti=uuid.UUID(held_claims["jti"]))
    assert held_row is not None
    assert held_row.channel_id == "room-2"
    parsed_held = ContainedClaim(
        contained.kind,
        held_claims[CONTAINED_CLAIM]["digest"],
        contained.id,
    )
    assert parsed_held.digest != contained.digest
    assert verified_grant(parsed_held, held_row) is not None
    assert registered_agent_claims_match(row, claims, now=now, chat_execution=True)
    assert not registered_agent_claims_match(
        row,
        {**claims, CONTAINED_CLAIM: {**contained.as_dict(), "digest": "wrong"}},
        now=now,
        chat_execution=True,
    )
    assert not registered_agent_claims_match(
        row, {**claims, HOST_BUILTINS_CLAIM: True}, now=now, chat_execution=True
    )
    # A person's press never rides on a contained credential.
    assert not registered_agent_claims_match(
        row,
        {**claims, "chat_session_id": "origin", "confirmed_call": str(uuid.uuid4())},
        now=now,
        chat_execution=True,
        allow_session_grant=True,
    )
    with pytest.raises(ValueError, match="without host built-ins"):
        await mint_agent_mcp_token(db_session, **arguments, host_builtins=True)
    with pytest.raises(ValueError, match="private routine fire"):
        await mint_agent_mcp_token(
            db_session,
            **{**arguments, "contained_grant": replace(grant, kind="private_job")},
        )
    # Today's kinds are never a workflow's step, whatever else the credential carries.
    step = WorkflowExecution(uuid.uuid4(), uuid.uuid4())
    for kind, fire in (
        ("watch_report", None),
        ("private_job", None),
        ("private_job", (uuid.uuid4(), contained.id)),
    ):
        with pytest.raises(ValueError, match="carries no workflow step"):
            await mint_agent_mcp_token(
                db_session,
                **{**arguments, "contained_grant": replace(grant, kind=kind)},
                routine_fire=fire,
                workflow_execution=step,
            )
    # So neither can carry the mark of a step that is kept from content: with a step it is
    # refused as above, without one it is no step.
    stored = await db_session.scalar(select(func.count()).select_from(McpToken))
    fired = (uuid.uuid4(), contained.id)
    fire_held = current_execution.set(fired)
    private_held = current_routine_start_private.set(True)
    try:
        for kind, fire in (("watch_report", None), ("private_job", fired)):
            for with_step, refusal in (
                (step, "carries no workflow step"),
                (None, "a content-free token needs its workflow step"),
            ):
                with pytest.raises(ValueError, match=refusal):
                    await mint_agent_mcp_token(
                        db_session,
                        **{**arguments, "contained_grant": replace(grant, kind=kind)},
                        routine_fire=fire,
                        workflow_execution=with_step,
                        content_free=True,
                    )
    finally:
        current_routine_start_private.reset(private_held)
        current_execution.reset(fire_held)
    assert await db_session.scalar(select(func.count()).select_from(McpToken)) == stored
    with pytest.raises(ValueError, match="provider turn"):
        await mint_agent_mcp_token(db_session, **{**arguments, "chat_execution": False})
    empty = ContainedGrant(
        grant.kind, frozenset(), frozenset(), (), (), (), run.agent_id, grant.own_url
    )
    with pytest.raises(ValueError, match="empty contained grant"):
        await mint_agent_mcp_token(db_session, **{**arguments, "contained_grant": empty})
    oversized = ContainedGrant(
        grant.kind, frozenset({"x" * 65536}), frozenset(), (), (), (), run.agent_id, grant.own_url
    )
    with pytest.raises(ValueError, match="size limit"):
        await mint_agent_mcp_token(db_session, **{**arguments, "contained_grant": oversized})


@pytest.mark.parametrize(
    ("extra", "accepted"),
    [
        ({}, True),
        (
            {
                "dm_routine": {
                    "owner": "person",
                    "channel": "123",
                    "revision": "2026-12-29T10:00:00+00:00",
                }
            },
            True,
        ),
        (
            {
                "dm_routine": {
                    "owner": "person",
                    "channel": "123",
                    "revision": "2026-12-29T10:00:00+00:00",
                },
                "session_kind": "private",
            },
            True,
        ),
        ({"session_kind": "private"}, False),
        (
            {
                "dm_routine": {
                    "owner": "person",
                    "channel": "１２３",
                    "revision": "2026-12-29T10:00:00+00:00",
                }
            },
            False,
        ),
        (
            {
                "dm_routine": {
                    "owner": "person",
                    "channel": "123",
                    "revision": "2026-12-29T10:00:00",
                }
            },
            False,
        ),
    ],
    ids=[
        "main-credential",
        "dm-fire",
        "private-dm-fire",
        "private-alone",
        "bad-channel",
        "naive-revision",
    ],
)
async def test_provider_dm_facts_require_a_whole_fire_and_switch(
    db_session: AsyncSession, extra: dict[str, object], accepted: bool
) -> None:
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    now = dt.datetime(2026, 12, 29, tzinfo=dt.UTC)
    token = await mint_agent_mcp_token(
        db_session,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=uuid.uuid4(),
        label="turn",
        secret=b"s" * 32,
        now=now,
        ttl_days=60 / 86400,
        chat_execution=True,
        surface="provider_turn",
        routine_fire=(uuid.uuid4(), uuid.uuid4()),
    )
    claims = pyjwt.decode(token, b"s" * 32, algorithms=["HS256"], options=_NO_EXP)
    row = await get_mcp_token(db_session, jti=uuid.UUID(claims["jti"]))
    assert row is not None
    candidate = {**claims, **extra}
    assert (
        registered_agent_claims_match(row, candidate, now=now, chat_execution=True, dm_facts=True)
        is accepted
    )
    assert registered_agent_claims_match(
        row, candidate, now=now, chat_execution=True, dm_facts=False
    ) is (not extra)
    if extra:
        for absent in ("routine_id", "execution_id"):
            without_fire = {key: value for key, value in candidate.items() if key != absent}
            assert not registered_agent_claims_match(
                row, without_fire, now=now, chat_execution=True, dm_facts=True
            )
        workflow = {**candidate, "workflow_run_id": str(uuid.uuid4())}
        assert not registered_agent_claims_match(
            row, workflow, now=now, chat_execution=True, dm_facts=True
        )


@pytest.mark.parametrize(
    "case",
    [
        "no-fire",
        "workflow-step",
        "non-provider-surface",
        "null-execution",
        "non-uuid-execution",
        "empty-routine",
        "non-uuid-routine",
        "room-kind",
    ],
)
async def test_dm_facts_need_a_whole_provider_routine_fire(
    db_session: AsyncSession, case: str
) -> None:
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    now = dt.datetime(2026, 12, 29, tzinfo=dt.UTC)
    token = await mint_agent_mcp_token(
        db_session,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=uuid.uuid4(),
        label="turn",
        secret=b"s" * 32,
        now=now,
        ttl_days=60 / 86400,
        chat_execution=True,
        surface="provider_turn",
        routine_fire=(uuid.uuid4(), uuid.uuid4()),
    )
    claims = pyjwt.decode(token, b"s" * 32, algorithms=["HS256"], options=_NO_EXP)
    row = await get_mcp_token(db_session, jti=uuid.UUID(claims["jti"]))
    assert row is not None
    dm = {
        **claims,
        "dm_routine": {"owner": "person", "channel": "123", "revision": now.isoformat()},
        "session_kind": "private",
    }
    if case == "no-fire":
        dm.pop("routine_id")
        dm.pop("execution_id")
    elif case == "workflow-step":
        dm.pop("routine_id")
        dm["workflow_run_id"] = str(uuid.uuid4())
    elif case == "non-provider-surface":
        row = row.model_copy(update={"surface": None})
    elif case == "null-execution":
        dm["execution_id"] = None
    elif case == "non-uuid-execution":
        dm["execution_id"] = "not-a-uuid"
    elif case == "empty-routine":
        dm["routine_id"] = ""
    elif case == "non-uuid-routine":
        dm["routine_id"] = "not-a-uuid"
    elif case == "room-kind":
        dm["session_kind"] = "room"
    if case in {"no-fire", "workflow-step", "non-provider-surface", "room-kind"}:
        ordinary = {k: v for k, v in dm.items() if k not in {"dm_routine", "session_kind"}}
        if case == "non-provider-surface":
            ordinary.pop("routine_id")
            ordinary.pop("execution_id")
        assert registered_agent_claims_match(
            row, ordinary, now=now, chat_execution=True, dm_facts=True
        )
    assert not registered_agent_claims_match(row, dm, now=now, chat_execution=True, dm_facts=True)


async def test_old_fire_claims_without_dm_facts_keep_their_off_result(
    db_session: AsyncSession,
) -> None:
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    now = dt.datetime(2026, 12, 29, tzinfo=dt.UTC)
    token = await mint_agent_mcp_token(
        db_session,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=uuid.uuid4(),
        label="turn",
        secret=b"s" * 32,
        now=now,
        ttl_days=60 / 86400,
        chat_execution=True,
        surface="provider_turn",
        routine_fire=(uuid.uuid4(), uuid.uuid4()),
    )
    claims = pyjwt.decode(token, b"s" * 32, algorithms=["HS256"], options=_NO_EXP)
    row = await get_mcp_token(db_session, jti=uuid.UUID(claims["jti"]))
    assert row is not None
    for changed in ({**claims, "execution_id": None}, {**claims, "routine_id": "not-a-uuid"}):
        assert registered_agent_claims_match(row, changed, now=now, chat_execution=True)
        assert registered_agent_claims_match(
            row, changed, now=now, chat_execution=True, dm_facts=False
        )


async def test_provider_dm_facts_are_checked_before_provider_exposure(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.config import Settings
    from daimon.core.mcp_auth import validate_agent_mcp_token
    from mux.contracts.ids import Scope

    now = dt.datetime(2026, 12, 29, tzinfo=dt.UTC)
    agent_id = uuid.uuid4()
    async with db_session_factory.begin() as db:
        tenant_id, account_id = await _seed_tenant_and_account(db)
        token = await mint_agent_mcp_token(
            db,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=agent_id,
            label="turn",
            secret=b"s" * 32,
            now=now,
            ttl_days=60 / 86400,
            chat_execution=True,
            surface="provider_turn",
            routine_fire=(uuid.uuid4(), uuid.uuid4()),
        )
    scope = Scope(
        tenant_id=str(tenant_id),
        account_id=str(account_id),
        principal_id="person",
        authorization_id="turn",
    )
    claims = pyjwt.decode(token, b"s" * 32, algorithms=["HS256"], options=_NO_EXP)
    dm_token = pyjwt.encode(
        {
            **claims,
            "dm_routine": {
                "owner": "person",
                "channel": "123",
                "revision": now.isoformat(),
            },
        },
        b"s" * 32,
        algorithm="HS256",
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
    for settings in (off, on):
        await validate_agent_mcp_token(
            db_session_factory,
            token=token,
            secret=b"s" * 32,
            scope=scope,
            agent_id=agent_id,
            now=now,
            chat_execution=True,
            settings=settings,
        )
    with pytest.raises(ValueError, match="invalid scoped agent token"):
        await validate_agent_mcp_token(
            db_session_factory,
            token=dm_token,
            secret=b"s" * 32,
            scope=scope,
            agent_id=agent_id,
            now=now,
            chat_execution=True,
            settings=off,
        )
    await validate_agent_mcp_token(
        db_session_factory,
        token=dm_token,
        secret=b"s" * 32,
        scope=scope,
        agent_id=agent_id,
        now=now,
        chat_execution=True,
        settings=on,
    )
    malformed = pyjwt.encode(
        {
            **claims,
            "execution_id": None,
            "dm_routine": {"owner": "person", "channel": "123", "revision": now.isoformat()},
        },
        b"s" * 32,
        algorithm="HS256",
    )
    with pytest.raises(ValueError, match="invalid scoped agent token"):
        await validate_agent_mcp_token(
            db_session_factory,
            token=malformed,
            secret=b"s" * 32,
            scope=scope,
            agent_id=agent_id,
            now=now,
            chat_execution=True,
            settings=on,
        )


async def test_provider_turn_renewal_stops_after_revocation_or_expiry(
    db_session: AsyncSession,
) -> None:
    from daimon.core.stores.mcp_tokens import renew_provider_turn_token, revoke_mcp_token

    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    now = dt.datetime(2026, 12, 25, tzinfo=dt.UTC)
    token = await mint_agent_mcp_token(
        db_session,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=uuid.uuid4(),
        label="turn",
        secret=b"s" * 32,
        now=now,
        ttl_days=2460 / 86400,
        chat_execution=True,
        surface="provider_turn",
    )
    jti = token_jti(token)
    at_five = now + dt.timedelta(minutes=5)
    assert await renew_provider_turn_token(
        db_session, jti=jti, now=at_five, ttl=dt.timedelta(seconds=150)
    )
    row = await get_mcp_token(db_session, jti=jti)
    assert row is not None and row.renewed_until == at_five + dt.timedelta(seconds=150)
    claims = pyjwt.decode(token, b"s" * 32, algorithms=["HS256"], options=_NO_EXP)
    assert not registered_agent_claims_match(
        row, claims, now=now + dt.timedelta(minutes=15), chat_execution=True
    )
    at_twenty = now + dt.timedelta(minutes=20)
    assert await renew_provider_turn_token(
        db_session, jti=jti, now=at_twenty, ttl=dt.timedelta(seconds=150)
    )
    row = await get_mcp_token(db_session, jti=jti)
    assert row is not None and row.renewed_until == at_twenty + dt.timedelta(seconds=150)
    assert registered_agent_claims_match(row, claims, now=at_twenty, chat_execution=True)
    assert registered_agent_claims_match(
        row, claims, now=at_twenty + dt.timedelta(seconds=120), chat_execution=True
    ), "one through four missed 30-second renewals leave the healthy turn admitted"
    assert not registered_agent_claims_match(
        row, claims, now=at_twenty + dt.timedelta(seconds=150), chat_execution=True
    )
    await revoke_mcp_token(db_session, jti=jti, now=at_twenty)
    assert not await renew_provider_turn_token(
        db_session, jti=jti, now=at_twenty + dt.timedelta(seconds=30), ttl=dt.timedelta(seconds=150)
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
    async with db_session_factory.begin() as db:
        overlong = await mint_agent_mcp_token(
            db,
            account_id=account.id,
            tenant_id=tenant.id,
            agent_id=agent_id,
            label="pinned-provider",
            secret=b"s" * 32,
            now=now,
            ttl_days=901 / 86400,
            chat_execution=True,
            surface="provider_turn",
        )
    path.write_text(overlong)
    with pytest.raises(ValueError, match="invalid scoped agent token"):
        await resolve_agent_mcp_credential(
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
            surface="provider_turn",
        )
    with pytest.raises(ValueError, match="invalid scoped agent token"):
        await resolve_agent_mcp_credential(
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
            now=now + dt.timedelta(seconds=2),
            chat_execution=True,
            surface="provider_turn",
        )
    path.write_text(source)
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


async def test_a_routine_fire_is_signed_whole_and_on_a_provider_turn_only(
    db_session: AsyncSession,
) -> None:
    """Its routine and its execution come together, alone, and never beside a workflow step."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    secret = b"a" * 32
    now = dt.datetime.now(dt.UTC).replace(microsecond=0)
    fire = (uuid.uuid4(), uuid.uuid4())

    async def mint(**flags: Any) -> dict[str, Any]:
        token = await mint_agent_mcp_token(
            db_session, account_id=account_id, tenant_id=tenant_id,
            agent_id=uuid.uuid4(), label="gemini-agent-turn", secret=secret, now=now,
            ttl_days=600 / 86400,  # pyright: ignore[reportArgumentType]
            chat_execution=True, template_turn=True, **flags,
        )  # fmt: skip
        return pyjwt.decode(token, secret, algorithms=["HS256"], options=_NO_EXP)

    for refused in (
        {"routine_fire": fire},
        {
            "surface": "provider_turn",
            "routine_fire": fire,
            "workflow_execution": WorkflowExecution(*fire),
        },
    ):
        with pytest.raises(ValueError):
            await mint(**refused)
    claims = await mint(surface="provider_turn", routine_fire=fire)
    assert (claims["routine_id"], claims["execution_id"]) == tuple(map(str, fire))
    row = await get_mcp_token(db_session, jti=uuid.UUID(claims["jti"]))
    assert row is not None

    def admitted(changed: dict[str, Any], *, surface: str = "provider_turn") -> bool:
        return registered_agent_claims_match(
            row.model_copy(update={"surface": surface}), changed, now=now, chat_execution=True
        )

    assert admitted(claims)
    assert not admitted({k: v for k, v in claims.items() if k != "execution_id"})
    assert not admitted({k: v for k, v in claims.items() if k != "routine_id"})
    assert not admitted({**claims, "workflow_run_id": str(uuid.uuid4())})
    assert not admitted(claims, surface="")

    def signed(changed: dict[str, Any]) -> dict[str, Any]:
        token = pyjwt.encode(changed, secret, algorithm="HS256")
        return pyjwt.decode(token, secret, algorithms=["HS256"], options=_NO_EXP)

    start_kind = "routine_started_private"
    assert admitted(signed(claims)), "the existing routine credential still parses"
    assert admitted(signed({**claims, start_kind: True}))
    assert admitted(signed({**claims, start_kind: False}))
    assert not admitted(signed({**claims, start_kind: "true"}))
    assert not admitted(signed({**claims, start_kind: 1}))
    assert not admitted(signed({**claims, start_kind: False, "other_claim": True}))
    assert not admitted(signed({**claims, start_kind: None}))
    assert not admitted(signed({**claims, start_kind: 0}))
    without_execution = {k: v for k, v in claims.items() if k != "execution_id"}
    assert not admitted(signed({**without_execution, start_kind: True}))
    original = pyjwt.encode({**claims, start_kind: False}, secret, algorithm="HS256")
    changed = pyjwt.encode({**claims, start_kind: True}, secret, algorithm="HS256")
    original_parts, changed_parts = original.split("."), changed.split(".")
    altered = ".".join((original_parts[0], changed_parts[1], original_parts[2]))
    with pytest.raises(pyjwt.InvalidSignatureError):
        pyjwt.decode(altered, secret, algorithms=["HS256"], options=_NO_EXP)

    other = await mint(surface="provider_turn")
    other_row = await get_mcp_token(db_session, jti=uuid.UUID(other["jti"]))
    assert other_row is not None
    assert not registered_agent_claims_match(
        other_row, signed({**other, start_kind: False}), now=now, chat_execution=True
    )

    from daimon.core.execution_grant import current_execution, current_routine_start_private

    for private in (False, True):
        fire_token = current_execution.set(fire)
        kind_token = current_routine_start_private.set(private)
        try:
            provider = await mint(surface="provider_turn", routine_fire=fire)
            vault_token, _, _ = await mint_chat_mcp_token(
                db_session, account_id=account_id, agent_id=uuid.uuid4(), secret=secret,
                now=now, chat_session_id="routine-session", routine_execution=fire,
            )  # fmt: skip
        finally:
            current_routine_start_private.reset(kind_token)
            current_execution.reset(fire_token)
        vault = pyjwt.decode(vault_token, secret, algorithms=["HS256"], options=_NO_EXP)
        assert provider[start_kind] is private
        assert vault[start_kind] is private


def test_every_production_routine_grant_binds_its_starting_kind() -> None:
    """Both credential minters read the fire context; every production binder must set it."""
    root = Path(__file__).resolve().parents[2]
    found: list[str] = []
    for path in root.glob("**/daimon/**/*.py"):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            name = (
                node.func.id
                if isinstance(node.func, ast.Name)
                else (node.func.attr if isinstance(node.func, ast.Attribute) else None)
            )
            if name not in {"bind_routine_execution", "routine_execution"}:
                continue
            found.append(f"{path.relative_to(root)}:{node.lineno}")
            assert any(k.arg == "started_private" for k in node.keywords), found[-1]
    assert found, "a production routine grant was found"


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


async def _issue_receiver(db_session, *, historical=False):
    from daimon.core.config import Settings
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.mcp_auth import DoorAuthority, DoorTokenFacts, mint_chat_mcp_token
    from daimon.core.mcp_identity import RelayBinding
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
        None,
        frozenset(),
    )
    now = dt.datetime(2026, 12, 19, tzinfo=dt.UTC)
    secret = b"example synthetic signing secret"
    if historical:
        token, jti, expiry = await historical_receiver_credential(
            db_session, authority=authority, secret=secret, now=now
        )
    else:
        token, jti, expiry = await mint_chat_mcp_token(
            db_session,
            account_id=account.id,
            agent_id=authority.agent_id,
            secret=secret,
            now=now,
            chat_session_id=authority.relay.grant,
        )
    return (
        settings,
        registration,
        SimpleNamespace(token=token, facts=DoorTokenFacts(authority, jti, expiry)),
        now,
        secret,
    )


async def historical_receiver_credential(db, *, authority, secret, now):
    """Populate the row and bearer that a release with receiver mounts used to write."""
    from daimon.core.mcp_auth import CHAT_TOKEN_TTL, door_token_label
    from daimon.core.mcp_hold import HOLD_CLAIM, hold_claim
    from daimon.core.mcp_identity import DOOR_CLAIM, RELAY_CLAIM
    from daimon.core.stores.mcp_tokens import create_mcp_token_row

    now = now.replace(microsecond=0)
    expiry = now + CHAT_TOKEN_TTL
    jti = uuid.uuid4()
    registration = authority.registration
    hold = authority.hold
    await create_mcp_token_row(
        db,
        jti=jti,
        account_id=authority.account_id,
        tenant_id=authority.tenant_id,
        agent_id=str(authority.agent_id),
        label=door_token_label(jti),
        created_at=now,
        expires_at=expiry,
        purpose="internal",
        platform=hold.platform if hold else None,
        channel_id=hold.channel_id if hold else None,
    )
    claims = {
        "sub": str(authority.account_id),
        "chat_agent_id": str(authority.agent_id),
        "jti": str(jti),
        "iat": int(now.timestamp()),
        "exp": int(expiry.timestamp()),
        "aud": registration.local_url,
        RELAY_CLAIM: authority.relay.claim(),
        DOOR_CLAIM: {registration.name: registration.digest},
    }
    if hold:
        claims[HOLD_CLAIM] = hold_claim(hold)
    return pyjwt.encode(claims, secret, algorithm="HS256"), jti, expiry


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
    ],
    ids=["live", "last-microsecond", "elapsed", "expiry", "expired"],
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


@pytest.mark.parametrize(
    ("commit", "expire", "expected"),
    [(True, False, None), (False, False, 3699.0), (False, True, None)],
    ids=["commit", "rollback", "rollback-at-expiry"],
)
async def test_confirm_door_token_in_locks_before_reading_authority(
    issued_receiver, origin_clock, monkeypatch, commit, expire, expected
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
    async with (
        origin_clock(_REGISTRY_LIVE) as clock,
        sessions() as writer,
        sessions() as reader,
    ):
        pid = text("SELECT pg_backend_pid()")
        writer_pid = await writer.scalar(pid)
        reader_pid = await reader.scalar(pid)
        assert writer_pid != reader_pid
        await writer.execute(
            update(McpToken).where(McpToken.jti == facts.jti).values(revoked_at=_REGISTRY_LIVE)
        )
        with statements(sessions.kw["bind"]) as sql:
            async with asyncio.TaskGroup() as tasks:
                confirmation = tasks.create_task(confirm(reader, settings=settings, facts=facts))
                blocked = tasks.create_task(
                    wait_for_origin_lock(sessions, blocker=writer_pid, waiter=reader_pid)
                )
                try:
                    done, _ = await asyncio.wait(
                        {confirmation, blocked}, return_when=asyncio.FIRST_COMPLETED
                    )
                    assert confirmation not in done
                    await blocked

                    observed = [stmt for stmt in sql if "pg_blocking_pids" not in stmt]
                    assert len(observed) == 1, observed
                    assert "FROM mcp_tokens" in observed[0], observed
                    assert "FOR SHARE" in observed[0], observed
                    if expire:
                        await clock.set(facts.expires_at)
                    assert not confirmation.done()
                finally:
                    blocked.cancel()
                    if commit:
                        await writer.commit()
                    else:
                        await writer.rollback()
        assert confirmation.result() == expected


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

    from .conftest import wait_for_pg_blocker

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
                await wait_for_pg_blocker(
                    sessions,
                    blocker=first_pid,
                    waiter=writer_pid,
                    work=revoker,
                    boundary="the revoker must wait while both readers hold their transactions",
                )
                await first.rollback()
                await wait_for_pg_blocker(
                    sessions,
                    blocker=second_pid,
                    waiter=writer_pid,
                    work=revoker,
                    boundary="the revoker must still wait on the second reader's lock",
                )
            finally:
                await first.rollback()
                await second.rollback()
        assert revoker.result() is not None
        await writer.commit()
        async with sessions() as reader:
            await reader.begin()
            assert await confirm(reader, settings=settings, facts=facts) is None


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

    _, registration, issued, now, secret = await _issue_receiver(db_session, historical=True)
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

    _, _, issued, now, secret = await _issue_receiver(db_session, historical=True)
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


@pytest.mark.parametrize(
    "change", ["root", "shift", "authenticated-expiry", "revoked", "malformed"]
)
async def test_confirm_door_token_in_requires_the_original_registry_facts(
    issued_receiver, origin_clock, monkeypatch, change
):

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
