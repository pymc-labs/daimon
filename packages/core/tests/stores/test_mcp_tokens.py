"""Integration tests for mcp_tokens store — real Postgres.

Covers the four store behaviors:
1. create_mcp_token_row inserts a row readable by get_mcp_token.
2. get_mcp_token returns an McpTokenRow (Pydantic, never ORM).
3. revoke_mcp_token flips revoked_at from None to the injected now.
4. revoke_mcp_token on an already-revoked or unknown jti returns None (no-op).
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from daimon.core._models import Account, Tenant
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores import mcp_tokens as store
from daimon.core.stores.domain import McpTokenRow
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession


async def _seed_tenant_and_account(session: AsyncSession) -> tuple[uuid.UUID, uuid.UUID]:
    """Insert a Tenant + Account pair; return (tenant_id, account_id)."""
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


async def test_create_mcp_token_row_inserts_row_readable_by_get(
    db_session: AsyncSession,
) -> None:
    """create_mcp_token_row writes a row that get_mcp_token can retrieve by jti."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    jti = uuid.uuid4()
    agent_id_str = str(uuid.uuid4())
    now = datetime.now(tz=UTC)

    await store.create_mcp_token_row(
        db_session,
        jti=jti,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=agent_id_str,
        label="test-label",
        created_at=now,
    )

    row = await store.get_mcp_token(db_session, jti=jti)
    assert row is not None, "get_mcp_token must return the row that was just created"
    assert row.jti == jti, "jti must round-trip through the store"
    assert row.account_id == account_id, "account_id must round-trip through the store"
    assert row.tenant_id == tenant_id, "tenant_id must round-trip through the store"
    assert row.agent_id == agent_id_str, "agent_id must round-trip through the store"
    assert row.label == "test-label", "label must round-trip through the store"
    assert row.revoked_at is None, "freshly created row must have revoked_at = None"


async def test_get_mcp_token_returns_pydantic_row_not_orm(
    db_session: AsyncSession,
) -> None:
    """get_mcp_token must return an McpTokenRow (Pydantic), never the ORM instance."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    jti = uuid.uuid4()
    now = datetime.now(tz=UTC)

    await store.create_mcp_token_row(
        db_session,
        jti=jti,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=str(uuid.uuid4()),
        label=None,
        created_at=now,
    )

    row = await store.get_mcp_token(db_session, jti=jti)
    assert isinstance(row, McpTokenRow), (
        "get_mcp_token must return McpTokenRow (Pydantic), not the ORM instance"
    )


async def test_revoke_mcp_token_flips_revoked_at_from_none_to_now(
    db_session: AsyncSession,
) -> None:
    """revoke_mcp_token sets revoked_at to the injected now on a live token."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    jti = uuid.uuid4()
    created_at = datetime.now(tz=UTC)

    await store.create_mcp_token_row(
        db_session,
        jti=jti,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=str(uuid.uuid4()),
        label=None,
        created_at=created_at,
    )

    revoke_time = datetime.now(tz=UTC)
    revoked_row = await store.revoke_mcp_token(db_session, jti=jti, now=revoke_time)

    assert revoked_row is not None, "revoke_mcp_token must return the updated McpTokenRow"
    assert isinstance(revoked_row, McpTokenRow), (
        "revoke_mcp_token must return McpTokenRow (Pydantic), not the ORM"
    )
    assert revoked_row.revoked_at is not None, "revoked row must have revoked_at set after revoking"
    # Compare timestamps (strip microseconds for DB tz-aware comparison)
    assert abs((revoked_row.revoked_at - revoke_time).total_seconds()) < 1, (
        "revoked_at must match the injected now timestamp"
    )


async def test_revoke_mcp_token_is_noop_on_already_revoked_jti(
    db_session: AsyncSession,
) -> None:
    """revoke_mcp_token returns None when jti is already revoked (no-op, not an error)."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    jti = uuid.uuid4()
    now = datetime.now(tz=UTC)

    await store.create_mcp_token_row(
        db_session,
        jti=jti,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=str(uuid.uuid4()),
        label=None,
        created_at=now,
    )

    # First revoke — should succeed
    first = await store.revoke_mcp_token(db_session, jti=jti, now=now)
    assert first is not None, "first revoke must return the updated row"

    # Second revoke — already revoked, must return None
    second = await store.revoke_mcp_token(db_session, jti=jti, now=now)
    assert second is None, "revoke_mcp_token on an already-revoked jti must return None (no-op)"


async def test_revoke_mcp_token_is_noop_on_unknown_jti(
    db_session: AsyncSession,
) -> None:
    """revoke_mcp_token returns None for a jti that does not exist (no-op)."""
    unknown_jti = uuid.uuid4()
    now = datetime.now(tz=UTC)

    result = await store.revoke_mcp_token(db_session, jti=unknown_jti, now=now)
    assert result is None, (
        "revoke_mcp_token on an unknown jti must return None (no-op, not an error)"
    )


@pytest.mark.parametrize("label", [None, "my-agent-token"])
async def test_get_mcp_token_returns_none_for_unknown_jti(
    db_session: AsyncSession,
    label: str | None,
) -> None:
    """get_mcp_token returns None when the jti does not exist."""
    unknown_jti = uuid.uuid4()
    row = await store.get_mcp_token(db_session, jti=unknown_jti)
    assert row is None, "get_mcp_token must return None for an unknown jti"


async def test_list_live_tokens_by_label_returns_matching_live_token_in_tenant(
    db_session: AsyncSession,
) -> None:
    """A live token with a matching label in the right tenant is returned."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    jti = uuid.uuid4()
    now = datetime.now(tz=UTC)

    await store.create_mcp_token_row(
        db_session,
        jti=jti,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=str(uuid.uuid4()),
        label="walkthrough-slug",
        created_at=now,
    )

    rows = await store.list_live_tokens_by_label(
        db_session, tenant_id=tenant_id, label="walkthrough-slug"
    )

    assert [row.jti for row in rows] == [jti], (
        "the live token with a matching label in the right tenant must be returned"
    )


async def test_list_live_tokens_by_label_excludes_token_from_other_tenant(
    db_session: AsyncSession,
) -> None:
    """A token with the same label in a DIFFERENT tenant is not returned.

    This is the load-bearing case: two tenants can publish a report under
    the same slug, and one tenant's lookup must never see the other's token.
    """
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    other_tenant_id, other_account_id = await _seed_tenant_and_account(db_session)

    await store.create_mcp_token_row(
        db_session,
        jti=uuid.uuid4(),
        account_id=other_account_id,
        tenant_id=other_tenant_id,
        agent_id=str(uuid.uuid4()),
        label="shared-slug",
        created_at=datetime.now(tz=UTC),
    )

    rows = await store.list_live_tokens_by_label(
        db_session, tenant_id=tenant_id, label="shared-slug"
    )

    assert rows == [], (
        "a token minted for a different tenant must never be returned, even with a matching label"
    )


async def test_list_live_tokens_by_label_excludes_revoked_token(
    db_session: AsyncSession,
) -> None:
    """A revoked token with a matching label is not returned."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    jti = uuid.uuid4()
    now = datetime.now(tz=UTC)

    await store.create_mcp_token_row(
        db_session,
        jti=jti,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=str(uuid.uuid4()),
        label="revoked-slug",
        created_at=now,
    )
    await store.revoke_mcp_token(db_session, jti=jti, now=now)

    rows = await store.list_live_tokens_by_label(
        db_session, tenant_id=tenant_id, label="revoked-slug"
    )

    assert rows == [], "a revoked token must not be returned by the live-token lookup"


async def test_list_live_tokens_by_label_excludes_different_label(
    db_session: AsyncSession,
) -> None:
    """A token with a different label is not returned."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)

    await store.create_mcp_token_row(
        db_session,
        jti=uuid.uuid4(),
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=str(uuid.uuid4()),
        label="some-other-slug",
        created_at=datetime.now(tz=UTC),
    )

    rows = await store.list_live_tokens_by_label(
        db_session, tenant_id=tenant_id, label="requested-slug"
    )

    assert rows == [], "a token with a non-matching label must not be returned"


async def test_list_live_tokens_by_label_excludes_null_label(
    db_session: AsyncSession,
) -> None:
    """A token whose label is None is not returned by any label query."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)

    await store.create_mcp_token_row(
        db_session,
        jti=uuid.uuid4(),
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=str(uuid.uuid4()),
        label=None,
        created_at=datetime.now(tz=UTC),
    )

    rows = await store.list_live_tokens_by_label(db_session, tenant_id=tenant_id, label="")

    assert rows == [], "a token with a None label must never surface from a label query"


async def test_list_live_tokens_by_label_returns_all_matches_sharing_one_label(
    db_session: AsyncSession,
) -> None:
    """Two live tokens sharing one label in one tenant are both returned."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    now = datetime.now(tz=UTC)
    jti_a = uuid.uuid4()
    jti_b = uuid.uuid4()

    for jti in (jti_a, jti_b):
        await store.create_mcp_token_row(
            db_session,
            jti=jti,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=str(uuid.uuid4()),
            label="shared-among-two",
            created_at=now,
        )

    rows = await store.list_live_tokens_by_label(
        db_session, tenant_id=tenant_id, label="shared-among-two"
    )

    assert {row.jti for row in rows} == {jti_a, jti_b}, (
        "both live tokens sharing the label must be returned, not just one"
    )


async def test_list_live_tokens_by_label_returns_empty_list_on_no_match(
    db_session: AsyncSession,
) -> None:
    """An unmatched query returns an empty list and does not raise."""
    tenant_id, _account_id = await _seed_tenant_and_account(db_session)

    rows = await store.list_live_tokens_by_label(
        db_session, tenant_id=tenant_id, label="nonexistent-slug"
    )

    assert rows == [], "an unmatched label query must return an empty list, not raise"


async def test_list_mcp_tokens_hides_revoked_and_expired_unless_asked(
    db_session: AsyncSession,
) -> None:
    """Operators list live tokens by default; --all shows revoked and expired ones too."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    now = datetime(2026, 6, 1, tzinfo=UTC)
    live, revoked, expired = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    for jti, expires_at in ((live, None), (revoked, None), (expired, now)):
        await store.create_mcp_token_row(
            db_session,
            jti=jti,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=None,
            kind="cli",
            label=None,
            created_at=now,
            expires_at=expires_at,
        )
    await store.revoke_mcp_token(db_session, jti=revoked, now=now)

    default = await store.list_mcp_tokens(db_session, now=now, tenant_id=tenant_id)
    everything = await store.list_mcp_tokens(
        db_session, now=now, tenant_id=tenant_id, include_inactive=True
    )
    assert [row.jti for row in default] == [live], "only the live token is listed by default"
    assert {row.jti for row in everything} == {live, revoked, expired}, "--all lists all three"
    assert await store.list_mcp_tokens(db_session, now=now, kind="operator") == [], (
        "the kind filter excludes other kinds"
    )


async def test_add_issued_usd_accumulates_under_the_row_lock(db_session: AsyncSession) -> None:
    """The issuing ceiling counts every code an operator token created."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    jti = uuid.uuid4()
    await store.create_mcp_token_row(
        db_session,
        jti=jti,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=None,
        kind="operator",
        scopes={"promo:create"},
        label=None,
        created_at=datetime.now(tz=UTC),
        max_issued_usd=Decimal("100"),
    )

    locked = await store.lock_mcp_token(db_session, jti=jti)
    await store.add_issued_usd(db_session, jti=jti, amount_usd=Decimal("30"))
    await store.add_issued_usd(db_session, jti=jti, amount_usd=Decimal("12.50"))
    db_session.expire_all()
    row = await store.get_mcp_token(db_session, jti=jti)

    assert locked is not None and locked.issued_usd == 0, "the lock returns the current row"
    assert row is not None and row.issued_usd == Decimal("42.50"), "issued amounts add up"


async def test_agent_kind_row_requires_an_agent_id(db_session: AsyncSession) -> None:
    """Only agent keys name an agent; the schema refuses an agent row without one."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    with pytest.raises(IntegrityError):
        async with db_session.begin_nested():
            await store.create_mcp_token_row(
                db_session,
                jti=uuid.uuid4(),
                account_id=account_id,
                tenant_id=tenant_id,
                agent_id=None,
                label=None,
                created_at=datetime.now(tz=UTC),
            )


async def test_ephemeral_token_retention_preserves_grace_and_external_history(
    db_session: AsyncSession,
) -> None:
    from datetime import timedelta

    from daimon.core.admin_actions import BILLING_PANEL_TOKEN_LABEL
    from daimon.core.mcp_auth import (
        CHAT_TOKEN_LABEL_PREFIX,
        HELD_CHAT_TOKEN_LABEL_PREFIX,
        chat_token_label,
    )

    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    now = datetime.now(UTC)
    old = now - timedelta(days=2)
    ids: dict[str, uuid.UUID] = {}
    for name, kind, expiry in (
        ("chat", "agent", old),
        ("held_chat", "agent", old),
        ("revoked_chat", "agent", old),
        ("panel", "cli", old),
        ("grace", "agent", now - timedelta(hours=1)),
        ("live", "agent", now + timedelta(hours=1)),
        ("external", "agent", old),
        ("operator", "operator", old),
        ("cli", "cli", old),
    ):
        jti = ids[name] = uuid.uuid4()
        label = (
            BILLING_PANEL_TOKEN_LABEL
            if name == "panel"
            else "vault-chat:operator-label"
            if name == "external"
            else None
            if name in {"cli", "operator"}
            else chat_token_label(jti, held=name == "held_chat")
        )
        await store.create_mcp_token_row(
            db_session,
            jti=jti,
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=str(uuid.uuid4()) if kind == "agent" else None,
            kind=kind,
            label=label,
            created_at=old - timedelta(hours=1),
            expires_at=expiry,
        )
        if name == "revoked_chat":
            await store.revoke_mcp_token(db_session, jti=jti, now=old)
    assert (
        await store.prune_expired_ephemeral_tokens(
            db_session,
            expires_before=now - timedelta(days=1),
            chat_label_prefixes=(CHAT_TOKEN_LABEL_PREFIX, HELD_CHAT_TOKEN_LABEL_PREFIX),
            panel_label=BILLING_PANEL_TOKEN_LABEL,
        )
        == 4
    )
    for name, jti in ids.items():
        row = await store.get_mcp_token(db_session, jti=jti)
        assert (row is None) == (name in {"chat", "held_chat", "revoked_chat", "panel"})
    assert (
        await store.prune_expired_ephemeral_tokens(
            db_session,
            expires_before=now - timedelta(days=1),
            chat_label_prefixes=(CHAT_TOKEN_LABEL_PREFIX, HELD_CHAT_TOKEN_LABEL_PREFIX),
            panel_label=BILLING_PANEL_TOKEN_LABEL,
        )
        == 0
    )


async def test_revoke_successors_revokes_only_the_live_tokens_a_token_renewed_into(
    db_session: AsyncSession,
) -> None:
    """A repeated renewal revokes the earlier successor; other chains are untouched."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    now = datetime.now(tz=UTC)
    parent, other_parent = uuid.uuid4(), uuid.uuid4()
    ids = {
        name: uuid.uuid4() for name in ("parent", "child", "earlier_revoked", "other", "unrelated")
    }
    for name, renewed_from in (
        ("child", parent),
        ("earlier_revoked", parent),
        ("other", other_parent),
        ("unrelated", None),
    ):
        await store.create_mcp_token_row(
            db_session,
            jti=ids[name],
            account_id=account_id,
            tenant_id=tenant_id,
            agent_id=None,
            kind="operator",
            scopes={"token:renew"},
            label=None,
            created_at=now,
            renewed_from=renewed_from,
        )
    await store.revoke_mcp_token(db_session, jti=ids["earlier_revoked"], now=now)

    revoked = await store.revoke_successors(db_session, jti=parent, now=now)

    assert [row.jti for row in revoked] == [ids["child"]], "only the live successor is revoked"
    assert all(row.renewed_from == parent for row in revoked), "the chain link is on the row"
    other = await store.get_mcp_token(db_session, jti=ids["other"])
    assert other is not None and other.revoked_at is None, "another token's successor stays live"
    assert await store.revoke_successors(db_session, jti=parent, now=now) == [], "idempotent"
