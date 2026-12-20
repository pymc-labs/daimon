"""Integration tests for mcp_tokens store — real Postgres.

Covers the four store behaviors:
1. create_mcp_token_row inserts a row readable by get_mcp_token.
2. get_mcp_token returns an McpTokenRow (Pydantic, never ORM).
3. revoke_mcp_token flips revoked_at from None to the injected now.
4. revoke_mcp_token on an already-revoked or unknown jti returns None (no-op).
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from daimon.core._models import Account, McpToken, Tenant
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores import UnflushedReadState
from daimon.core.stores import mcp_tokens as store
from daimon.core.stores.domain import McpTokenRow
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy import func, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from ..conftest import wait_for_origin_lock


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
        ("personal", "cli", old),
    ):
        jti = ids[name] = uuid.uuid4()
        label = (
            BILLING_PANEL_TOKEN_LABEL
            if name == "panel"
            else "vault-chat:operator-label"
            if name == "external"
            else "company-data-read"
            if name == "personal"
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
            purpose="internal" if name == "personal" else None,
            created_at=old - (timedelta(days=30) if name == "personal" else timedelta(hours=1)),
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


async def _family_row(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    root: uuid.UUID | None,
    jti: uuid.UUID | None = None,
) -> uuid.UUID:
    jti = jti or uuid.uuid4()
    await store.create_mcp_token_row(
        session,
        jti=jti,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=None,
        kind="operator",
        scopes={"token:renew", "away:write"},
        label=None,
        created_at=datetime.now(tz=UTC),
        renewal_root=root,
    )
    return jti


async def _live(session: AsyncSession, *jtis: uuid.UUID) -> set[uuid.UUID]:
    rows = [await store.get_mcp_token(session, jti=jti) for jti in jtis]
    return {row.jti for row in rows if row is not None and row.revoked_at is None}


async def test_revoking_a_token_revokes_its_whole_renewal_family_from_any_member(
    db_session: AsyncSession,
) -> None:
    """Revoking the predecessor or the successor ends the family; another family stays."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    now = datetime.now(tz=UTC)
    for revoke_which in (0, 1):
        root = await _family_row(db_session, tenant_id=tenant_id, account_id=account_id, root=None)
        child = await _family_row(db_session, tenant_id=tenant_id, account_id=account_id, root=root)
        other = await _family_row(db_session, tenant_id=tenant_id, account_id=account_id, root=None)

        revoked = await store.revoke_mcp_token(db_session, jti=(root, child)[revoke_which], now=now)

        assert revoked is not None and revoked.jti == (root, child)[revoke_which], "the asked row"
        assert await _live(db_session, root, child, other) == {other}, "the family, not another"
        assert await store.revoke_mcp_token(db_session, jti=root, now=now) is None, "idempotent"


async def test_narrowing_a_token_narrows_its_whole_live_renewal_family(
    db_session: AsyncSession,
) -> None:
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    root = await _family_row(db_session, tenant_id=tenant_id, account_id=account_id, root=None)
    child = await _family_row(db_session, tenant_id=tenant_id, account_id=account_id, root=root)
    other = await _family_row(db_session, tenant_id=tenant_id, account_id=account_id, root=None)

    row = await store.update_mcp_token_scopes(db_session, jti=child, scopes={"away:write"})

    assert row is not None and row.jti == child
    for jti, expected in ((root, ("away:write",)), (child, ("away:write",))):
        got = await store.get_mcp_token(db_session, jti=jti)
        assert got is not None and got.scopes == expected, "both family members narrowed"
    other_row = await store.get_mcp_token(db_session, jti=other)
    assert other_row is not None and set(other_row.scopes) == {"token:renew", "away:write"}


async def test_a_renewal_revokes_every_other_live_token_of_the_family(
    db_session: AsyncSession,
) -> None:
    """From the root, the earlier successor and any child of it go; from a child, the root goes."""
    tenant_id, account_id = await _seed_tenant_and_account(db_session)
    now = datetime.now(tz=UTC)
    root = await _family_row(db_session, tenant_id=tenant_id, account_id=account_id, root=None)
    child = await _family_row(db_session, tenant_id=tenant_id, account_id=account_id, root=root)
    grandchild = await _family_row(
        db_session, tenant_id=tenant_id, account_id=account_id, root=root
    )
    other = await _family_row(db_session, tenant_id=tenant_id, account_id=account_id, root=None)

    revoked = await store.revoke_family_except(db_session, root=root, keep=root, now=now)
    assert {row.jti for row in revoked} == {child, grandchild}, "B and B's child both go"
    assert await _live(db_session, root, child, grandchild, other) == {root, other}

    revoked = await store.revoke_family_except(db_session, root=root, keep=child, now=now)
    assert {row.jti for row in revoked} == {root}, "renewing from B revokes A"
    assert await store.revoke_family_except(db_session, root=root, keep=child, now=now) == []


async def test_a_renewal_and_a_revoke_at_once_leave_no_live_token(
    db_committing_engine: AsyncEngine,
) -> None:
    """A revoke that waits on a renewal's family lock then sees the token it made."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        root = await _family_row(session, tenant_id=tenant.id, account_id=account.id, root=None)
    renewed = uuid.uuid4()

    async def revoke() -> None:
        async with sessions() as session, session.begin():
            await store.revoke_mcp_token(session, jti=root, now=datetime.now(tz=UTC))

    async with sessions() as renewing:
        await renewing.begin()
        assert await store.lock_mcp_token(renewing, jti=root) is not None
        await store.revoke_family_except(renewing, root=root, keep=root, now=datetime.now(tz=UTC))
        await _family_row(
            renewing, tenant_id=tenant.id, account_id=account.id, root=root, jti=renewed
        )
        waiting = asyncio.create_task(revoke())
        async with sessions() as probe:
            for _ in range(200):  # until the revoke waits on the renewal's lock
                stmt = text(
                    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
                )
                if await probe.scalar(stmt):
                    break
                await probe.rollback()
                await asyncio.sleep(0.01)
            else:
                pytest.fail("the revoke never waited for the renewal")
        await renewing.commit()
    await waiting

    async with sessions() as session:
        assert await _live(session, root, renewed) == set(), "the revoke reached the new token"


@pytest.mark.parametrize(
    ("offset_us", "expected"),
    [(-1, False), (0, True), (2591999999999, True), (2592000000000, False), (2592000000001, False)],
)
async def test_personal_registry_validity_is_half_open(
    db_session, monkeypatch, offset_us, expected
):
    from datetime import UTC, datetime, timedelta

    from daimon.testing.factories import make_account, make_tenant
    from sqlalchemy import literal

    tenant = await make_tenant(db_session, workspace_id="123")
    account = await make_account(db_session, tenant=tenant)
    jti = uuid.uuid4()
    await store.create_mcp_token_row(
        db_session,
        jti=jti,
        account_id=account.id,
        tenant_id=tenant.id,
        kind="cli",
        purpose="internal",
        label="company-data-read",
        agent_id=None,
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
        expires_at=datetime(2026, 1, 31, tzinfo=UTC),
    )
    now = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(microseconds=offset_us)
    monkeypatch.setattr(store.func, "clock_timestamp", lambda: literal(now))
    assert ((await store.read_personal_key(db_session, jti=jti)) is not None) is expected
    locked = await store.lock_personal_key(db_session, jti=jti)
    assert (locked is not None) is expected
    if locked is not None:
        assert locked[0].jti == jti and locked[1] == now


@pytest.mark.parametrize(
    ("read", "lock", "purpose", "label"),
    [
        (store.read_personal_key, store.lock_personal_key, "internal", "company-data-read"),
        (store.read_personal_cli_key, store.lock_personal_cli_key, None, None),
    ],
    ids=["dedicated", "ordinary"],
)
async def test_personal_registry_ignores_cached_rows_and_rejects_pending_writes(
    db_clean, db_committing_engine, read, lock, purpose, label
):
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    jti = uuid.uuid4()
    async with sessions.begin() as db:
        tenant_id, account_id = await _seed_tenant_and_account(db)
        now = await store.personal_key_time(db)
        await store.create_mcp_token_row(
            db,
            jti=jti,
            tenant_id=tenant_id,
            account_id=account_id,
            agent_id=None,
            kind="cli",
            purpose=purpose,
            label=label,
            created_at=now,
            expires_at=now + timedelta(days=30),
        )
    assert now.tzinfo == UTC and now.microsecond == 0, "the mint timestamp is a UTC second"
    async with sessions() as reader:
        cached = await reader.get(McpToken, jti)
        assert cached is not None and cached.revoked_at is None, "cache the originally live row"
        assert await read(reader, jti=jti) is not None, "the stored row starts live"
        async with sessions.begin() as writer:
            if purpose == "internal":
                assert await store.revoke_account_personal_key(
                    writer, tenant_id=tenant_id, account_id=account_id, jti=jti
                ), "the independent transaction must revoke the dedicated registration"
            else:
                assert await store.revoke_mcp_token(writer, jti=jti, now=now) is not None, (
                    "the independent transaction must revoke the ordinary registration"
                )
        assert cached.revoked_at is None, "the reader still has a stale ORM result"
        assert await read(reader, jti=jti) is None, "a fresh projection sees the revocation"
        assert await lock(reader, jti=jti) is None, "a locked projection sees the revocation"
        cached.label = "changed"
        with pytest.raises(UnflushedReadState, match="unflushed update on mcp_tokens"):
            await read(reader, jti=jti)
        await reader.rollback()
        reader.add(McpToken(jti=uuid.uuid4(), tenant_id=tenant_id, account_id=account_id))
        with pytest.raises(UnflushedReadState, match="unflushed insert on mcp_tokens"):
            await lock(reader, jti=jti)
    async with sessions() as db:
        kept = await store.get_mcp_token(db, jti=jti)
        assert kept is not None and kept.label == label and kept.revoked_at is not None, (
            "neither reader flushes the caller's pending writes"
        )


@pytest.mark.parametrize("commit", [True, False], ids=["commit-expiry", "rollback-expiry"])
async def test_personal_cli_registry_uses_the_locked_database_clock(
    db_clean, db_committing_engine: AsyncEngine, commit: bool
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    jti = uuid.uuid4()
    async with sessions.begin() as session:
        tenant_id, account_id = await _seed_tenant_and_account(session)
        now = await store.personal_key_time(session)
        await store.create_mcp_token_row(
            session,
            jti=jti,
            tenant_id=tenant_id,
            account_id=account_id,
            agent_id=None,
            kind="cli",
            label=None,
            created_at=now - timedelta(minutes=1),
            expires_at=now + timedelta(days=1),
        )
        original = await store.get_mcp_token(session, jti=jti)
    assert original is not None, "there must be a live row to lock"

    async with sessions() as writer, sessions() as reader:
        pid = select(func.pg_backend_pid())
        writer_pid = await writer.scalar(pid)
        reader_pid = await reader.scalar(pid)
        await writer.execute(update(McpToken).where(McpToken.jti == jti).values(expires_at=now))
        async with asyncio.TaskGroup() as tasks:
            reading = tasks.create_task(store.lock_personal_cli_key(reader, jti=jti))
            try:
                await wait_for_origin_lock(sessions, blocker=writer_pid, waiter=reader_pid)
                before_release = await writer.scalar(select(func.clock_timestamp()))
            finally:
                if commit:
                    await writer.commit()
                else:
                    await writer.rollback()

    locked = reading.result()
    if commit:
        assert locked is None, "the locked read must refuse the newly expired row"
    else:
        assert locked is not None, "rolling back leaves the original registration live"
        row, checked_at = locked
        assert row == original, "the rollback must expose the original row"
        assert before_release <= checked_at, "the database clocks the row after the lock clears"
