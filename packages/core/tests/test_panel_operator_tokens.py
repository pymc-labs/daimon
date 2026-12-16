"""Panel operator tokens: tenant scopes only, and revoke stays inside the tenant."""

import datetime as dt
import uuid

import pytest
from daimon.core.authz import Subject
from daimon.core.mcp_auth import mint_agent_mcp_token, mint_operator_mcp_token, token_jti
from daimon.core.operator_tokens import OperatorTokenError
from daimon.core.panel_operator_tokens import (
    PANEL_SCOPES,
    OperatorTokenNotAllowed,
    list_panel_operator_tokens,
    mint_panel_operator_token,
    panel_admin,
    revoke_panel_operator_token,
)
from daimon.core.stores.accounts import get_account_with_tenant, set_role
from daimon.core.stores.domain import Role
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession

NOW = dt.datetime(2026, 9, 1, tzinfo=dt.UTC)
ADMIN = panel_admin("U1")


async def _mint(
    session: AsyncSession, tenant_id: uuid.UUID, scopes: list[str], *, recorded_admin: bool = True
):
    if recorded_admin:
        from daimon.core.stores.identity import get_or_create_platform_principal

        principal = await get_or_create_platform_principal(
            session, tenant_id=tenant_id, platform="slack", external_id="U1"
        )
        await set_role(session, principal.account_id, Role.ADMIN)
    return await mint_panel_operator_token(
        session,
        subject=ADMIN,
        tenant_id=tenant_id,
        platform="slack",
        platform_user_id="U1",
        scopes=scopes,
        label=" ci ",
        secret=b"s" * 48,
        now=NOW,
    )


def test_the_panel_never_offers_the_deployment_scope() -> None:
    assert PANEL_SCOPES == (
        "tenant:read",
        "channels:write",
        "agents:archive",
        "promo:redeem",
        "issues:read",
        "artifacts:data",
        "away:write",
        "token:renew",
    )


async def test_mint_requires_recorded_platform_authority_and_refuses_promo_create(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    with pytest.raises(OperatorTokenError, match="can.t be granted from here"):
        await _mint(db_session, tenant.id, ["tenant:read", "promo:create"], recorded_admin=False)
    with pytest.raises(OperatorTokenError, match="Send Daimon a message"):
        await _mint(db_session, tenant.id, ["tenant:read"], recorded_admin=False)
    assert await list_panel_operator_tokens(db_session, tenant_id=tenant.id, now=NOW) == []
    from daimon.core.stores.identity import get_or_create_platform_principal

    principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="slack", external_id="U1"
    )
    before = await get_account_with_tenant(db_session, account_id=principal.account_id)
    assert before is not None and before.role is Role.USER
    minted = await _mint(db_session, tenant.id, ["tenant:read"])
    (row,) = await list_panel_operator_tokens(db_session, tenant_id=tenant.id, now=NOW)
    identity = await get_account_with_tenant(db_session, account_id=row.account_id)
    assert row.jti == minted.jti and row.label == "ci" and row.scopes == ("tenant:read",)
    assert identity is not None and identity.role is Role.ADMIN
    assert minted.expires_at == NOW + dt.timedelta(days=30)


async def test_revoke_touches_only_this_tenants_operator_tokens(db_session: AsyncSession) -> None:
    tenant, other = await make_tenant(db_session), await make_tenant(db_session)
    minted = await _mint(db_session, tenant.id, ["tenant:read"])
    account = await make_account(db_session, tenant=tenant)
    agent_jti = token_jti(
        await mint_agent_mcp_token(
            db_session,
            account_id=account.id,
            tenant_id=tenant.id,
            agent_id=uuid.uuid4(),
            label="a",
            secret=b"s" * 48,
            now=NOW,
        )
    )
    assert not await revoke_panel_operator_token(
        db_session, subject=ADMIN, tenant_id=other.id, jti=minted.jti, now=NOW
    ), "another tenant's admin cannot revoke it"
    assert not await revoke_panel_operator_token(
        db_session, subject=ADMIN, tenant_id=tenant.id, jti=agent_jti, now=NOW
    ), "a coding-tool key is not revoked from here"
    assert await revoke_panel_operator_token(
        db_session, subject=ADMIN, tenant_id=tenant.id, jti=minted.jti, now=NOW
    )
    assert await list_panel_operator_tokens(db_session, tenant_id=tenant.id, now=NOW) == []


async def test_the_panel_neither_lists_nor_revokes_a_deployment_scoped_token(
    db_session: AsyncSession,
) -> None:
    """A CLI-minted `promo:create` token acts for the deployment, not the tenant."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    cli_jti = token_jti(
        await mint_operator_mcp_token(
            db_session,
            account_id=account.id,
            tenant_id=tenant.id,
            scopes=frozenset({"promo:create"}),
            label="issuer",
            secret=b"s" * 48,
            now=NOW,
            ttl_days=30,
        )
    )
    minted = await _mint(db_session, tenant.id, ["tenant:read"])

    listed = await list_panel_operator_tokens(db_session, tenant_id=tenant.id, now=NOW)
    assert [row.jti for row in listed] == [minted.jti], "only tenant-scoped tokens are listed"
    assert not await revoke_panel_operator_token(
        db_session, subject=ADMIN, tenant_id=tenant.id, jti=cli_jti, now=NOW
    ), "the deployment's token is revoked only with the CLI"
    row = await get_mcp_token(db_session, jti=cli_jti)
    assert row is not None and row.revoked_at is None, "it keeps working"


async def test_a_member_cannot_mint_or_revoke(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    minted = await _mint(db_session, tenant.id, ["tenant:read"])
    member = Subject(is_admin=False, platform_user_id="U2")
    with pytest.raises(OperatorTokenNotAllowed):
        await mint_panel_operator_token(
            db_session,
            subject=member,
            tenant_id=tenant.id,
            platform="slack",
            platform_user_id="U2",
            scopes=["tenant:read"],
            label=None,
            secret=b"s" * 48,
            now=NOW,
        )
    with pytest.raises(OperatorTokenNotAllowed):
        await revoke_panel_operator_token(
            db_session, subject=member, tenant_id=tenant.id, jti=minted.jti, now=NOW
        )
    keyed = Subject(is_admin=True, platform_user_id="U1", via_agent_key=True)
    with pytest.raises(OperatorTokenNotAllowed):
        await revoke_panel_operator_token(
            db_session, subject=keyed, tenant_id=tenant.id, jti=minted.jti, now=NOW
        )
