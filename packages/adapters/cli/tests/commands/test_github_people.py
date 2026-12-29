"""The operator's GitHub person target and listing use the shared store."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from daimon.adapters.cli.commands.github import _pair_target, _pairing_line
from daimon.core.stores import github_person_identity
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
    mark_principal_foreign,
)
from sqlalchemy.ext.asyncio import AsyncSession


async def test_cli_pair_list_and_unpair_show_a_number_without_a_missing_name(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    person = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        tenant=tenant,
        account=person,
        platform="discord",
        external_id="member",
    )
    target = await _pair_target(
        db_session,
        tenant_id=tenant.id,
        account_id=None,
        platform="discord",
        user_id="member",
    )
    assert target == person.id
    await github_person_identity.pair(
        db_session,
        tenant_id=tenant.id,
        account_id=target,
        platform="discord",
        platform_user_id="member",
        github_user_id=801,
        login="member-gh",
        made_by=admin.id,
    )
    rows = await github_person_identity.list_pairings(db_session, tenant_id=tenant.id)
    assert len(rows) == 1 and "@member-gh (801)" in _pairing_line(rows[0])
    assert _pairing_line(
        github_person_identity.Pairing(
            person.id, "discord", "member", 801, None, admin.id, datetime.now(UTC)
        )
    ).endswith(" (801)")
    assert await github_person_identity.unpair_person(
        db_session,
        tenant_id=tenant.id,
        account_id=target,
        platform="discord",
        platform_user_id="member",
    )
    assert await github_person_identity.list_pairings(db_session, tenant_id=tenant.id) == []


async def test_cli_refuses_wrong_platform_and_foreign_person(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        tenant=tenant,
        account=person,
        platform="discord",
        external_id="member",
    )
    with pytest.raises(ValueError, match="chat platform"):
        await _pair_target(
            db_session,
            tenant_id=tenant.id,
            account_id=None,
            platform="Discord",
            user_id="member",
        )
    await mark_principal_foreign(db_session, account_id=person.id)
    with pytest.raises(ValueError, match="another organisation"):
        await _pair_target(
            db_session,
            tenant_id=tenant.id,
            account_id=person.id,
            platform=None,
            user_id=None,
        )


async def test_cli_duplicate_pairing_refusal_names_the_resolution(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    await github_person_identity.pair(
        db_session,
        tenant_id=tenant.id,
        account_id=admin.id,
        platform="discord",
        platform_user_id="admin",
        github_user_id=802,
        login="admin-gh",
        made_by=admin.id,
    )
    with pytest.raises(github_person_identity.GitHubNumberHeld) as error:
        await github_person_identity.pair(
            db_session,
            tenant_id=tenant.id,
            account_id=other.id,
            platform="discord",
            platform_user_id="other",
            github_user_id=802,
            login="admin-gh",
            made_by=admin.id,
        )
    assert str(error.value) == (
        "This GitHub account is already held by another person here. "
        "List GitHub pairings or ask them to unlink it first."
    )
