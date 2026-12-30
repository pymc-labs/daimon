from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Literal

import pytest
from daimon.core._models import (
    Account,
    ChannelConfig,
    PlatformPrincipal,
    PrincipalLink,
    Tenant,
    WebPerson,
    WorkspaceMemberSync,
)
from daimon.core.evals.eval_tenant import EVAL_TENANT_ID
from daimon.core.stores import identity, workspace_members
from daimon.core.stores.domain import (
    AccountRow,
    PersonalKeyOwnerFailure,
    PlatformPrincipalRow,
    TenantRow,
)
from daimon.core.stores.identity import (
    create_platform_principal,
    delete_for_principal,
    delete_principal_links_for_principal,
    find_platform_principal,
    get_discord_principal_for_account,
    get_or_create_cli_principal,
    get_or_create_platform_principal,
    get_slack_principal_for_account,
    get_teams_principal_for_account,
    list_cli_principals_for_account,
    list_platform_principals_for_account,
    list_platform_principals_for_user,
    list_principals_by_external_ids,
    mark_principal_foreign,
)
from daimon.testing.factories import (
    link_principals,
    make_account,
    make_cli_principal,
    make_platform_principal,
    make_tenant,
    make_usage_event,
    make_web_person,
)
from sqlalchemy import delete, func, select, text, update
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


async def test_get_or_create_cli_principal_creates_new_account_when_unseen(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    principal = await get_or_create_cli_principal(db_session, tenant_id=tenant.id, os_user="alice")
    assert principal.os_user == "alice"
    assert principal.tenant_id == tenant.id
    assert principal.account_id is not None, "first-seen must mint an account"

    # Second call returns the same principal, same account.
    again = await get_or_create_cli_principal(db_session, tenant_id=tenant.id, os_user="alice")
    assert again.id == principal.id
    assert again.account_id == principal.account_id


async def test_get_or_create_platform_principal_creates_new_account_when_unseen(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    p = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="12345"
    )
    assert p.platform == "discord"
    assert p.external_id == "12345"
    assert p.tenant_id == tenant.id

    again = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="12345"
    )
    assert again.id == p.id


async def test_a_chat_users_principals_are_listed_last_used_first(
    db_session: AsyncSession,
) -> None:
    used, idle = await make_tenant(db_session), await make_tenant(db_session)
    slack = await make_tenant(db_session, platform="slack")
    for tenant, user in ((used, "1"), (idle, "1"), (idle, "2"), (slack, "1")):
        await make_platform_principal(
            db_session, platform=tenant.platform, external_id=user, tenant=tenant
        )
    await db_session.execute(
        update(PlatformPrincipal).values(created_at=datetime(2026, 1, 1, tzinfo=UTC))
    )
    await make_usage_event(db_session, tenant=used, platform_user_id="1")
    listed = await list_platform_principals_for_user(
        db_session, platform="discord", external_id="1"
    )
    assert [p.tenant_id for p in listed] == [used.id, idle.id]


async def test_cli_principal_tenant_isolation(
    db_session: AsyncSession,
) -> None:
    t1 = await make_tenant(db_session)
    t2 = await make_tenant(db_session)
    p1 = await get_or_create_cli_principal(db_session, tenant_id=t1.id, os_user="alice")
    p2 = await get_or_create_cli_principal(db_session, tenant_id=t2.id, os_user="alice")
    assert p1.id != p2.id, "same os_user in different tenants must yield distinct principals"
    assert p1.account_id != p2.account_id


async def test_platform_principal_does_not_swallow_foreign_key_errors(
    db_session: AsyncSession,
) -> None:
    with pytest.raises(IntegrityError) as error:
        await get_or_create_platform_principal(
            db_session, tenant_id=uuid.uuid4(), platform="discord", external_id="missing-tenant"
        )
    assert getattr(error.value.orig, "sqlstate", None) == "23503"
    # The failed enrollment rolls back only its savepoint.
    assert await db_session.scalar(select(1)) == 1


async def test_platform_principal_tenant_isolation(
    db_session: AsyncSession,
) -> None:
    t1 = await make_tenant(db_session)
    t2 = await make_tenant(db_session)
    p1 = await get_or_create_platform_principal(
        db_session, tenant_id=t1.id, platform="discord", external_id="99"
    )
    p2 = await get_or_create_platform_principal(
        db_session, tenant_id=t2.id, platform="discord", external_id="99"
    )
    assert p1.id != p2.id, "different tenants must yield distinct principals"
    assert p1.account_id != p2.account_id


async def test_get_or_create_platform_principal_different_external_id_yields_distinct_principal(
    db_session: AsyncSession,
) -> None:
    """Different external_ids within the same tenant must yield distinct principals."""
    tenant = await make_tenant(db_session)
    p1 = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="user-a"
    )
    p2 = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="user-b"
    )
    assert p1.id != p2.id, (
        "distinct external_ids in the same tenant must produce distinct principals"
    )
    assert p1.account_id != p2.account_id, (
        "each new external_id must mint its own account — no account sharing"
    )
    # Idempotency: re-fetching each returns the same row.
    p1_again = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="user-a"
    )
    assert p1_again.id == p1.id, (
        "idempotent: same (tenant, platform, external_id) returns same principal"
    )
    assert p1_again.account_id == p1.account_id, (
        "idempotent: account_id must not change on repeat call"
    )


# ---------------------------------------------------------------------------
# delete_for_principal — idempotent DELETE-by-id, never raises on rowcount=0
# ---------------------------------------------------------------------------


async def test_delete_for_principal_returns_rowcount_when_cli_principal_exists(
    db_session: AsyncSession,
) -> None:
    cli = await make_cli_principal(db_session, os_user="alice")
    rowcount = await delete_for_principal(db_session, principal_id=cli.id, kind="cli")
    assert rowcount == 1, "deleting an existing cli principal returns rowcount=1"
    again = await list_cli_principals_for_account(db_session, account_id=cli.account_id)
    assert again == [], "principal row must be gone"


async def test_delete_for_principal_returns_rowcount_when_platform_principal_exists(
    db_session: AsyncSession,
) -> None:
    plat = await make_platform_principal(db_session, platform="discord", external_id="x")
    rowcount = await delete_for_principal(db_session, principal_id=plat.id, kind="platform")
    assert rowcount == 1, "deleting an existing platform principal returns rowcount=1"


async def test_delete_for_principal_returns_zero_when_id_missing_does_not_raise(
    db_session: AsyncSession,
) -> None:
    rowcount = await delete_for_principal(db_session, principal_id=uuid.uuid4(), kind="cli")
    assert rowcount == 0, "missing id must return 0, not raise (idempotency contract)"


# ---------------------------------------------------------------------------
# delete_principal_links_for_principal — bulk delete by side, no raise on 0
# ---------------------------------------------------------------------------


async def test_delete_principal_links_for_principal_deletes_both_directions_for_cli(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    cli = await make_cli_principal(db_session, os_user="op", tenant=tenant)
    plat = await make_platform_principal(
        db_session, platform="discord", external_id="x", tenant=tenant
    )
    await link_principals(db_session, cli=cli, platform=plat)

    rowcount = await delete_principal_links_for_principal(
        db_session, principal_id=cli.id, kind="cli"
    )
    assert rowcount == 1, "link from cli side must be deleted"
    remaining = (
        await db_session.execute(
            select(func.count())
            .select_from(PrincipalLink)
            .where(PrincipalLink.cli_principal_id == cli.id)
        )
    ).scalar_one()
    assert remaining == 0


async def test_delete_principal_links_for_principal_deletes_for_platform(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    cli = await make_cli_principal(db_session, os_user="op", tenant=tenant)
    plat = await make_platform_principal(
        db_session, platform="discord", external_id="x", tenant=tenant
    )
    await link_principals(db_session, cli=cli, platform=plat)

    rowcount = await delete_principal_links_for_principal(
        db_session, principal_id=plat.id, kind="platform"
    )
    assert rowcount == 1, "link from platform side must be deleted"


async def test_delete_principal_links_for_principal_returns_zero_when_no_links(
    db_session: AsyncSession,
) -> None:
    rowcount = await delete_principal_links_for_principal(
        db_session, principal_id=uuid.uuid4(), kind="cli"
    )
    assert rowcount == 0, "no links must return 0, not raise"


# ---------------------------------------------------------------------------
# list_*_principals_for_account — Pydantic row enumeration
# ---------------------------------------------------------------------------


async def test_list_cli_principals_for_account_returns_all_cli_rows_for_account(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    cli_a = await make_cli_principal(db_session, os_user="a", tenant=tenant, account=account)
    cli_b = await make_cli_principal(db_session, os_user="b", tenant=tenant, account=account)
    # An unrelated principal in a different account should not be returned.
    await make_cli_principal(db_session, os_user="other", tenant=tenant)

    rows = await list_cli_principals_for_account(db_session, account_id=account.id)
    ids = {r.id for r in rows}
    assert ids == {cli_a.id, cli_b.id}, "list must return all cli principals for the account"


async def test_list_platform_principals_for_account_returns_all_platform_rows_for_account(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    p1 = await make_platform_principal(
        db_session, platform="discord", external_id="1", tenant=tenant, account=account
    )
    p2 = await make_platform_principal(
        db_session, platform="discord", external_id="2", tenant=tenant, account=account
    )
    await make_platform_principal(
        db_session, platform="discord", external_id="other", tenant=tenant
    )

    rows = await list_platform_principals_for_account(db_session, account_id=account.id)
    ids = {r.id for r in rows}
    assert ids == {p1.id, p2.id}, "list must return all platform principals for the account"


async def test_list_cli_principals_for_account_returns_empty_list_when_no_principals(
    db_session: AsyncSession,
) -> None:
    account = await make_account(db_session)
    rows = await list_cli_principals_for_account(db_session, account_id=account.id)
    assert rows == [], "account with no cli principals returns []"


async def test_list_platform_principals_for_account_returns_empty_list_when_no_principals(
    db_session: AsyncSession,
) -> None:
    account = await make_account(db_session)
    rows = await list_platform_principals_for_account(db_session, account_id=account.id)
    assert rows == [], "account with no platform principals returns []"


# ---------------------------------------------------------------------------
# get_discord_principal_for_account — helper
# ---------------------------------------------------------------------------


async def test_get_discord_principal_for_account_returns_external_id(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="1234567890",
        tenant=tenant,
        account=account,
    )

    result = await get_discord_principal_for_account(db_session, account_id=account.id)

    assert result == "1234567890", "helper should return the discord external_id for the account"


async def test_get_discord_principal_for_account_returns_none_when_no_principal(
    db_session: AsyncSession,
) -> None:
    account = await make_account(db_session)

    result = await get_discord_principal_for_account(db_session, account_id=account.id)

    assert result is None, "account with no platform principal returns None, not raise"


async def test_get_discord_principal_for_account_ignores_non_discord_principals(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    # Seed a non-discord platform principal — the WHERE filter must reject it.
    await make_platform_principal(
        db_session,
        platform="cli",
        external_id="cli-user-1",
        tenant=tenant,
        account=account,
    )

    result = await get_discord_principal_for_account(db_session, account_id=account.id)

    assert result is None, "filter is platform='discord', not 'any non-null platform'"


# ---------------------------------------------------------------------------
# find_platform_principal — read-only lookup; returns None on miss, never creates
# ---------------------------------------------------------------------------


async def test_find_platform_principal_returns_principal_when_one_exists(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    seeded = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="42"
    )
    result = await find_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="42"
    )
    assert result is not None, "existing principal must be found"
    assert result.id == seeded.id, "find must return the same principal row"
    assert result.account_id == seeded.account_id, "account_id must round-trip"


async def test_find_platform_principal_returns_none_when_no_principal_exists(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    result = await find_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="999"
    )
    assert result is None, "miss must return None, not raise"


async def test_find_platform_principal_does_not_create_row_when_miss(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    count_stmt = select(func.count()).select_from(PlatformPrincipal)
    before = (await db_session.execute(count_stmt)).scalar_one()

    result = await find_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="never-seen"
    )
    after = (await db_session.execute(count_stmt)).scalar_one()

    assert result is None, "miss must return None"
    assert before == after, (
        "find_platform_principal must NOT insert a row on miss "
        "(this is the whole reason it exists vs get_or_create)"
    )


async def test_find_platform_principal_does_not_return_principal_from_other_tenant(
    db_session: AsyncSession,
) -> None:
    tenant_a = await make_tenant(db_session)
    tenant_b = await make_tenant(db_session)
    await get_or_create_platform_principal(
        db_session, tenant_id=tenant_a.id, platform="discord", external_id="shared-id"
    )

    result = await find_platform_principal(
        db_session, tenant_id=tenant_b.id, platform="discord", external_id="shared-id"
    )
    assert result is None, "cross-tenant lookup must return None — tenant_id is in the WHERE clause"


async def test_find_platform_principal_matches_external_id_exactly(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="123456"
    )

    result = await find_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="123456 "
    )
    assert result is None, "external_id matching is exact string equality, no normalization"


# ---------------------------------------------------------------------------
# Migration 0013 — active_agent_name + propagation mode columns
# ---------------------------------------------------------------------------


async def test_migration_0013_adds_active_agent_name_column(
    db_session: AsyncSession,
) -> None:
    # If the column is missing, asyncpg raises UndefinedColumnError wrapped as
    # ProgrammingError — letting the assertion fail is the point.
    await db_session.execute(text("SELECT active_agent_name FROM platform_principals LIMIT 0"))


async def test_migration_0013_adds_mode_columns_with_default(
    db_session: AsyncSession,
) -> None:
    """channel_config.mode has server_default='agent'; ORM insert must see it."""
    tenant = await make_tenant(db_session)
    cfg = ChannelConfig(tenant_id=tenant.id, channel_id="c1")
    db_session.add(cfg)
    await db_session.flush()

    row = (
        await db_session.execute(
            text("SELECT mode FROM channel_config WHERE tenant_id=:tid AND channel_id='c1'"),
            {"tid": tenant.id},
        )
    ).scalar_one()
    assert row == "agent", "server_default must populate mode='agent' on insert"


async def test_migration_0013_mode_check_constraint_rejects_invalid_value(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    with pytest.raises(IntegrityError):
        await db_session.execute(
            text(
                "INSERT INTO channel_config "
                "(tenant_id, channel_id, mode) "
                "VALUES (:tid, 'c1', 'garbage')"
            ),
            {"tid": tenant.id},
        )
        await db_session.flush()


# ---------------------------------------------------------------------------
# Slack principal round-trip
# ---------------------------------------------------------------------------


async def test_get_or_create_platform_principal_slack_round_trips(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="slack", workspace_id="T123")
    p = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="slack", external_id="T123"
    )
    assert p.platform == "slack", (
        "PlatformPrincipalRow.platform must validate 'slack' — "
        "this is the runtime model_validate gate"
    )
    assert p.external_id == "T123", "external_id must round-trip (same team_id as workspace_id)"
    assert p.tenant_id == tenant.id, "tenant_id must round-trip"

    # Idempotency: second call returns the same row.
    again = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="slack", external_id="T123"
    )
    assert again.id == p.id, (
        "get_or_create must be idempotent — same (tenant, platform, external_id) returns same row"
    )


# ---------------------------------------------------------------------------
# get_slack_principal_for_account — audit-display resolver helper
# ---------------------------------------------------------------------------


async def test_get_slack_principal_for_account_returns_external_id_when_slack_principal_exists(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="slack", workspace_id="T456")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="slack",
        external_id="U07ABC123",
        tenant=tenant,
        account=account,
    )

    result = await get_slack_principal_for_account(db_session, account_id=account.id)

    assert result == "U07ABC123", (
        "helper should return the Slack external_id for the account on a hit"
    )


async def test_get_slack_principal_for_account_returns_none_when_no_slack_principal(
    db_session: AsyncSession,
) -> None:
    account = await make_account(db_session)

    result = await get_slack_principal_for_account(db_session, account_id=account.id)

    assert result is None, (
        "account with no Slack platform principal must return None — resolver falls back to 'account {first8}'"
    )


async def test_get_slack_principal_for_account_ignores_non_slack_principals(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    # Seed a discord principal — the WHERE filter must reject it.
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="discord-user-1",
        tenant=tenant,
        account=account,
    )

    result = await get_slack_principal_for_account(db_session, account_id=account.id)

    assert result is None, (
        "filter is platform='slack'; a discord principal for the same account must not be returned"
    )


async def test_get_teams_principal_for_account_returns_only_the_teams_external_id(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="slack", external_id="U07ABC123", tenant=tenant, account=account
    )
    assert await get_teams_principal_for_account(db_session, account_id=account.id) is None, (
        "a Slack principal for the same account is not its Teams id"
    )
    entra_id = str(uuid.UUID(int=7))
    await make_platform_principal(
        db_session, platform="teams", external_id=entra_id, tenant=tenant, account=account
    )

    result = await get_teams_principal_for_account(db_session, account_id=account.id)

    assert result == entra_id, "the helper returns the account's Entra object id"


async def test_list_principals_by_external_ids_is_scoped_to_the_tenant(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    other = await make_tenant(db_session, workspace_id="other")
    mine = await make_platform_principal(
        db_session, platform="discord", external_id="u1", tenant=tenant
    )
    await make_platform_principal(db_session, platform="discord", external_id="u2", tenant=tenant)
    await make_platform_principal(db_session, platform="discord", external_id="u1", tenant=other)

    found = await list_principals_by_external_ids(
        db_session, tenant_id=tenant.id, external_ids=["u1", "missing"]
    )

    assert [p.id for p in found] == [mine.id], "only this tenant's matching principal"
    assert (
        await list_principals_by_external_ids(db_session, tenant_id=tenant.id, external_ids=[])
        == []
    ), "nothing asked, nothing read"


@pytest.fixture
def identity_sessions(
    db_clean: None, db_committing_engine: AsyncEngine
) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(db_committing_engine, expire_on_commit=False)


_SYNCED_AT = datetime(2026, 12, 13, tzinfo=UTC)


async def _make_current_member(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID | None = None,
    external_id: str = "27",
) -> tuple[TenantRow, AccountRow, PlatformPrincipalRow]:
    tenant = await make_tenant(session, workspace_id="219", id=tenant_id)
    account = await make_account(session, tenant=tenant)
    principal = await create_platform_principal(
        session,
        account_id=account.id,
        tenant_id=tenant.id,
        platform="discord",
        external_id=external_id,
    )
    await workspace_members.replace_members(
        session,
        tenant_id=tenant.id,
        members={external_id: False},
        workspace_name="Example workspace",
        now=_SYNCED_AT,
    )
    return tenant, account, principal


async def test_personal_identity_does_not_require_a_web_profile(
    identity_sessions: async_sessionmaker[AsyncSession],
) -> None:
    async with identity_sessions.begin() as writer:
        tenant, account, principal = await _make_current_member(writer)
    async with identity_sessions() as reader:
        found = await identity.personal_identity(reader, tenant_id=tenant.id, account_id=account.id)
        assert found == identity.PersonalIdentity(
            tenant_id=tenant.id,
            account_id=account.id,
            principal_id=principal.id,
            platform="discord",
            workspace_id="219",
            platform_user_id="27",
        ), "the current platform identity does not depend on a web profile"


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("no_principal", "link"),
        ("two_principals", "link"),
        ("foreign", "membership"),
        ("wrong_tenant", "link"),
        ("malformed_user_id", "link"),
        ("evaluation", "membership"),
        ("retired", "membership"),
        ("suspended", "suspended"),
        ("active_visitor", "membership"),
        ("suspended_visitor", "suspended"),
        ("repeated_visitor", "membership"),
    ],
)
async def test_personal_identity_requires_the_exact_current_principal(
    identity_sessions: async_sessionmaker[AsyncSession],
    case: str,
    reason: PersonalKeyOwnerFailure,
) -> None:
    async with identity_sessions.begin() as writer:
        tenant, account, principal = await _make_current_member(
            writer,
            tenant_id=EVAL_TENANT_ID if case == "evaluation" else None,
            external_id="027" if case == "malformed_user_id" else "27",
        )
        if case in {"two_principals", "repeated_visitor"}:
            await create_platform_principal(
                writer,
                account_id=account.id,
                tenant_id=tenant.id,
                platform="discord",
                external_id="28",
            )
        if case in {"suspended", "active_visitor", "suspended_visitor", "repeated_visitor"}:
            person = await make_web_person(writer, tenant=tenant, account=account)
            kind = "member" if case == "suspended" else "visitor"
            status = "suspended" if case in {"suspended", "suspended_visitor"} else "active"
            await writer.execute(
                update(WebPerson).where(WebPerson.id == person.id).values(kind=kind, status=status)
            )
        if case == "no_principal":
            await delete_for_principal(writer, principal_id=principal.id, kind="platform")
        if case == "foreign":
            await mark_principal_foreign(
                writer, principal_id=principal.id, home_id="other-workspace"
            )
        if case == "wrong_tenant":
            other = await make_tenant(writer, workspace_id="220")
            await writer.execute(
                update(Account).where(Account.id == account.id).values(tenant_id=other.id)
            )
        if case == "retired":
            await writer.execute(
                update(Tenant).where(Tenant.id == tenant.id).values(retired_at=_SYNCED_AT)
            )

    async with identity_sessions() as reader:
        assert (
            await identity.personal_identity(reader, tenant_id=tenant.id, account_id=account.id)
            == reason
        ), f"{case} must return its specified refusal"


@pytest.mark.parametrize("removed", ["marker", "member"])
async def test_personal_identity_requires_a_completed_member_sync(
    identity_sessions: async_sessionmaker[AsyncSession],
    removed: Literal["marker", "member"],
) -> None:
    async with identity_sessions.begin() as writer:
        tenant, account, _ = await _make_current_member(writer)
        if removed == "marker":
            await writer.execute(
                delete(WorkspaceMemberSync).where(WorkspaceMemberSync.tenant_id == tenant.id)
            )
        else:
            await workspace_members.delete_member(
                writer, tenant_id=tenant.id, platform_user_id="27", now=datetime.now(UTC)
            )
    async with identity_sessions() as reader:
        assert (
            await identity.personal_identity(reader, tenant_id=tenant.id, account_id=account.id)
            == "membership"
        ), f"missing {removed} must refuse membership"


async def test_personal_identity_never_adopts_a_replacement_principal(
    identity_sessions: async_sessionmaker[AsyncSession],
) -> None:
    async with identity_sessions.begin() as writer:
        tenant, account, principal = await _make_current_member(writer)
    async with identity_sessions.begin() as reader:
        expected = await identity.personal_identity(
            reader, tenant_id=tenant.id, account_id=account.id
        )
        assert isinstance(expected, identity.PersonalIdentity), "the original identity is current"
        assert expected.principal_id == principal.id, "discovery must keep the original principal"
        async with identity_sessions.begin() as writer:
            await delete_for_principal(writer, principal_id=principal.id, kind="platform")
            replacement = await create_platform_principal(
                writer,
                account_id=account.id,
                tenant_id=tenant.id,
                platform="discord",
                external_id="27",
            )
        assert replacement.id != principal.id, "the replacement must have a different principal ID"
        assert await identity.lock_personal_identity(reader, expected=expected) == "link", (
            "the lock must refuse a replaced principal even when the external ID matches"
        )


async def test_personal_identity_lock_prevents_a_new_attachment(
    identity_sessions: async_sessionmaker[AsyncSession],
    record_property: Callable[[str, object], None],
) -> None:
    async with identity_sessions.begin() as writer:
        tenant, account, _ = await _make_current_member(writer)
    async with identity_sessions() as reader:
        expected = await identity.personal_identity(
            reader, tenant_id=tenant.id, account_id=account.id
        )
    assert isinstance(expected, identity.PersonalIdentity), (
        "discovery must find the seeded identity"
    )

    locked = asyncio.Event()
    release = asyncio.Event()
    holder_pid = None

    async def hold_identity() -> None:
        nonlocal holder_pid
        try:
            async with identity_sessions.begin() as session:
                holder_pid = await session.scalar(text("SELECT pg_backend_pid()"))
                assert (
                    await identity.lock_personal_identity(session, expected=expected) == expected
                ), "locking must return the original identity"
                locked.set()
                await release.wait()
        finally:
            locked.set()

    async with identity_sessions() as probe:
        holder = asyncio.create_task(hold_identity())
        try:
            await locked.wait()
            if holder.done():
                await holder
            probe_pid = await probe.scalar(text("SELECT pg_backend_pid()"))
            assert holder_pid is not None and probe_pid is not None and holder_pid != probe_pid, (
                "the lock and the probe must use independent database backends"
            )
            record_property("lock_backend_pid", holder_pid)
            record_property("probe_backend_pid", probe_pid)
            with pytest.raises(DBAPIError) as error:
                await probe.execute(
                    text("SELECT id FROM accounts WHERE id = :account_id FOR KEY SHARE NOWAIT"),
                    {"account_id": account.id},
                )
            assert getattr(error.value.orig, "sqlstate", None) == "55P03", (
                "the account lock must block the foreign-key lock immediately"
            )
            await probe.rollback()
        finally:
            release.set()
            await holder

        async with probe.begin():
            await create_platform_principal(
                probe,
                account_id=account.id,
                tenant_id=tenant.id,
                platform="discord",
                external_id="28",
            )
    async with identity_sessions() as reader:
        assert (
            await identity.personal_identity(reader, tenant_id=tenant.id, account_id=account.id)
            == "link"
        ), "fresh discovery must refuse the two attached principals"
