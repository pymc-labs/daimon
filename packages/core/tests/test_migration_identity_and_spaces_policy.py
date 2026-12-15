"""The identity and policy revision tables come and go with their migration, and the copy
of the GitHub links carries every tenant's links, runs again harmlessly and undoes cleanly."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import AccountGitHubLink, GitHubUserLink
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncSession

TABLES = {"account_external_ids", "pending_identity_links", "access_policy_revisions"}


def _run(slug: str, step: str) -> Callable[[Connection], None]:
    migration = load_migration(slug)

    def inner(sync: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            getattr(migration, step)()

    return inner


async def _tables(session: AsyncSession) -> set[str]:
    rows = await session.execute(
        text(
            "SELECT table_name FROM information_schema.tables"
            " WHERE table_schema = current_schema() AND table_name = ANY(:names)"
        ),
        {"names": sorted(TABLES)},
    )
    return set(rows.scalars())


@pytest.mark.fresh_schema
async def test_the_tables_round_trip(db_session: AsyncSession) -> None:
    connection = await db_session.connection()
    assert await _tables(db_session) == TABLES, "the models have them"
    await connection.run_sync(_run("identity_and_spaces_policy", "downgrade"))
    assert await _tables(db_session) == set()
    await connection.run_sync(_run("identity_and_spaces_policy", "upgrade"))
    assert await _tables(db_session) == TABLES


@pytest.mark.fresh_schema
async def test_every_tenants_github_links_are_copied_once_and_the_downgrade_removes_them(
    db_session: AsyncSession,
) -> None:
    now = datetime.now(UTC)
    accounts = []
    for github_user_id, status in ((9101, "active"), (9102, "broken")):
        account = await make_account(db_session, tenant=await make_tenant(db_session))
        accounts.append(account.id)
        db_session.add(
            GitHubUserLink(
                github_user_id=github_user_id,
                login=f"user{github_user_id}",
                encrypted_access_token=b"sealed",
                encrypted_refresh_token=None,
                access_expires_at=now + timedelta(hours=8),
                refresh_expires_at=None,
                token_generation=5,
                link_generation=3,
                status=status,
            )
        )
        await db_session.flush()
        db_session.add(
            AccountGitHubLink(
                account_id=account.id,
                github_user_id=github_user_id,
                platform="slack",
                platform_user_id="U1",
                verified_via="slack_oidc",
            )
        )
    await db_session.flush()
    connection = await db_session.connection()

    async def ties() -> list[tuple[object, ...]]:
        rows = await db_session.execute(
            text(
                "SELECT e.tenant_id = a.tenant_id, e.value, e.label, e.how, e.platform,"
                " e.platform_user_id, e.status, e.token_generation, e.link_generation,"
                " e.encrypted_access_token, e.access_expires_at FROM account_external_ids e"
                " JOIN accounts a ON a.id = e.account_id"
                " WHERE e.kind = 'github' AND e.account_id = ANY(:a) ORDER BY e.value"
            ),
            {"a": accounts},
        )
        return [tuple(r) for r in rows]

    await connection.run_sync(_run("copy_github_links", "downgrade"))
    assert await ties() == []
    await connection.run_sync(_run("copy_github_links", "upgrade"))
    copied = [
        (True, "9101", "user9101", "slack_oidc", "slack", "U1", "active", 5, 3, None, None),
        (True, "9102", "user9102", "slack_oidc", "slack", "U1", "broken", 5, 3, None, None),
    ]  # no token and no expiry: the copy holds no credential
    assert await ties() == copied
    await connection.run_sync(_run("copy_github_links", "upgrade"))
    assert await ties() == copied, "a second run adds nothing"
    await connection.run_sync(_run("copy_github_links", "downgrade"))
    assert await ties() == []
