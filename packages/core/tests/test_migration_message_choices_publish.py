"""The `publish` kind of private message comes and goes with its migration: a downgrade drops
the picks and switch-offs of that kind, which the older check would refuse, and keeps the rest."""

from collections.abc import Callable

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncSession


def _run(step: str) -> Callable[[Connection], None]:
    migration = load_migration("message_choices_publish")

    def inner(sync: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            getattr(migration, step)()

    return inner


async def _kinds(session: AsyncSession) -> set[str]:
    return set(await session.scalars(text("SELECT kind FROM message_choices")))


@pytest.mark.fresh_schema
async def test_a_downgrade_drops_the_publish_choices_and_an_upgrade_takes_them_again(
    db_session: AsyncSession,
) -> None:
    connection = await db_session.connection()
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    for kind in ("ownerless", "publish"):
        await db_session.execute(
            text("INSERT INTO message_choices (account_id, kind, tenant_id) VALUES (:a, :k, :t)"),
            {"a": account.id, "k": kind, "t": tenant.id},
        )
    await connection.run_sync(_run("downgrade"))
    assert await _kinds(db_session) == {"ownerless"}
    with pytest.raises(Exception, match="ck_message_choices_kind"):
        async with db_session.begin_nested():
            await db_session.execute(
                text(
                    "INSERT INTO message_choices (account_id, kind, tenant_id)"
                    " VALUES (:a, 'publish', :t)"
                ),
                {"a": account.id, "t": tenant.id},
            )
    await connection.run_sync(_run("upgrade"))
    await db_session.execute(
        text(
            "INSERT INTO message_choices (account_id, kind, tenant_id) VALUES (:a, 'publish', :t)"
        ),
        {"a": account.id, "t": tenant.id},
    )
    assert await _kinds(db_session) == {"ownerless", "publish"}
