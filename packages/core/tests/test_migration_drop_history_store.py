"""`0265_drop_history_store` takes out the history store that `0260_history_store` and
`0264_history_chat_copy` build, with the limits the store's `settle()` set on its logins,
and its downgrade builds the store again, empty.

The chain cases run Alembic on an owned empty database. The other cases build a store in a
schema of their own, under roles of their own, inside the test's transaction, so nothing
reaches another test or a role the database server shares.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from typing import Any

import pytest
from alembic import command
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from .test_migration_chain import SCRIPTS, _config, migration_database

__all__ = ["migration_database"]

STORE = load_migration("history_store")
CHAT = load_migration("history_chat_copy")
DROP = load_migration("drop_history_store")
BEFORE = "0264_history_chat_copy"
REMOVAL = "0265_drop_history_store"

_STORE_TABLES = """
SELECT array_agg(table_name::text ORDER BY table_name) FROM information_schema.tables
 WHERE table_schema = 'history'
"""


def _version(sync: Connection) -> str:
    return str(sync.scalar(text("SELECT version_num FROM alembic_version")))


def _store_tables(sync: Connection) -> list[str]:
    return list(sync.scalar(text(_STORE_TABLES)) or [])


async def test_the_removal_drops_the_store_and_its_downgrade_builds_it_again_empty(
    migration_database: AsyncEngine,
) -> None:
    """An empty database goes up to `0264` and holds a copied row; up to `0265` drops the
    store, the row and the `vector` extension; down one step builds the same tables again,
    empty; up again drops them. Slow (about 15 s, most of it dropping the owned database):
    it runs the whole chain, as the other chain tests do."""
    async with migration_database.connect() as connection:

        def exercise(sync: Connection) -> None:
            config = _config(SCRIPTS, sync)
            command.upgrade(config, BEFORE)
            built = _store_tables(sync)
            assert {"messages", "items", "parts", "callers"} <= set(built), built
            sync.execute(
                text(
                    "INSERT INTO history.origins (origin, kind, max_age)"
                    " VALUES ('copied-room', 'chat', interval '2 hours')"
                )
            )
            sync.commit()

            command.upgrade(config, REMOVAL)
            assert _version(sync) == REMOVAL
            assert _store_tables(sync) == [], "the store and its rows are gone"
            assert not sync.scalar(
                text("SELECT count(*) FROM pg_extension WHERE extname = 'vector'")
            )
            sync.commit()

            command.downgrade(config, "-1")
            assert _version(sync) == BEFORE
            assert _store_tables(sync) == built, "the downgrade builds the same tables"
            copied = "SELECT count(*) FROM history.origins WHERE origin = 'copied-room'"
            assert sync.scalar(text(copied)) == 0, "and no copied row comes back"
            sync.commit()

            command.upgrade(config, REMOVAL)
            assert _store_tables(sync) == []

        await connection.run_sync(exercise)


def _in_migration(step: Callable[[], object]) -> Callable[[Connection], object]:
    def run(sync: Connection) -> object:
        with Operations.context(MigrationContext.configure(sync)):
            return step()

    return run


async def _migrate(db: AsyncSession, step: Callable[[], object]) -> None:
    await (await db.connection()).run_sync(_in_migration(step))


async def _one(db: AsyncSession, sql: str, **params: Any) -> Any:
    return (await db.execute(text(sql), params)).scalar_one()


async def _limits(db: AsyncSession, names: list[str]) -> dict[str, list[str]]:
    rows = await db.execute(
        text(
            "SELECT r.rolname, d.setconfig FROM pg_db_role_setting d"
            " JOIN pg_roles r ON r.oid = d.setrole WHERE r.rolname = ANY(:names)"
        ),
        {"names": names},
    )
    return {name: sorted(config) for name, config in rows}


@pytest.mark.fresh_schema
async def test_the_removal_resets_only_the_limits_settle_wrote(db_session: AsyncSession) -> None:
    """A settled store under roles of its own: the removal drops it and resets each limit
    `settle()` wrote, but not one an admin set to another value."""
    tag = uuid.uuid4().hex[:10]
    schema = f"h_{tag}"
    names = [f"h{tag}_{field}" for field in STORE.Roles._fields]
    for field, name in zip(STORE.Roles._fields, names, strict=True):
        login = "NOLOGIN" if field == "definer" else "LOGIN CONNECTION LIMIT 3"
        await db_session.execute(text(f'CREATE ROLE "{name}" {login} NOINHERIT'))
    await _migrate(db_session, lambda: STORE.install(schema, STORE.Roles(*names)))
    await _migrate(db_session, lambda: CHAT.install(schema, CHAT.Roles(*names)))
    roles = DROP.Roles(*names)
    assert await _limits(db_session, names), "settle() set limits on the logins"
    database = await _one(db_session, "SELECT current_database()")
    await db_session.execute(
        text(f'ALTER ROLE "{roles.reader}" IN DATABASE "{database}" SET lock_timeout = \'9s\'')
    )

    await _migrate(db_session, lambda: DROP.remove_store(schema, roles))

    assert not await _one(
        db_session, "SELECT count(*) FROM pg_namespace WHERE nspname = :s", s=schema
    )
    assert await _limits(db_session, names) == {roles.reader: ["lock_timeout=9s"]}
    owned = await _one(
        db_session,
        "SELECT count(*) FROM pg_proc WHERE pg_get_userbyid(proowner) = ANY(:names)",
        names=names,
    )
    assert owned == 0, "no function of the store's owner is left"


@pytest.mark.fresh_schema
async def test_the_removal_leaves_a_database_that_never_had_the_store_as_it_was(
    db_session: AsyncSession,
) -> None:
    absent = DROP.Roles(*(f"absent_{uuid.uuid4().hex[:8]}_{f}" for f in DROP.Roles._fields))
    before = await _one(db_session, "SELECT count(*) FROM pg_namespace")
    for _ in range(2):
        await _migrate(db_session, lambda: DROP.remove_store("h_never_built", absent))
    assert await _one(db_session, "SELECT count(*) FROM pg_namespace") == before
