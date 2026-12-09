"""The store's, the directory's and the change journal's migrations, and the migrate step after
them, on a database the migration login owns only through a group it inherits, as a hosted
install sets it up: the login is not the database's owner, and its right to create a schema
there is the group's."""

from __future__ import annotations

import secrets

from daimon.testing.data_template import MigrateAction, migrate
from daimon.testing.data_world import DataDb
from daimon.testing.migrations import load_migration
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from sqlalchemy.pool import NullPool

STORE = load_migration("data_store")
#: Tables that exist only while the store's migration is applied, only while the directory's
#: is, and only while the change journal's is; the function the migrate step adds where
#: pgvector is installed.
STORE_TABLE = "data.records"
DIRECTORY_TABLE = "public.dir_generations"
JOURNAL_TABLE: str = load_migration("change_journal").TABLE
BY_MEANING = "data.search_vectors(text, integer)"


async def _state(su: AsyncConnection) -> tuple[str | None, bool, bool, bool, bool]:
    row = await su.execute(
        text(
            "SELECT (SELECT version_num FROM alembic_version), "
            "to_regclass(:store) IS NOT NULL, to_regclass(:directory) IS NOT NULL, "
            "to_regclass(:journal) IS NOT NULL, to_regprocedure(:meaning) IS NOT NULL"
        ),
        {
            "store": STORE_TABLE,
            "directory": DIRECTORY_TABLE,
            "journal": JOURNAL_TABLE,
            "meaning": BY_MEANING,
        },
    )
    version, store, directory, journal, meaning = row.one()
    return version, store, directory, journal, meaning


async def test_the_migrations_run_where_the_login_owns_the_database_through_a_group(
    data_db: DataDb,
) -> None:
    """The module's own database is handed to a group the migration login inherits, migrated
    down past the store's migration, up and down again, then handed back. Where pgvector is
    installed, the upgrade's migrate step adds the search by meaning."""
    t, name = data_db.template, data_db.name
    group = f"{t.prefix}db_owner_{secrets.token_hex(3)}"
    engine = create_async_engine(
        t.server.set(drivername="postgresql+asyncpg", database=name),
        poolclass=NullPool,
        isolation_level="AUTOCOMMIT",
    )
    try:
        async with engine.connect() as su:
            await su.execute(text(f"CREATE ROLE {group} NOLOGIN"))
            await su.execute(text(f"GRANT {group} TO {t.migrate_role} WITH INHERIT TRUE"))
            await su.execute(text(f"ALTER DATABASE {name} OWNER TO {group}"))
            try:
                owner = await su.execute(
                    text(
                        "SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = :d"
                    ).bindparams(d=name)
                )
                assert owner.scalar() == group, "the login owns the database through its group"
                direct = await su.execute(
                    text(
                        "SELECT count(*) FROM pg_database d, "
                        "aclexplode(coalesce(d.datacl, acldefault('d', d.datdba))) a "
                        "WHERE d.datname = :d AND a.grantee = to_regrole(:m)"
                    ).bindparams(d=name, m=t.migrate_role)
                )
                assert direct.scalar() == 0, "and holds no right on it of its own"
                vector = await su.execute(
                    text("SELECT 1 FROM pg_extension WHERE extname = 'vector'")
                )
                offered = vector.first() is not None
                # Down past the store's migration, up, and down again: the last downgrade takes
                # back the grants this upgrade lent, which are server-wide, so a test that
                # upgrades past the store's migration again uses roles of its own.
                steps: tuple[tuple[MigrateAction, str, bool, bool, bool, bool], ...] = (
                    ("downgrade", str(STORE.down_revision), False, False, False, False),
                    ("upgrade", t.revision, True, True, True, offered),
                    ("downgrade", str(STORE.down_revision), False, False, False, False),
                )
                for action, revision, store, directory, journal, meaning in steps:
                    await migrate(t, name, action, revision)
                    assert await _state(su) == (revision, store, directory, journal, meaning), (
                        action
                    )
            finally:
                await su.execute(text(f"ALTER DATABASE {name} OWNER TO {t.migrate_role}"))
                await su.execute(text(f"DROP ROLE {group}"))
    finally:
        await engine.dispose()
