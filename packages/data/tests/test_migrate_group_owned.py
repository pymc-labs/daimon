"""The store's, the directory's and the change journal's migrations, and the migrate step after
them, on a database the migration login owns only through a group it inherits, as a hosted
install sets it up: the login is not the database's owner, and its right to create a schema
there is the group's.

After every step of that walk, every function the data store's migrations and the migrate step
make has the owner and the callers ``DECLARED`` gives it, read from the catalog."""

from __future__ import annotations

import re
import secrets
from pathlib import Path

from alembic.script import ScriptDirectory
from daimon.testing.data_template import DataTemplate, MigrateAction, migrate
from daimon.testing.data_world import DataDb
from daimon.testing.migrations import load_migration
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from sqlalchemy.pool import NullPool

STORE = load_migration("data_store")
SCRIPT = ScriptDirectory(str(Path(__file__).resolve().parents[3] / "packages/core/alembic"))
#: Tables that exist only while the store's migration is applied, only while the directory's
#: is, and only while the change journal's is; the function the migrate step adds where
#: pgvector is installed.
STORE_TABLE = "data.records"
DIRECTORY_TABLE = "public.dir_generations"
JOURNAL_TABLE: str = load_migration("change_journal").TABLE
BY_MEANING = "data.search_vectors(text, integer)"

#: The owner the migrations give a function they do not hand to a group.
LOGIN = "migration login"
#: Each function of the store's migrations and the migrate step, by schema, name and argument
#: types: its owner (``LOGIN`` or a group, without the role prefix), whether it runs with its
#: owner's rights, and the groups that may run it besides its owner. PUBLIC is never one, and a
#: function missing here fails the walk.
#:
#: Trigger functions are not listed: PL/pgSQL refuses to run one outside a trigger, so nobody
#: can call one whatever its rights (`_IN_SCOPE` keeps any other language's).
DECLARED: dict[str, tuple[str, bool, tuple[str, ...]]] = {
    "data.ctx_row()": ("daimon_data_definer", True, ()),
    "data.ctx_workspace()": ("daimon_data_definer", True, ("daimon_data_read",)),
    "data.ctx_acls()": ("daimon_data_definer", True, ("daimon_data_read",)),
    "data.coverage()": ("daimon_data_definer", True, ("daimon_data_read",)),
    "data.search_text(text, integer)": (LOGIN, False, ("daimon_data_read",)),
    "data.search_vectors(text, integer)": (LOGIN, False, ("daimon_data_read",)),
    "data.due_sources(timestamp with time zone)": (
        "daimon_data_definer",
        True,
        ("daimon_data_write",),
    ),
    "public.discord_budget_take(text, text, text, double precision, double precision, integer, "
    "timestamp with time zone)": (LOGIN, True, ("daimon_data_write",)),
    "public.discord_budget_cool(text, text, double precision, timestamp with time zone)": (
        LOGIN,
        True,
        ("daimon_data_write",),
    ),
    "public.discord_budget_refused(text, integer, timestamp with time zone)": (
        LOGIN,
        True,
        ("daimon_data_write",),
    ),
}

#: Every function in ``data``, and every one in ``public`` that was not there below the store's
#: migration (``:before``, its oids then), with its owner, whether it is SECURITY DEFINER, and
#: who besides its owner may run it (PUBLIC by that name).
_IN_SCOPE = """SELECT format('%s.%s(%s)', n.nspname, p.proname, oidvectortypes(p.proargtypes)),
  pg_get_userbyid(p.proowner), p.prosecdef,
  coalesce((SELECT array_agg(CASE WHEN a.grantee = 0 THEN 'PUBLIC'
                                  ELSE pg_get_userbyid(a.grantee) END ORDER BY 1)
     FROM aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a
    WHERE a.privilege_type = 'EXECUTE' AND a.grantee <> p.proowner), '{}')
  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
 WHERE (n.nspname = 'data' OR (n.nspname = 'public' AND p.oid <> ALL(CAST(:before AS oid[]))))
   AND NOT (p.prorettype = 'trigger'::regtype
            AND p.prolang = (SELECT oid FROM pg_language WHERE lanname = 'plpgsql'))"""


#: A migration that creates, alters or drops a function in ``data``: one past the walk's end
#: would escape the check, so the walk refuses to run until its end moves past it.
_DATA_FUNCTION = re.compile(r"\bFUNCTION\s+data\.", re.IGNORECASE)


async def _public_functions(su: AsyncConnection) -> list[int]:
    found = await su.execute(
        text(
            "SELECT p.oid FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
            "WHERE n.nspname = 'public'"
        )
    )
    return list(found.scalars())


async def _functions(
    su: AsyncConnection, t: DataTemplate, before: list[int]
) -> dict[str, tuple[str, bool, tuple[str, ...]]]:
    """``DECLARED``'s shape for each function in scope, its roles named as there."""

    def role(name: str) -> str:
        return LOGIN if name == t.migrate_role else name.removeprefix(t.prefix)

    found = await su.execute(text(_IN_SCOPE), {"before": before})
    return {
        sig: (role(owner), definer, tuple(role(g) for g in grantees))
        for sig, owner, definer, grantees in found.tuples()
    }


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
    down past the store's migration, up one migration at a time, and down again, then handed
    back. After every step, each function in scope is as ``DECLARED``, and at the top every
    declared one exists. Where pgvector is installed, the upgrade's migrate step adds the search
    by meaning."""
    t, name = data_db.template, data_db.name
    group = f"{t.prefix}db_owner_{secrets.token_hex(3)}"
    engine = create_async_engine(
        t.server.set(drivername="postgresql+asyncpg", database=name),
        poolclass=NullPool,
        isolation_level="AUTOCOMMIT",
    )
    down = str(STORE.down_revision)
    up = [r.revision for r in reversed(list(SCRIPT.iterate_revisions(t.revision, down)))]
    beyond = [
        r.revision
        for r in SCRIPT.iterate_revisions("heads", t.revision)
        if r.revision != t.revision and _DATA_FUNCTION.search(Path(r.path).read_text())
    ]
    assert not beyond, (
        f"{beyond} touch a function in data past the walk's end: move STORE_MIGRATION to them"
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
                await migrate(t, name, "downgrade", down)
                before = await _public_functions(su)
                steps: list[tuple[MigrateAction, str]] = [
                    *(("upgrade", revision) for revision in up),
                    ("downgrade", down),
                ]
                for action, revision in steps:
                    await migrate(t, name, action, revision)
                    found = await _functions(su, t, before)
                    assert found == {s: DECLARED.get(s, "undeclared") for s in found}, (
                        f"{action} {revision}"
                    )
                    if revision == t.revision:
                        assert set(found) | (set() if offered else {BY_MEANING}) == set(DECLARED)
                        assert await _state(su) == (revision, True, True, True, offered)
                assert await _state(su) == (down, False, False, False, False)
            finally:
                await su.execute(text(f"ALTER DATABASE {name} OWNER TO {t.migrate_role}"))
                await su.execute(text(f"DROP ROLE {group}"))
    finally:
        await engine.dispose()
