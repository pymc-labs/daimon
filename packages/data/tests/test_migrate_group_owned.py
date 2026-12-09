"""The store's, the directory's and the change journal's migrations, and the migrate step after
them, on a database the migration login owns only through a group it inherits, as a hosted
install sets it up: the login is not the database's owner, and its right to create a schema
there is the group's.

After every step of that walk, every function the data store's migrations and the migrate step
make has the owner and the callers ``DECLARED`` gives it, read from the catalog, and at the
walk's top the settings too."""

from __future__ import annotations

import re
import secrets
from pathlib import Path
from typing import NamedTuple

from alembic.script import ScriptDirectory
from daimon.testing.data_template import DataTemplate, MigrateAction, migrate, own_template
from daimon.testing.migrations import load_migration
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from sqlalchemy.pool import NullPool

STORE = load_migration("data_store")
FAIR = load_migration("fair_order")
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
#: The settings every function in scope runs with: a search path nobody can put a table on.
PINNED = ("search_path=pg_catalog, pg_temp",)
#: The two searches also run without JIT: the planner overestimates the chunks joined to their
#: records through the reading policies, so a few thousand days price a search past
#: `jit_above_cost` and every call would pay to compile it.
UNCOMPILED = (*PINNED, "jit=off")
#: A function the planner inlines into a trigger's condition has no settings, since one stops
#: the inlining, and names everything it calls by schema instead.
INLINED: tuple[str, ...] = ()


class Declared(NamedTuple):
    """A function's owner (``LOGIN`` or a group, without the role prefix), whether it runs with
    its owner's rights, the groups that may run it besides its owner, and its settings."""

    owner: str
    definer: bool
    callers: tuple[str, ...]
    settings: tuple[str, ...] = PINNED


#: Each function of the store's migrations and the migrate step, by schema, name and argument
#: types. PUBLIC is never a caller, and a function missing here fails the walk.
#:
#: Trigger functions are not listed: PL/pgSQL refuses to run one outside a trigger, so nobody
#: can call one whatever its rights (`_IN_SCOPE` keeps any other language's).
DECLARED: dict[str, Declared] = {
    "data.ctx_row()": Declared("daimon_data_definer", True, ()),
    "data.ctx_workspace()": Declared("daimon_data_definer", True, ("daimon_data_read",)),
    "data.ctx_acls()": Declared(
        "daimon_data_definer",
        True,
        ("daimon_data_read",),
        (*PINNED, "plan_cache_mode=force_custom_plan"),
    ),
    "data.coverage()": Declared("daimon_data_definer", True, ("daimon_data_read",)),
    "data.day_placed(jsonb)": Declared(LOGIN, False, ("daimon_data_write",), INLINED),
    "data.search_text(text, integer)": Declared(LOGIN, False, ("daimon_data_read",), UNCOMPILED),
    "data.search_vectors(text, integer)": Declared(LOGIN, False, ("daimon_data_read",), UNCOMPILED),
    "data.due_sources(timestamp with time zone)": Declared(
        "daimon_data_definer", True, ("daimon_data_write",)
    ),
    "data.still_copying(uuid)": Declared("daimon_data_definer", True, ("daimon_data_write",)),
    "public.discord_budget_take(text, text, text, double precision, double precision, integer, "
    "timestamp with time zone)": Declared(LOGIN, True, ("daimon_data_write",)),
    "public.discord_budget_cool(text, text, double precision, timestamp with time zone)": (
        Declared(LOGIN, True, ("daimon_data_write",))
    ),
    "public.discord_budget_refused(text, integer, timestamp with time zone)": Declared(
        LOGIN, True, ("daimon_data_write",)
    ),
}

#: Every function in ``data``, and every one in ``public`` that was not there below the store's
#: migration (``:before``, its oids then), with its owner, whether it is SECURITY DEFINER, who
#: besides its owner may run it (PUBLIC by that name), and its settings.
_IN_SCOPE = """SELECT format('%s.%s(%s)', n.nspname, p.proname, oidvectortypes(p.proargtypes)),
  pg_get_userbyid(p.proowner), p.prosecdef,
  coalesce((SELECT array_agg(CASE WHEN a.grantee = 0 THEN 'PUBLIC'
                                  ELSE pg_get_userbyid(a.grantee) END ORDER BY 1)
     FROM aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a
    WHERE a.privilege_type = 'EXECUTE' AND a.grantee <> p.proowner), '{}'),
  coalesce(p.proconfig, '{}')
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
) -> dict[str, Declared]:
    """Each function in scope as ``DECLARED`` gives it, its roles named as there."""

    def role(name: str) -> str:
        return LOGIN if name == t.migrate_role else name.removeprefix(t.prefix)

    found = await su.execute(text(_IN_SCOPE), {"before": before})
    return {
        sig: Declared(role(owner), definer, tuple(role(g) for g in grantees), tuple(settings))
        for sig, owner, definer, grantees, settings in found.tuples()
    }


async def _fair_order_gone(su: AsyncConnection) -> bool:
    """Below the fair order no function's body names its helper, so `coverage()` is its
    earlier self, and none of its columns is left."""
    found = await su.execute(
        text(
            "SELECT NOT EXISTS (SELECT 1 FROM pg_proc WHERE prosrc LIKE '%still_copying%') "
            "AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = "
            "'data' AND column_name IN ('served', 'refusals', 'born', 'listed_head'))"
        )
    )
    return found.scalar() is True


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
    data_template: DataTemplate,
) -> None:
    """A template's database is handed to a group the migration login inherits, migrated down
    past the store's migration, up one migration at a time, and down again, then handed back.
    After every step, each function in scope has the owner and callers ``DECLARED`` gives it;
    at the top, every declared one exists with its settings. Where pgvector is installed, the upgrade's migrate step adds the search by
    meaning. The fair order is also taken down and up again on the way: down, no function
    still calls its helper and its columns are gone. The template and its roles are the test's own: a downgrade past the store's
    migration takes back the grants its upgrade lent the migration login, server-wide."""
    async with own_template(data_template) as t:
        await _walk(t)


async def _walk(t: DataTemplate) -> None:
    name = t.template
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
                await migrate(t, name, "downgrade", down)
                before = await _public_functions(su)
                steps: list[tuple[MigrateAction, str]] = [
                    *(("upgrade", revision) for revision in up),
                    ("downgrade", down),
                ]
                at = steps.index(("upgrade", FAIR.revision)) + 1
                steps[at:at] = [("downgrade", FAIR.down_revision), ("upgrade", FAIR.revision)]
                for action, revision in steps:
                    await migrate(t, name, action, revision)
                    if (action, revision) == ("downgrade", FAIR.down_revision):
                        assert await _fair_order_gone(su)
                    found = await _functions(su, t, before)
                    rights = {s: f[:3] for s, f in found.items()}
                    assert rights == {
                        s: DECLARED[s][:3] if s in DECLARED else "undeclared" for s in found
                    }, f"{action} {revision}"
                    if revision == t.revision:
                        assert found == {
                            s: d for s, d in DECLARED.items() if offered or s != BY_MEANING
                        }
                        assert await _state(su) == (revision, True, True, True, offered)
                assert await _state(su) == (down, False, False, False, False)
            finally:
                await su.execute(text(f"ALTER DATABASE {name} OWNER TO {t.migrate_role}"))
                await su.execute(text(f"DROP ROLE {group}"))
    finally:
        await engine.dispose()
