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
#: The migrations the walk takes down and up again on its way, each compared with the schema
#: below it: the fair order, and the scrub's, which replaces two views in place.
ROUND_TRIPS = (FAIR, load_migration("data_scrub"))
SCRIPT = ScriptDirectory(str(Path(__file__).resolve().parents[3] / "packages/core/alembic"))
#: Tables that exist only while the store's migration is applied, only while the directory's
#: is, and only while the change journal's is; the function and the vectors' table the migrate
#: step adds a column to where pgvector is installed.
STORE_TABLE = "data.records"
DIRECTORY_TABLE = "public.dir_generations"
JOURNAL_TABLE: str = load_migration("change_journal").TABLE
BY_MEANING = "data.search_vectors(text, integer)"
VECTORS = "data.chunk_embeddings"

#: The owner the migrations give a function they do not hand to a group.
LOGIN = "migration login"
#: The settings every function in scope runs with: a search path nobody can put a table on.
PINNED = ("search_path=pg_catalog, pg_temp",)
#: The searches also run without JIT: the planner overestimates the chunks joined to their
#: records through the reading policies, so a few thousand days price a search past
#: `jit_above_cost` and every call would pay to compile it.
UNCOMPILED = (*PINNED, "jit=off")
#: A function the planner inlines into a trigger's condition has no settings, since one stops
#: the inlining, and names everything it calls by schema instead.
INLINED: tuple[str, ...] = ()
#: The copy's rules (`delete_review`, and `first_copy_notice`'s `listing_hold`) run with their
#: caller's rights: the copy's, and the definer's `due_sources` and `still_copying`.
COPY_RULES = ("daimon_data_write", "daimon_data_definer")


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
    "data.ctx_main_fresh_until()": Declared("daimon_data_definer", True, ("daimon_data_read",)),
    "data.day_placed(jsonb)": Declared(LOGIN, False, ("daimon_data_write",), INLINED),
    "data.search_text(text, integer)": Declared(LOGIN, False, ("daimon_data_read",), UNCOMPILED),
    "data.search_words(text, integer, timestamp with time zone, timestamp with time zone)": (
        Declared(LOGIN, False, ("daimon_data_read",), UNCOMPILED)
    ),
    "data.search_words(text, integer, timestamp with time zone, timestamp with time zone, "
    "text)": Declared(LOGIN, False, ("daimon_data_read",), UNCOMPILED),
    "data.search_vectors(text, integer)": Declared(LOGIN, False, ("daimon_data_read",), UNCOMPILED),
    "data.due_sources(timestamp with time zone)": Declared(
        "daimon_data_definer", True, ("daimon_data_write",)
    ),
    "data.still_copying(uuid)": Declared("daimon_data_definer", True, ("daimon_data_write",)),
    "data.paused(integer)": Declared(LOGIN, False, COPY_RULES, INLINED),
    "data.review_limit(bigint)": Declared(LOGIN, False, COPY_RULES, INLINED),
    "data.within_limit(bigint, bigint, bigint)": Declared(LOGIN, False, COPY_RULES, INLINED),
    "data.room_paused(uuid, text)": Declared(LOGIN, False, COPY_RULES),
    "data.listing_hold(uuid, text, timestamp with time zone)": Declared(LOGIN, False, COPY_RULES),
    "data.held_days(uuid)": Declared(LOGIN, False, COPY_RULES),
    "data.deletable_days(uuid, bigint)": Declared(LOGIN, False, COPY_RULES),
    "data.embedding_due()": Declared("daimon_data_definer", True, ("daimon_data_write",)),
    "data.schema_head()": Declared(LOGIN, True, ("daimon_data_write",)),
    "data.erase_from_copies(uuid, text, text[], boolean)": Declared(
        "daimon_data_definer", True, (LOGIN,)
    ),
    "data.erasures_due()": Declared("daimon_data_definer", True, ("daimon_data_write",)),
    "data.erasure_days(uuid, text[])": Declared(
        "daimon_data_definer", True, ("daimon_data_write",)
    ),
    "data.withheld_days(uuid)": Declared("daimon_data_definer", True, ()),
    "data.withheld_here()": Declared("daimon_data_definer", True, ("daimon_data_read",)),
    "data.erasure_hides()": Declared("daimon_data_definer", True, ("daimon_data_read",)),
    "data.erasure_lock(uuid)": Declared("daimon_data_definer", False, ("daimon_data_write",)),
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


#: The store's schema as the catalog gives it: each relation, column (type, default, null
#: rule), constraint, index, trigger and policy, each view's query, owner and rights, and each
#: function whole, with its owner and rights. Two copies compare equal only when nothing in
#: ``data`` differs.
_SCHEMA = """SELECT d FROM (
  SELECT format('%s %s', c.relkind, c.oid::regclass) AS d
    FROM pg_class c WHERE c.relnamespace = 'data'::regnamespace
  UNION ALL SELECT format('%s %s %s %s', c.oid::regclass, pg_get_userbyid(c.relowner),
                         (SELECT string_agg(a::text, ',' ORDER BY a::text) FROM unnest(c.relacl) a),
                         pg_get_viewdef(c.oid))
    FROM pg_class c WHERE c.relnamespace = 'data'::regnamespace AND c.relkind = 'v'
  UNION ALL SELECT format('%s.%s %s %s %s', a.attrelid::regclass, a.attname,
                         format_type(a.atttypid, a.atttypmod), a.attnotnull,
                         pg_get_expr(f.adbin, f.adrelid))
    FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
    LEFT JOIN pg_attrdef f ON f.adrelid = a.attrelid AND f.adnum = a.attnum
   WHERE c.relnamespace = 'data'::regnamespace AND a.attnum > 0 AND NOT a.attisdropped
  UNION ALL SELECT format('%s %s %s', conrelid::regclass, conname, pg_get_constraintdef(oid))
    FROM pg_constraint WHERE connamespace = 'data'::regnamespace
  UNION ALL SELECT pg_get_indexdef(i.indexrelid) FROM pg_index i JOIN pg_class c
      ON c.oid = i.indexrelid WHERE c.relnamespace = 'data'::regnamespace
  UNION ALL SELECT pg_get_triggerdef(t.oid) FROM pg_trigger t JOIN pg_class c
      ON c.oid = t.tgrelid WHERE c.relnamespace = 'data'::regnamespace AND NOT t.tgisinternal
  UNION ALL SELECT format('%s %s %s %s', tablename, policyname, qual, with_check)
    FROM pg_policies WHERE schemaname = 'data'
  UNION ALL SELECT format('%s %s %s', pg_get_functiondef(p.oid), pg_get_userbyid(p.proowner),
                         p.proacl)
    FROM pg_proc p WHERE p.pronamespace = 'data'::regnamespace) s ORDER BY d"""
#: Calls `coverage()` as a reader does, inside a read context of a workspace, so its whole
#: body runs; the row is the transaction's own and goes with it.
_COVERAGE_RUNS = """DO $$DECLARE r record; BEGIN
  SET LOCAL session_replication_role = replica;
  INSERT INTO data.read_contexts (pid, xact, tenant_id, content_epoch, acls, acl_sources)
    VALUES (pg_backend_pid(), pg_current_xact_id(), gen_random_uuid(), 1, '{}', '{}');
  SELECT * INTO r FROM data.coverage();
  IF r.copying OR r.cannot OR r.hidden OR r.absent THEN RAISE 'coverage of nothing: %', r; END IF;
  DELETE FROM data.read_contexts WHERE pid = pg_backend_pid();
END $$"""


async def _schema(su: AsyncConnection) -> list[str]:
    return list((await su.execute(text(_SCHEMA))).scalars())


async def _state(su: AsyncConnection) -> tuple[str | None, bool, bool, bool, bool, bool]:
    row = await su.execute(
        text(
            "SELECT (SELECT version_num FROM alembic_version), "
            "to_regclass(:store) IS NOT NULL, to_regclass(:directory) IS NOT NULL, "
            "to_regclass(:journal) IS NOT NULL, to_regprocedure(:meaning) IS NOT NULL, "
            "EXISTS (SELECT FROM pg_attribute WHERE attrelid = to_regclass(:vectors) "
            "AND attname = 'vec' AND NOT attisdropped)"
        ),
        {
            "store": STORE_TABLE,
            "directory": DIRECTORY_TABLE,
            "journal": JOURNAL_TABLE,
            "meaning": BY_MEANING,
            "vectors": VECTORS,
        },
    )
    version, store, directory, journal, meaning, vectors = row.one()
    return version, store, directory, journal, meaning, vectors


async def test_the_migrations_run_where_the_login_owns_the_database_through_a_group(
    data_template: DataTemplate,
) -> None:
    """A template's database is handed to a group the migration login inherits, migrated down
    past the store's migration, up one migration at a time, and down again, then handed back.
    After every step, each function in scope has the owner and callers ``DECLARED`` gives it;
    at the top, every declared one exists with its settings. Where pgvector is installed, the upgrade's migrate step adds the search by
    meaning. The fair order is also taken down and up again on the way: down, the store's
    schema is again what it was below it, the functions it replaced whole, and `coverage()`
    runs; so is the scrub's, whose downgrade puts its two views back with their owner and
    rights. The template and its roles are the test's own: a downgrade past the store's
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
                for trip in ROUND_TRIPS:
                    at = steps.index(("upgrade", trip.revision)) + 1
                    steps[at:at] = [("downgrade", trip.down_revision), ("upgrade", trip.revision)]
                below = {str(trip.down_revision): trip.revision for trip in ROUND_TRIPS}
                schemas: dict[str, list[str]] = {}
                for action, revision in steps:
                    await migrate(t, name, action, revision)
                    if action == "upgrade" and revision in below:
                        schemas[revision] = await _schema(su)
                    if action == "downgrade" and revision in below:
                        assert await _schema(su) == schemas[revision], f"{below[revision]} down"
                        await su.execute(text(_COVERAGE_RUNS))
                    found = await _functions(su, t, before)
                    rights = {s: f[:3] for s, f in found.items()}
                    assert rights == {
                        s: DECLARED[s][:3] if s in DECLARED else "undeclared" for s in found
                    }, f"{action} {revision}"
                    if revision == t.revision:
                        assert found == {
                            s: d for s, d in DECLARED.items() if offered or s != BY_MEANING
                        }
                        assert await _state(su) == (revision, True, True, True, offered, offered)
                assert await _state(su) == (down, False, False, False, False, False)
            finally:
                await su.execute(text(f"ALTER DATABASE {name} OWNER TO {t.migrate_role}"))
                await su.execute(text(f"DROP ROLE {group}"))
    finally:
        await engine.dispose()
