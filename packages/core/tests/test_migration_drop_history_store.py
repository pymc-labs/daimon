"""`0266_drop_history_store` takes out the history store that `0260_history_store` and
`0264_history_chat_copy` build, with the limits the store's `settle()` set on its logins,
and its downgrade builds the store again, empty.

The chain cases run Alembic on an owned empty database. The other cases build a store in a
schema of their own, under roles of their own, inside the test's transaction, so nothing
reaches another test or a role the database server shares. CI's Postgres has no pgvector,
so those cases hold the rule for `vector` with a stand-in extension every Postgres ships;
the chain case uses `vector` itself where the server has it.
"""

from __future__ import annotations

import os
import subprocess
import sys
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

from .test_migration_chain import ROOT, SCRIPTS, _config, migration_database

__all__ = ["migration_database"]

STORE = load_migration("history_store")
CHAT = load_migration("history_chat_copy")
DROP = load_migration("drop_history_store")
#: The removal and the migration just before it, whatever numbers a rechain gives them.
BEFORE: str = DROP.down_revision
REMOVAL: str = DROP.revision

#: What the store is made of: tables and their columns, indexes, functions with their
#: grants, and row policies; enough that a downgrade which builds less differs.
_STORE_SHAPE = """
SELECT coalesce(array_agg(x ORDER BY x), '{}') FROM (
  SELECT 'relation ' || c.relname || ' ' || c.relkind::text || ' ' || coalesce(c.relacl::text, '')
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'history'
  UNION ALL
  SELECT 'column ' || c.relname || '.' || a.attname || ' '
         || format_type(a.atttypid, a.atttypmod)
    FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
   WHERE n.nspname = 'history' AND a.attnum > 0 AND NOT a.attisdropped
  UNION ALL
  SELECT 'index ' || indexdef FROM pg_indexes WHERE schemaname = 'history'
  UNION ALL
  SELECT 'function ' || p.oid::regprocedure::text || ' ' || coalesce(p.proacl::text, '')
    FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'history'
  UNION ALL
  SELECT 'policy ' || c.relname || '.' || pol.polname
    FROM pg_policy pol JOIN pg_class c ON c.oid = pol.polrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'history'
) s(x)
"""
_HAS_VECTOR = "SELECT count(*) FROM pg_extension WHERE extname = 'vector'"


def _version(sync: Connection) -> str:
    return str(sync.scalar(text("SELECT version_num FROM alembic_version")))


def _shape(sync: Connection) -> list[str]:
    return list(sync.scalar(text(_STORE_SHAPE)))


def _copied_rows(sync: Connection) -> None:
    """A copied room's origin and its pass, in two of the store's tables."""
    tenant = sync.scalar(
        text(
            "INSERT INTO tenants (platform, external_id) VALUES ('discord', 'copied') RETURNING id"
        )
    )
    sync.execute(
        text(
            "INSERT INTO history.origins (origin, kind, max_age)"
            " VALUES ('copied-room', 'chat', interval '2 hours')"
        )
    )
    sync.execute(
        text(
            "INSERT INTO history.passes (tenant_id, origin, unit)"
            " VALUES (:tenant, 'copied-room', 'room-1')"
        ),
        {"tenant": tenant},
    )


def _alembic_upgrade(engine: AsyncEngine, target: str) -> str:
    """`alembic upgrade` run as an operator runs it, in a process of its own; its stderr."""
    env = {k: v for k, v in os.environ.items() if k != "DAIMON_DATABASE_URL"}
    env["DAIMON_DATABASE__URL"] = engine.url.render_as_string(hide_password=False)
    done = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", target],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    assert done.returncode == 0, done.stderr[-2000:]
    return done.stderr


async def test_the_removal_drops_the_store_and_its_downgrade_builds_it_again_empty(
    migration_database: AsyncEngine,
) -> None:
    """An empty database goes up to the migration before the removal and holds copied rows in
    two tables; the removal drops the store, the rows and an unused `vector`; down one step
    builds the very store `0264` left, empty, with `vector` exactly as it was before the
    removal; `alembic upgrade` run as an operator runs it drops it again. Where the server has
    pgvector, a table of the database's own then uses `vector`: that run leaves it and the
    extension, and says so on its stderr. Slow: it runs the whole chain on a database of its
    own and drops that database at teardown, which waits on the server, as the other chain
    tests do."""
    async with migration_database.connect() as connection:

        def exercise(sync: Connection) -> None:
            config = _config(SCRIPTS, sync)
            command.upgrade(config, BEFORE)
            built = _shape(sync)
            had_vector = sync.scalar(text(_HAS_VECTOR))
            assert any(x.startswith("function history.put_message(") for x in built), built
            _copied_rows(sync)
            sync.commit()

            command.upgrade(config, REMOVAL)
            assert _version(sync) == REMOVAL
            assert _shape(sync) == [], "the store and its rows are gone"
            assert not sync.scalar(text(_HAS_VECTOR)), "nothing else used it"
            sync.commit()

            command.downgrade(config, "-1")
            assert _version(sync) == BEFORE
            assert _shape(sync) == built, "the downgrade builds what 0264 left, all of it"
            assert not sync.scalar(text("SELECT count(*) FROM history.passes"))
            copied = "SELECT count(*) FROM history.origins WHERE origin = 'copied-room'"
            assert sync.scalar(text(copied)) == 0, "and no copied row comes back"
            assert sync.scalar(text(_HAS_VECTOR)) == had_vector, "vector as before the removal"
            if had_vector:
                sync.execute(text("CREATE TABLE public.embeddings (v vector(3))"))
            sync.commit()

        await connection.run_sync(exercise)

    said = _alembic_upgrade(migration_database, REMOVAL)

    async with migration_database.connect() as connection:

        def after(sync: Connection) -> None:
            assert _version(sync) == REMOVAL
            assert _shape(sync) == []
            if embeddings := sync.scalar(text("SELECT to_regclass('public.embeddings')")):
                assert sync.scalar(text(_HAS_VECTOR)), "a table of its own still uses it"
            leaves = (
                "history store: the vector extension is still used by something else, so it is"
                " left; once nothing uses it, its owner may run: DROP EXTENSION vector;"
            )
            assert (leaves in said) == bool(embeddings), said[-2000:]

        await connection.run_sync(after)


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


async def _roles(db: AsyncSession, tag: str) -> list[str]:
    names = [f"h{tag}_{field}" for field in STORE.Roles._fields]
    for field, name in zip(STORE.Roles._fields, names, strict=True):
        login = "NOLOGIN" if field == "definer" else "LOGIN CONNECTION LIMIT 3"
        await db.execute(text(f'CREATE ROLE "{name}" {login} NOINHERIT'))
    return names


async def _store(db: AsyncSession, schema: str, names: list[str]) -> None:
    await _migrate(db, lambda: STORE.install(schema, STORE.Roles(*names)))
    await _migrate(db, lambda: CHAT.install(schema, CHAT.Roles(*names)))


#: An extension every Postgres CI runs ships, standing in for `vector`, which CI's has not.
STAND_IN = "hstore"


async def _has(db: AsyncSession, extension: str) -> bool:
    return bool(await _one(db, "SELECT count(*) FROM pg_extension WHERE extname = :e", e=extension))


@pytest.mark.fresh_schema
async def test_the_removal_resets_only_the_limits_settle_wrote(db_session: AsyncSession) -> None:
    """A settled store under roles of its own: the removal drops it, resets each limit
    `settle()` wrote, but not one an admin set to another value, and drops its extension
    where nothing else uses it."""
    tag = uuid.uuid4().hex[:10]
    schema = f"h_{tag}"
    names = await _roles(db_session, tag)
    await _store(db_session, schema, names)
    roles = DROP.Roles(*names)
    assert await _limits(db_session, names), "settle() set limits on the logins"
    database = await _one(db_session, "SELECT current_database()")
    await db_session.execute(
        text(f'ALTER ROLE "{roles.reader}" IN DATABASE "{database}" SET lock_timeout = \'9s\'')
    )
    await db_session.execute(text(f"CREATE EXTENSION {STAND_IN}"))

    await _migrate(db_session, lambda: DROP.remove_store(schema, roles, STAND_IN))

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
    assert not await _has(db_session, STAND_IN)


@pytest.mark.fresh_schema
async def test_the_removal_leaves_an_extension_something_else_uses_and_says_so(
    db_session: AsyncSession, caplog: pytest.LogCaptureFixture
) -> None:
    tag = uuid.uuid4().hex[:10]
    schema = f"h_{tag}"
    names = await _roles(db_session, tag)
    await _store(db_session, schema, names)
    await db_session.execute(text(f"CREATE EXTENSION {STAND_IN}"))
    await db_session.execute(text("CREATE TABLE kept (v hstore)"))
    await db_session.execute(text("INSERT INTO kept VALUES ('a=>1')"))

    await _migrate(db_session, lambda: DROP.remove_store(schema, DROP.Roles(*names), STAND_IN))

    assert await _has(db_session, STAND_IN)
    assert await _one(db_session, "SELECT count(*) FROM kept") == 1
    assert (
        f"the {STAND_IN} extension is still used by something else, so it is left; once nothing"
        f" uses it, its owner may run: DROP EXTENSION {STAND_IN};"
    ) in caplog.text


@pytest.mark.fresh_schema
async def test_a_limit_this_login_may_not_reset_is_left_with_the_statement_to_run(
    db_session: AsyncSession, caplog: pytest.LogCaptureFixture
) -> None:
    tag = uuid.uuid4().hex[:10]
    names = await _roles(db_session, tag)
    await _store(db_session, f"h_{tag}", names)
    roles = DROP.Roles(*names)
    before = await _limits(db_session, names)
    await db_session.execute(text(f'CREATE ROLE "h{tag}_runner" NOLOGIN'))
    await db_session.execute(text(f'SET LOCAL ROLE "h{tag}_runner"'))

    await _migrate(db_session, lambda: DROP.reset_limits(roles))

    await db_session.execute(text("RESET ROLE"))
    assert await _limits(db_session, names) == before
    assert (
        f"may not reset lock_timeout on role {roles.reader}, so it is left; an admin of the "
        f"role should run: ALTER ROLE {roles.reader} IN DATABASE"
    ) in caplog.text


@pytest.mark.fresh_schema
async def test_the_removal_leaves_a_database_that_never_had_the_store_as_it_was(
    db_session: AsyncSession,
) -> None:
    """Without the store nothing is its: roles that hold the very limits `settle()` writes
    keep them, and an extension installed for another use stays."""
    tag = uuid.uuid4().hex[:10]
    names = await _roles(db_session, tag)
    roles = DROP.Roles(*names)
    database = await _one(db_session, "SELECT current_database()")
    for login in (roles.sync_writer, roles.reader, roles.replayer):
        await db_session.execute(
            text(f'ALTER ROLE "{login}" IN DATABASE "{database}" SET lock_timeout = \'5s\'')
        )
    await db_session.execute(text(f"CREATE EXTENSION {STAND_IN}"))
    before = (
        await _limits(db_session, names),
        await _one(db_session, "SELECT count(*) FROM pg_namespace"),
    )

    for _ in range(2):
        await _migrate(db_session, lambda: DROP.remove_store(f"h_{tag}", roles, STAND_IN))

    after = (
        await _limits(db_session, names),
        await _one(db_session, "SELECT count(*) FROM pg_namespace"),
    )
    assert after == before
    assert len(before[0]) == 3, "each login held a limit settle() writes"
    assert await _has(db_session, STAND_IN)
