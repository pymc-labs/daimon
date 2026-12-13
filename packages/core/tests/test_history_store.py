"""The history store's migration: it builds on a database without the store's roles, a later
`settle()` hands the store to them once they exist, it builds the same when they exist first,
it refuses a role with more power than it needs, and every write proves its source's lock.

Each case builds the store in a schema of its own, with role names of its own, inside the
test's transaction, so nothing reaches another test or the database's own `history` schema.
`DAIMON_TEST_PGVECTOR=1` (the pgvector CI job) requires the meaning index to be built.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Callable
from typing import Any

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

pytestmark = pytest.mark.fresh_schema

MIGRATION = load_migration("history_store")
LATER = (
    load_migration("history_chat_copy"),
    load_migration("history_chat_upkeep"),
    load_migration("history_search"),
    load_migration("history_meaning_reads"),
)
TABLES = {
    "origins",
    "passes",
    "listing_seen",
    "messages",
    "items",
    "keys",
    "grants",
    "parts",
    "drive_tree",
    "recorder_collections",
    "receipts",
    "receipt_items",
    "erased_salts",
    "erased",
    "protocol",
    "callers",
}
# Functions the logins may run, by login; everything else in the schema is the owner's.
CALLERS: dict[str, set[str]] = {
    "sync_writer": {"lock_key", "next_stamp"},
    "reader": set(),
    "replayer": set(),
}


def _run(step: Callable[[], Any]) -> Callable[[Connection], Any]:
    def inner(sync: Connection) -> Any:
        with Operations.context(MigrationContext.configure(sync)):
            return step()

    return inner


def _names() -> tuple[str, Any]:
    """A schema and role names no other test uses."""
    tag = uuid.uuid4().hex[:10]
    return f"h_{tag}", MIGRATION.Roles(*(f"h{tag}_{role}" for role in MIGRATION.Roles._fields))


async def _install(db: AsyncSession, schema: str, roles: Any) -> list[str]:
    connection = await db.connection()
    return await connection.run_sync(_run(lambda: MIGRATION.install(schema, roles)))


async def _settle(db: AsyncSession, schema: str, roles: Any) -> list[str]:
    connection = await db.connection()
    return await connection.run_sync(_run(lambda: MIGRATION.settle(schema, roles)))


async def _make_roles(db: AsyncSession, roles: Any, **override: str) -> None:
    """The roles as the infrastructure makes them; `override` replaces one role's options."""
    for field in MIGRATION.Roles._fields:
        options = (
            "NOLOGIN NOINHERIT" if field == "definer" else "LOGIN NOINHERIT CONNECTION LIMIT 3"
        )
        await db.execute(
            text(f'CREATE ROLE "{getattr(roles, field)}" {override.get(field, options)}')
        )


async def _all(db: AsyncSession, sql: str, **params: Any) -> list[tuple[Any, ...]]:
    return [tuple(row) for row in await db.execute(text(sql), params)]


async def _one(db: AsyncSession, sql: str, **params: Any) -> Any:
    return (await db.execute(text(sql), params)).scalar_one()


async def _owners(db: AsyncSession, schema: str) -> dict[str, str]:
    """Who owns each table, sequence and function of the store."""
    return dict(
        await _all(
            db,
            "SELECT c.relname, pg_get_userbyid(c.relowner) FROM pg_class c"
            " WHERE c.relnamespace = CAST(:s AS regnamespace) AND c.relkind IN ('r', 'S')"
            " UNION ALL SELECT p.proname, pg_get_userbyid(p.proowner) FROM pg_proc p"
            " WHERE p.pronamespace = CAST(:s AS regnamespace)",
            s=schema,
        )
    )


async def _vector_installed(db: AsyncSession) -> bool:
    installed = bool(await _one(db, "SELECT count(*) FROM pg_extension WHERE extname = 'vector'"))
    if os.environ.get("DAIMON_TEST_PGVECTOR") == "1":
        assert installed, "the pgvector job's server must have pgvector"
    return installed


async def _as(db: AsyncSession, role: str, sql: str) -> Any:
    """`sql`'s value as `role`, or "denied"; nothing it does outlives the call."""
    nested = await db.begin_nested()
    try:
        await db.execute(text(f'SET LOCAL ROLE "{role}"'))
        return (await db.execute(text(sql))).scalar()
    except DBAPIError as err:
        assert "permission denied" in str(err), err
        return "denied"
    finally:
        await nested.rollback()


async def test_the_store_builds_on_a_database_without_its_roles(db_session: AsyncSession) -> None:
    schema, roles = _names()
    missing = await _install(db_session, schema, roles)

    me = await _one(db_session, "SELECT current_user")
    vector = await _vector_installed(db_session)
    assert missing == [
        f'no role "{roles.definer}": the store stays owned by "{me}"',
        f'no role "{roles.sync_writer}"',
        f'no role "{roles.reader}"',
        f'no role "{roles.replayer}"',
        *([] if vector else ["no pgvector: search by meaning is off"]),
    ]
    owners = await _owners(db_session, schema)
    assert set(owners) >= TABLES
    assert set(owners.values()) == {me}
    near = await _one(db_session, "SELECT to_regclass(:i) IS NOT NULL", i=f"{schema}.parts_near")
    assert near == vector
    # Nobody but the owner runs a store function until it is settled onto its roles.
    public = await _one(
        db_session,
        "SELECT count(*) FROM pg_proc p WHERE p.pronamespace = CAST(:s AS regnamespace)"
        " AND has_function_privilege('public', p.oid, 'EXECUTE')",
        s=schema,
    )
    assert public == 0
    # A second settle changes nothing and says the same.
    assert await _settle(db_session, schema, roles) == missing


@pytest.mark.parametrize("roles_first", [True, False], ids=["roles-first", "roles-later"])
async def test_the_store_settles_onto_its_roles(
    db_session: AsyncSession, roles_first: bool
) -> None:
    schema, roles = _names()
    if roles_first:
        await _make_roles(db_session, roles)
        missing = await _install(db_session, schema, roles)
    else:
        await _install(db_session, schema, roles)
        await _make_roles(db_session, roles)
        missing = await _settle(db_session, schema, roles)

    vector = await _vector_installed(db_session)
    assert missing == ([] if vector else ["no pgvector: search by meaning is off"])
    me = await _one(db_session, "SELECT current_user")
    owners = await _owners(db_session, schema)
    # The login that runs Daimon keeps the schema, `callers` and `settle` itself.
    assert {name for name, owner in owners.items() if owner != roles.definer} == {
        "callers",
        "settle",
    }
    assert (
        await _one(
            db_session,
            "SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = :s",
            s=schema,
        )
        == me
    )
    near = await _one(db_session, "SELECT to_regclass(:i) IS NOT NULL", i=f"{schema}.parts_near")
    assert near == vector

    functions = {name for name, owner in owners.items() if owner == roles.definer} - TABLES
    for field, allowed in CALLERS.items():
        login = getattr(roles, field)
        granted = {
            name
            for name in functions | {"settle"}
            if await _one(
                db_session,
                "SELECT bool_or(has_function_privilege(:r, p.oid, 'EXECUTE')) FROM pg_proc p"
                " WHERE p.pronamespace = CAST(:s AS regnamespace) AND p.proname = :n",
                r=login,
                s=schema,
                n=name,
            )
        }
        assert granted == allowed, field
        settings = await _one(
            db_session,
            "SELECT setconfig FROM pg_db_role_setting WHERE setrole = CAST(:r AS regrole)"
            " AND setdatabase = (SELECT oid FROM pg_database WHERE datname = current_database())",
            r=f'"{login}"',
        )
        assert "idle_in_transaction_session_timeout=10s" in settings
        assert "lock_timeout=5s" in settings
        assert ("plan_cache_mode=force_custom_plan" in settings) == (field != "sync_writer")

    # What the logins can do, tried as each: the writer takes a stamp; nobody reads a table
    # or settles the store.
    assert isinstance(
        await _as(db_session, roles.sync_writer, f"SELECT {schema}.next_stamp()"), int
    )
    for login in (roles.sync_writer, roles.reader, roles.replayer):
        assert await _as(db_session, login, f"SELECT count(*) FROM {schema}.messages") == "denied"
        assert await _as(db_session, login, f"SELECT {schema}.settle()") == "denied"
    assert await _as(db_session, roles.reader, f"SELECT {schema}.next_stamp()") == "denied"
    # Settling again is a no-op.
    assert await _settle(db_session, schema, roles) == missing
    assert await _owners(db_session, schema) == owners


_SETTINGS = {
    "sync_writer": {"idle_in_transaction_session_timeout": "10s", "lock_timeout": "5s"},
    "reader": {
        "idle_in_transaction_session_timeout": "10s",
        "lock_timeout": "5s",
        "statement_timeout": "30s",
        "plan_cache_mode": "force_custom_plan",
    },
    "replayer": {
        "idle_in_transaction_session_timeout": "10s",
        "lock_timeout": "5s",
        "statement_timeout": "120s",
        "plan_cache_mode": "force_custom_plan",
    },
}


@pytest.mark.parametrize("admin", [False, True], ids=["no-admin-on-logins", "admin-on-logins"])
async def test_a_migrating_login_that_is_not_a_superuser_settles_the_store(
    db_session: AsyncSession, admin: bool
) -> None:
    """As a managed database runs it: the login that migrates may create roles and SET ROLE
    to the owner, but another login made the three logins, so it holds ADMIN on none of
    them unless granted. Time limits it may not set are reported, never raised."""
    schema, roles = _names()
    migrator = f"{roles.definer}_migrator"
    await _make_roles(db_session, roles)  # made by another role: the migrator has no ADMIN
    database = await _one(db_session, "SELECT current_database()")
    here = await _one(db_session, "SELECT current_schema()")
    for sql in (
        f'CREATE ROLE "{migrator}" LOGIN NOSUPERUSER CREATEROLE NOINHERIT',
        f'GRANT CREATE ON DATABASE "{database}" TO "{migrator}"',
        f'GRANT USAGE ON SCHEMA "{here}" TO "{migrator}"',
        f'GRANT REFERENCES ON "{here}".tenants TO "{migrator}"',
        f'GRANT "{roles.definer}" TO "{migrator}" WITH SET TRUE, INHERIT FALSE, ADMIN FALSE',
    ):
        await db_session.execute(text(sql))
    offered = await _one(
        db_session, "SELECT count(*) > 0 FROM pg_available_extensions WHERE name = 'vector'"
    )
    if admin:
        for login in (roles.sync_writer, roles.reader, roles.replayer):
            await db_session.execute(
                text(f'GRANT "{login}" TO "{migrator}" WITH ADMIN TRUE, SET FALSE, INHERIT FALSE')
            )
        if offered:  # as a managed service's admin may have done
            await db_session.execute(text("CREATE EXTENSION IF NOT EXISTS vector SCHEMA public"))
    await db_session.execute(text(f'SET LOCAL ROLE "{migrator}"'))
    # Without the extension the migrator may not add it (pgvector is not a trusted
    # extension): that is reported as search by meaning being off, never raised.
    missing = await _install(db_session, schema, roles)
    await db_session.execute(text("RESET ROLE"))

    vector = bool(
        await _one(db_session, "SELECT count(*) FROM pg_extension WHERE extname = 'vector'")
    )
    if os.environ.get("DAIMON_TEST_PGVECTOR") == "1" and admin:
        assert vector, "the pgvector job's server must have pgvector"
    statements = [
        f"ALTER ROLE {getattr(roles, field)} IN DATABASE {database} SET {name} = '{value}'"
        for field, wanted in _SETTINGS.items()
        for name, value in wanted.items()
    ]
    expected = (
        []
        if admin
        else [
            f'role "{getattr(roles, field)}": "{migrator}" may not set its {name}; an admin of'
            f" the role should run: {statement}"
            for (field, name), statement in zip(
                ((f, n) for f, wanted in _SETTINGS.items() for n in wanted),
                statements,
                strict=True,
            )
        ]
    )
    assert missing == expected + ([] if vector else ["no pgvector: search by meaning is off"])

    # Handed over all the same: the owner role owns all but `callers` and `settle`, and each
    # login runs only its own functions, whoever granted them.
    owners = await _owners(db_session, schema)
    assert {name for name, owner in owners.items() if owner != roles.definer} == {
        "callers",
        "settle",
    }
    assert {owners["callers"], owners["settle"]} == {migrator}
    functions = {name for name, owner in owners.items() if owner == roles.definer} - TABLES
    for field, allowed in CALLERS.items():
        granted = {
            name
            for name in functions | {"settle"}
            if await _one(
                db_session,
                "SELECT bool_or(has_function_privilege(:r, p.oid, 'EXECUTE')) FROM pg_proc p"
                " WHERE p.pronamespace = CAST(:s AS regnamespace) AND p.proname = :n",
                r=getattr(roles, field),
                s=schema,
                n=name,
            )
        }
        assert granted == allowed, field
    assert isinstance(
        await _as(db_session, roles.sync_writer, f"SELECT {schema}.next_stamp()"), int
    )
    near = await _one(db_session, "SELECT to_regclass(:i) IS NOT NULL", i=f"{schema}.parts_near")
    assert near == vector

    async def settings() -> dict[str, set[str]]:
        rows = await _all(
            db_session,
            "SELECT r.rolname, d.setconfig FROM pg_db_role_setting d"
            " JOIN pg_roles r ON r.oid = d.setrole WHERE r.rolname = ANY(:r)",
            r=[roles.sync_writer, roles.reader, roles.replayer],
        )
        return {name: set(config) for name, config in rows}

    landed = {
        getattr(roles, field): {f"{n}={v}" for n, v in wanted.items()}
        for field, wanted in _SETTINGS.items()
    }
    assert await settings() == (landed if admin else {})
    if not admin:
        # An admin of the roles runs the reported statements; settling again reports nothing.
        for statement in statements:
            await db_session.execute(text(statement))
    await db_session.execute(text(f'SET LOCAL ROLE "{migrator}"'))
    again = await _settle(db_session, schema, roles)
    await db_session.execute(text("RESET ROLE"))
    assert again == ([] if vector else ["no pgvector: search by meaning is off"])
    assert await settings() == landed

    await db_session.execute(text(f'SET LOCAL ROLE "{migrator}"'))
    # The later store migrations run as the same login: the chat upkeep's index on a table
    # the owner role holds is built as that role, and the migrator's own role comes back.
    connection = await db_session.connection()
    for later in LATER:
        await connection.run_sync(_run(lambda m=later: m.install(schema, roles)))
    index = "SELECT pg_get_userbyid(c.relowner) FROM pg_class c WHERE c.oid = to_regclass(:i)"
    assert await _one(db_session, index, i=f"{schema}.messages_room_id") == roles.definer
    assert await _one(db_session, "SELECT current_user") == migrator
    await connection.run_sync(_run(lambda: LATER[1].uninstall(schema)))
    assert await _one(db_session, "SELECT to_regclass(:i)", i=f"{schema}.messages_room_id") is None
    assert await _one(db_session, "SELECT current_user") == migrator
    await connection.run_sync(_run(lambda: LATER[1].install(schema, roles)))
    # The search's table is handed to the owner role, and its downgrade drops it as that role.
    seen = "SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = to_regclass(:t)"
    assert await _one(db_session, seen, t=f"{schema}.seen") == roles.definer
    await connection.run_sync(_run(lambda: LATER[2].uninstall(schema)))
    assert await _one(db_session, "SELECT to_regclass(:t)", t=f"{schema}.seen") is None
    assert await _one(db_session, "SELECT current_user") == migrator
    await connection.run_sync(_run(lambda: LATER[2].install(schema, roles)))
    # The meaning search replaces `settle` as the login that owns it and `put_message` as
    # the owner role, and its downgrade puts both back as the same.
    for step in (LATER[3].uninstall, LATER[3].install):
        await connection.run_sync(_run(lambda s=step: s(schema, roles)))
        assert await _one(db_session, "SELECT current_user") == migrator
    owners = await _owners(db_session, schema)
    assert (owners["settle"], owners["put_message"]) == (migrator, roles.definer)
    await db_session.execute(text("RESET ROLE"))


@pytest.mark.parametrize(
    ("role", "options"),
    [
        ("reader", "LOGIN INHERIT CONNECTION LIMIT 3"),
        ("sync_writer", "LOGIN NOINHERIT"),
        ("replayer", "LOGIN NOINHERIT BYPASSRLS CONNECTION LIMIT 3"),
        ("definer", "LOGIN NOINHERIT"),
    ],
    ids=["inherits", "no-connection-limit", "bypasses-row-security", "owner-logs-in"],
)
async def test_settle_refuses_a_role_with_more_power_than_it_needs(
    db_session: AsyncSession, role: str, options: str
) -> None:
    schema, roles = _names()
    await _install(db_session, schema, roles)
    await _make_roles(db_session, roles, **{role: options})
    with pytest.raises(DBAPIError, match="has more power than it needs"):
        await _settle(db_session, schema, roles)


async def test_settle_refuses_a_login_that_belongs_to_another_role(
    db_session: AsyncSession,
) -> None:
    schema, roles = _names()
    await _install(db_session, schema, roles)
    await _make_roles(db_session, roles)
    await db_session.execute(text(f'GRANT "{roles.definer}" TO "{roles.reader}"'))
    with pytest.raises(DBAPIError, match=f'"{roles.reader}" has more power'):
        await _settle(db_session, schema, roles)


async def test_every_write_proves_it_holds_its_source_lock(db_session: AsyncSession) -> None:
    schema, roles = _names()
    await _install(db_session, schema, roles)
    tenant = str(uuid.uuid4())
    guard = text(f"SELECT {schema}._guard(CAST(:t AS uuid), 'discord')").bindparams(t=tenant)

    async def refused() -> str:
        nested = await db_session.begin_nested()
        try:
            await db_session.execute(guard)
        except DBAPIError as err:
            return str(err)
        finally:
            await nested.rollback()
        return ""

    assert "protocol is not the history store" in await refused()
    await db_session.execute(text("SELECT set_config('daimon.history_sync_protocol', '1', true)"))
    assert "does not hold the history lock of discord" in await refused()
    # Another source's lock is not this one's.
    await db_session.execute(
        text(f"SELECT pg_advisory_xact_lock({schema}.lock_key(CAST(:t AS uuid), 'meetings'))"),
        {"t": tenant},
    )
    assert "does not hold the history lock of discord" in await refused()
    # A shared hold of this source's lock would let a second writer in.
    await db_session.execute(
        text(
            f"SELECT pg_advisory_xact_lock_shared({schema}.lock_key(CAST(:t AS uuid), 'discord'))"
        ),
        {"t": tenant},
    )
    assert "does not hold the history lock of discord" in await refused()
    await db_session.execute(
        text(f"SELECT pg_advisory_xact_lock({schema}.lock_key(CAST(:t AS uuid), 'discord'))"),
        {"t": tenant},
    )
    await db_session.execute(guard)
    assert await _one(db_session, "SELECT current_setting('daimon.tenant_id')") == tenant


async def test_the_migration_undoes_and_redoes_cleanly(db_session: AsyncSession) -> None:
    """The real steps on the real schema name, in this test's transaction."""
    connection = await db_session.connection()
    if await _one(db_session, "SELECT to_regnamespace('history') IS NULL"):
        await connection.run_sync(_run(MIGRATION.upgrade))
    await connection.run_sync(_run(MIGRATION.downgrade))
    assert await _one(db_session, "SELECT to_regnamespace('history') IS NULL")
    await connection.run_sync(_run(MIGRATION.upgrade))
    assert set(await _owners(db_session, "history")) >= TABLES
