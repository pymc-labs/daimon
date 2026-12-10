"""The roles the store's migration creates and what each may do, proven from the app's side."""

from __future__ import annotations

import secrets
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager

import pytest
from daimon.adapters.mcp.data_store import prepare_data_store
from daimon.core._models import Base
from daimon.core.audience import AccessExpr, scope
from daimon.core.data_store.login import audit_read_role
from daimon.core.ids import TenantId
from daimon.data.store import (
    MAIN_VIEWS,
    DataLoginError,
    check_data_login,
    check_same_database,
    install_optional,
    reader_role,
)
from daimon.data.store.search import VECTOR_SEARCH
from daimon.testing.data_template import (
    DataTemplate,
    MigrateAction,
    clone_database,
    drop_database,
    migrate,
    own_template,
    superuser,
)
from daimon.testing.data_world import DataDb, World, add_workspace
from daimon.testing.migrations import load_migration
from daimon.testing.sources.chat_world import at, publish, run
from daimon.testing.sources.made_up_chat import MadeUpChat
from daimon.testing.world import WORLD
from daimon.testing.world.app_role import APP_ROLE_PASSWORD, create_login, grant_groups
from sqlalchemy import Connection, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

STORE = load_migration("data_store")
DIRECTORY = load_migration("data_source_and_directory")
FACTS = load_migration("identity_fact_views")
BUDGET = load_migration("discord_rate_budget")
COPY = load_migration("copy_work")
SCRUB = load_migration("data_scrub")
REVIEW = load_migration("delete_review")
ERASED = load_migration("erased_accounts")
RECEIPTS = load_migration("receipt_accounts")
GROUPS: tuple[str, ...] = STORE.GROUPS
#: Each view of a table of main's, and that table, from the migrations that make them: the
#: store's (main's per-room rules) and the identity facts'.
VIEWS_OF: dict[str, str] = {
    view: table
    for made_by in (STORE, FACTS)
    for view, table in zip(made_by.MAIN_VIEWS, made_by.MAIN_READS, strict=True)
}
#: Each view with the columns it shows at the head: `data_store`'s, then each later
#: migration's that made or changed a view, in the chain's order.
VIEW_COLUMNS: dict[str, tuple[str, ...]] = {
    **STORE.MAIN_VIEW_COLUMNS,
    **load_migration("discord_audience_changes").MAIN_VIEW_COLUMNS,
    **load_migration("directory_fence").MAIN_VIEW_COLUMNS,
    **load_migration("main_facts_age").MAIN_VIEW_COLUMNS,
    **FACTS.MAIN_VIEW_COLUMNS,
}
#: The tables in `public` the store's own migrations create: the only ones in main's schema its
#: roles may hold a grant on. The directory's and the change journal's, each under its own row
#: rule.
OWN_PUBLIC_TABLES: frozenset[str] = frozenset(
    {*DIRECTORY.DIRECTORY_TABLES, load_migration("change_journal").TABLE.removeprefix("public.")}
)
#: The directory's trigger functions.
DIRECTORY_FUNCTIONS = DIRECTORY.FUNCTIONS
#: Every right a role may hold on a table or a view.
TABLE_RIGHTS = ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER")


async def test_the_app_login_is_plain_and_joins_only_the_groups_it_needs(
    app: AsyncEngine, data_template: DataTemplate
) -> None:
    async with app.connect() as conn:
        me = (
            await conn.execute(
                text(
                    "SELECT rolsuper, rolbypassrls, rolcreaterole, rolcreatedb FROM pg_roles "
                    "WHERE rolname = current_user"
                )
            )
        ).one()
        member_of = {
            r[0]: (r[1], r[2])
            for r in (
                await conn.execute(
                    text(
                        "SELECT g.rolname, m.inherit_option, m.set_option FROM pg_auth_members m "
                        "JOIN pg_roles g ON g.oid = m.roleid "
                        "WHERE m.member = (SELECT oid FROM pg_roles WHERE rolname = current_user)"
                    )
                )
            ).all()
        }
        groups = (
            await conn.execute(
                text(
                    "SELECT rolname, rolcanlogin, rolsuper, rolbypassrls, rolcreaterole, rolinherit "
                    "FROM pg_roles WHERE starts_with(rolname, :p) AND rolname <> :login"
                ),
                {"p": f"{data_template.prefix}daimon_", "login": data_template.app_role},
            )
        ).all()
    assert tuple(me) == (False, False, False, False)
    p = data_template.prefix
    assert member_of == {
        f"{p}daimon_app": (True, True),
        f"{p}daimon_data_write": (True, True),
        reader_role(): (False, True),
    }, "the reader role is reachable only by SET ROLE, never inherited"
    assert {g[0] for g in groups} == {f"{p}{g}" for g in GROUPS}
    assert all(not any(g[1:5]) and g[5] is False for g in groups), "NOLOGIN, no powers, NOINHERIT"


async def test_the_owner_reads_and_writes_no_row_under_force(data_db: DataDb, world: World) -> None:
    await world.write(AccessExpr.of(["public"]))
    chat = MadeUpChat()
    chat.say(WORLD.general, at(5), "alice", "hello")
    await publish(world, chat)
    await run(world, chat)
    tables = (
        *(f"data.{table}" for table in STORE.TABLES),
        *DIRECTORY.SOURCE_TABLES,
        *(f"data.{table}" for table in COPY.TABLES),
        *(f"data.{table}" for table in SCRUB.TABLES),
        *(f"data.{table}" for table in REVIEW.SOURCE_TABLES),
        *(f"data.{table}" for table in ERASED.TABLES),
        *(f"public.{table}" for table in DIRECTORY.DIRECTORY_TABLES),
    )
    owner = data_db.engine(data_db.template.migrate_role)
    try:
        async with owner.begin() as conn:
            await scope(conn, world.tenant_id)
            for table in tables:
                count = (await conn.execute(text(f"SELECT count(*) FROM {table}"))).scalar()
                assert count == 0, f"the owner reads no row of {table}"
        for sql in (
            "INSERT INTO data.sources (id, tenant_id, kind, connection) "
            "VALUES (gen_random_uuid(), :t, 'chat', 'x')",
            "INSERT INTO public.dir_generations (tenant_id, generation) VALUES (:t, 2)",
        ):
            with pytest.raises(DBAPIError, match="row-level security"):
                async with owner.begin() as conn:
                    await scope(conn, world.tenant_id)
                    await conn.execute(text(sql), {"t": world.tenant_id})
    finally:
        await owner.dispose()


async def test_the_store_migrations_change_no_grant_on_mains_tables_and_no_default(
    app: AsyncEngine, data_template: DataTemplate
) -> None:
    """The store's migrations grant and revoke only on objects they create: no role of the
    store's holds any grant on a table of main's, and no default privilege names one. The
    one column grant, the definer's read of an account's id and workspace, is checked with the
    receipts' fence that needs it."""
    like = {"p": data_template.prefix.replace("_", "\\_") + "daimon\\_%"}
    async with app.connect() as conn:
        granted = await conn.execute(
            text(
                "SELECT DISTINCT c.relname FROM pg_class c "
                "JOIN pg_namespace n ON n.oid = c.relnamespace, aclexplode(c.relacl) a "
                "JOIN pg_roles r ON r.oid = a.grantee "
                "WHERE n.nspname = 'public' AND r.rolname LIKE :p"
            ),
            like,
        )
        defaults = await conn.execute(
            text(
                "SELECT count(*) FROM pg_default_acl d, aclexplode(d.defaclacl) a "
                "JOIN pg_roles r ON r.oid = a.grantee WHERE r.rolname LIKE :p"
            ),
            like,
        )
        assert {row[0] for row in granted.all()} <= OWN_PUBLIC_TABLES
        assert defaults.scalar() == 0
    assert not OWN_PUBLIC_TABLES & set(Base.metadata.tables), "the store's own, none of main's"


async def test_the_store_login_reaches_mains_tables_only_through_their_workspace_views(
    app: AsyncEngine, data_template: DataTemplate
) -> None:
    """No role of the store's, the login or any of its five groups, holds a right on any table
    of main's. The login reads exactly the views of main's tables (`MAIN_VIEWS`), and SQL sent
    straight to a table of main's on it, or to the accounts they name, is refused."""
    p = data_template.prefix
    roles = (data_template.app_role, *(f"{p}{g}" for g in GROUPS))
    async with app.connect() as conn:
        reached = await conn.execute(
            text(
                "SELECT r.who, c.relname, x.priv FROM pg_class c "
                "JOIN pg_namespace n ON n.oid = c.relnamespace, unnest(CAST(:roles AS text[])) "
                "AS r(who), unnest(CAST(:rights AS text[])) AS x(priv) "
                "WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p', 'v', 'm', 'f') "
                "AND has_table_privilege(r.who, c.oid, x.priv)"
            ),
            {"roles": list(roles), "rights": list(TABLE_RIGHTS)},
        )
        assert {(r[0], r[1], r[2]) for r in reached.all() if r[1] not in OWN_PUBLIC_TABLES} == set()
        views = await conn.execute(
            text(
                "SELECT n.nspname || '.' || c.relname FROM pg_class c "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = 'data' AND c.relkind = 'v' "
                "AND has_table_privilege(current_user, c.oid, 'SELECT')"
            )
        )
        assert set(views.scalars().all()) == set(MAIN_VIEWS)
        # Each view reads the columns it names from its table, by name and type: a column of
        # them missing from main's table, or of another type there, fails here on the database
        # this migration builds.
        columns = await conn.execute(
            text(
                "SELECT n.nspname || '.' || c.relname, a.attname, "
                "format_type(a.atttypid, a.atttypmod) FROM pg_attribute a "
                "JOIN pg_class c ON c.oid = a.attrelid "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE a.attnum > 0 AND NOT a.attisdropped "
                "AND n.nspname || '.' || c.relname = ANY(CAST(:r AS text[])) ORDER BY a.attnum"
            ),
            {"r": [*VIEWS_OF, *(f"public.{t}" for t in VIEWS_OF.values())]},
        )
        shapes: dict[str, dict[str, str]] = {}
        for relation, column, kind in columns.tuples():
            shapes.setdefault(relation, {})[column] = kind
        for view, table in VIEWS_OF.items():
            assert tuple(shapes.get(view, {})) == VIEW_COLUMNS[view], view
            for column, kind in shapes[view].items():
                assert shapes[f"public.{table}"].get(column) == kind, f"{view}.{column}"
    assert tuple(VIEWS_OF) == MAIN_VIEWS
    assert all(view.startswith("data.ws_") for view in MAIN_VIEWS), "a name of its own"
    for table in (*VIEWS_OF.values(), "accounts"):
        with pytest.raises(DBAPIError, match="permission denied"):
            async with app.begin() as conn:
                await conn.execute(text(f"SELECT count(*) FROM public.{table}"))


async def test_the_store_login_runs_the_discord_budget_only_through_its_functions(
    app: AsyncEngine, data_template: DataTemplate
) -> None:
    """The store's login may run the three budget functions, through its write group, and
    holds no right on the budget's tables. PUBLIC may run none of them; each runs as main's
    login, which owns the tables."""
    p = data_template.prefix
    roles = (data_template.app_role, *(f"{p}{g}" for g in GROUPS))
    async with app.connect() as conn:
        held = await conn.execute(
            text(
                "SELECT r.who, t.name, x.priv FROM unnest(CAST(:roles AS text[])) AS r(who), "
                "unnest(CAST(:tables AS text[])) AS t(name), "
                "unnest(CAST(:rights AS text[])) AS x(priv) "
                "WHERE has_table_privilege(r.who, 'public.' || t.name, x.priv)"
            ),
            {"roles": list(roles), "tables": list(BUDGET.TABLES), "rights": list(TABLE_RIGHTS)},
        )
        assert held.all() == []
        functions = await conn.execute(
            text(
                "SELECT f.sig, has_function_privilege(current_user, f.sig, 'EXECUTE'), "
                "has_function_privilege(:write, f.sig, 'EXECUTE'), p.prosecdef, "
                "pg_get_userbyid(p.proowner), coalesce(p.proacl::text[], '{}') "
                "FROM unnest(CAST(:f AS text[])) AS f(sig) "
                "JOIN pg_proc p ON p.oid = to_regprocedure(f.sig)"
            ),
            {"f": list(BUDGET.FUNCTIONS), "write": f"{p}daimon_data_write"},
        )
        rows = functions.tuples().all()
    assert len(rows) == len(BUDGET.FUNCTIONS) == 3
    for sig, mine, write, definer, owner, acl in rows:
        assert (mine, write, definer, owner) == (True, True, True, data_template.migrate_role), sig
        assert not any(grant.startswith("=") for grant in acl), f"PUBLIC may run {sig}"


async def test_the_receipts_fence_reads_only_whether_an_account_exists(
    app: AsyncEngine, data_template: DataTemplate
) -> None:
    """The receipts' fence runs as the definer group, which owns its two functions: the
    write group may run the hold, and nobody runs the trigger's function but its trigger. The
    store's one right on a table of main's is the definer's read of `accounts.id` and
    `accounts.tenant_id`, whether an account is in a workspace, and no other column; the
    store's login and its other groups read none of `accounts`. The lock's key is
    main's own function, which only the definer may run besides main's login."""
    p = data_template.prefix
    definer, write = f"{p}daimon_data_definer", f"{p}daimon_data_write"
    roles = [data_template.app_role, *(f"{p}{g}" for g in GROUPS)]
    async with app.connect() as conn:
        granted = await conn.execute(
            text(
                "SELECT r.rolname, c.relname, a.attname, x.privilege_type FROM pg_attribute a "
                "JOIN pg_class c ON c.oid = a.attrelid "
                "JOIN pg_namespace n ON n.oid = c.relnamespace, aclexplode(a.attacl) x "
                "JOIN pg_roles r ON r.oid = x.grantee "
                "WHERE n.nspname = 'public' AND r.rolname = ANY(CAST(:roles AS text[]))"
            ),
            {"roles": roles},
        )
        assert sorted(granted.tuples().all()) == [
            (definer, "accounts", "id", "SELECT"),
            (definer, "accounts", "tenant_id", "SELECT"),
        ]
        readable = await conn.execute(
            text(
                "SELECT r.who, a.attname FROM pg_attribute a, unnest(CAST(:roles AS text[])) "
                "AS r(who) WHERE a.attrelid = 'public.accounts'::regclass AND a.attnum > 0 "
                "AND NOT a.attisdropped AND has_column_privilege(r.who, a.attrelid, a.attnum, "
                "'SELECT, INSERT, UPDATE, REFERENCES')"
            ),
            {"roles": roles},
        )
        assert sorted(readable.tuples().all()) == [(definer, "id"), (definer, "tenant_id")]
        functions = await conn.execute(
            text(
                "SELECT f.sig, pg_get_userbyid(p.proowner), p.prosecdef, "
                "ARRAY(SELECT CASE x.grantee WHEN 0 THEN 'PUBLIC' "
                "ELSE pg_get_userbyid(x.grantee) END FROM aclexplode(p.proacl) x "
                "WHERE x.grantee <> p.proowner ORDER BY 1) "
                "FROM unnest(CAST(:f AS text[])) AS f(sig) "
                "JOIN pg_proc p ON p.oid = to_regprocedure(f.sig)"
            ),
            {"f": [RECEIPTS.LOCK, RECEIPTS.HOLD, RECEIPTS.RECEIPT]},
        )
        assert functions.tuples().all() == [
            (RECEIPTS.LOCK, data_template.migrate_role, False, [definer]),
            (RECEIPTS.HOLD, definer, True, [write]),
            (RECEIPTS.RECEIPT, definer, True, []),
        ]


async def _main_rows(owner: AsyncEngine, tenant_id: TenantId) -> None:
    """A row of the workspace in each of main's tables that a view shows, and the account
    they name, written by main's own login. Every workspace has the same platform id, link
    and group, so only the workspace tells them apart."""
    names = {"t": tenant_id, "a": uuid.uuid4()}
    async with owner.begin() as conn:
        for sql in (
            "INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:t, '{}')",
            "INSERT INTO feature_values (tenant_id, tier, key, value, surface) "
            "VALUES (:t, 'workspace', 'audience_hold', 'on', 'system')",
            "INSERT INTO discord_audience_state (tenant_id, complete) VALUES (:t, true)",
            "INSERT INTO discord_channel_audience (tenant_id, channel_id, contained, narrow, "
            "generation, computed_at) VALUES (:t, '1', true, false, 1, now())",
            "INSERT INTO accounts (id, tenant_id) VALUES (:a, :t)",
            "INSERT INTO platform_principals (tenant_id, platform, external_id, account_id) "
            "VALUES (:t, 'discord', '1001', :a)",
            "INSERT INTO cli_principals (id, tenant_id, os_user, account_id) "
            "VALUES (gen_random_uuid(), :t, 'alice', :a)",
            "INSERT INTO account_identities (tenant_id, account_id, provider, subject, proof) "
            "VALUES (:t, :a, 'notes', 'u-alice', 'admin')",
            "INSERT INTO workspace_file_revisions (tenant_id, revision, body, groups, digest, "
            "applied_by) VALUES (:t, 1, '{}', jsonb_build_object('finance', jsonb_build_array("
            "CAST(CAST(:a AS uuid) AS text))), 'd', 'test')",
        ):
            await conn.execute(text(sql), names)


async def test_a_workspace_view_shows_only_the_workspace_the_transaction_names(
    app: AsyncEngine, owner: AsyncEngine
) -> None:
    """With no workspace named, each view of main's tables shows no row; with one named, only
    that workspace's rows, though the login can name any workspace it likes."""
    a, b = await add_workspace(owner), await add_workspace(owner)
    for workspace in (a, b):
        await _main_rows(owner, workspace)
    for named in (None, a, b):
        async with app.begin() as conn:
            if named is not None:
                await scope(conn, named)
            for view in MAIN_VIEWS:
                column = "id" if view == "data.ws_tenants" else "tenant_id"
                rows = await conn.execute(text(f"SELECT {column} FROM {view}"))
                got = set(rows.scalars().all())
                assert got == (set() if named is None else {named}), f"{view} as {named}"


async def test_mains_change_counter_never_goes_back(app: AsyncEngine, owner: AsyncEngine) -> None:
    """Main's change counter only goes up, even on main's own login: a value set back would
    let a directory published under the lower mark match again. Raising it, and main's own
    writes that do not name it, still run; the store's login sees it through its view."""
    workspace, other = await add_workspace(owner), await add_workspace(owner)
    await _main_rows(owner, workspace)
    async with owner.begin() as conn:
        await conn.execute(
            text("UPDATE discord_audience_state SET changes = changes + 2 WHERE tenant_id = :t"),
            {"t": workspace},
        )
    for sql, refused in (
        ("UPDATE discord_audience_state SET changes = 1 WHERE tenant_id = :t", "never goes back"),
        ("UPDATE discord_audience_state SET changes = 0 WHERE tenant_id = :t", "never goes back"),
        (
            "INSERT INTO discord_audience_state (tenant_id, complete, changes) "
            "VALUES (:o, false, -1)",
            "ck_discord_audience_state_changes",
        ),
    ):
        with pytest.raises(DBAPIError, match=refused):
            async with owner.begin() as conn:
                await conn.execute(text(sql), {"t": workspace, "o": other})
    async with owner.begin() as conn:  # a publish names the generation, not the counter
        await conn.execute(
            text(
                "UPDATE discord_audience_state SET generation = generation + 1, complete = true "
                "WHERE tenant_id = :t"
            ),
            {"t": workspace},
        )
    async with app.begin() as conn:
        await scope(conn, workspace)
        mark = await conn.execute(
            text("SELECT generation, changes FROM data.ws_discord_audience_state")
        )
        assert tuple(mark.one()) == (1, 2)


@asynccontextmanager
async def _throwaway_roles(t: DataTemplate, *names: str) -> AsyncIterator[AsyncConnection]:
    """The superuser, with roles of this run's prefix that are dropped afterwards."""
    async with superuser(t.server) as su:
        try:
            yield su
        finally:
            for name in names:
                await su.execute(text(f"DROP ROLE IF EXISTS {name}"))


async def test_the_store_must_be_in_mains_own_database(
    data_db: DataDb, app: AsyncEngine, owner: AsyncEngine
) -> None:
    """A read binds main's per-room rules only when it reads them in its own transaction, so a
    store login that reaches another database (here a copy of main's under another name) is
    refused, naming the setting; one beside main's tables passes."""
    t = data_db.template
    copy = await clone_database(t, f"c{secrets.token_hex(4)}")
    elsewhere = create_async_engine(t.url(t.app_role, copy), poolclass=NullPool)
    try:
        async with owner.connect() as main:
            await check_same_database(main, app)
            with pytest.raises(DataLoginError, match="DAIMON_DATA_STORE__URL") as refused:
                await check_same_database(main, elsewhere)
        assert refused.value.code == "another_database"
    finally:
        await elsewhere.dispose()
        await drop_database(t, copy)


async def test_the_server_only_checks_the_store_at_start(
    data_template: DataTemplate, app: AsyncEngine, owner: AsyncEngine
) -> None:
    """At start the server checks the store's login, its read role and its database, and
    makes nothing: a database without the previous release's search by meaning stays without
    it. A store outside main's database stops the start, naming the setting."""
    main = async_sessionmaker(owner)
    elsewhere = create_async_engine(
        data_template.url(data_template.app_role, data_template.template), poolclass=NullPool
    )
    async with owner.begin() as conn:
        await conn.execute(text("DROP FUNCTION IF EXISTS data.search_vectors(text, integer)"))
    try:
        await prepare_data_store(main, app)
        async with app.connect() as conn:
            made = await conn.execute(text(f"SELECT to_regprocedure('{VECTOR_SEARCH}')"))
            assert made.scalar() is None, "the server added nothing"
        with pytest.raises(DataLoginError, match="DAIMON_DATA_STORE__URL") as refused:
            await prepare_data_store(async_sessionmaker(elsewhere), app)
        assert refused.value.code == "another_database"
    finally:
        await elsewhere.dispose()
        async with owner.begin() as conn:
            await conn.run_sync(install_optional)


async def test_a_data_login_without_its_groups_is_refused_with_the_step_to_take(
    app: AsyncEngine, data_db: DataDb, data_template: DataTemplate
) -> None:
    """Making the login and its memberships is the operator's step; the check names what is
    missing as the statements to run, and refuses a login above row rules."""
    p = data_template.prefix
    bare, above = f"{p}bare_login", f"{p}above_login"
    async with _throwaway_roles(data_template, bare, above) as su:
        for name, power in ((bare, ""), (above, " BYPASSRLS")):
            await su.execute(text(f"CREATE ROLE {name} LOGIN{power} PASSWORD 'daimon-app-test'"))
        await check_data_login(app)
        server = create_async_engine(
            data_template.server.set(drivername="postgresql+asyncpg", database=data_db.name)
        )
        migration_login = data_db.engine(data_template.migrate_role)
        try:
            for above_rules in (server, migration_login):  # a superuser; the tables' owner
                with pytest.raises(DataLoginError, match="bypasses row security or owns") as no:
                    await check_data_login(above_rules)
                assert no.value.code == "above_row_rules"
        finally:
            await server.dispose()
            await migration_login.dispose()
        for name in (bare, above):
            login = data_db.engine(name)
            try:
                with pytest.raises(DataLoginError) as refused:
                    await check_data_login(login)
            finally:
                await login.dispose()
            if name == above:
                assert refused.value.code == "above_row_rules"
                assert "bypasses row security or owns" in str(refused.value)
                continue
            assert refused.value.code == "missing_groups"
            for group in ("daimon_app", "daimon_data_write"):
                assert f"GRANT {p}{group} TO {bare};" in str(refused.value)
            assert f"GRANT {p}daimon_data_read TO {bare} WITH INHERIT FALSE, SET TRUE;" in str(
                refused.value
            )


#: What may make the store's login more than a login with its three groups, the statement the
#: refusal names to undo it, and what the test runs afterwards to undo it itself ({login}: the
#: login; {other}: a role outside the three; {group}: one of the three, shared by the run).
BEYOND_THE_THREE = (
    ("ALTER ROLE {login} CREATEROLE", "extra_powers", "ALTER ROLE {login} NOCREATEROLE;", ""),
    ("ALTER ROLE {login} CREATEDB", "extra_powers", "ALTER ROLE {login} NOCREATEDB;", ""),
    ("ALTER ROLE {login} REPLICATION", "extra_powers", "ALTER ROLE {login} NOREPLICATION;", ""),
    ("GRANT {other} TO {login}", "extra_groups", "REVOKE {other} FROM {login};", ""),
    # Reached through one of the three: the edge to revoke is the group's, not the login's.
    ("GRANT {other} TO {group}", "extra_groups", "REVOKE {other} FROM {group};", ""),
    (
        "GRANT pg_read_all_data TO {group} WITH INHERIT TRUE",
        "extra_groups",
        "REVOKE pg_read_all_data FROM {group};",
        "REVOKE pg_read_all_data FROM {group}",
    ),
)


@pytest.mark.parametrize(("change", "code", "statement", "undo"), BEYOND_THE_THREE)
async def test_a_data_login_with_a_power_or_a_group_beyond_its_three_is_refused(
    data_db: DataDb,
    data_template: DataTemplate,
    change: str,
    code: str,
    statement: str,
    undo: str,
) -> None:
    """The store's login is LOGIN and no other power, a member of its three groups and of
    nothing else, directly or through them; the check refuses anything more and names the
    grant that undoes it."""
    t = data_template
    names = {
        "login": f"{t.prefix}more_login",
        "other": f"{t.prefix}more_other",
        "group": t.group("daimon_app"),
    }
    async with _throwaway_roles(t, names["login"], names["other"]) as su:
        await create_login(su, names["login"])
        await grant_groups(su, names["login"], t.groups())
        await su.execute(text(f"CREATE ROLE {names['other']} NOLOGIN"))
        engine = data_db.engine(names["login"])
        try:
            await check_data_login(engine)  # the three groups and nothing more: accepted
            await su.execute(text(change.format(**names)))
            with pytest.raises(DataLoginError) as refused:
                await check_data_login(engine)
        finally:
            await engine.dispose()
            if undo:
                await su.execute(text(undo.format(**names)))
    assert refused.value.code == code
    assert statement.format(**names) in str(refused.value)


def _ensure(name: str) -> Callable[[Connection], None]:
    def run(conn: Connection) -> None:
        STORE.ensure_group_role(conn, name)

    return run


async def test_an_existing_role_is_accepted_only_when_it_is_safe(
    data_template: DataTemplate,
) -> None:
    p = data_template.prefix
    safe, login, member, fresh, reads = (
        f"{p}audit_{n}" for n in ("safe", "login", "member", "new", "reads")
    )
    async with _throwaway_roles(data_template, safe, login, member, fresh, reads) as su:
        for sql in (
            f"CREATE ROLE {member} NOLOGIN",
            f"CREATE ROLE {safe} NOLOGIN NOINHERIT",
            f"CREATE ROLE {login} LOGIN",
            f"GRANT {member} TO {safe}",
            f"CREATE ROLE {reads} NOLOGIN NOINHERIT",
            f"GRANT pg_read_all_data TO {reads}",
        ):
            await su.execute(text(sql))
        await su.run_sync(_ensure(fresh))  # made
        await su.run_sync(_ensure(fresh))  # then accepted
        await su.run_sync(_ensure(member))
        # A login role; a role that belongs to another role, or to a predefined one.
        for bad in (login, safe, reads):
            with pytest.raises(DBAPIError, match="unsafe existing data database role"):
                await su.run_sync(_ensure(bad))


def _lend(name: str) -> Callable[[Connection], None]:
    def run(conn: Connection) -> None:
        STORE.lend_role(conn, name)

    return run


def _hint(exc: DBAPIError) -> str:
    """The HINT the server sent with the error, which the driver keeps on its own error."""
    hint = getattr(exc.orig.__cause__ if exc.orig else None, "hint", None)
    return hint if isinstance(hint, str) else ""


async def _lent_to(su: AsyncConnection, role: str, login: str) -> set[tuple[bool, bool, bool, str]]:
    rows = await su.execute(
        text(
            "SELECT admin_option, inherit_option, set_option, grantor::regrole::text "
            "FROM pg_auth_members WHERE roleid = to_regrole(:r) AND member = to_regrole(:m)"
        ),
        {"r": role, "m": login},
    )
    return {(r[0], r[1], r[2], r[3]) for r in rows.all()}


async def test_a_login_that_may_not_make_or_lend_a_role_is_refused_with_the_statement_to_run(
    data_db: DataDb, data_template: DataTemplate
) -> None:
    """As a migration login that is not a superuser, as on a managed server: a role it made
    is lent to it with SET and without INHERIT; one another role made, which it holds no
    ADMIN on, is refused with the GRANT to run, and lent once that is run. A login without
    CREATEROLE is refused with the ALTER ROLE to run, and makes nothing."""
    t, p = data_template, data_template.prefix
    made, other, bare, never = (f"{p}lend_{n}" for n in ("made", "other", "bare", "never"))
    migrate = data_db.engine(t.migrate_role)
    async with _throwaway_roles(t, made, other, never, bare) as su:
        await su.execute(text(f"CREATE ROLE {other} NOLOGIN NOINHERIT"))
        await su.execute(text(f"CREATE ROLE {bare} LOGIN PASSWORD '{APP_ROLE_PASSWORD}'"))
        try:
            async with migrate.begin() as conn:
                await conn.run_sync(_ensure(made))
                await conn.run_sync(_lend(made))
            assert (False, False, True, t.migrate_role) in await _lent_to(su, made, t.migrate_role)
            lend_refused = f"may not hand objects to the group role {other}"
            with pytest.raises(DBAPIError, match=lend_refused) as refused:
                async with migrate.begin() as conn:
                    await conn.run_sync(_lend(other))
        finally:
            await migrate.dispose()
        statement = f"GRANT {other} TO {t.migrate_role} WITH ADMIN TRUE, INHERIT FALSE, SET FALSE"
        assert f"run {statement}." in _hint(refused.value)
        await su.execute(text(statement))
        migrate = data_db.engine(t.migrate_role)
        try:
            async with migrate.begin() as conn:
                await conn.run_sync(_lend(other))
        finally:
            await migrate.dispose()
        assert await _lent_to(su, other, t.migrate_role) == {
            (True, False, False, t.server.username),
            (False, False, True, t.migrate_role),
        }
        login = data_db.engine(bare)
        try:
            with pytest.raises(DBAPIError, match=f"cannot create the group role {never}") as no:
                async with login.begin() as conn:
                    await conn.run_sync(_ensure(never))
        finally:
            await login.dispose()
        assert f"run ALTER ROLE {bare} CREATEROLE" in _hint(no.value)
        made_anyway = await su.execute(text("SELECT to_regrole(:r)"), {"r": never})
        assert made_anyway.scalar() is None


async def test_the_login_check_audits_the_read_role_itself(
    app: AsyncEngine, data_template: DataTemplate
) -> None:
    """The read role every read switches to holds the views and nothing else. A read role
    that is a member of another role, or may create roles, is refused at start."""
    p = data_template.prefix
    shadow, other = f"{p}audit_read", f"{p}audit_other"
    async with _throwaway_roles(data_template, shadow, other) as su:
        for sql in (f"CREATE ROLE {shadow} NOLOGIN", f"CREATE ROLE {other} NOLOGIN"):
            await su.execute(text(sql))
        async with app.connect() as conn:
            await audit_read_role(conn, reader_role())  # the migrated one passes
            await audit_read_role(conn, shadow)
        for change, undo in (
            (f"GRANT {other} TO {shadow}", f"REVOKE {other} FROM {shadow}"),
            (f"ALTER ROLE {shadow} CREATEROLE", f"ALTER ROLE {shadow} NOCREATEROLE"),
        ):
            await su.execute(text(change))
            async with app.connect() as conn:
                with pytest.raises(DataLoginError, match="carries more than its views") as bad:
                    await audit_read_role(conn, shadow)
                assert bad.value.code == "unsafe_read_role"
            await su.execute(text(undo))


type Grant = tuple[str, str, int, bool, bool, bool]
"""A membership of the migration login: role, grantor, its catalog oid, ADMIN, INHERIT, SET."""


async def _grants(su: AsyncEngine, migrator: str) -> set[Grant]:
    """Every grant of a role to the migration login, as the catalog keeps it."""
    async with su.connect() as conn:
        rows = await conn.execute(
            text(
                "SELECT r.rolname, g.rolname, CAST(m.oid AS bigint), m.admin_option, "
                "m.inherit_option, m.set_option FROM pg_auth_members m "
                "JOIN pg_roles r ON r.oid = m.roleid JOIN pg_roles g ON g.oid = m.grantor "
                "WHERE m.member = to_regrole(:m)"
            ),
            {"m": migrator},
        )
        return {(r[0], r[1], r[2], r[3], r[4], r[5]) for r in rows.all()}


def _lent(grants: set[Grant], migrator: str) -> set[str]:
    """The groups the upgrade lends that the login granted itself with SET: the shape of what
    the upgrade lends."""
    lent = {g[0] for g in grants if g[1] == migrator and g[5]}
    return {role for role in lent if role.endswith(STORE.LENT)}


async def _recorded(su: AsyncEngine) -> int:
    async with su.connect() as conn:
        return (await conn.execute(text("SELECT count(*) FROM data.install_lent"))).scalar_one()


async def _run_as(engine: AsyncEngine, statements: list[str]) -> None:
    async with engine.begin() as conn:
        for statement in statements:
            await conn.execute(text(statement))


async def _main_views(su: AsyncEngine, app_group: str) -> int | None:
    """The store migration's views of main's tables that exist; none of main's tables is
    ever granted."""
    async with su.connect() as conn:
        granted = await conn.execute(
            text(
                "SELECT count(*) FROM pg_class c, aclexplode(c.relacl) a "
                "WHERE a.grantee = to_regrole(:g) AND c.relnamespace = 'public'::regnamespace "
                "AND c.relname <> ALL(:own)"
            ),
            {"g": app_group, "own": sorted(OWN_PUBLIC_TABLES)},
        )
        assert granted.scalar() == 0
        made = await conn.execute(
            text("SELECT count(to_regclass(v)) FROM unnest(CAST(:v AS text[])) AS v"),
            {"v": list(STORE.MAIN_VIEWS)},
        )
        return made.scalar()


async def _directory(su: AsyncEngine) -> int | None:
    """The source and directory tables and the directory's trigger functions that exist."""
    async with su.connect() as conn:
        made = await conn.execute(
            text(
                "SELECT (SELECT count(to_regclass(v)) FROM unnest(CAST(:v AS text[])) AS v) "
                "+ (SELECT count(to_regprocedure(f)) FROM unnest(CAST(:f AS text[])) AS f)"
            ),
            {
                "v": [*DIRECTORY.SOURCE_TABLES, *(f"public.{t}" for t in OWN_PUBLIC_TABLES)],
                "f": list(DIRECTORY_FUNCTIONS),
            },
        )
        return made.scalar()


EVERY = len(DIRECTORY.SOURCE_TABLES) + len(OWN_PUBLIC_TABLES) + len(DIRECTORY_FUNCTIONS)


@asynccontextmanager
async def _own_template(
    shared: DataTemplate,
) -> AsyncIterator[tuple[DataTemplate, AsyncEngine, AsyncEngine]]:
    """``own_template``'s template, as the superuser and as its migration login."""
    async with own_template(shared) as t:
        su = create_async_engine(t.server.set(drivername="postgresql+asyncpg", database=t.template))
        migrator = create_async_engine(t.url(t.migrate_role, t.template), poolclass=NullPool)
        try:
            yield t, su, migrator
        finally:
            await migrator.dispose()
            await su.dispose()


async def test_a_downgrade_takes_back_only_the_grants_its_upgrade_made(
    data_template: DataTemplate,
) -> None:
    """The upgrade lends the migration login the view owner and definer roles by making a
    grant of each (SET, without INHERIT), and records the grant's catalog identity. The
    downgrade revokes a recorded grant only while that same grant exists: one revoked by
    hand is skipped, and one made again later is a new grant, not the upgrade's. A grant
    from another grantor (the ADMIN the login holds on the groups it created) is a grant of
    its own, never touched. One step down drops only the source and directory tables and
    their functions, and one up makes them again, each leaving every grant as it was."""
    async with _own_template(data_template) as (t, su, migrator):
        name = t.template
        me = t.migrate_role
        own, given = t.group("daimon_data_view_owner"), t.group("daimon_data_definer")
        down = str(STORE.down_revision)
        assert await _directory(su) == EVERY
        held = await _grants(su, me)
        one_step: tuple[tuple[MigrateAction, str, int], ...] = (
            ("downgrade", str(DIRECTORY.down_revision), 0),
            ("upgrade", t.revision, EVERY),
        )
        for action, revision, made in one_step:
            await migrate(t, name, action, revision)
            assert await _directory(su) == made, f"one step: after the {action}"
            assert await _main_views(su, t.group("daimon_app")) == len(STORE.MAIN_VIEWS)
            assert await _grants(su, me) == held, "one step takes back nothing"
        # Whatever the template's own upgrade lent, a downgrade leaves no grant of the upgrade.
        await migrate(t, name, "downgrade", down)
        assert await _directory(su) == 0
        assert _lent(await _grants(su, me), me) == set()
        others = {g for g in await _grants(su, me) if g[1] != me}
        assert {(own, True), (given, True)} <= {(g[0], g[3]) for g in others}
        steps: tuple[tuple[MigrateAction, str, set[str]], ...] = (
            ("upgrade", t.revision, {own, given}),
            ("downgrade", down, set()),
            ("upgrade", t.revision, {own, given}),
        )
        for action, revision, lent in steps:
            await migrate(t, name, action, revision)
            grants = await _grants(su, me)
            assert _lent(grants, me) == lent, f"after the {action}"
            assert {g for g in grants if g[1] != me} == others, f"after the {action}"
            assert await _directory(su) == (EVERY if action == "upgrade" else 0)
        assert await _main_views(su, t.group("daimon_app")) == len(STORE.MAIN_VIEWS)
        assert await _recorded(su) == 2
        # Revoked by hand; revoked by hand and made again, a new grant of the same shape.
        again = f"GRANT {given} TO {me} WITH INHERIT FALSE, SET TRUE GRANTED BY {me}"
        await _run_as(migrator, [f"REVOKE {own} FROM {me}", f"REVOKE {given} FROM {me}", again])
        made_again = await _grants(su, me)
        await migrate(t, name, "downgrade", down)
        assert await _grants(su, me) == made_again
        await _run_as(migrator, [f"REVOKE {given} FROM {me}"])


async def test_a_grant_the_login_made_itself_is_used_with_set_and_refused_without(
    data_template: DataTemplate,
) -> None:
    """A grant of a group the migration login made itself before the upgrade is never changed:
    with SET the upgrade uses it as it is and records nothing, so the downgrade leaves it;
    without SET the upgrade refuses, naming the statement that gives it SET, and changes
    nothing. Once that statement is run, the upgrade uses the grant."""
    async with _own_template(data_template) as (t, su, migrator):
        name = t.template
        me = t.migrate_role
        own, given = t.group("daimon_data_view_owner"), t.group("daimon_data_definer")
        down = str(STORE.down_revision)
        await migrate(t, name, "downgrade", down)
        assert _lent(await _grants(su, me), me) == set()
        await _run_as(
            migrator,
            [
                f"GRANT {own} TO {me} WITH INHERIT TRUE, SET TRUE GRANTED BY {me}",
                f"GRANT {given} TO {me} WITH INHERIT TRUE, SET FALSE GRANTED BY {me}",
            ],
        )
        found = await _grants(su, me)
        with pytest.raises(DBAPIError, match=f"grant of the group role {given} it made") as no:
            await migrate(t, name, "upgrade", t.revision)
        statement = f"GRANT {given} TO {me} WITH SET TRUE GRANTED BY {me};"
        assert statement in _hint(no.value)
        assert await _grants(su, me) == found
        assert await _main_views(su, t.group("daimon_app")) == 0
        await _run_as(migrator, [statement.rstrip(";")])
        found = await _grants(su, me)
        await migrate(t, name, "upgrade", t.revision)
        assert await _grants(su, me) == found
        assert await _recorded(su) == 0
        await migrate(t, name, "downgrade", down)
        assert await _grants(su, me) == found


async def test_a_downgrade_by_another_login_is_refused_before_it_changes_anything(
    data_template: DataTemplate,
) -> None:
    """The downgrade takes back what its upgrade lent, as the login that lent it: run by a
    login without that login's rights, it refuses, naming it, and leaves the schema, the
    version and the memberships as they were."""
    t = data_template
    other = f"{t.prefix}other_migrator"
    name = await clone_database(t, f"o{secrets.token_hex(4)}")
    su = create_async_engine(t.server.set(drivername="postgresql+asyncpg", database=name))
    # The migrations after the store's own are not what this is about: their login takes
    # them back first.
    start = str(load_migration("data_source_and_directory").revision)
    try:
        await migrate(t, name, "downgrade", start)
        async with _throwaway_roles(t, other) as server:
            await create_login(server, other)
            async with su.connect() as conn:
                await conn.execute(text(f"GRANT SELECT, UPDATE ON alembic_version TO {other}"))
                await conn.commit()
            before = await _grants(su, t.migrate_role)
            try:
                with pytest.raises(DBAPIError, match=f"as {t.migrate_role}"):
                    await migrate(t, name, "downgrade", str(STORE.down_revision), login=other)
            finally:
                async with su.connect() as conn:
                    await conn.execute(text(f"REVOKE ALL ON alembic_version FROM {other}"))
                    await conn.commit()
        async with su.connect() as conn:
            version = await conn.scalar(text("SELECT version_num FROM alembic_version"))
        assert version == start
        assert await _main_views(su, t.group("daimon_app")) == len(STORE.MAIN_VIEWS)
        assert await _grants(su, t.migrate_role) == before
    finally:
        await su.dispose()
        await drop_database(t, name)


async def test_no_store_role_reaches_the_record_of_what_the_upgrade_lent(
    app: AsyncEngine, data_template: DataTemplate
) -> None:
    """The table where the upgrade records what it lent is the migration login's: no role of
    the store's holds a right on it, and its row rules are forced."""
    p = data_template.prefix
    roles = (data_template.app_role, *(f"{p}{g}" for g in GROUPS))
    async with app.connect() as conn:
        held = await conn.execute(
            text(
                "SELECT r.who, x.priv FROM unnest(CAST(:roles AS text[])) AS r(who), "
                "unnest(CAST(:rights AS text[])) AS x(priv) "
                "WHERE has_table_privilege(r.who, 'data.install_lent', x.priv)"
            ),
            {"roles": list(roles), "rights": list(TABLE_RIGHTS)},
        )
        assert held.all() == []
        forced = await conn.execute(
            text(
                "SELECT relrowsecurity AND relforcerowsecurity FROM pg_class "
                "WHERE oid = 'data.install_lent'::regclass"
            )
        )
        assert forced.scalar() is True
    for sql in ("SELECT * FROM data.install_lent", "DELETE FROM data.install_lent"):
        with pytest.raises(DBAPIError, match="permission denied"):
            async with app.begin() as conn:
                await conn.execute(text(sql))
