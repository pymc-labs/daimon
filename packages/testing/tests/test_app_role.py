"""The app's test login: what it is, what a row policy lets it read, and its setup.

Roles belong to the whole Postgres cluster, which parallel workers and worktrees share. These
tests leave `daimon_app_test` as they find it: a test that creates a role gives it a
throwaway name and drops it at the end. An owner that cannot create roles skips every test
here, with one message. Each test runs in well under a second.
"""

import asyncio
import uuid
from collections.abc import AsyncIterator

import pytest
from daimon.testing.db import DatabasePreflight, build_test_engine, sibling_nullpool_engine
from daimon.testing.world.app_role import (
    APP_ROLE,
    APP_ROLE_PASSWORD,
    GroupGrant,
    app_role_url,
    create_login,
    grant_groups,
    prepare_app_role,
    skip_unless_owner_creates_roles,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from sqlalchemy.pool import NullPool

#: `tenant_scope`, main's row policy on a workspace's rows (migration `0147_long_jobs`).
TENANT_SCOPE = (
    "CREATE POLICY tenant_scope ON {table} USING (tenant_id = "
    "NULLIF(current_setting('daimon.tenant_id', true), '')::uuid) WITH CHECK (tenant_id = "
    "NULLIF(current_setting('daimon.tenant_id', true), '')::uuid)"
)


def _throwaway(kind: str) -> str:
    return f"world_{kind}_{uuid.uuid4().hex[:12]}"


async def _drop_roles(owner: AsyncEngine, *roles: str) -> None:
    async with owner.begin() as conn:
        for role in roles:
            exists = await conn.scalar(
                text("SELECT 1 FROM pg_roles WHERE rolname = :r"), {"r": role}
            )
            if exists:
                await conn.execute(text(f'DROP OWNED BY "{role}"'))
                await conn.execute(text(f'DROP ROLE "{role}"'))


@pytest.fixture
async def throwaway_roles(db_engine: AsyncEngine) -> AsyncIterator[list[str]]:
    """Role names a test creates; each one that exists is dropped, with what it owns, at the end.

    An owner that cannot create roles skips the test here, as the app's login fixture does."""
    await skip_unless_owner_creates_roles(db_engine)
    roles: list[str] = []
    yield roles
    await _drop_roles(db_engine, *roles)


async def test_the_app_role_is_neither_superuser_nor_bypassrls(
    app_role_engine: AsyncEngine,
) -> None:
    async with app_role_engine.connect() as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT current_user, current_setting('is_superuser'), rolbypassrls "
                    "FROM pg_roles WHERE rolname = current_user"
                )
            )
        ).one()
    assert tuple(row) == (APP_ROLE, "off", False)


async def test_the_app_role_reads_only_its_workspace_rows(
    db_engine: AsyncEngine, app_role_engine: AsyncEngine, db_schema: str
) -> None:
    table = _throwaway("rows")
    qualified = f'"{db_schema}"."{table}"'
    workspace_a, workspace_b = uuid.uuid4(), uuid.uuid4()
    try:
        async with db_engine.begin() as conn:
            await conn.execute(
                text(f"CREATE TABLE {qualified} (name text, tenant_id uuid NOT NULL)")
            )
            # The rows go in before FORCE: a local owner is bound by the policy once it is on.
            await conn.execute(
                text(f"INSERT INTO {qualified} VALUES ('a', :a), ('b', :b)"),
                {"a": workspace_a, "b": workspace_b},
            )
            for switch in ("ENABLE", "FORCE"):
                await conn.execute(text(f"ALTER TABLE {qualified} {switch} ROW LEVEL SECURITY"))
            await conn.execute(text(TENANT_SCOPE.format(table=qualified)))
            await conn.execute(text(f'GRANT SELECT ON {qualified} TO "{APP_ROLE}"'))

        async def read(workspace: uuid.UUID | None) -> list[str]:
            async with app_role_engine.begin() as conn:
                if workspace is not None:
                    await conn.execute(
                        text("SELECT set_config('daimon.tenant_id', :w, true)"),
                        {"w": str(workspace)},
                    )
                return list((await conn.execute(text(f'SELECT name FROM "{table}"'))).scalars())

        assert await read(workspace_a) == ["a"]
        assert await read(workspace_b) == ["b"]
        assert await read(None) == []
    finally:
        async with db_engine.begin() as conn:
            await conn.execute(text(f"DROP TABLE IF EXISTS {qualified}"))


async def _backend_pid(conn: AsyncConnection) -> int:
    pid = await conn.scalar(text("SELECT pg_backend_pid()"))
    assert isinstance(pid, int)
    return pid


async def _wait_until_blocked(watcher: AsyncConnection, waiting: int, holder: int) -> None:
    """Return once `waiting`'s backend waits on `holder`'s lock (a few milliseconds)."""
    for _ in range(500):
        blockers = await watcher.scalar(text("SELECT pg_blocking_pids(:p)"), {"p": waiting})
        if blockers and holder in blockers:
            return
        await asyncio.sleep(0.002)
    raise AssertionError("the second worker never waited on the first")


async def test_two_workers_creating_the_test_login_at_once_both_succeed(
    db_engine: AsyncEngine, throwaway_roles: list[str]
) -> None:
    """Two workers create one login at once. The first holds its CREATE ROLE uncommitted until
    the second is waiting on it, so the second meets `unique_violation` when the first commits,
    and carries on."""
    login = _throwaway("login")
    throwaway_roles.append(login)
    first_engine, second_engine = (
        sibling_nullpool_engine(db_engine),
        sibling_nullpool_engine(db_engine),
    )
    first_made = asyncio.Event()
    try:
        async with first_engine.connect() as first, second_engine.connect() as second:
            first_pid, second_pid = await _backend_pid(first), await _backend_pid(second)
            await first.commit()
            await second.commit()

            async def first_worker() -> None:
                await create_login(first, login)
                first_made.set()
                async with db_engine.connect() as watcher:
                    await _wait_until_blocked(watcher, second_pid, first_pid)
                await first.commit()

            async def second_worker() -> None:
                await first_made.wait()
                await create_login(second, login)
                await second.commit()

            async with asyncio.TaskGroup() as workers:
                workers.create_task(first_worker())
                workers.create_task(second_worker())
        async with db_engine.connect() as conn:
            made = await conn.scalar(
                text("SELECT count(*) FROM pg_roles WHERE rolname = :r AND rolcanlogin"),
                {"r": login},
            )
        assert made == 1
    finally:
        await first_engine.dispose()
        await second_engine.dispose()


async def test_the_setup_grants_each_group_that_exists_and_nothing_else(
    db_engine: AsyncEngine, throwaway_roles: list[str]
) -> None:
    login, user, reader, absent = (
        _throwaway(kind) for kind in ("login", "user", "reader", "absent")
    )
    throwaway_roles.extend([login, user, reader])
    groups = [
        GroupGrant(user, "INHERIT TRUE"),
        GroupGrant(reader, "INHERIT FALSE, SET TRUE"),
        GroupGrant(absent, "INHERIT TRUE"),
    ]
    async with db_engine.begin() as conn:
        for group in (user, reader):
            await conn.execute(text(f'CREATE ROLE "{group}" NOLOGIN'))
        await create_login(conn, login)
        await grant_groups(conn, login, groups)
        await grant_groups(conn, login, groups)  # a second run changes nothing
        rows = await conn.execute(
            text(
                "SELECT g.rolname, m.inherit_option, m.set_option FROM pg_auth_members m "
                "JOIN pg_roles g ON g.oid = m.roleid JOIN pg_roles l ON l.oid = m.member "
                "WHERE l.rolname = :login ORDER BY g.rolname"
            ),
            {"login": login},
        )
        memberships = [tuple(row) for row in rows]
    assert memberships == sorted([(user, True, True), (reader, False, True)])


async def test_an_owner_that_cannot_create_roles_skips_the_app_role_tests(
    db_engine: AsyncEngine,
    db_preflight: DatabasePreflight,
    db_schema: str,
    throwaway_roles: list[str],
) -> None:
    owner, login = _throwaway("owner"), _throwaway("login")
    throwaway_roles.extend([owner, login])
    async with db_engine.begin() as conn:
        await conn.execute(
            text(f"CREATE ROLE \"{owner}\" LOGIN NOCREATEROLE PASSWORD '{APP_ROLE_PASSWORD}'")
        )
    limited = build_test_engine(
        app_role_url(db_preflight.url, owner), db_schema, poolclass=NullPool
    )
    try:
        with pytest.raises(pytest.skip.Exception, match="cannot create roles"):
            await prepare_app_role(limited, db_schema, login)
    finally:
        await limited.dispose()
    async with db_engine.connect() as conn:
        assert (
            await conn.scalar(text("SELECT 1 FROM pg_roles WHERE rolname = :r"), {"r": login})
            is None
        )
