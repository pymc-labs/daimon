"""A migrated template database and the two logins the data store's tests connect as.

The server's superuser (the CI Postgres service's, or a local throwaway server's) is used
here and nowhere else: it creates a migration login that is not a superuser but may create
roles, the app's test login (`daimon.testing.world.app_role`, under this run's prefix), and a
template database owned by the migration login, installs pgvector there where the server
offers it, and runs ``alembic upgrade <revision>`` as that login, so a piece's tests run on a
database migrated only through its own migration, with the search by meaning the migrate step
adds after it.
Each test module then clones the template. The tests connect as the app's test login: not a
superuser, owner of nothing, not exempt from row policies.

The server is the one ``DAIMON_DATABASE__TEST_URL`` names (host, port and credentials; its
database is ignored). Every database and role this set-up makes gets ``prefix``, so a shared
server can hold several runs and a run drops only its own, with one exception: main's two
roles (``MAIN_ROLES``), which main's own migrations (0142 onward) name without a prefix. The
set-up makes them if absent, since the template runs main's chain, and leaves them: they are
server-wide, and any run of main's migrations on the server uses them.
"""

from __future__ import annotations

import os
import secrets
from argparse import Namespace
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from alembic import command
from alembic.config import Config
from daimon.testing.world.app_role import APP_ROLE, APP_ROLE_PASSWORD, create_login, grant_groups
from daimon.testing.world.store_groups import STORE_GROUPS, GroupGrant
from sqlalchemy import Boolean, Text, literal_column, select, text
from sqlalchemy.engine import URL, Connection
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from sqlalchemy.pool import NullPool

_REPO = Path(__file__).resolve().parents[4]
#: The roles main's own migrations create without a prefix, which a migration login that is
#: not a superuser must hold WITH ADMIN OPTION to lend itself; a superuser makes them first.
MAIN_ROLES = ("daimon_sidecar", "daimon_watch_ingress_owner")

type MigrateAction = Literal["upgrade", "downgrade"]


@dataclass(frozen=True, slots=True)
class DataTemplate:
    """What a run created: the server, the prefix of every name, the template database and
    the migration it stops at."""

    server: URL
    prefix: str
    revision: str

    @property
    def template(self) -> str:
        return f"{self.prefix}tmpl"

    @property
    def migrate_role(self) -> str:
        return f"{self.prefix}migrate_test"

    @property
    def app_role(self) -> str:
        return f"{self.prefix}{APP_ROLE}"

    def group(self, name: str) -> str:
        return f"{self.prefix}{name}"

    def groups(self) -> tuple[GroupGrant, ...]:
        """The store's groups under this run's prefix, held as the app's test login holds
        them."""
        return tuple(GroupGrant(self.group(g.group), g.options) for g in STORE_GROUPS)

    def url(self, role: str, database: str) -> URL:
        return self.server.set(
            drivername="postgresql+asyncpg",
            username=role,
            password=APP_ROLE_PASSWORD,
            database=database,
        )


@asynccontextmanager
async def superuser(server: URL, database: str = "postgres") -> AsyncGenerator[AsyncConnection]:
    """The server's superuser, outside any transaction (CREATE DATABASE refuses one)."""
    engine = create_async_engine(
        server.set(drivername="postgresql+asyncpg", database=database),
        poolclass=NullPool,
        isolation_level="AUTOCOMMIT",
    )
    try:
        async with engine.connect() as conn:
            yield conn
    finally:
        await engine.dispose()


async def _main_roles(su: AsyncConnection, migrate_role: str) -> None:
    """Make main's own unprefixed roles if absent, as safe as its migration makes them, and
    give the migration login ADMIN on them. Two runs at once race to make them otherwise."""
    for role in MAIN_ROLES:
        await su.execute(
            text(
                "DO $main$ BEGIN\n"
                f"  CREATE ROLE {role} NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE"
                " NOREPLICATION NOBYPASSRLS;\n"
                "EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL;\n"
                "END $main$"
            )
        )
        await su.execute(text(f"GRANT {role} TO {migrate_role} WITH ADMIN OPTION"))


async def build_template(server: URL, prefix: str, revision: str) -> DataTemplate:
    """Create both logins and the template database, migrate it to ``revision`` as the
    migration login, and give the app's test login its groups."""
    t = DataTemplate(server, prefix, revision)
    async with superuser(server) as su:
        await su.execute(
            text(
                f"CREATE ROLE {t.migrate_role} LOGIN CREATEROLE NOSUPERUSER NOBYPASSRLS "
                f"PASSWORD '{APP_ROLE_PASSWORD}'"
            )
        )
        await create_login(su, t.app_role)
        await _main_roles(su, t.migrate_role)
        await su.execute(text(f"CREATE DATABASE {t.template} OWNER {t.migrate_role}"))
    try:
        await install_offered_vector(t, t.template)
        await migrate(t, t.template, "upgrade", revision)
    except BaseException:
        await drop_template(t)
        raise
    # The installer's step, never the migration's: a login joins the groups.
    async with superuser(server) as su:
        await grant_groups(su, t.app_role, t.groups())
    return t


def run_prefix() -> str:
    """A new prefix for one run's databases and roles: ``DAIMON_DATA_TEST_PREFIX`` (``dt_``
    by default) and a random part, so runs on one server never share a name."""
    return os.environ.get("DAIMON_DATA_TEST_PREFIX", "dt_") + secrets.token_hex(3) + "_"


@asynccontextmanager
async def own_template(shared: DataTemplate) -> AsyncGenerator[DataTemplate]:
    """A template like ``shared`` with roles of its own, dropped afterwards. A test that takes
    back or makes the migration login's grants (a downgrade past the store's migration does)
    needs one: memberships are the server's, not a database's, so on a copy of ``shared`` the
    change would reach every later test that uses ``shared``'s roles."""
    t = await build_template(shared.server, run_prefix(), shared.revision)
    try:
        yield t
    finally:
        await drop_template(t)


async def install_offered_vector(t: DataTemplate, database: str) -> bool:
    """``CREATE EXTENSION vector`` on ``database`` as the superuser, as an operator installs
    it, where the server offers it; says whether it is installed. The migrations never
    install it."""
    async with superuser(t.server, database) as su:
        offered = await su.execute(
            select(literal_column("true", Boolean))
            .select_from(text("pg_available_extensions"))
            .where(text("name = 'vector'"))
        )
        if offered.first() is None:
            return False
        await su.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
    return True


async def migrate(
    t: DataTemplate,
    database: str,
    action: MigrateAction,
    revision: str,
    *,
    login: str | None = None,
) -> None:
    """``alembic -x role_prefix=<prefix> <action> <revision>`` on ``database`` as the migration
    login (or ``login``, made with the test password), in this process: the models are
    imported once, not once per run."""
    engine = create_async_engine(t.url(login or t.migrate_role, database), poolclass=NullPool)
    try:
        async with engine.connect() as conn:
            await conn.run_sync(_alembic, t.prefix, action, revision)
    finally:
        await engine.dispose()


def _alembic(sync: Connection, prefix: str, action: MigrateAction, revision: str) -> None:
    config = Config(str(_REPO / "alembic.ini"), cmd_opts=Namespace(x=[f"role_prefix={prefix}"]))
    config.set_main_option("script_location", str(_REPO / "packages/core/alembic"))
    config.attributes["connection"] = sync
    match action:
        case "upgrade":
            command.upgrade(config, revision)
        case "downgrade":
            command.downgrade(config, revision)


async def clone_database(t: DataTemplate, name: str) -> str:
    """A copy of the migrated template, owned by the migration login. Returns its name."""
    name = f"{t.prefix}{name}"
    async with superuser(t.server) as su:
        await su.execute(
            text(f"CREATE DATABASE {name} TEMPLATE {t.template} OWNER {t.migrate_role}")
        )
    return name


async def drop_database(t: DataTemplate, name: str) -> None:
    async with superuser(t.server) as su:
        await su.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))


_LIKE = "starts_with({column}, :p)"


async def drop_template(t: DataTemplate) -> None:
    """Drop every database and role of the run (those whose name starts with its prefix)."""
    async with superuser(t.server) as su:
        databases = await su.execute(
            select(literal_column("datname", Text))
            .select_from(text("pg_database"))
            .where(text(_LIKE.format(column="datname"))),
            {"p": t.prefix},
        )
        for name in databases.scalars().all():
            await su.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        roles = await su.execute(
            select(
                literal_column("rolname", Text),
                literal_column(f"rolname = '{t.migrate_role}'", Boolean).label("last"),
            )
            .select_from(text("pg_roles"))
            .where(text(_LIKE.format(column="rolname")))
            .order_by(text("last")),
            {"p": t.prefix},
        )
        # The migration login last: the memberships it lent hold grants it gave.
        for name in roles.scalars().all():
            await su.execute(text(f'DROP ROLE IF EXISTS "{name}"'))
