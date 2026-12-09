"""Async Alembic env. Reads DSN from DAIMON_DATABASE_URL or DAIMON_DATABASE__URL env var.

After the migrations, every online run runs the steps that packages register under the
`daimon.migrate_steps` entry point (`install_optional_objects`): the objects the installed
extensions allow, which no migration makes.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Callable, Mapping
from importlib.metadata import entry_points

from alembic import context
from daimon.core._models import Base
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import async_engine_from_config

#: The entry-point group of the steps run after the migrations, each called with the
#: connection the migrations ran on and the run's `-x` options.
MIGRATE_STEPS = "daimon.migrate_steps"
type MigrateStep = Callable[[Connection, Mapping[str, str]], None]

config = context.config

db_url = os.environ.get("DAIMON_DATABASE_URL") or os.environ.get("DAIMON_DATABASE__URL")
if db_url:
    config.set_main_option("sqlalchemy.url", db_url)
elif not config.get_main_option("sqlalchemy.url") and "connection" not in config.attributes:
    # Flat DAIMON_DATABASE_URL is intentional — alembic CLI runs outside
    # pydantic-settings. The app uses nested DAIMON_DATABASE__URL.
    raise RuntimeError(
        "No database URL configured. Set DAIMON_DATABASE__URL "
        "(or DAIMON_DATABASE_URL for backwards compat) or sqlalchemy.url in alembic.ini."
    )

target_metadata = Base.metadata


def run_migrations_offline() -> None:
    context.configure(
        url=config.get_main_option("sqlalchemy.url"),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection: Connection) -> None:
    context.configure(connection=connection, target_metadata=target_metadata)
    with context.begin_transaction():
        context.run_migrations()
    # Only a run that moves or stamps the version (upgrade, downgrade, stamp) names a
    # destination; `current`, `check` and autogenerate read and change nothing.
    if "destination_rev" in context.get_context().opts:
        install_optional_objects(connection)


def install_optional_objects(connection: Connection) -> None:
    """The repeatable steps after the migrations, on every online run, as the migration login,
    so a migration head plus the installed extensions decide the schema. Each step names its
    own objects (core names no package) and keeps to its own transaction; it changes nothing
    that is already as it would make it. Every deploy's migrate step runs `alembic upgrade
    head`, so each runs them."""
    options = context.get_x_argument(as_dictionary=True)
    for point in sorted(entry_points(group=MIGRATE_STEPS), key=lambda p: p.name):
        step: MigrateStep = point.load()
        step(connection, options)


async def run_migrations_online() -> None:
    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
        # Migrations re-encrypt agent keys; keep bound values out of SQL errors.
        hide_parameters=True,
    )
    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)
    await connectable.dispose()


if context.is_offline_mode():
    run_migrations_offline()
elif "connection" in config.attributes:
    do_run_migrations(config.attributes["connection"])
else:
    asyncio.run(run_migrations_online())
