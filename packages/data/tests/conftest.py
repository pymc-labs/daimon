"""A template database migrated only through the store's migration, cloned once per test
module, and the logins the tests connect as.

The server is the one `DAIMON_DATABASE__TEST_URL` names, admitted as the shared fixtures admit
it: these tests skip on the ordinary local `daimon_test` outside CI, as the shared database
tests do."""

from __future__ import annotations

import os
import secrets
from collections.abc import AsyncIterator

import pytest_asyncio
from daimon.data.store import use_role_prefix
from daimon.testing.data_template import (
    DataTemplate,
    build_template,
    clone_database,
    drop_database,
    drop_template,
)
from daimon.testing.data_world import DataDb, World, make_world
from daimon.testing.db import DatabasePreflight
from daimon.testing.db import db_schema as db_schema
from daimon.testing.migrations import load_migration
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine

#: The migration the store's tests stop at: the latest the store's reads and its login's
#: rights depend on, so a later one cannot change what they see.
STORE_MIGRATION = "discord_audience_changes"


@pytest_asyncio.fixture(scope="session")
async def data_template(db_preflight: DatabasePreflight) -> AsyncIterator[DataTemplate]:
    prefix = os.environ.get("DAIMON_DATA_TEST_PREFIX", "dt_") + secrets.token_hex(3) + "_"
    revision = str(load_migration(STORE_MIGRATION).revision)
    t = await build_template(make_url(db_preflight.url), prefix, revision)
    use_role_prefix(t.prefix)
    try:
        yield t
    finally:
        await drop_template(t)


@pytest_asyncio.fixture(scope="module")
async def data_db(data_template: DataTemplate) -> AsyncIterator[DataDb]:
    name = await clone_database(data_template, f"m{secrets.token_hex(4)}")
    try:
        yield DataDb(data_template, name)
    finally:
        await drop_database(data_template, name)


@pytest_asyncio.fixture
async def app(data_db: DataDb) -> AsyncIterator[AsyncEngine]:
    """The app's test login: not a superuser, owns nothing. The role names are this run's
    again: a test of another package in the same worker may have named others."""
    use_role_prefix(data_db.template.prefix)
    engine = data_db.engine()
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def owner(data_db: DataDb) -> AsyncIterator[AsyncEngine]:
    """Main's own login (the migration's, which owns main's tables): it writes main's rows."""
    engine = data_db.engine(data_db.template.migrate_role)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def world(app: AsyncEngine, owner: AsyncEngine) -> World:
    return await make_world(app, owner=owner)
