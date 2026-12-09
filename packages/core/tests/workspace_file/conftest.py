"""A database migrated only through the file's migration, cloned once per test module.

The tests connect as the migration login, which owns main's tables as main's own login does
in production: the file's revisions are main's, written only by main's login. The server is
the one `DAIMON_DATABASE__TEST_URL` names, admitted as the shared fixtures admit it."""

from __future__ import annotations

import os
import secrets
from collections.abc import AsyncIterator

import pytest_asyncio
from daimon.core.ids import AccountId, TenantId
from daimon.testing.data_template import (
    DataTemplate,
    build_template,
    clone_database,
    drop_database,
    drop_template,
)
from daimon.testing.db import DatabasePreflight
from daimon.testing.migrations import load_migration
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from .world import Main, seed_world

#: The migration these tests stop at: the file's own.
FILE_MIGRATION = "workspace_file_revisions"


@pytest_asyncio.fixture(scope="session")
async def file_template(db_preflight: DatabasePreflight) -> AsyncIterator[DataTemplate]:
    prefix = os.environ.get("DAIMON_DATA_TEST_PREFIX", "dt_") + "wf" + secrets.token_hex(3) + "_"
    revision = str(load_migration(FILE_MIGRATION).revision)
    t = await build_template(make_url(db_preflight.url), prefix, revision)
    try:
        yield t
    finally:
        await drop_template(t)


@pytest_asyncio.fixture(scope="module")
async def file_db(file_template: DataTemplate) -> AsyncIterator[str]:
    name = await clone_database(file_template, f"m{secrets.token_hex(4)}")
    try:
        yield name
    finally:
        await drop_database(file_template, name)


@pytest_asyncio.fixture
async def owner(file_template: DataTemplate, file_db: str) -> AsyncIterator[AsyncEngine]:
    """Main's own login: the migration's, which owns main's tables."""
    engine = create_async_engine(
        file_template.url(file_template.migrate_role, file_db), poolclass=NullPool
    )
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def main(owner: AsyncEngine) -> AsyncIterator[Main]:
    """The test world's server as a workspace, its people each with an account, a Discord id
    and their login as their username; deleted after the test."""
    sessions = async_sessionmaker(owner, expire_on_commit=False)
    tenant_id, accounts = await seed_world(sessions)
    world = Main(sessions, TenantId(tenant_id), {k: AccountId(v) for k, v in accounts.items()})
    try:
        yield world
    finally:
        await world.forget()
