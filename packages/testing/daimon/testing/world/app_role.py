"""The login the app's tests connect as: `daimon_app_test`, neither superuser nor exempt from
row policies, so a policy binds it as it binds the app in production.

The setup runs as the test database's owner. It creates the login if it is absent, grants it
each of the store's group roles that exists (and nothing for one that does not), and grants
it USAGE on the worker's schema. Parallel workers and worktrees share the cluster's roles, so
a worker that finds the login already made, or loses the race to make it, carries on. The
login's address is the test URL with the user and password swapped, so it needs no setting
of its own. An owner that cannot create roles skips the tests that ask for the login.

A test that forces row policies on a table of its own writes the rows before FORCE is
switched on, or sets the workspace for each insert: with FORCE on, an owner that is not
exempt from row policies is bound by the policy too.
"""

from __future__ import annotations

import re
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Literal

import pytest
from daimon.core.errors import DaimonError
from daimon.testing.db import build_test_engine, require_owned_sessionmaker
from sqlalchemy import Boolean, literal_column, make_url, select, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

APP_ROLE = "daimon_app_test"
"""The app's test login."""
APP_ROLE_PASSWORD = "daimon-app-test"
"""The fixed password of every login this module creates; it guards nothing but a test database."""
NO_CREATEROLE = (
    "The test database's owner cannot create roles, so the tests of the app's test login "
    "(daimon_app_test) and of its setup are skipped. Give the owner CREATEROLE to run them."
)

type GrantOptions = Literal["INHERIT TRUE", "INHERIT FALSE, SET TRUE"]


@dataclass(frozen=True, slots=True)
class GroupGrant:
    """One group role the app's login is a member of, and how it holds it."""

    group: str
    options: GrantOptions


STORE_GROUPS = (
    GroupGrant("daimon_app", "INHERIT TRUE"),
    GroupGrant("daimon_data_write", "INHERIT TRUE"),
    GroupGrant("daimon_data_read", "INHERIT FALSE, SET TRUE"),
)
"""The store's group roles: the login uses the first two's rights directly, and switches to
the reader's for a read."""

_IDENTIFIER = re.compile(r"[a-z_][a-z0-9_]*")
_MAY_CREATE_ROLES = (
    select(literal_column("rolsuper OR rolcreaterole", Boolean))
    .select_from(text("pg_roles"))
    .where(text("rolname = current_user"))
)


class UnsafeIdentifier(DaimonError, ValueError):
    """A role or schema name that is not a plain lower-case identifier."""

    code: Literal["unsafe_identifier"] = "unsafe_identifier"


def _quoted(name: str) -> str:
    if not _IDENTIFIER.fullmatch(name):
        raise UnsafeIdentifier(f"not a plain role or schema name: {name!r}")
    return f'"{name}"'


async def create_login(owner: AsyncConnection, role: str) -> None:
    """Create `role` as a test login if it is absent, in the owner's open transaction.

    A login made already is `duplicate_object`; one a parallel worker made but has not yet
    committed is `unique_violation` once it commits. Both leave the login in place.
    """
    await owner.execute(
        text(
            "DO $login$ BEGIN\n"
            f"  CREATE ROLE {_quoted(role)} LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE"
            f" PASSWORD '{APP_ROLE_PASSWORD}';\n"
            "EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL;\n"
            "END $login$"
        )
    )


async def grant_groups(
    owner: AsyncConnection, role: str, groups: Sequence[GroupGrant] = STORE_GROUPS
) -> None:
    """Make `role` a member of each group in `groups` that exists, with its options.

    A group is found by name in the catalog; one that does not exist is skipped, so the
    store's groups are granted once they exist. A grant a parallel worker makes at the same
    time is `unique_violation`, and leaves the membership in place.
    """
    for grant in groups:
        group = _quoted(grant.group)
        await owner.execute(
            text(
                "DO $grant$ BEGIN\n"
                f"  IF EXISTS (SELECT FROM pg_roles WHERE rolname = '{grant.group}') THEN\n"
                f"    GRANT {group} TO {_quoted(role)} WITH {grant.options};\n"
                "  END IF;\n"
                "EXCEPTION WHEN unique_violation THEN NULL;\n"
                "END $grant$"
            )
        )


async def skip_unless_owner_creates_roles(owner: AsyncEngine) -> None:
    """Skip the calling test, with `NO_CREATEROLE`, when `owner` is neither a superuser nor
    has CREATEROLE: such an owner can create no role."""
    async with owner.begin() as conn:
        may_create_roles = (await conn.execute(_MAY_CREATE_ROLES)).scalar_one()
    if not may_create_roles:
        pytest.skip(NO_CREATEROLE)


async def prepare_app_role(owner: AsyncEngine, schema: str, role: str = APP_ROLE) -> None:
    """As the owner: create the login, grant its groups and USAGE on `schema`.

    It skips the calling test when the owner can create no role.
    """
    await skip_unless_owner_creates_roles(owner)
    async with owner.begin() as conn:
        await create_login(conn, role)
    async with owner.begin() as conn:
        await grant_groups(conn, role)
        await conn.execute(text(f"GRANT USAGE ON SCHEMA {_quoted(schema)} TO {_quoted(role)}"))


def app_role_url(test_url: str, role: str = APP_ROLE) -> str:
    """The test database's address with `role` and the fixed test password as its user."""
    url = make_url(test_url).set(username=role, password=APP_ROLE_PASSWORD)
    return url.render_as_string(hide_password=False)


@asynccontextmanager
async def open_app_role_engine(
    owner: AsyncEngine, test_url: str, schema: str
) -> AsyncGenerator[AsyncEngine]:
    """Set the login up as `owner`, then yield an engine on `schema` that connects as it.

    The engine is disposed on exit; the login stays, for the other workers that use it.
    """
    await prepare_app_role(owner, schema)
    engine = build_test_engine(
        app_role_url(test_url), schema, pool_size=2, max_overflow=0, pool_timeout=30
    )
    try:
        require_owned_sessionmaker(engine)
        yield engine
    finally:
        await engine.dispose()
