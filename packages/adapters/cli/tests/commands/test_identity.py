"""`daimon identity`: links from a person to their accounts at outside tools.

These run on a database migrated through `account_identities` and nothing later, built once
for the module from `daimon.testing.data_template`, as main's own login. Building it runs the
whole migration chain (about 6 s) and dropping it about 5 s more, once for the module; each
test takes about a second at most.
"""

from __future__ import annotations

import os
import secrets
import uuid
from collections.abc import AsyncIterator
from io import StringIO
from types import SimpleNamespace

import pytest
import pytest_asyncio
from daimon.adapters.cli.commands.identity import (
    IdentityRefused,
    identity_link,
    identity_list,
    identity_unlink,
)
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core._models import ACCOUNT_IDENTITIES_SAME_WORKSPACE
from daimon.core.config import Settings
from daimon.core.ids import AccountId, Platform, TenantId
from daimon.core.privacy import collect_purge_preview, summary_line
from daimon.core.purge import purge_account
from daimon.testing.data_template import (
    DataTemplate,
    build_template,
    clone_database,
    drop_template,
)
from daimon.testing.data_world import DataDb, add_workspace
from daimon.testing.db import DatabasePreflight
from daimon.testing.migrations import load_migration
from daimon.testing.world import WORLD
from rich.console import Console
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from ..harness import build_cli_runtime

pytestmark = pytest.mark.no_cli_local_seed

MIGRATION = load_migration("account_identities")
OPERATOR = "ops-user"
#: Main's settings with Demo chat off (its default), and with it on and a data store.
OFF: dict[str, object] = {
    "database": {"url": "postgresql+asyncpg://u:p@localhost/d"},
    "cli": {"local_user": OPERATOR},
}
ON: dict[str, object] = OFF | {
    "features": {"demo_workspace": "on"},
    "data_store": {"url": "postgresql+asyncpg://data:p@localhost/d"},
}


@pytest_asyncio.fixture(scope="module")
async def migrated(db_preflight: DatabasePreflight) -> AsyncIterator[DataDb]:
    """A database migrated to the newest migration, dropped with its logins after: the purge
    here touches every table that holds an account."""
    prefix = os.environ.get("DAIMON_DATA_TEST_PREFIX", "dt_") + secrets.token_hex(3) + "_"
    template: DataTemplate = await build_template(make_url(db_preflight.url), prefix, "head")
    try:
        yield DataDb(template, await clone_database(template, "identity"))
    finally:
        await drop_template(template)


@pytest_asyncio.fixture
async def owner(migrated: DataDb) -> AsyncIterator[AsyncEngine]:
    """Main's own login, which owns and writes main's tables."""
    engine = migrated.engine(migrated.template.migrate_role)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest.fixture
def sessions(owner: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(owner, expire_on_commit=False)


class Workspace:
    """One workspace of the world's server, with people added as main records them."""

    def __init__(self, owner: AsyncEngine, tenant_id: TenantId) -> None:
        self.owner, self.tenant_id = owner, tenant_id
        self.accounts: dict[str, AccountId] = {}

    @property
    def cli(self) -> tuple[Platform, str]:
        """How an operator names it: `add_workspace` gives the id as its external id."""
        return ("discord", str(self.tenant_id))

    async def sql(self, sql: str, **params: object) -> None:
        async with self.owner.begin() as conn:
            await conn.execute(text(sql), params)

    async def person(self, login: str) -> AccountId:
        """An account, its Discord principal and its username, as main writes them."""
        account = AccountId(uuid.uuid4())
        user = WORLD.people[login].discord_id
        await self.sql(
            "INSERT INTO accounts (id, tenant_id) VALUES (:a, :t)", a=account, t=self.tenant_id
        )
        await self.sql(
            "INSERT INTO platform_principals (tenant_id, platform, external_id, account_id) "
            "VALUES (:t, 'discord', :u, :a)",
            t=self.tenant_id, u=user, a=account,
        )  # fmt: skip
        await self.sql(
            "INSERT INTO platform_user_names (tenant_id, platform, platform_user_id, handle) "
            "VALUES (:t, 'discord', :u, :h)",
            t=self.tenant_id, u=user, h=login,
        )  # fmt: skip
        self.accounts[login] = account
        return account

    async def count(self, account: str | None = None) -> int:
        sql = "SELECT count(*) FROM account_identities WHERE tenant_id = :t"
        params: dict[str, object] = {"t": self.tenant_id}
        if account is not None:
            sql += " AND account_id = :a"
            params["a"] = self.accounts[account]
        async with self.owner.connect() as conn:
            return int((await conn.execute(text(sql), params)).scalar_one())


async def workspace(owner: AsyncEngine, *people: str) -> Workspace:
    ws = Workspace(owner, await add_workspace(owner))
    for login in people:
        await ws.person(login)
    return ws


def runtime(
    sessions: async_sessionmaker[AsyncSession], settings: dict[str, object] = OFF
) -> CliRuntime:
    return build_cli_runtime(sessions, settings=Settings.model_validate(settings))


def console() -> Console:
    return Console(file=StringIO(), force_terminal=False, highlight=False, width=200)


def shown(out: Console) -> str:
    assert isinstance(out.file, StringIO)
    return out.file.getvalue()


async def test_a_link_is_listed_with_proof_admin_and_who_made_it(
    owner: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    ws = await workspace(owner, "alice", "bob")
    rt, out = runtime(sessions), console()

    made = await identity_link(rt, out, ws.cli, "alice", "notes::u-alice")
    links = await identity_list(rt, out, ws.cli)

    assert (made.proof, made.came_from) == ("admin", OPERATOR), "an operator's command"
    assert [(link.account_id, link.identity.key()) for link in links] == [
        (ws.accounts["alice"], "notes::u-alice")
    ]
    listed = shown(out)
    assert "alice (discord:1001)" in listed and "notes::u-alice" in listed and "admin" in listed
    assert await identity_list(rt, out, ws.cli, "bob") == [], "bob has none"


async def test_an_outside_account_held_here_is_refused_naming_its_person(
    owner: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    ws, there = await workspace(owner, "alice", "bob"), await workspace(owner, "bob")
    rt = runtime(sessions)
    await identity_link(rt, console(), ws.cli, "alice", "notes::u-alice")

    with pytest.raises(IdentityRefused, match=r"already linked to alice \(discord:1001\)"):
        await identity_link(rt, console(), ws.cli, "bob", "notes::u-alice")
    await identity_link(rt, console(), there.cli, "bob", "notes::u-alice")

    assert await ws.count("bob") == 0, "nothing was written for bob here"
    assert await there.count("bob") == 1, "another workspace is another chat install"


async def test_a_second_link_for_a_provider_is_refused_naming_the_one_she_has(
    owner: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    ws = await workspace(owner, "alice")
    rt = runtime(sessions)
    await identity_link(rt, console(), ws.cli, "alice", "notes::u-alice")

    with pytest.raises(IdentityRefused, match="already linked to notes::u-alice"):
        await identity_link(rt, console(), ws.cli, "alice", "notes::u-alice-2")
    again = await identity_link(rt, console(), ws.cli, "alice", "notes::u-alice")
    await identity_link(rt, console(), ws.cli, "alice", "notes:team:u-alice")

    assert again.identity.key() == "notes::u-alice", "the same link again is the one there"
    assert await ws.count("alice") == 2, "another namespace is another account"


async def test_an_account_of_another_workspace_is_refused_by_the_database(
    owner: AsyncEngine,
) -> None:
    """Past the command, as main's login: the constraint trigger refuses the row."""
    ws, other = await workspace(owner, "alice"), await workspace(owner, "carol")

    with pytest.raises(IntegrityError, match="not of the link's workspace"):
        await ws.sql(
            "INSERT INTO account_identities (tenant_id, account_id, provider, subject, proof) "
            "VALUES (:t, :a, 'notes', 'u-carol', 'admin')",
            t=ws.tenant_id, a=other.accounts["carol"],
        )  # fmt: skip
    await ws.sql(
        "INSERT INTO account_identities (tenant_id, account_id, provider, subject, proof) "
        "VALUES (:t, :a, 'notes', 'u-alice', 'admin')",
        t=ws.tenant_id, a=ws.accounts["alice"],
    )  # fmt: skip
    with pytest.raises(IntegrityError, match="not of the link's workspace"):
        await ws.sql(
            "UPDATE account_identities SET account_id = :a WHERE tenant_id = :t",
            t=ws.tenant_id, a=other.accounts["carol"],
        )  # fmt: skip


async def test_two_workspaces_with_the_same_outside_subjects_keep_their_own(
    owner: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    here, there = await workspace(owner, "alice"), await workspace(owner, "dave")
    rt = runtime(sessions)
    await identity_link(rt, console(), here.cli, "alice", "notes::u-alice")
    await identity_link(rt, console(), there.cli, "dave", "notes::u-alice")

    listed_here = await identity_list(rt, console(), here.cli)
    listed_there = await identity_list(rt, console(), there.cli)
    assert [link.account_id for link in listed_here] == [here.accounts["alice"]]
    assert [link.account_id for link in listed_there] == [there.accounts["dave"]]

    assert await identity_unlink(rt, console(), here.cli, "alice", "notes:")
    assert await identity_list(rt, console(), here.cli) == []
    assert [link.account_id for link in await identity_list(rt, console(), there.cli)] == [
        there.accounts["dave"]
    ], "unlinking in one workspace leaves the other's"
    assert not await identity_unlink(rt, console(), here.cli, "alice", "notes:"), "gone"


async def test_links_go_with_their_account_and_with_their_workspace(
    owner: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    ws = await workspace(owner, "alice", "bob")
    rt = runtime(sessions)
    await identity_link(rt, console(), ws.cli, "alice", "notes::u-alice")
    await identity_link(rt, console(), ws.cli, "bob", "notes::u-bob")

    await ws.sql("DELETE FROM platform_principals WHERE account_id = :a", a=ws.accounts["alice"])
    await ws.sql("DELETE FROM accounts WHERE id = :a", a=ws.accounts["alice"])
    assert (await ws.count(), await ws.count("bob")) == (1, 1), "alice's went with her account"
    await ws.sql("DELETE FROM tenants WHERE id = :t", t=ws.tenant_id)
    assert await ws.count() == 0, "all went with the workspace"


async def test_the_privacy_purge_previews_and_deletes_a_persons_links(
    owner: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    ws = await workspace(owner, "alice", "bob")
    rt = runtime(sessions)
    for account in ("notes::u-alice", "tracker:eu:42"):
        await identity_link(rt, console(), ws.cli, "alice", account)
    await identity_link(rt, console(), ws.cli, "bob", "notes::u-bob")

    preview = await collect_purge_preview(sm=sessions, account_id=ws.accounts["alice"])
    assert preview.outside_accounts.count == 2
    assert "2 accounts at other tools" in summary_line(preview), "the panels' words"
    report = await purge_account(sm=sessions, account_id=ws.accounts["alice"])

    assert report.db.outside_accounts == 2, "the purge deleted what it previewed"
    assert (await ws.count(), await ws.count("bob")) == (1, 1), "bob's link stays"


class _Untouched(async_sessionmaker[AsyncSession]):
    """A session maker that fails the test if a command opens a session."""

    def __call__(self, **local_kw: object) -> AsyncSession:
        raise AssertionError("the command touched the database")


@pytest.mark.parametrize(
    ("command", "account", "words"),
    [
        ("link", "Notes::u-alice", "A provider is lowercase letters"),
        ("link", "notes2::u-alice", "A provider is lowercase letters"),
        ("link", "notes::u alice", "with no spaces"),
        ("link", "notes", "not an outside account"),
        ("unlink", "Notes:", "A provider is lowercase letters"),
        ("unlink", "notes:a:b", "A namespace holds no ':'"),
    ],
)
async def test_a_bad_outside_account_is_refused_before_the_database(
    command: str, account: str, words: str
) -> None:
    rt = build_cli_runtime(_Untouched(), settings=SimpleNamespace())
    run = identity_link if command == "link" else identity_unlink

    with pytest.raises(IdentityRefused, match=words):
        await run(rt, console(), ("discord", "100"), "alice", account)


async def test_each_command_says_when_demo_chat_is_off(
    owner: AsyncEngine, sessions: async_sessionmaker[AsyncSession]
) -> None:
    ws = await workspace(owner, "alice")
    line = f"Demo chat is off for discord:{ws.tenant_id}, so nothing reads links yet."
    for settings, said in ((OFF, True), (ON, False)):
        rt, out = runtime(sessions, settings), console()
        await identity_link(rt, out, ws.cli, "alice", "notes::u-alice")
        await identity_list(rt, out, ws.cli)
        await identity_unlink(rt, out, ws.cli, "alice", "notes:")
        assert shown(out).count(line) == (3 if said else 0), settings


def test_the_models_check_is_the_migrations() -> None:
    """A schema built from the models checks a link's workspace as the migration does."""
    assert ACCOUNT_IDENTITIES_SAME_WORKSPACE == MIGRATION.SAME_WORKSPACE
