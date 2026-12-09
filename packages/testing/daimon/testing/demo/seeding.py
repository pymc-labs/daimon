"""The demo's seed: the test world's workspace, two of its people on main's side, and a little of
its chat in the data store, ready to search by words and by meaning.

Run as the database's owner after the migrations: ``python -m daimon.testing.demo seed``. It
takes the operator's step (the store's own login, which is not a superuser and joins the groups
the migrations made, checked as the server checks it), records the workspace and alice's and
bob's accounts on main's side, publishes the world's directory and reads the made-up chat into
the store through the paths a real source takes, then embeds what it wrote.

    general   the world's general room: alice and bob both read it    "hello all, ..."
    build     a room alice reads and bob does not                       "the offsite budget ..."
    alice-dm  alice's own direct chat with Daimon                       "private note: ..."

The stack is a throwaway: each run sets the login's password again, and no step removes
anything. Every step finds what an earlier run made, so a run that failed can be run again;
each run publishes the directory anew, lasting a week, since no refresher runs in the demo.
"""

from __future__ import annotations

import asyncio
import os
import re
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from typing import Literal

from daimon.core.audience import scope
from daimon.core.db import build_session_factory
from daimon.core.errors import DaimonError
from daimon.core.ids import AccountId, RoomKey, SourceId, TenantId
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.tenants import get_tenant
from daimon.data.demo.embedder import MadeUpEmbedder
from daimon.data.engine.run import Counts
from daimon.data.store import check_data_login, embed_pending, use_role_prefix
from daimon.testing.data_world import World
from daimon.testing.factories import make_tenant
from daimon.testing.sources.chat_world import Publication, at, publish, run
from daimon.testing.sources.made_up_chat import MadeUpChat
from daimon.testing.world import WORLD
from daimon.testing.world.store_groups import STORE_GROUPS
from sqlalchemy import Boolean, Uuid, literal_column, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

__all__ = [
    "CONNECTION",
    "DIRECT_CHATS",
    "FRESH_FOR",
    "GUILD",
    "LOGIN",
    "PEOPLE",
    "PREFIX_ENV",
    "ReadChat",
    "SeedRefused",
    "Seeded",
    "main",
    "seed",
]

GUILD = WORLD.guild
PEOPLE = ("alice", "bob")
LOGIN = "daimon_app_login"
CONNECTION = "demo-chat"
"""The demo's one data source, found again by this name."""
PREFIX_ENV = "DAIMON_DATA_STORE__ROLE_PREFIX"
"""Where a test shares a server, ``alembic -x role_prefix=`` names every role with this prefix."""
FRESH_FOR = timedelta(days=7)
"""How long main's room facts hold after a seed: a demo left longer is refused until seeded
again."""
DIRECT_CHATS: Mapping[str, RoomKey] = MappingProxyType({"alice": WORLD.room("5001")})
"""Each person's own direct chat with Daimon, by login."""

type ReadChat = Callable[[World, MadeUpChat, datetime], Awaitable[Counts]]
"""The step that reads the made-up chat into the store (a test passes one that fails)."""

_PASSWORD = re.compile(r"[A-Za-z0-9_-]{8,64}")
_PREFIX = re.compile(r"[a-z0-9_]*")


class SeedRefused(DaimonError, ValueError):
    """A password or role prefix the seed will not write into a statement."""

    code: Literal["demo_seed_refused"] = "demo_seed_refused"


@dataclass(frozen=True, slots=True)
class Seeded:
    """The workspace, alice's and bob's accounts, and whether this run made the workspace."""

    tenant_id: TenantId
    accounts: Mapping[str, AccountId]
    created: bool


async def _login(owner: AsyncEngine, password: str, prefix: str) -> None:
    """The operator's step: the store's login, not a superuser, in the groups. Run again, it
    sets the password and the memberships again and changes nothing else."""
    if not _PASSWORD.fullmatch(password):
        raise SeedRefused("DAIMON_DEMO__APP_PASSWORD is 8 to 64 letters, digits, _ or -")
    if not _PREFIX.fullmatch(prefix):
        raise SeedRefused(f"{PREFIX_ENV} is lower-case letters, digits and _")
    login = f"{prefix}{LOGIN}"
    async with owner.begin() as conn:
        found = await conn.execute(
            select(literal_column("true", Boolean))
            .select_from(text("pg_roles"))
            .where(text("rolname = :n")),
            {"n": login},
        )
        if found.first() is None:
            made = "LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEROLE NOCREATEDB"
            await conn.execute(text(f"CREATE ROLE {login} {made} PASSWORD '{password}'"))
        else:
            await conn.execute(text(f"ALTER ROLE {login} PASSWORD '{password}'"))
        for grant in STORE_GROUPS:
            await conn.execute(text(f"GRANT {prefix}{grant.group} TO {login} WITH {grant.options}"))


async def _people(owner: AsyncEngine) -> tuple[TenantId, dict[str, AccountId], bool]:
    """The workspace and alice's and bob's accounts on main's side, made or found."""
    tenant_id = TenantId(derive_tenant_uuid(platform="discord", workspace_id=GUILD))
    async with build_session_factory(owner).begin() as session:
        created = await get_tenant(session, tenant_id) is None
        if created:
            await make_tenant(session, workspace_id=GUILD, id=tenant_id)
        accounts: dict[str, AccountId] = {}
        for login in PEOPLE:
            principal = await get_or_create_platform_principal(
                session,
                tenant_id=tenant_id,
                platform="discord",
                external_id=WORLD.people[login].discord_id,
            )
            accounts[login] = AccountId(principal.account_id)
    return tenant_id, accounts, created


async def _source(app: AsyncEngine, tenant_id: TenantId) -> SourceId:
    """The demo's data source, made or found, as the store's login."""
    async with app.begin() as conn:
        await scope(conn, tenant_id)
        found = await conn.execute(
            select(literal_column("id", Uuid(as_uuid=True)))
            .select_from(text("data.sources"))
            .where(text("connection = :c")),
            {"c": CONNECTION},
        )
        known = found.scalar_one_or_none()
        if known is not None:
            return SourceId(known)
        source_id = SourceId(uuid.uuid4())
        await conn.execute(
            text(
                "INSERT INTO data.sources (id, tenant_id, kind, connection, publication) "
                "VALUES (:i, :t, 'chat', :c, 'published')"
            ),
            {"i": source_id, "t": tenant_id, "c": CONNECTION},
        )
        return source_id


def _chat() -> MadeUpChat:
    """The test world's rooms, alice's direct chat, and one message each in three of them."""
    chat = MadeUpChat()
    for login, key in DIRECT_CHATS.items():
        chat.add_room(key, f"{login}-dm", kind="dm")
    chat.say(WORLD.general, at(5), "alice", "hello all, the launch is next week")
    chat.say(WORLD.build, at(5), "alice", "the offsite budget is agreed")
    chat.say(DIRECT_CHATS["alice"], at(5), "alice", "private note: book the venue")
    return chat


async def seed(
    owner_url: str,
    data_url: str,
    password: str,
    *,
    now: datetime,
    prefix: str = "",
    read_chat: ReadChat = run,
) -> Seeded:
    """Seed the demo as the database's owner (``owner_url``), writing the store's side as its
    login (``data_url``, whose password the seed sets to ``password``)."""
    owner = create_async_engine(owner_url, poolclass=NullPool)
    app = create_async_engine(data_url, poolclass=NullPool)
    try:
        await _login(owner, password, prefix)
        use_role_prefix(prefix)
        tenant_id, accounts, created = await _people(owner)
        await check_data_login(app)
        world = World(app, owner, tenant_id, await _source(app, tenant_id))
        chat = _chat()
        readers = {key: (login,) for login, key in DIRECT_CHATS.items()}
        await publish(world, chat, Publication(readers=readers), fresh_until=now + FRESH_FOR)
        await read_chat(world, chat, now)
        await embed_pending(app, MadeUpEmbedder(), tenant_id, limit=100)
    finally:
        await app.dispose()
        await owner.dispose()
    return Seeded(tenant_id, MappingProxyType(accounts), created)


def main() -> None:
    done = asyncio.run(
        seed(
            os.environ["DAIMON_DATABASE__URL"],
            os.environ["DAIMON_DATA_STORE__URL"],
            os.environ["DAIMON_DEMO__APP_PASSWORD"],
            now=datetime.now(UTC),
            prefix=os.environ.get(PREFIX_ENV, ""),
        )
    )
    print("seeded" if done.created else "seeded again", done.tenant_id)
