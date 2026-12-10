"""The demo's seed: two workspaces of the test world on main's side, their directories, and a
little of the first one's chat in the data store, ready to search by words and by meaning.

Run as the database's owner after the migrations: ``python -m daimon.testing.demo seed``. It
takes the operator's step (the store's own login, which is not a superuser and joins the groups
the migrations made, checked as the server checks it). Then, for each workspace, it records the
workspace and alice's and bob's accounts and usernames on main's side, publishes its directory
and reads its made-up chat into the store through the paths a real source takes, then embeds
what it wrote.

The first workspace is the world's server:

    general    the world's general room: alice, bob and others read it   "hello all, ..."
    build      a room alice reads and bob does not                       "the offsite budget ..."
    planning   a room alice and bob read, and no one else                 nothing said
    alice-dm   alice's own direct chat with Daimon                       "private note: ..."
    bob-dm     bob's own direct chat with Daimon                         nothing said

The second is another server that alice and bob are in, with their direct chats and nothing
said. The workspace's file and the links at outside tools are not seeded: the operator makes
them with `daimon` commands, as the script does.

The stack is a throwaway: each run sets the login's password again, and no step removes
anything. Every step finds what an earlier run made, so a run that failed can be run again;
each run publishes the directories anew, lasting a week, since no refresher runs in the demo.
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
from daimon.core.ids import AccountId, RoomKey, SourceId, TenantId, discord_room
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.platform_names import KnownName, upsert_user_names
from daimon.core.stores.tenants import get_tenant
from daimon.data.demo.embedder import MadeUpEmbedder
from daimon.data.engine.run import Counts
from daimon.data.store import check_data_login, embed_pending, use_role_prefix
from daimon.testing.data_world import World
from daimon.testing.demo.model import OWN_DM, WorkspaceName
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
    "FRESH_FOR",
    "LOGIN",
    "PREFIX_ENV",
    "WORKSPACES",
    "DemoWorkspace",
    "ReadChat",
    "SeedRefused",
    "Seeded",
    "main",
    "seed",
]

LOGIN = "daimon_app_login"
CONNECTION = "demo-chat"
"""Each workspace's one data source, found again by this name."""
PREFIX_ENV = "DAIMON_DATA_STORE__ROLE_PREFIX"
"""Where a test shares a server, ``alembic -x role_prefix=`` names every role with this prefix."""
FRESH_FOR = timedelta(days=7)


@dataclass(frozen=True, slots=True)
class DemoWorkspace:
    """One seeded workspace: a Discord server, the people with an account in it (by login, with
    the world's Discord user ids: the same person in each server), each one's own direct chat
    with Daimon, and its rooms by name with who reads each. ``world`` is the test world's own
    server, which also holds the world's rooms and the made-up chat."""

    guild: str
    people: tuple[str, ...]
    direct_chats: Mapping[str, RoomKey]
    rooms: Mapping[str, tuple[RoomKey, tuple[str, ...]]]
    world: bool

    @property
    def tenant_id(self) -> TenantId:
        return TenantId(derive_tenant_uuid(platform="discord", workspace_id=self.guild))

    def place(self, person: str, place: str) -> RoomKey | None:
        """The room a turn names: the person's own direct chat, or a room by name."""
        if place == OWN_DM:
            return self.direct_chats.get(person)
        if place in self.rooms:
            return self.rooms[place][0]
        found = (key for key, room in WORLD.rooms.items() if room.name == place)
        return next(found, None) if self.world else None


_PLANNING = WORLD.room("213")
_SECOND = "300"
WORKSPACES: Mapping[WorkspaceName, DemoWorkspace] = MappingProxyType(
    {
        "first": DemoWorkspace(
            guild=WORLD.guild,
            people=("alice", "bob"),
            direct_chats=MappingProxyType({"alice": WORLD.room("5001"), "bob": WORLD.room("5002")}),
            rooms=MappingProxyType({"planning": (_PLANNING, ("alice", "bob"))}),
            world=True,
        ),
        "second": DemoWorkspace(
            guild=_SECOND,
            people=("alice", "bob"),
            direct_chats=MappingProxyType(
                {"alice": discord_room(_SECOND, "6001"), "bob": discord_room(_SECOND, "6002")}
            ),
            rooms=MappingProxyType({}),
            world=False,
        ),
    }
)
"""The demo's two workspaces, as a turn names them."""

type ReadChat = Callable[[World, MadeUpChat, datetime], Awaitable[Counts]]
"""The step that reads the made-up chat into the store (a test passes one that fails)."""

_PASSWORD = re.compile(r"[A-Za-z0-9_-]{8,64}")
_PREFIX = re.compile(r"[a-z0-9_]*")


class SeedRefused(DaimonError, ValueError):
    """A password or role prefix the seed will not write into a statement."""

    code: Literal["demo_seed_refused"] = "demo_seed_refused"


@dataclass(frozen=True, slots=True)
class Seeded:
    """One workspace, its people's accounts by login, and whether this run made it."""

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


async def _people(owner: AsyncEngine, ws: DemoWorkspace) -> Seeded:
    """The workspace and its people's accounts on main's side, made or found, each with the
    username the file and the operator's commands name them by."""
    async with build_session_factory(owner).begin() as session:
        created = await get_tenant(session, ws.tenant_id) is None
        if created:
            await make_tenant(session, workspace_id=ws.guild, id=ws.tenant_id)
        accounts: dict[str, AccountId] = {}
        for login in ws.people:
            principal = await get_or_create_platform_principal(
                session,
                tenant_id=ws.tenant_id,
                platform="discord",
                external_id=WORLD.people[login].discord_id,
            )
            accounts[login] = AccountId(principal.account_id)
        names = {WORLD.people[login].discord_id: KnownName(handle=login) for login in ws.people}
        await upsert_user_names(session, tenant_id=ws.tenant_id, platform="discord", names=names)
    return Seeded(ws.tenant_id, MappingProxyType(accounts), created)


async def _source(app: AsyncEngine, tenant_id: TenantId) -> SourceId:
    """The workspace's data source, made or found, as the store's login."""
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


def _chat(ws: DemoWorkspace) -> MadeUpChat:
    """The workspace's rooms and direct chats; in the world's server, its rooms too and one
    message each in three of them."""
    chat = MadeUpChat() if ws.world else MadeUpChat(rooms_by_key={})
    for login, key in ws.direct_chats.items():
        chat.add_room(key, f"{login}-dm", kind="dm")
    for name, (key, _) in ws.rooms.items():
        chat.add_room(key, name)
    if ws.world:
        chat.say(WORLD.general, at(5), "alice", "hello all, the launch is next week")
        chat.say(WORLD.build, at(5), "alice", "the offsite budget is agreed")
        chat.say(ws.direct_chats["alice"], at(5), "alice", "private note: book the venue")
    return chat


def _readers(ws: DemoWorkspace) -> dict[RoomKey, tuple[str, ...]]:
    """Who reads each room the world does not have."""
    readers = {key: (login,) for login, key in ws.direct_chats.items()}
    return readers | {key: logins for key, logins in ws.rooms.values()}


async def seed(
    owner_url: str,
    data_url: str,
    password: str,
    *,
    now: datetime,
    prefix: str = "",
    read_chat: ReadChat = run,
) -> Mapping[WorkspaceName, Seeded]:
    """Seed the demo as the database's owner (``owner_url``), writing the store's side as its
    login (``data_url``, whose password the seed sets to ``password``)."""
    owner = create_async_engine(owner_url, poolclass=NullPool)
    app = create_async_engine(data_url, poolclass=NullPool)
    seeded: dict[WorkspaceName, Seeded] = {}
    try:
        await _login(owner, password, prefix)
        use_role_prefix(prefix)
        await check_data_login(app)
        for name, ws in WORKSPACES.items():
            seeded[name] = await _people(owner, ws)
            world = World(app, owner, ws.tenant_id, await _source(app, ws.tenant_id))
            chat = _chat(ws)
            how = Publication(now, FRESH_FOR, FRESH_FOR, readers=_readers(ws))
            await publish(world, chat, how)
            await read_chat(world, chat, now)
            await embed_pending(app, MadeUpEmbedder(), ws.tenant_id, limit=100)
    finally:
        await app.dispose()
        await owner.dispose()
    return MappingProxyType(seeded)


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
    for name, one in done.items():
        print("seeded" if one.created else "seeded again", name, one.tenant_id)
