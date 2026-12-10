"""The demo's seed: the workspaces of the test world a script asks in, on main's side; and the
directories of the demo's two workspaces and a little of the first one's chat in the data store,
ready to search by words.

Run as the database's owner after the migrations: ``python -m daimon.testing.demo seed``. It
takes the operator's step (the store's own login, which is not a superuser and joins the groups
the migrations made, checked as the server checks it). Then, for each workspace, it records the
workspace and its people's accounts, usernames and direct chats on main's side; for the demo's
two, it publishes the directory and reads the made-up chat into the store through the paths a
real source takes, then embeds what it wrote. Beside each made-up chat, a finished copy of that
workspace's server says the server's copy is set up (`_server_copy`).

The first workspace is the world's server:

    general    the world's general room: alice, bob and others read it   "hello all, ..."
    build      a room alice reads and bob does not                       "the offsite budget ..."
    planning   a room alice and bob read, and no one else                 nothing said
    alice-dm   alice's own direct chat with Daimon                       "private note: ..."
    bob-dm     bob's own direct chat with Daimon                         nothing said

The second is another server that alice and bob are in, with their direct chats and nothing
said. The workspace's file and the links at outside tools are not seeded: the operator makes
them with `daimon` commands, as the script does.

The proof's workspaces are recorded on main's side only, as main records a server's: `copy`,
the stand-in's server (`COPY_GUILD`), with the world's roles as its internal roles, and alice,
bob, carol and an outsider who is not in the server, each with a direct chat with Daimon; and
`demo_off` (`DEMO_OFF_GUILD`), with Server history off. The proof copies `copy` itself, through the
worker; nothing of it is in the store before it does.

The stack is a throwaway: each run sets the login's password again, and no step removes
anything. Every step finds what an earlier run made, so a run that failed can be run again;
each run publishes the directories anew, lasting a week, since no refresher runs in the demo.
"""

from __future__ import annotations

import asyncio
import os
import re
import uuid
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from typing import Literal

from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience import scope
from daimon.core.db import build_session_factory
from daimon.core.errors import DaimonError
from daimon.core.ids import AccountId, RoomKey, SourceId, TenantId, discord_room
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.direct_messages import get_conversation
from daimon.core.stores.domain import FeatureTarget, TenantRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.platform_names import KnownName, upsert_user_names
from daimon.core.stores.tenants import get_tenant
from daimon.data.demo.embedder import MadeUpEmbedder
from daimon.data.engine.run import Counts
from daimon.data.store import check_data_login, embed_pending, use_role_prefix
from daimon.testing.data_world import World
from daimon.testing.demo.model import OWN_DM, WorkspaceName
from daimon.testing.factories import make_dm_conversation, make_tenant
from daimon.testing.sources.chat_world import Publication, at, publish, run
from daimon.testing.sources.made_up_chat import MadeUpChat
from daimon.testing.world import WORLD
from daimon.testing.world.store_groups import STORE_GROUPS
from sqlalchemy import Boolean, Uuid, literal_column, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

__all__ = [
    "CONNECTION",
    "COPY_GUILD",
    "DEMO_OFF_GUILD",
    "FRESH_FOR",
    "LOGIN",
    "OUTSIDER",
    "PREFIX_ENV",
    "WORKSPACES",
    "DemoWorkspace",
    "ReadChat",
    "SeedRefused",
    "Seeded",
    "discord_id",
    "main",
    "seed",
]

LOGIN = "daimon_app_login"
CONNECTION = "demo-chat"
"""Each workspace's made-up chat, the source that holds its days, found again by this name."""
PREFIX_ENV = "DAIMON_DATA_STORE__ROLE_PREFIX"
"""Where a test shares a server, ``alembic -x role_prefix=`` names every role with this prefix."""
FRESH_FOR = timedelta(days=7)
"""How long main's room facts hold after a seed: a demo left longer is refused until seeded
again."""
COPY_GUILD = "700"
"""The server the proof copies from the stand-in: its own, apart from the demo's, so the copy's
directory and the demo's are never written over each other."""
DEMO_OFF_GUILD = "800"
"""A server whose workspace has Server history off."""
OUTSIDER = "otto"
"""A person with a direct chat with Daimon who is not a member of the copied server."""
_OUTSIDER_ID = "1099"


def discord_id(login: str) -> str:
    """A person's Discord user id: the world's, or the outsider's."""
    return _OUTSIDER_ID if login == OUTSIDER else WORLD.people[login].discord_id


@dataclass(frozen=True, slots=True)
class DemoWorkspace:
    """One seeded workspace: a Discord server, the people with an account in it (by login, with
    the world's Discord user ids: the same person in each server), each one's own direct chat
    with Daimon, and its rooms by name with who reads each. ``world``: the test world's rooms
    are its rooms too, by name. ``stored``: the seed publishes its directory and reads its
    made-up chat into the store (the proof's workspaces are on main's side only).
    ``demo_chat``: Server history is on there."""

    guild: str
    people: tuple[str, ...]
    direct_chats: Mapping[str, RoomKey]
    rooms: Mapping[str, tuple[RoomKey, tuple[str, ...]]]
    world: bool
    stored: bool = True
    demo_chat: bool = True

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


def _direct(guild: str, chats: Mapping[str, str]) -> Mapping[str, RoomKey]:
    return MappingProxyType({login: discord_room(guild, chat) for login, chat in chats.items()})


_PLANNING = WORLD.room("213")
_SECOND = "300"
WORKSPACES: Mapping[WorkspaceName, DemoWorkspace] = MappingProxyType(
    {
        "first": DemoWorkspace(
            guild=WORLD.guild,
            people=("alice", "bob"),
            direct_chats=_direct(WORLD.guild, {"alice": "5001", "bob": "5002"}),
            rooms=MappingProxyType({"planning": (_PLANNING, ("alice", "bob"))}),
            world=True,
        ),
        "second": DemoWorkspace(
            guild=_SECOND,
            people=("alice", "bob"),
            direct_chats=_direct(_SECOND, {"alice": "6001", "bob": "6002"}),
            rooms=MappingProxyType({}),
            world=False,
        ),
        "copy": DemoWorkspace(
            guild=COPY_GUILD,
            people=("alice", "bob", "carol", OUTSIDER),
            direct_chats=_direct(
                COPY_GUILD, {"alice": "5101", "bob": "5102", "carol": "5104", OUTSIDER: "5199"}
            ),
            rooms=MappingProxyType({}),
            world=True,
            stored=False,
        ),
        "demo_off": DemoWorkspace(
            guild=DEMO_OFF_GUILD,
            people=("alice",),
            direct_chats=MappingProxyType({}),
            rooms=MappingProxyType({}),
            world=True,
            stored=False,
            demo_chat=False,
        ),
    }
)
"""The seeded workspaces, as a turn names them."""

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
    username the file and the operator's commands name them by; their direct chats, Server
    history off where it is off, and the world's internal roles where Server history is on: a
    server whose copy is read names them, or nobody may read it."""
    async with build_session_factory(owner).begin() as session:
        found = await get_tenant(session, ws.tenant_id)
        created = found is None
        tenant = found or await make_tenant(session, workspace_id=ws.guild, id=ws.tenant_id)
        accounts: dict[str, AccountId] = {}
        for login in ws.people:
            principal = await get_or_create_platform_principal(
                session, tenant_id=ws.tenant_id, platform="discord", external_id=discord_id(login)
            )
            accounts[login] = AccountId(principal.account_id)
        names = {discord_id(login): KnownName(handle=login) for login in ws.people}
        await upsert_user_names(session, tenant_id=ws.tenant_id, platform="discord", names=names)
        for login, key in ws.direct_chats.items():
            channel = key.rsplit(":", 1)[1]
            await _direct_chat(session, tenant, accounts[login], channel, discord_id(login))
        if ws.demo_chat:
            internal = (WORLD.role_crew, WORLD.role_fellow, WORLD.role_liaison)
            policy = TenantAccessPolicy(internal_role_ids=internal)
            await set_access_policy(session, tenant_id=ws.tenant_id, policy=policy)
        if not ws.demo_chat:
            for key in ("server_history", "addon_tools"):
                await set_feature_value(
                    session, tenant_id=ws.tenant_id, target=FeatureTarget("workspace"),
                    key=key, value="off", set_by=None, surface="cli",
                )  # fmt: skip
    return Seeded(ws.tenant_id, MappingProxyType(accounts), created)


async def _direct_chat(
    session: AsyncSession, tenant: TenantRow, account: AccountId, channel: str, user: str
) -> None:
    """A person's direct chat with Daimon, as main records it, made or found."""
    known = await get_conversation(
        session, platform="discord", route_key=channel, external_user_id=user
    )
    if known is None:
        await make_dm_conversation(
            session, tenant=tenant, account_id=account, route_key=channel,
            external_user_id=user, workspace_id=tenant.external_id, scope_id=f"dm:{channel}",
            source_channel_id=None,
        )  # fmt: skip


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


#: A server's copy, found by its server; a scanned position for each room (kept on a run
#: again); and its work row, on which nothing is ever due.
_SERVER_COPY = "SELECT id FROM data.sources WHERE kind = 'discord' AND connection = :g"
_NEW_SERVER_COPY = (
    "INSERT INTO data.sources (id, tenant_id, kind, connection, publication) "
    "VALUES (:i, :t, 'discord', :g, 'published')"
)
_SCANNED = (
    "INSERT INTO data.copy_positions (source_id, tenant_id, room_key, channel_id, state) "
    "VALUES (:i, :t, :k, :c, 'scanned') ON CONFLICT DO NOTHING"
)
#: The new pass of a server's copy: never. A date, not 'infinity', which a status line's sums
#: cannot hold.
NEVER = datetime(9999, 1, 1, tzinfo=UTC)
_NEVER_DUE = (
    "INSERT INTO data.source_work (source_id, tenant_id, first_copy, new_due_at) "
    "VALUES (:i, :t, false, :never) ON CONFLICT DO NOTHING"
)


async def _server_copy(
    app: AsyncEngine, tenant_id: TenantId, guild: str, rooms: Iterable[RoomKey]
) -> SourceId:
    """The workspace's server's own copy, made or found, as the store's login.

    A stored workspace has two sources on purpose; do not fold them into one. The made-up chat
    (`CONNECTION`) holds the demo's days, which a Discord source could not store: it keeps a day
    only with its room's channel, and reads it only once that room's copy has run. This one,
    a Discord source of the workspace's server, holds no day: it tells the read that the
    server's copy is set up and finished, so a read that finds nothing says so, and not that
    the copy is still being set up or still being copied. Nothing is ever due on its work row
    (a new pass at `NEVER`, no other time or room), so no copy worker asks Discord about it."""
    async with app.begin() as conn:
        await scope(conn, tenant_id)
        found = await conn.execute(text(_SERVER_COPY), {"g": guild})
        known = found.scalar_one_or_none()
        source_id = SourceId(uuid.uuid4() if known is None else known)
        rows = {"i": source_id, "t": tenant_id, "g": guild}
        if known is None:
            await conn.execute(text(_NEW_SERVER_COPY), rows)
        for key in rooms:
            await conn.execute(text(_SCANNED), {**rows, "k": key, "c": key.rsplit(":", 1)[1]})
        await conn.execute(text(_NEVER_DUE), {**rows, "never": NEVER})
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
            if not ws.stored:
                continue
            world = World(app, owner, ws.tenant_id, await _source(app, ws.tenant_id))
            chat = _chat(ws)
            how = Publication(readers=_readers(ws))
            await publish(world, chat, how, fresh_until=now + FRESH_FOR)
            await read_chat(world, chat, now)
            await _server_copy(app, ws.tenant_id, ws.guild, chat.rooms_by_key)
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
