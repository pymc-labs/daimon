"""The demo's seed: the test world's workspace, two of its people on main's side, and a little of
its chat in the data store, ready to search by words; and the two workspaces the copy's proof
asks in.

Run as the database's owner after the migrations: ``python -m daimon.testing.demo seed``. It
takes the operator's step (the store's own login, which is not a superuser and joins the groups
the migrations made, checked as the server checks it), records the workspace and alice's and
bob's accounts on main's side, publishes the world's directory and reads the made-up chat into
the store through the paths a real source takes, then embeds what it wrote. Beside the made-up
chat, a finished copy of the demo's server says the server's copy is set up (`_server_copy`).

    general   the world's general room: alice and bob both read it    "hello all, ..."
    build     a room alice reads and bob does not                       "the offsite budget ..."
    alice-dm  alice's own direct chat with Daimon                       "private note: ..."

The proof's workspaces are recorded on main's side only, as main records a server's: `copy`,
the stand-in's server (`COPY_GUILD`), with the world's roles as its internal roles, and alice,
bob, carol and an outsider who is not in the server, each with a direct chat with Daimon; and
`second` (`SECOND_GUILD`), with Demo chat off. The proof copies `copy` itself, through the
worker; nothing of it is in the store before it does.

The stack is a throwaway: each run sets the login's password again, and no step removes
anything. Every step finds what an earlier run made, so a run that failed can be run again;
each run publishes the directory anew, lasting a week, since no refresher runs in the demo.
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
from daimon.core.ids import AccountId, RoomKey, SourceId, TenantId
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.direct_messages import get_conversation
from daimon.core.stores.domain import FeatureTarget, TenantRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.tenants import get_tenant
from daimon.data.demo.embedder import MadeUpEmbedder
from daimon.data.engine.run import Counts
from daimon.data.store import check_data_login, embed_pending, use_role_prefix
from daimon.testing.data_world import World
from daimon.testing.demo.model import Workspace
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
    "DIRECT_CHATS",
    "FRESH_FOR",
    "GUILD",
    "LOGIN",
    "OUTSIDER",
    "PEOPLE",
    "PREFIX_ENV",
    "SECOND_GUILD",
    "WORKSPACES",
    "ReadChat",
    "SeedRefused",
    "SeedWorkspace",
    "Seeded",
    "discord_id",
    "main",
    "seed",
]

GUILD = WORLD.guild
PEOPLE = ("alice", "bob")
LOGIN = "daimon_app_login"
CONNECTION = "demo-chat"
"""The demo's made-up chat, the source that holds its days, found again by this name."""
PREFIX_ENV = "DAIMON_DATA_STORE__ROLE_PREFIX"
"""Where a test shares a server, ``alembic -x role_prefix=`` names every role with this prefix."""
FRESH_FOR = timedelta(days=7)
"""How long main's room facts hold after a seed: a demo left longer is refused until seeded
again."""
COPY_GUILD = "700"
"""The server the proof copies from the stand-in: its own, apart from the demo's, so the copy's
directory and the demo's are never written over each other."""
SECOND_GUILD = "800"
"""A second server, whose workspace has Demo chat off."""
OUTSIDER = "otto"
"""A person with a direct chat with Daimon who is not a member of the copied server."""
_OUTSIDER_ID = "1099"


@dataclass(frozen=True, slots=True)
class SeedWorkspace:
    """A seeded workspace: its server, the people with an account in it, each one's direct
    chat with Daimon by channel id, and whether Demo chat is on there."""

    guild: str
    people: tuple[str, ...]
    direct_chats: Mapping[str, str]
    demo_chat: bool = True


WORKSPACES: Mapping[Workspace, SeedWorkspace] = MappingProxyType(
    {
        "first": SeedWorkspace(GUILD, PEOPLE, MappingProxyType({"alice": "5001"})),
        "copy": SeedWorkspace(
            COPY_GUILD,
            ("alice", "bob", "carol", OUTSIDER),
            MappingProxyType({"alice": "5101", "bob": "5102", "carol": "5104", OUTSIDER: "5199"}),
        ),
        "second": SeedWorkspace(SECOND_GUILD, ("alice",), MappingProxyType({}), demo_chat=False),
    }
)
DIRECT_CHATS: Mapping[str, RoomKey] = MappingProxyType(
    {login: WORLD.room(chat) for login, chat in WORKSPACES["first"].direct_chats.items()}
)
"""Each person's own direct chat with Daimon in the demo's workspace, by login."""


def discord_id(login: str) -> str:
    """A person's Discord user id: the world's, or the outsider's."""
    return _OUTSIDER_ID if login == OUTSIDER else WORLD.people[login].discord_id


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


async def _people(
    owner: AsyncEngine, workspace: SeedWorkspace
) -> tuple[TenantId, dict[str, AccountId], bool]:
    """A workspace and its people's accounts on main's side, made or found; their direct
    chats, Demo chat off where it is off, and the world's internal roles where Demo chat is
    on: a server whose copy is read names them, or nobody may read it."""
    tenant_id = TenantId(derive_tenant_uuid(platform="discord", workspace_id=workspace.guild))
    async with build_session_factory(owner).begin() as session:
        found = await get_tenant(session, tenant_id)
        created = found is None
        tenant = found or await make_tenant(session, workspace_id=workspace.guild, id=tenant_id)
        accounts: dict[str, AccountId] = {}
        for login in workspace.people:
            principal = await get_or_create_platform_principal(
                session, tenant_id=tenant_id, platform="discord", external_id=discord_id(login)
            )
            accounts[login] = AccountId(principal.account_id)
        for login, channel in workspace.direct_chats.items():
            await _direct_chat(session, tenant, accounts[login], channel, discord_id(login))
        if workspace.demo_chat:
            internal = (WORLD.role_crew, WORLD.role_fellow, WORLD.role_liaison)
            policy = TenantAccessPolicy(internal_role_ids=internal)
            await set_access_policy(session, tenant_id=tenant_id, policy=policy)
        if not workspace.demo_chat:
            await set_feature_value(
                session, tenant_id=tenant_id, target=FeatureTarget("workspace"),
                key="demo_workspace", value="off", set_by=None, surface="cli",
            )  # fmt: skip
    return tenant_id, accounts, created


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


#: The demo's server's copy, found by its server; a scanned position for each room (kept on a
#: run again); and its work row, on which nothing is ever due.
_SERVER_COPY = "SELECT id FROM data.sources WHERE kind = 'discord' AND connection = :g"
_NEW_SERVER_COPY = (
    "INSERT INTO data.sources (id, tenant_id, kind, connection, publication) "
    "VALUES (:i, :t, 'discord', :g, 'published')"
)
_SCANNED = (
    "INSERT INTO data.copy_positions (source_id, tenant_id, room_key, channel_id, state) "
    "VALUES (:i, :t, :k, :c, 'scanned') ON CONFLICT DO NOTHING"
)
#: The new pass of the demo's server's copy: never. A date, not 'infinity', which a status
#: line's sums cannot hold.
NEVER = datetime(9999, 1, 1, tzinfo=UTC)
_NEVER_DUE = (
    "INSERT INTO data.source_work (source_id, tenant_id, first_copy, new_due_at) "
    "VALUES (:i, :t, false, :never) ON CONFLICT DO NOTHING"
)


async def _server_copy(app: AsyncEngine, tenant_id: TenantId, rooms: Iterable[RoomKey]) -> SourceId:
    """The demo's server's own copy, made or found, as the store's login.

    The demo has two sources on purpose; do not fold them into one. The made-up chat
    (`CONNECTION`) holds the demo's days, which a Discord source could not store: it keeps a day
    only with its room's channel, and reads it only once that room's copy has run. This one,
    a Discord source of the demo's server, holds no day: it tells the read that the server's
    copy is set up and finished, so a read that finds nothing says so, and not that the copy is
    still being set up or still being copied. Nothing is ever due on its work row (a new pass
    at `NEVER`, no other time or room), so no copy worker asks Discord about it."""
    async with app.begin() as conn:
        await scope(conn, tenant_id)
        found = await conn.execute(text(_SERVER_COPY), {"g": GUILD})
        known = found.scalar_one_or_none()
        source_id = SourceId(uuid.uuid4() if known is None else known)
        rows = {"i": source_id, "t": tenant_id, "g": GUILD}
        if known is None:
            await conn.execute(text(_NEW_SERVER_COPY), rows)
        for key in rooms:
            await conn.execute(text(_SCANNED), {**rows, "k": key, "c": key.rsplit(":", 1)[1]})
        await conn.execute(text(_NEVER_DUE), {**rows, "never": NEVER})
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
        tenant_id, accounts, created = await _people(owner, WORKSPACES["first"])
        await check_data_login(app)
        world = World(app, owner, tenant_id, await _source(app, tenant_id))
        chat = _chat()
        readers = {key: (login,) for login, key in DIRECT_CHATS.items()}
        await publish(world, chat, Publication(readers=readers), fresh_until=now + FRESH_FOR)
        await read_chat(world, chat, now)
        await _server_copy(app, tenant_id, chat.rooms_by_key)
        await embed_pending(app, MadeUpEmbedder(), tenant_id, limit=100)
        for name in ("copy", "second"):
            await _people(owner, WORKSPACES[name])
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
