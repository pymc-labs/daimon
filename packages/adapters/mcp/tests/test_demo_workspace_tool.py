"""The demo chat's read tool learns who asks and from where on the server, from the turn origin
its call's signed session names, and reads through the data store.

Main's side is real (the tenant, accounts, turn origins and main's channel rules, in the test's
worker schema). The data side is the tool's ports, faked by `FakeStore`, except in one test
that runs every port for real against a store database: that main's rule binds the read on
the store's own connection. The read decision itself is proven against the store in
`packages/data/tests/test_demo_workspace.py`.
"""

from __future__ import annotations

import os
import secrets
import time
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta

import pytest
import pytest_asyncio
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.demo_ports import DemoPorts
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import ChannelReadPolicy
from daimon.adapters.mcp.tools._for_now import ToolFailedForNow
from daimon.adapters.mcp.tools.demo_workspace import (
    ATTEMPTS,
    MOVING,
    NOTHING,
    caller_of,
    read_for_caller,
    register_demo_workspace_tools,
)
from daimon.core._models import PlatformPrincipal, Tenant
from daimon.core.access_policy import (
    AccessPolicyUnreadable,
    ChannelRule,
    TenantAccessPolicy,
)
from daimon.core.audience import AudienceContext, room_holder
from daimon.core.config import Settings
from daimon.core.directory import AskedFrom
from daimon.core.features.snapshot import deployment_on
from daimon.core.ids import (
    HolderKey,
    Platform,
    RecordId,
    RoomKey,
    TenantId,
    check_room,
    discord_room,
    person_identity,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import AccountRow, Role, TenantRow, TurnOriginRow, TurnStarter
from daimon.core.stores.turn_origins import bind_origin_session
from daimon.core.turn_origin import turn_origin
from daimon.data.read_tool import DemoRecord
from daimon.data.store import StaleRead, reader_role, use_role_prefix
from daimon.testing.data_template import build_template, drop_template
from daimon.testing.data_world import DataDb, World, make_world
from daimon.testing.db import DatabasePreflight
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.sources.chat_world import NOW, Publication, at, publish, publish_rooms, run
from daimon.testing.sources.made_up_chat import MadeUpChat, MadeUpRoom
from daimon.testing.world import WORLD
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools.base import ToolResult
from mcp import types as mt
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from .harness import auth_identity

pytestmark = pytest.mark.asyncio

AGENT = "agt_daimon"
GUILD = "100"
PEOPLE = {"alice": "1001", "bob": "1002"}
TEAM, GENERAL, ALICES_DM = "201", "202", "5001"
#: Each day the fake store holds, by its channel.
DAYS = {
    channel: DemoRecord(RecordId(uuid.uuid4()), f"{name} 2026-12-05", f"10:00 alice: in {name}\n")
    for channel, name in ((TEAM, "team"), (GENERAL, "general"), (ALICES_DM, "alice-dm"))
}
#: The channels each person reads, as the directory would say, by their user id.
HELD = {"1001": (TEAM, GENERAL, ALICES_DM), "1002": (GENERAL,)}
#: The rooms the directory holds: no thread, as Discord's directory holds none.
ROOMS = frozenset(discord_room(GUILD, channel) for channel in DAYS)


def titles(answer: str) -> list[str]:
    return sorted(line for line in answer.splitlines() if line.endswith(" 2026-12-05"))


@dataclass
class FakeStore:
    """The data side: the directory's answer for each asker, main's policy as the store reads
    it in the read's transaction, and how many reads go stale before one is not."""

    policy: TenantAccessPolicy = field(default_factory=TenantAccessPolicy)
    stale: int = 0
    asked: list[AskedFrom] = field(default_factory=list[AskedFrom])
    policy_reads: int = 0
    reads: list[AudienceContext] = field(default_factory=list[AudienceContext])

    async def build_audience(
        self,
        engine: AsyncEngine,
        tenant_id: TenantId,
        asked: AskedFrom,
        *,
        now: datetime,
        clock: Callable[[], float] = time.monotonic,
    ) -> AudienceContext | None:
        self.asked.append(asked)
        channels = HELD.get(asked.user_id)
        if channels is None or asked.platform != "discord" or asked.place() not in ROOMS:
            return None
        return AudienceContext(
            tenant_id=tenant_id,
            asker=person_identity("discord", asked.guild, asked.user_id),
            place=asked.place(),
            held=frozenset(room_holder(discord_room(asked.guild, c)) for c in channels),
            at=now,
            valid_until=now + timedelta(minutes=10),
            generation=1,
            clock=clock,
            built=clock(),
        )

    async def room_policy(
        self, conn: AsyncConnection, tenant_id: TenantId, *, now: datetime
    ) -> TenantAccessPolicy:
        self.policy_reads += 1
        return self.policy

    async def read_records(
        self,
        engine: AsyncEngine,
        audience: AudienceContext | None,
        *,
        limit: int = 20,
        now: datetime | None = None,
    ) -> list[DemoRecord]:
        """As the store's read entry: main's rule read on the read's own connection, then the
        days of the rooms left."""
        if audience is None:
            return []
        self.reads.append(audience)
        if self.stale:
            self.stale -= 1
            raise StaleRead("the directory moved")
        if audience.room_rule is not None:
            async with engine.connect() as conn:
                rule = await audience.room_rule(conn, now or audience.use_time())
            audience = audience.narrowed(rule)
        channels = [check_room(h.removeprefix("r:")).rsplit(":", 1)[1] for h in audience.held]
        return sorted((DAYS[c] for c in channels if c in DAYS), key=lambda d: d.title)[:limit]

    def ports(self) -> DemoPorts:
        return DemoPorts(
            build_audience=self.build_audience,
            room_policy=self.room_policy,
            read_records=self.read_records,
        )


SETTINGS = Settings.model_validate({"database": {"url": "postgresql+asyncpg://u:p@localhost/d"}})


@pytest_asyncio.fixture
async def data_engine() -> AsyncIterator[AsyncEngine]:
    """An engine the fake store opens its read's connection on."""
    engine = create_async_engine(os.environ["DAIMON_DATABASE__TEST_URL"], poolclass=NullPool)
    try:
        yield engine
    finally:
        await engine.dispose()


def runtime(
    sessionmaker: async_sessionmaker[AsyncSession], engine: AsyncEngine, ports: DemoPorts
) -> McpRuntime:
    return McpRuntime(
        session_factory=sessionmaker,
        client=AsyncAnthropic(api_key="test"),
        settings=SETTINGS,
        deployment_default=DeploymentDefault(),
        data_engine=engine,
        demo=ports,
    )


@dataclass(frozen=True)
class Workspace:
    tenant: TenantRow
    members: dict[str, AccountRow]

    def auth(self, name: str, session: str | None, platform: str = "discord") -> AuthIdentity:
        """The call's identity, as a chat turn's token gives it."""
        return auth_identity(
            self.members[name].id, self.tenant.id, role=Role.USER, platform=platform,
            chat_session_id=session,
            chat_agent_id=derive_agent_uuid(tenant_id=self.tenant.id, ma_agent_id=AGENT),
        )  # fmt: skip


async def workspace(
    db_session: AsyncSession, platform: Platform = "discord", guild: str = GUILD
) -> Workspace:
    """The server and its two people, as main records them."""
    tenant = await make_tenant(db_session, platform=platform, workspace_id=guild)
    members: dict[str, AccountRow] = {}
    for name, user in PEOPLE.items():
        account = await make_account(db_session, tenant=tenant)
        db_session.add(
            PlatformPrincipal(
                tenant_id=tenant.id, platform=platform, external_id=user, account_id=account.id
            )
        )
        members[name] = account
    await db_session.commit()
    return Workspace(tenant, members)


@asynccontextmanager
async def asking(
    sessionmaker: async_sessionmaker[AsyncSession],
    ws: Workspace,
    name: str,
    place: str,
    session: str,
    *,
    thread: str | None = None,
    platform: str = "discord",
    started_by: TurnStarter | None = "person",
    public_thread: bool = False,
) -> AsyncIterator[TurnOriginRow]:
    """A live turn of ``name`` in ``place`` as a chat adapter records it: started by a person
    unless ``started_by`` says otherwise (None: an origin that records no starter), in
    ``thread`` if one is named, public only where ``public_thread`` records the platform's word
    (false, the column's default, is also a row written before the field was recorded)."""
    async with turn_origin(
        sessionmaker, tenant_id=ws.tenant.id, account_id=ws.members[name].id, platform=platform,
        parent_channel_id=place, thread_id=thread or place, responder_ma_agent_id=AGENT,
        responder_name="daimon", role=Role.USER, chat_session_id=session, sender_foreign=False,
        shared_channel=False, started_by=started_by, public_thread=public_thread,
    ) as origin:  # fmt: skip
        async with sessionmaker.begin() as db:
            # Main's own flag says a person started it in every case: the starter decides.
            await bind_origin_session(
                db, origin_id=origin.id, chat_session_id=session, human_invocation=True
            )
        yield origin


async def test_the_tool_reads_for_the_asker_the_turn_origin_names(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """Who asks, from which room and thread, come from the live turn the call's session names:
    the account's user id and server, the origin's room. A call that names no live turn reads
    nothing."""
    ws, store = await workspace(db_session), FakeStore()
    rt = runtime(sessionmaker, data_engine, store.ports())
    answers: dict[str, str] = {}
    for name, place, thread in (
        ("alice", TEAM, None),
        ("bob", GENERAL, None),
        ("alice", TEAM, "301"),
    ):
        session = f"s-{name}-{thread}"
        async with asking(sessionmaker, ws, name, place, session, thread=thread):
            answers[f"{name}-{thread}"] = await read_for_caller(rt, ws.auth(name, session))
    assert store.asked == [
        AskedFrom("discord", GUILD, TEAM, None, "1001"),
        AskedFrom("discord", GUILD, GENERAL, None, "1002"),
        AskedFrom("discord", GUILD, TEAM, "301", "1001"),
    ]
    assert titles(answers["alice-None"]) == [
        d.title for d in sorted(DAYS.values(), key=lambda d: d.title)
    ]
    assert answers["bob-None"] == "general 2026-12-05\n10:00 alice: in general"
    assert await read_for_caller(rt, ws.auth("bob", "no-such-session")) == NOTHING
    assert len(store.asked) == 3, "no live turn: nothing is built"


async def test_the_tool_reads_again_when_the_directory_moves_under_it(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """A read that meets a moved directory or content is dropped and the audience built again;
    when every attempt meets one, the answer says the demo chat was changing. Never an error,
    never part of a read."""
    ws = await workspace(db_session)
    for stale, answer in ((ATTEMPTS - 1, "general 2026-12-05\n10:00 alice: in general"),
                          (ATTEMPTS, MOVING)):  # fmt: skip
        store = FakeStore(stale=stale)
        rt = runtime(sessionmaker, data_engine, store.ports())
        async with asking(sessionmaker, ws, "bob", GENERAL, f"s-{stale}"):
            assert await read_for_caller(rt, ws.auth("bob", f"s-{stale}")) == answer
        assert len(store.asked) == len(store.reads) == ATTEMPTS, "built anew for each read"


#: A room rule: team may be read only by a conversation inside it.
TEAM_INSIDE = TenantAccessPolicy(channel_rules={TEAM: ChannelRule(readers="inside")})


async def test_a_stored_day_follows_the_read_rule_of_the_room_it_came_from(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """team's readers are limited to conversations inside it, so the live channel tool reads
    team only from a turn in team. Its stored days follow the same rule, read by the store in
    the read's transaction: alice reads them in team and not from her DM. A rule that cannot
    be read refuses the call for now, the same words for everyone."""
    ws, store = await workspace(db_session), FakeStore(policy=TEAM_INSIDE)
    rt = runtime(sessionmaker, data_engine, store.ports())
    answers: dict[str, str] = {}
    for place in (TEAM, ALICES_DM):
        async with asking(sessionmaker, ws, "alice", place, f"s-{place}"):
            answers[place] = await read_for_caller(rt, ws.auth("alice", f"s-{place}"))
    assert "team 2026-12-05" in titles(answers[TEAM])
    assert titles(answers[ALICES_DM]) == ["alice-dm 2026-12-05", "general 2026-12-05"]

    async def unreadable(
        conn: AsyncConnection, tenant_id: TenantId, *, now: datetime
    ) -> TenantAccessPolicy:
        raise AccessPolicyUnreadable(tenant_id=tenant_id)

    rt = runtime(sessionmaker, data_engine, replace(store.ports(), room_policy=unreadable))
    async with asking(sessionmaker, ws, "alice", TEAM, "s-unreadable"):
        with pytest.raises(ToolFailedForNow, match="could not be read"):
            await read_for_caller(rt, ws.auth("alice", "s-unreadable"))


@pytest_asyncio.fixture(scope="module")
async def store_db(db_preflight: DatabasePreflight) -> AsyncIterator[DataDb]:
    """A database migrated through every migration, main's and the store's, with the store's
    logins: main writes as the migration login, the store reads as the app's test login."""
    before = reader_role().removesuffix("daimon_data_read")
    prefix = os.environ.get("DAIMON_DATA_TEST_PREFIX", "dt_") + secrets.token_hex(3) + "_"
    t = await build_template(make_url(db_preflight.url), prefix, "head")
    use_role_prefix(t.prefix)
    try:
        yield DataDb(t, t.template)
    finally:
        use_role_prefix(before)
        await drop_template(t)


async def test_main_limiting_a_room_binds_the_next_read_on_the_stores_connection(
    store_db: DataDb,
) -> None:
    """Everything real: main's rows, the directory, the stored days, and the store reading
    main's rules through its views on its one pooled connection. Main's own login, on another
    connection, limits team's readers to conversations inside it. Committed before a call
    starts, or after the tool settles who asks and before its read, the limit binds that
    call: alice, asking from her DM, reads team's day before it and not after."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(pooled=True)
    main = async_sessionmaker(owner, expire_on_commit=False)
    team = WORLD.team.rsplit(":", 1)[1]
    limited = TenantAccessPolicy(channel_rules={team: ChannelRule(readers="inside")})
    try:
        ws, _ = await _stored_world(main, store, owner)

        async def limit(policy: TenantAccessPolicy) -> None:
            async with main.begin() as other:
                await set_access_policy(other, tenant_id=ws.tenant.id, policy=policy)

        real = DemoPorts(now=lambda: NOW)

        async def limited_meanwhile(
            runtime: McpRuntime,
            auth: AuthIdentity,
            *,
            origin_context_id: str | None,
            resolve_without_seals: bool = False,
        ) -> ChannelReadPolicy:
            got = await real.read_policy(
                runtime, auth, origin_context_id=origin_context_id,
                resolve_without_seals=resolve_without_seals,
            )  # fmt: skip
            await limit(limited)
            return got

        answers: list[list[str]] = []
        for when in ("before", "before the call", "during the call"):
            ports = (
                replace(real, read_policy=limited_meanwhile) if when == "during the call" else real
            )
            if when == "before the call":
                await limit(limited)
            async with asking(main, ws, "alice", ALICES_DM, f"s-{when}"):
                answers.append(titles(await read_for_caller(
                    runtime(main, store, ports), ws.auth("alice", f"s-{when}"),
                )))  # fmt: skip
            await limit(TenantAccessPolicy())
    finally:
        await owner.dispose()
        await store.dispose()
    everything = ["alice-dm 2026-12-05", "general 2026-12-05", "team 2026-12-05"]
    assert answers == [everything, everything[:2], everything[:2]]


async def _stored_world(
    main: async_sessionmaker[AsyncSession],
    store: AsyncEngine,
    owner: AsyncEngine,
    chat: MadeUpChat | None = None,
    how: Publication | None = None,
) -> tuple[Workspace, World]:
    """The test world's server as main records it, with alice's account, and the store's
    directory of ``chat``'s rooms published as ``how`` says, with one stored day each of
    alice's DM, team and general besides what ``chat`` holds."""
    world = await make_world(store, owner=owner)
    # The module's tests share one database: an earlier test's server gives up its id first.
    await world.as_owner(
        "UPDATE tenants SET external_id = id::text WHERE external_id = :g", {"g": WORLD.guild}
    )
    await world.as_owner(
        "UPDATE tenants SET external_id = :g WHERE id = :t",
        {"g": WORLD.guild, "t": world.tenant_id},
    )
    async with main.begin() as session:
        tenant = TenantRow.model_validate(await session.get(Tenant, world.tenant_id))
        alice = await make_account(session, tenant=tenant)
        session.add(
            PlatformPrincipal(
                tenant_id=tenant.id,
                platform="discord",
                external_id=WORLD.people["alice"].discord_id,
                account_id=alice.id,
            )  # fmt: skip
        )
    chat = chat or MadeUpChat()
    dm = WORLD.room(ALICES_DM)
    chat.add_room(dm, "alice-dm", kind="dm")
    for key in (dm, WORLD.team, WORLD.general):
        chat.say(key, at(5), "alice", f"in {chat.room(key).name}")
    how = how or Publication()
    await publish(world, chat, replace(how, readers={**how.readers, dm: ("alice",)}))
    await run(world, chat)
    return Workspace(tenant, {"alice": alice}), world


FORUM = "213"
#: A public thread of each kind, by its parent channel and its id: a new reply thread in
#: general, team's plan-thread, archived on 5 December with a day said in it, and a post in a
#: forum. Discord calls each public; the tool sees each as an origin in a thread of its parent.
THREADS = {
    "new thread": (GENERAL, "399"),
    "archived thread": (TEAM, "301"),
    "forum post": (FORUM, "499"),
}
#: A room rule: general may be read only by a conversation inside it.
GENERAL_INSIDE = TenantAccessPolicy(channel_rules={GENERAL: ChannelRule(readers="inside")})


async def _thread_world(
    main: async_sessionmaker[AsyncSession], store: AsyncEngine, owner: AsyncEngine
) -> tuple[Workspace, World, MadeUpChat, Publication]:
    """The stored world with a forum that alice and bob read, and no thread the directory
    holds: team's plan-thread is held back, as a thread not yet reconciled. Main limits
    general's readers to conversations inside it."""
    chat = MadeUpChat()
    del chat.rooms_by_key[WORLD.t1]
    forum = WORLD.room(FORUM)
    chat.add_room(forum, "ideas")
    chat.say(forum, at(5), "bob", "in ideas")
    how = Publication(readers={forum: ("alice", "bob"), WORLD.room(ALICES_DM): ("alice",)})
    ws, world = await _stored_world(main, store, owner, chat, how)
    async with main.begin() as session:
        await set_access_policy(session, tenant_id=ws.tenant.id, policy=GENERAL_INSIDE)
    return ws, world, chat, how


async def _reconcile_thread(world: World, chat: MadeUpChat, how: Publication) -> None:
    """team's plan-thread is reconciled: a day said in it is copied, and the directory,
    published again, holds it as a room that team's readers read."""
    chat.rooms_by_key[WORLD.t1] = MadeUpRoom(WORLD.t1, WORLD.name_of(WORLD.t1))
    chat.say(WORLD.t1, at(5, 14), "bob", "in plan-thread")
    await run(world, chat)
    await publish_rooms(world, chat, how)


type Rooms = tuple[RoomKey, frozenset[HolderKey], tuple[frozenset[HolderKey], ...] | None]


async def _rooms_of(rt: McpRuntime, auth: AuthIdentity, store: AsyncEngine) -> Rooms | None:
    """What ``caller_of`` gives the call: the place, the rooms main's read rule leaves the
    asker from there, and the readers every record must suit."""
    caller = await caller_of(rt, auth)
    if caller is None:
        return None
    audience = caller.audience
    assert audience.room_rule is not None
    async with store.begin() as conn:
        rule = await audience.room_rule(conn, NOW)
    return audience.place, audience.narrowed(rule).held, audience.room_readers


async def test_through_the_tool_a_public_thread_reads_as_its_room(store_db: DataDb) -> None:
    """Everything real, with main's rule that only a conversation inside general reads general.
    For a new thread, an archived one and a forum post, before and after the thread is
    reconciled, ``caller_of`` gives a question in the public thread exactly the place, rooms
    and readers of the same question in its parent, and the tool reads the same days: general's
    in general's thread and nowhere else, and the reconciled thread's once it is reconciled."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(pooled=True)
    main = async_sessionmaker(owner, expire_on_commit=False)
    shown: dict[tuple[str, str], list[str]] = {}
    try:
        ws, world, chat, how = await _thread_world(main, store, owner)
        rt = runtime(main, store, DemoPorts(now=lambda: NOW))
        for stage in ("before", "after"):
            if stage == "after":
                await _reconcile_thread(world, chat, how)
            for kind, (parent, thread) in THREADS.items():
                got: dict[str, tuple[Rooms | None, str]] = {}
                for where, in_thread in (("room", None), ("thread", thread)):
                    session = f"s-{stage}-{kind}-{where}"
                    async with asking(main, ws, "alice", parent, session, thread=in_thread,
                                      public_thread=in_thread is not None):  # fmt: skip
                        auth = ws.auth("alice", session)
                        got[where] = (await _rooms_of(rt, auth, store),
                                      await read_for_caller(rt, auth))  # fmt: skip
                assert got["thread"] == got["room"], (stage, kind)
                assert got["room"][0] is not None, (stage, kind)
                shown[stage, kind] = titles(got["thread"][1])
    finally:
        await owner.dispose()
        await store.dispose()
    general, plan = ["general 2026-12-05"], "plan-thread 2026-12-05"
    assert shown["before", "new thread"] == shown["after", "new thread"] == general
    assert shown["before", "archived thread"] == ["team 2026-12-05"]
    assert shown["after", "archived thread"] == sorted([plan, "team 2026-12-05"])
    assert shown["before", "forum post"] == ["ideas 2026-12-05", "team 2026-12-05"]
    assert shown["after", "forum post"] == sorted([plan, "ideas 2026-12-05", "team 2026-12-05"])


async def test_an_origin_recorded_public_reads_as_its_room_and_one_recorded_private_reads_nothing(
    store_db: DataDb,
) -> None:
    """The platform's word on the origin decides. The same thread of each kind, recorded
    public, reads as its room; recorded private (a private thread, or a row written before the
    field was recorded) it is its own place, which the directory does not hold, as Discord's
    holds no thread: ``caller_of`` gives nothing and the tool reads nothing."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(pooled=True)
    main = async_sessionmaker(owner, expire_on_commit=False)
    answers: dict[tuple[str, bool], str] = {}
    try:
        ws, _, _, _ = await _thread_world(main, store, owner)
        rt = runtime(main, store, DemoPorts(now=lambda: NOW))
        for kind, (parent, thread) in THREADS.items():
            for public in (True, False):
                session = f"s-{kind}-{public}"
                async with asking(main, ws, "alice", parent, session, thread=thread,
                                  public_thread=public):  # fmt: skip
                    auth = ws.auth("alice", session)
                    assert (await caller_of(rt, auth) is None) is not public, (kind, public)
                    answers[kind, public] = await read_for_caller(rt, auth)
    finally:
        await owner.dispose()
        await store.dispose()
    for kind in THREADS:
        assert answers[kind, False] == NOTHING, kind
        assert answers[kind, True] != NOTHING, kind
    assert titles(answers["new thread", True]) == ["general 2026-12-05"]


async def test_the_demo_workspace_is_not_offered_without_a_data_store(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A feature that is on is usable or not offered: with no data store the demo chat is not
    offered, by its registered requirement, whatever its switch says, and the server has no
    tool to offer."""
    base = {
        "database": {"url": "postgresql+asyncpg://u:p@localhost/d"},
        "features": {"demo_workspace": "on"},
    }
    assert not deployment_on(Settings.model_validate(base), "demo_workspace", "discord")
    store = {"data_store": {"url": "postgresql+asyncpg://data:p@localhost/d"}}
    assert deployment_on(Settings.model_validate(base | store), "demo_workspace", "discord")
    bare = FastMCP("demo")
    register_demo_workspace_tools(
        bare,
        McpRuntime(
            session_factory=sessionmaker,
            client=AsyncAnthropic(api_key="test"),
            settings=SETTINGS,
            deployment_default=DeploymentDefault(),
        ),  # fmt: skip
    )
    assert await bare.get_tool("read_demo_records") is None


#: Each path the demo chat is not built for, the thread its origin names (None: the room), and
#: why a call from it reads nothing. A Discord room, DM or public thread, asked by a person, is
#: the one path built.
NOT_BUILT: dict[str, tuple[str, TurnStarter | None, str | None, str]] = {
    "slack": ("slack", "person", None, "the directory knows Discord rooms only"),
    "teams": ("teams", "person", None, "the directory knows Discord rooms only"),
    "web": ("web", "person", None, "the web app's conversations are in no chat room"),
    "cli": ("cli", "person", None, "a terminal session is in no chat room"),
    "mcp_client": ("", "person", None, "a coding client's call names no live chat turn"),
    "routines": ("discord", "routine", None, "a routine's turn is not a person asking"),
    "keys": ("discord", "key", None, "a turn a key started is not a person asking"),
    "unrecorded": ("discord", None, None, "an origin that does not say what started it"),
    "private_thread": (
        "discord",
        "person",
        "399",
        "a thread its origin does not record as public is its own place, which no room is",
    ),
}


@pytest.mark.parametrize("path", sorted(NOT_BUILT))
async def test_each_path_that_is_not_built_reads_nothing(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
    path: str,
) -> None:
    """The same person in the same room reads the room's day from a Discord turn they started,
    and nothing from a path that is not built. The audience is the real one, on a store that
    cannot be reached: a path that is not built never gets as far as the store. A thread that is
    not public gets as far as the directory, which holds no room for it, and no further."""
    platform, started_by, thread, why = NOT_BUILT[path]
    ws, store = await workspace(db_session), FakeStore()
    nowhere = create_async_engine(
        "postgresql+asyncpg://nobody@127.0.0.1:1/none", poolclass=NullPool
    )
    ports = (
        store.ports()
        if thread
        else replace(store.ports(), build_audience=DemoPorts().build_audience)
    )
    rt = runtime(sessionmaker, nowhere, ports)
    built = runtime(sessionmaker, data_engine, store.ports())
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-built"):
        assert "general" in await read_for_caller(built, ws.auth("bob", "s-built"))
    if not platform:
        assert await read_for_caller(rt, ws.auth("bob", None, platform="")) == NOTHING, why
        return
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-path", platform=platform,
                      started_by=started_by, thread=thread):  # fmt: skip
        assert await read_for_caller(rt, ws.auth("bob", "s-path", platform=platform)) == NOTHING, (
            why
        )
    if thread:
        assert store.asked[-1] == AskedFrom("discord", GUILD, GENERAL, thread, "1002", False)
    assert len(store.reads) == 1, "only the built path read"
    await nowhere.dispose()


async def test_an_origin_in_another_workspace_reads_nothing(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """A live turn of another workspace, by a person of that workspace, however the session
    came to name it, reads nothing here and builds nothing."""
    ws, store = await workspace(db_session), FakeStore()
    other = await workspace(db_session, guild="300")
    async with asking(sessionmaker, other, "alice", TEAM, "s-other") as theirs:

        async def elsewhere(runtime: McpRuntime, auth: AuthIdentity) -> TurnOriginRow | None:
            return theirs

        rt = runtime(sessionmaker, data_engine, replace(store.ports(), session_origin=elsewhere))
        assert await read_for_caller(rt, ws.auth("alice", "s-other")) == NOTHING
    assert store.asked == []


class _SeedAuth(Middleware):
    def __init__(self, auth: AuthIdentity) -> None:
        self._auth = auth

    async def on_call_tool(
        self,
        context: MiddlewareContext[mt.CallToolRequestParams],
        call_next: CallNext[mt.CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        assert context.fastmcp_context is not None
        await context.fastmcp_context.set_state("auth", self._auth, serializable=False)
        return await call_next(context)


async def test_the_model_cannot_name_who_asks_or_where(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """The tool takes only how many days to show: an argument that names a person, a room or a
    workspace is refused, and the read is the asker's own."""
    ws, store = await workspace(db_session), FakeStore()
    mcp = FastMCP("demo")
    register_demo_workspace_tools(mcp, runtime(sessionmaker, data_engine, store.ports()))
    tool = await mcp.get_tool("read_demo_records")
    assert tool is not None and set(tool.parameters["properties"]) == {"limit"}
    mcp.add_middleware(_SeedAuth(ws.auth("bob", "s-bob")))
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-bob"), Client(mcp) as client:
        plain = await client.call_tool("read_demo_records", {"limit": 5})
        assert titles(str(plain.data)) == ["general 2026-12-05"]
        for claim in ({"user_id": "1001"}, {"channel_id": TEAM}, {"tenant_id": str(uuid.uuid4())},
                      {"guild": "200", "person": "alice"}):  # fmt: skip
            with pytest.raises(ToolError):
                await client.call_tool("read_demo_records", {"limit": 5, **claim})
    assert {a.user_id for a in store.asked} == {"1002"}
