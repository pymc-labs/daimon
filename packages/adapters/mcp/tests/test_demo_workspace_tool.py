"""The demo chat's tools learn who asks and from where on the server, from the turn origin
their call's signed session names, and read, rename and undo through the data store.

Main's side is real (the tenant, accounts, turn origins and main's channel rules, in the test's
worker schema). The data side is the tools' ports, faked by `FakeStore`, except in two tests
that run every port for real against a store database: that main's rule binds the read on
the store's own connection, and that a rename and its undo are the caller's own. The read
decision itself is proven against the store in `packages/data/tests/test_demo_workspace.py`,
and the change and its undo in `packages/data/tests/test_demo_change.py`.
"""

from __future__ import annotations

import os
import re
import secrets
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from types import MappingProxyType

import anyio
import pytest
import pytest_asyncio
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.demo_ports import DemoPorts
from daimon.adapters.mcp.middleware.capability_gate import CapabilityGateMiddleware
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import receipted as receipted_module
from daimon.adapters.mcp.tools._channel_policy import ChannelReadPolicy
from daimon.adapters.mcp.tools._for_now import ToolFailedForNow
from daimon.adapters.mcp.tools.demo_workspace import (
    ATTEMPTS,
    MOVING,
    NO_MATCH,
    NOTHING,
    READ_TOOL,
    UNDO_TOOL,
    read_for_caller,
    register_demo_workspace_tools,
    rename_for_caller,
    undo_for_caller,
)
from daimon.adapters.mcp.tools.receipted import NOT_RECORDED
from daimon.core._models import PlatformPrincipal, Tenant
from daimon.core.access_policy import (
    AccessPolicyUnreadable,
    ChannelRule,
    TenantAccessPolicy,
)
from daimon.core.audience import AudienceContext, room_holder, scope
from daimon.core.changes import (
    ALREADY_UNDONE,
    CHANGED_MEANWHILE,
    NO_SUCH_CHANGE,
    NOT_FOUND,
    ChangeRequest,
    Receipt,
    ToolAct,
    UndoRequest,
)
from daimon.core.config import Settings
from daimon.core.directory import AskedFrom
from daimon.core.features.snapshot import deployment_on
from daimon.core.ids import (
    AccountId,
    IdentityRef,
    Platform,
    RecordId,
    TenantId,
    check_room,
    discord_room,
    person_identity,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.access_policy import PolicyBusyError, set_access_policy
from daimon.core.stores.account_identities import Link, link_account
from daimon.core.stores.domain import AccountRow, Role, TenantRow, TurnOriginRow, TurnStarter
from daimon.core.stores.turn_origins import bind_origin_session
from daimon.core.stores.workspace_file_revisions import NewRevision, add_revision
from daimon.core.turn_origin import turn_origin
from daimon.data.demo_edit import RENAME_DAY, TITLE_REFUSED, NewTitle, TitleState
from daimon.data.embed import Embedder
from daimon.data.read_tool import DemoRecord
from daimon.data.store import (
    CallReceipt,
    StaleRead,
    embed_pending,
    has_vector_search,
    reader_role,
    use_role_prefix,
)
from daimon.testing.data_template import build_template, drop_template
from daimon.testing.data_world import DataDb, make_world, stored_receipts
from daimon.testing.db import DatabasePreflight
from daimon.testing.embedder import MadeUpEmbedder
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.sources.chat_world import NOW, Publication, at, publish, run
from daimon.testing.sources.made_up_chat import MadeUpChat
from daimon.testing.world import WORLD
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools.base import ToolResult
from mcp import types as mt
from pydantic import BaseModel
from sqlalchemy import text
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
#: A day's title line: its title, then its number in brackets.
TITLE_LINE = re.compile(r"^(.+) \(day ([0-9a-f-]{36})\)$", re.MULTILINE)


#: A rename's reply: what changed, then that rename, its number in brackets for the tools.
RENAMED = re.compile(r"(.+) That rename: \(change ([0-9a-f-]{36})\)")
#: The undo's answers about a rename, as the person reads them.
NO_SUCH, ALREADY = (w.format(noun="rename") for w in (NO_SUCH_CHANGE, ALREADY_UNDONE))


def titles(answer: str) -> list[str]:
    return sorted(m[1] for m in TITLE_LINE.finditer(answer))


def days_by_title(answer: str) -> dict[str, str]:
    """Each day's number in a read's answer, by its title."""
    return {m[1]: m[2] for m in TITLE_LINE.finditer(answer)}


def shown(channel: str) -> str:
    """How a read shows the fake store's day of ``channel``."""
    day = DAYS[channel]
    return f"{day.title} (day {day.id})\n{day.text}".rstrip()


@dataclass
class FakeStore:
    """The data side: the directory's answer for each asker, main's policy as the store reads
    it in the read's transaction, how many reads go stale before one is not, and the outcome
    of each receipt written after a call that ended without one."""

    policy: TenantAccessPolicy = field(default_factory=TenantAccessPolicy)
    stale: int = 0
    asked: list[AskedFrom] = field(default_factory=list[AskedFrom])
    policy_reads: int = 0
    reads: list[AudienceContext] = field(default_factory=list[AudienceContext])
    settled: list[str] = field(default_factory=list[str])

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
        if channels is None or asked.platform != "discord":
            return None
        return AudienceContext(
            tenant_id=tenant_id,
            asker=person_identity("discord", asked.guild, asked.user_id),
            place=discord_room(asked.guild, asked.channel_id, asked.thread_id),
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
        audience: AudienceContext,
        *,
        receipt: CallReceipt,
        limit: int = 20,
        query: str | None = None,
        embedder: Embedder | None = None,
    ) -> list[DemoRecord]:
        """As the store's read entry: main's rule read on the read's own connection, then the
        days of the rooms left, those whose text holds the query's words when there is one,
        with the call's receipt taken as committed."""
        self.reads.append(audience)
        if self.stale:
            self.stale -= 1
            raise StaleRead("the directory moved")
        if audience.room_rule is not None:
            async with engine.connect() as conn:
                rule = await audience.room_rule(conn, audience.use_time())
            audience = audience.narrowed(rule)
        channels = [check_room(h.removeprefix("r:")).rsplit(":", 1)[1] for h in audience.held]
        days = sorted((DAYS[c] for c in channels if c in DAYS), key=lambda d: d.title)
        words = (query or "").split()
        receipt.written = True
        return [d for d in days if all(w in d.text for w in words)][:limit]

    async def settle_receipt(self, engine: AsyncEngine, call: CallReceipt) -> None:
        self.settled.append(call.outcome)
        call.written = True

    def ports(self) -> DemoPorts:
        return DemoPorts(
            build_audience=self.build_audience,
            room_policy=self.room_policy,
            read_records=self.read_records,
            settle_receipt=self.settle_receipt,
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
    sessionmaker: async_sessionmaker[AsyncSession],
    engine: AsyncEngine,
    ports: DemoPorts,
    embedder: Embedder | None = None,
) -> McpRuntime:
    return McpRuntime(
        session_factory=sessionmaker,
        client=AsyncAnthropic(api_key="test"),
        settings=SETTINGS,
        deployment_default=DeploymentDefault(),
        data_engine=engine,
        data_embedder=embedder,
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
            chat_session_id=session, token_jti=uuid.uuid4(),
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
) -> AsyncIterator[TurnOriginRow]:
    """A live turn of ``name`` in ``place`` as a chat adapter records it: started by a person
    unless ``started_by`` says otherwise (None: an origin that records no starter)."""
    async with turn_origin(
        sessionmaker, tenant_id=ws.tenant.id, account_id=ws.members[name].id, platform=platform,
        parent_channel_id=place, thread_id=thread or place, responder_ma_agent_id=AGENT,
        responder_name="daimon", role=Role.USER, chat_session_id=session, sender_foreign=False,
        shared_channel=False, started_by=started_by,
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
    assert answers["bob-None"] == shown(GENERAL)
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
    for stale, answer in ((ATTEMPTS - 1, shown(GENERAL)), (ATTEMPTS, MOVING)):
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
        ws = await _stored_world(main, store, owner)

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


async def test_the_tool_searches_for_its_caller(store_db: DataDb) -> None:
    """Everything real, with the made-up embedder. The words to look for are the only thing
    the caller adds: who asks and from where still come from the turn origin. alice, in her
    DM, is shown the day whose words match first, then the rest she may read by meaning; bob,
    in general, never gets alice's DM or team's day, whatever he looks for."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(pooled=True)
    main = async_sessionmaker(owner, expire_on_commit=False)
    try:
        ws = await _stored_world(main, store, owner)
        async with store.connect() as conn:
            by_meaning = await has_vector_search(conn)
        async with asking(main, ws, "alice", ALICES_DM, "s-alice-numbers"):
            plain = runtime(main, store, DemoPorts(now=lambda: NOW))
            numbers = days_by_title(
                await read_for_caller(plain, ws.auth("alice", "s-alice-numbers"), 20)
            )
        answers: dict[str, str] = {}
        for name, place in (("alice", ALICES_DM), ("bob", GENERAL)):
            for query in ("in team", "alice-dm", "nothing says this"):
                for embedder in (None, MadeUpEmbedder()):
                    rt = runtime(main, store, DemoPorts(now=lambda: NOW), embedder)
                    session = f"s-{name}-{query}-{embedder is None}"
                    async with asking(main, ws, name, place, session):
                        answer = await read_for_caller(rt, ws.auth(name, session), 5, query)
                    answers[f"{name} {query} {'by meaning' if embedder else 'by words'}"] = answer
    finally:
        await owner.dispose()
        await store.dispose()
    team = f"team 2026-12-05 (day {numbers['team 2026-12-05']})\n10:00 alice: in team"
    assert answers["alice in team by words"] == team
    assert answers["alice nothing says this by words"] == NO_MATCH
    for query in ("in team", "alice-dm", "nothing says this"):
        assert answers[f"bob {query} by words"] == NO_MATCH
    if not by_meaning:  # where the database cannot search by meaning, the embedder adds nothing
        words = {k: v for k, v in answers.items() if k.endswith("by words")}
        assert words == {
            k[: -len("by meaning")] + "by words": v
            for k, v in answers.items()
            if k.endswith("by meaning")
        }
        return
    assert answers["alice in team by meaning"].startswith(team + "\n\n")
    assert titles(answers["alice in team by meaning"]) == [
        "alice-dm 2026-12-05",
        "general 2026-12-05",
        "team 2026-12-05",
    ]
    for query in ("in team", "alice-dm", "nothing says this"):
        assert titles(answers[f"bob {query} by meaning"]) == ["general 2026-12-05"]


@dataclass(frozen=True)
class Ask:
    """How a call is made: who asks, in which room, on which platform (none: a coding
    client's call, which names no live turn), with which tool, the words looked for, the title
    a rename gives, and what of the store breaks (``BROKEN``), if anything."""

    name: str
    place: str
    platform: str = "discord"
    tool: str = READ_TOOL
    query: str | None = None
    title: str = "Plan"
    broken: str | None = None


@dataclass(frozen=True)
class Left:
    """The one receipt a call leaves: its outcome, how many items it names, and whether it
    names the room asked from."""

    outcome: str
    items: int = 0
    room: bool = False


RENAME = RENAME_DAY.name
#: Each way a call of a tool ends, and its one receipt (None: the capability gate refused it
#: before its body, so it leaves none). A rename names team's day; an undo undoes that rename.
CALLS: dict[str, tuple[Ask, Left | None]] = {
    "a read in alice's dm": (Ask("alice", ALICES_DM), Left("released", 3, room=True)),
    "a search that matches nothing": (
        Ask("bob", GENERAL, query="nothing says this"),
        Left("nothing", room=True),
    ),
    "every attempt stale": (Ask("alice", ALICES_DM, broken="stale"), Left("stale", room=True)),
    "a call from slack": (Ask("bob", GENERAL, platform="slack"), Left("refused")),
    "a room the directory does not know": (Ask("bob", "299"), Left("refused")),
    "the audience fails to build": (Ask("alice", ALICES_DM, broken="directory"), Left("failed")),
    "a call from a coding client": (Ask("bob", GENERAL, platform=""), Left("refused")),
    "a rename": (Ask("alice", ALICES_DM, tool=RENAME), Left("released", 1, room=True)),
    "an undo": (Ask("alice", ALICES_DM, tool=UNDO_TOOL), Left("released", 1, room=True)),
    "a rename to a title it refuses": (
        Ask("alice", ALICES_DM, tool=RENAME, title="\u202e"),
        Left("refused", room=True),
    ),
    "a rename whose day changed meanwhile": (
        Ask("alice", ALICES_DM, tool=RENAME, broken="changed"),
        Left("stale", room=True),
    ),
    "demo chat off": (Ask("alice", ALICES_DM), None),
}


async def _directory_down(
    engine: AsyncEngine,
    tenant_id: TenantId,
    asked: AskedFrom,
    *,
    now: datetime,
    clock: Callable[[], float] = time.monotonic,
) -> AudienceContext | None:
    raise ConnectionError("the directory cannot be reached")


async def _always_stale(
    engine: AsyncEngine,
    audience: AudienceContext,
    *,
    receipt: CallReceipt,
    limit: int = 20,
    query: str | None = None,
    embedder: Embedder | None = None,
) -> list[DemoRecord]:
    raise StaleRead("the directory moved")


async def _changed_meanwhile(
    engine: AsyncEngine, request: ChangeRequest[TitleState, NewTitle]
) -> Receipt:
    return Receipt("failed", CHANGED_MEANWHILE)


#: What of the store breaks for a call (``Ask.broken``).
BROKEN: dict[str, Callable[[DemoPorts], DemoPorts]] = {
    "stale": lambda ports: replace(ports, read_records=_always_stale),
    "directory": lambda ports: replace(ports, build_audience=_directory_down),
    "changed": lambda ports: replace(ports, run_change=_changed_meanwhile),
}


async def _call(rt: McpRuntime, auth: AuthIdentity, ask: Ask) -> str:
    """``ask``'s one call of its tool. A rename first reads which number team's day has, and an
    undo first renames it; each of those calls leaves its own receipt."""
    if ask.tool == READ_TOOL:
        return await read_for_caller(rt, auth, query=ask.query)
    team = days_by_title(await read_for_caller(rt, auth, 20))["team 2026-12-05"]
    if ask.tool == RENAME:
        return await rename_for_caller(rt, auth, team, ask.title)
    renamed = RENAMED.fullmatch(await rename_for_caller(rt, auth, team, ask.title))
    assert renamed, "the rename an undo undoes"
    return await undo_for_caller(rt, auth, renamed[2])


@pytest.mark.parametrize("case", list(CALLS))
async def test_each_call_leaves_one_receipt_of_who_asked_and_from_where(
    store_db: DataDb, case: str
) -> None:
    """Everything real. Each call that reaches a tool leaves exactly one receipt, with the
    call's token and who asked and the turn they asked in, once the turn is verified as this
    workspace's: a read that shows something, one that shows nothing, and one that went stale
    on every attempt also name the room, and so do a rename, its undo (each naming the day it
    changed, by its access expression), a rename refused for its title and one whose day
    changed meanwhile. A call refused on its way to an audience (from Slack, from a room the
    directory does not know) or one whose audience fails to build names no room; a call with
    no live turn names no one. A call the capability gate refuses (Demo chat is Off by
    default) never reaches the tool and leaves none."""
    ask, left = CALLS[case]
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(pooled=True)
    main = async_sessionmaker(owner, expire_on_commit=False)
    real = DemoPorts(now=lambda: NOW)
    try:
        ws = await _stored_world(main, store, owner)
        rt = runtime(main, store, BROKEN[ask.broken](real) if ask.broken else real)
        auth = ws.auth(ask.name, "s-ask" if ask.platform else None, platform=ask.platform)
        async with AsyncExitStack() as turn:
            origin = None
            if ask.platform:
                origin = await turn.enter_async_context(
                    asking(main, ws, ask.name, ask.place, "s-ask", platform=ask.platform)
                )
            if left is None:
                mcp = FastMCP("demo")
                register_demo_workspace_tools(mcp, rt)
                mcp.add_middleware(_SeedAuth(auth))
                mcp.add_middleware(CapabilityGateMiddleware(rt))
                async with Client(mcp) as client:
                    with pytest.raises(ToolError):
                        await client.call_tool(READ_TOOL, {})
            elif left.outcome == "failed":
                with pytest.raises(ConnectionError):
                    await _call(rt, auth, ask)
            else:
                await _call(rt, auth, ask)
        receipts = await stored_receipts(owner, TenantId(ws.tenant.id))
        team = await _team_day(store, ws)
    finally:
        await owner.dispose()
        await store.dispose()
    if left is None:
        assert receipts == []
        return
    [receipt] = [r for r in receipts if r.tool == ask.tool]
    assert (receipt.outcome, receipt.token_id) == (left.outcome, auth.token_jti)
    who = (ws.members[ask.name].id, origin.id) if origin else (None, None)
    where = WORLD.room(ask.place) if left.room else None
    assert (receipt.account_id, receipt.turn_origin_id, receipt.place) == (*who, where)
    assert receipt.attempts == (ATTEMPTS if ask.broken == "stale" else 1)
    assert len(receipt.items) == left.items
    if ask.tool != READ_TOOL and receipt.items:
        [item] = receipt.items
        assert (item.ref, item.why, item.expr_id) == (str(team.id), "expression", team.acl)
        assert receipt.file_revision is None, "no workspace file was applied"
        assert receipt.content_epoch is not None and receipt.directory_generation is not None


class _Day(BaseModel):
    """A stored day as the store holds it: its id, access expression and person's title, and
    how many changes the journal holds for it."""

    id: RecordId
    acl: int
    title_override: str | None
    changes: int


async def _team_day(store: AsyncEngine, ws: Workspace) -> _Day:
    """team's day, read by the store's login in the workspace."""
    async with store.connect() as conn:
        await scope(conn, TenantId(ws.tenant.id))
        found = await conn.execute(
            text(
                "SELECT r.id, r.acl, r.title_override, (SELECT count(*) "
                "FROM public.change_journal j WHERE j.target = r.id::text) AS changes "
                "FROM data.records r WHERE r.title = 'team 2026-12-05'"
            )
        )
        return _Day.model_validate(found.one(), from_attributes=True)


#: How a test makes the receipt of a call that would release something fail, in its own
#: database: half way, after the receipt and before its items; or at the commit.
FAIL_THE_RECEIPT = {
    "half way": "CREATE TRIGGER fail_receipt BEFORE INSERT ON data.read_receipt_items "
    "FOR EACH ROW EXECUTE FUNCTION public.fail_receipt()",
    "at the commit": "CREATE CONSTRAINT TRIGGER fail_receipt AFTER INSERT ON data.read_receipts "
    "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.outcome = 'released') "
    "EXECUTE FUNCTION public.fail_receipt()",
}


@pytest.mark.parametrize("tool", [READ_TOOL, RENAME, UNDO_TOOL])
@pytest.mark.parametrize("where", list(FAIL_THE_RECEIPT))
async def test_a_call_whose_receipt_cannot_be_written_releases_and_changes_nothing(
    store_db: DataDb, where: str, tool: str
) -> None:
    """A read's receipt, a rename's or an undo's fails half way, or its commit fails: the call
    rolls back, the agent is told that nothing could be recorded or shared, and the call's one
    receipt says ``failed``, with no item. team's day keeps the title it had before the call,
    and the journal holds no new change of it. The undo undoes a rename made before."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(pooled=True)
    main = async_sessionmaker(owner, expire_on_commit=False)
    try:
        ws = await _stored_world(main, store, owner)
        rt = runtime(main, store, DemoPorts(now=lambda: NOW))
        auth = ws.auth("alice", "s-fail")
        async with asking(main, ws, "alice", ALICES_DM, "s-fail"):
            day = str((await _team_day(store, ws)).id)
            renamed = None
            if tool == UNDO_TOOL:
                renamed = RENAMED.fullmatch(await rename_for_caller(rt, auth, day, "Plan"))
                assert renamed, "the rename the undo undoes"
            before = await _team_day(store, ws)
            async with owner.begin() as conn:
                await conn.execute(
                    text(
                        "CREATE FUNCTION public.fail_receipt() RETURNS trigger LANGUAGE plpgsql "
                        "AS $f$ BEGIN RAISE EXCEPTION 'this test fails the receipt'; END $f$"
                    )
                )
                await conn.execute(text(FAIL_THE_RECEIPT[where]))
            try:
                if renamed is not None:
                    answer = await undo_for_caller(rt, auth, renamed[2])
                elif tool == RENAME:
                    answer = await rename_for_caller(rt, auth, day, "Plan")
                else:
                    answer = await read_for_caller(rt, auth)
            finally:
                async with owner.begin() as conn:
                    await conn.execute(text("DROP FUNCTION public.fail_receipt() CASCADE"))
        receipts = await stored_receipts(owner, TenantId(ws.tenant.id))
        after = await _team_day(store, ws)
    finally:
        await owner.dispose()
        await store.dispose()
    assert answer == NOT_RECORDED
    assert [(r.outcome, r.items) for r in receipts if r.tool == tool] == [("failed", [])]
    assert after == before


@asynccontextmanager
async def receipts_fail(owner: AsyncEngine) -> AsyncIterator[None]:
    """Every receipt written meanwhile fails, in the test's own database."""
    async with owner.begin() as conn:
        await conn.execute(
            text(
                "CREATE FUNCTION public.fail_receipt() RETURNS trigger LANGUAGE plpgsql "
                "AS $f$ BEGIN RAISE EXCEPTION 'this test fails the receipt'; END $f$"
            )
        )
        await conn.execute(
            text(
                "CREATE TRIGGER fail_receipt BEFORE INSERT ON data.read_receipts "
                "FOR EACH ROW EXECUTE FUNCTION public.fail_receipt()"
            )
        )
    try:
        yield
    finally:
        async with owner.begin() as conn:
            await conn.execute(text("DROP FUNCTION public.fail_receipt() CASCADE"))


@asynccontextmanager
async def receipts_wait(owner: AsyncEngine) -> AsyncIterator[None]:
    """Every receipt written meanwhile waits on a lock main's login holds until the end."""
    async with owner.connect() as holder:
        await holder.execute(text("LOCK TABLE data.read_receipts IN EXCLUSIVE MODE"))
        yield
        await holder.rollback()


#: How a test keeps the receipt of a call that ended without one from being written.
UNSETTLED = {"fails": receipts_fail, "times out": receipts_wait}


@pytest.mark.parametrize("how", list(UNSETTLED))
async def test_a_refusal_whose_receipt_cannot_be_written_is_not_recorded(
    store_db: DataDb, how: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A call refused before it reads (a coding client's, which names no live turn) is
    recorded after its body. When that receipt fails, or is not written in time, the agent
    is told that nothing could be recorded or shared, not the refusal's answer, and no
    receipt is kept. The time allowed is cut short so the test never waits it out."""
    monkeypatch.setattr(receipted_module, "SETTLE_SECONDS", 0.2)
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(pooled=True)
    main = async_sessionmaker(owner, expire_on_commit=False)
    try:
        ws = await _stored_world(main, store, owner)
        rt = runtime(main, store, DemoPorts(now=lambda: NOW))
        async with UNSETTLED[how](owner):
            answer = await read_for_caller(rt, ws.auth("bob", None, platform=""))
        receipts = await stored_receipts(owner, TenantId(ws.tenant.id))
    finally:
        await owner.dispose()
        await store.dispose()
    assert (answer, receipts) == (NOT_RECORDED, [])


#: Where a cancelled call is held: a read before or after its receipt commits, or a rename
#: inside its transaction, after its decision and before its write.
HOLDS = ["a read before its receipt", "a read after its receipt", "a rename in its transaction"]


@pytest.mark.parametrize("where", HOLDS)
async def test_a_cancelled_call_leaves_one_receipt_and_releases_nothing(
    store_db: DataDb, where: str
) -> None:
    """A call held on an event the test holds, then cancelled as the server cancels a call: its
    task group's scope, which cancels every later wait in the call too. Before its receipt
    commits, the call leaves one ``failed`` receipt and releases nothing; a rename also changes
    nothing and journals nothing. After, a read's ``released`` receipt stands, with no second
    one."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(pooled=True)
    main = async_sessionmaker(owner, expire_on_commit=False)
    real = DemoPorts(now=lambda: NOW)
    reached, hold = anyio.Event(), anyio.Event()

    async def wait() -> None:
        reached.set()
        await hold.wait()

    async def held(
        engine: AsyncEngine,
        audience: AudienceContext,
        *,
        receipt: CallReceipt,
        limit: int = 20,
        query: str | None = None,
        embedder: Embedder | None = None,
    ) -> list[DemoRecord]:
        records: list[DemoRecord] = []
        if where == "a read after its receipt":
            records = await real.read_records(engine, audience, receipt=receipt)
        await wait()
        return records

    async def held_rename(
        engine: AsyncEngine, request: ChangeRequest[TitleState, NewTitle]
    ) -> Receipt:
        return await real.run_change(engine, replace(request, act=_Meanwhile(request.act, wait)))

    try:
        ws = await _stored_world(main, store, owner)
        before = await _team_day(store, ws)
        auth = ws.auth("alice", "s-cut")
        async with (
            asking(main, ws, "alice", ALICES_DM, "s-cut"),
            anyio.create_task_group() as calls,
        ):
            if where == "a rename in its transaction":
                rt = runtime(main, store, replace(real, run_change=held_rename))
                calls.start_soon(rename_for_caller, rt, auth, str(before.id), "Plan")
            else:
                rt = runtime(main, store, replace(real, read_records=held))
                calls.start_soon(read_for_caller, rt, auth)
            await reached.wait()
            calls.cancel_scope.cancel()
        receipts = await stored_receipts(owner, TenantId(ws.tenant.id))
        after = await _team_day(store, ws)
    finally:
        await owner.dispose()
        await store.dispose()
    [receipt] = receipts
    if where == "a read after its receipt":
        assert (receipt.outcome, len(receipt.items)) == ("released", 3)
    else:
        assert (receipt.outcome, receipt.items) == ("failed", [])
    assert after == before


async def _stored_world(
    main: async_sessionmaker[AsyncSession],
    store: AsyncEngine,
    owner: AsyncEngine,
    dms: Mapping[str, str] = MappingProxyType({"alice": ALICES_DM}),
) -> Workspace:
    """The test world's server as main records it, with alice's and bob's accounts, and the
    store's directory and one stored day each of team, general and each direct chat of
    ``dms`` (by its owner's name; alice's alone by default). The module's tests share one
    database: the server is taken from a world an earlier test made."""
    world = await make_world(store, owner=owner)
    await world.as_owner(
        "UPDATE tenants SET external_id = 'earlier-' || CAST(id AS text) "
        "WHERE external_id = :g AND id <> :t",
        {"g": WORLD.guild, "t": world.tenant_id},
    )
    await world.as_owner(
        "UPDATE tenants SET external_id = :g WHERE id = :t",
        {"g": WORLD.guild, "t": world.tenant_id},
    )
    members: dict[str, AccountRow] = {}
    async with main.begin() as session:
        tenant = TenantRow.model_validate(await session.get(Tenant, world.tenant_id))
        for name in ("alice", "bob"):
            members[name] = await make_account(session, tenant=tenant)
            session.add(
                PlatformPrincipal(
                    tenant_id=tenant.id,
                    platform="discord",
                    external_id=WORLD.people[name].discord_id,
                    account_id=members[name].id,
                )  # fmt: skip
            )
    chat = MadeUpChat()
    direct = {WORLD.room(channel): name for name, channel in dms.items()}
    for key, name in direct.items():
        chat.add_room(key, f"{name}-dm", kind="dm")
    for key in (*direct, WORLD.team, WORLD.general):
        chat.say(key, at(5), "alice", f"in {chat.room(key).name}")
    await publish(world, chat, Publication(readers={key: (name,) for key, name in direct.items()}))
    await run(world, chat)
    await embed_pending(store, MadeUpEmbedder(), world.tenant_id, limit=10)
    return Workspace(tenant, members)


async def test_the_undo_tool_takes_the_number_the_renames_reply_gave_and_only_its_maker_may(
    store_db: DataDb,
) -> None:
    """Everything real, through the server's own tools; no model runs here. alice, asking from
    her DM, renames team's day: the reply says what changed and names that rename, with its
    number for the tools. The test takes that number from the reply's text and passes it to
    the undo tool, as the agent's next call would when she says "undo that"; the same rename
    retried in between changes nothing and gives no number, so the undo still reaches the
    first. bob, asking in general, can rename neither her DM's day nor undo her rename: each
    gets the answer for one not found. A call that names no live turn changes nothing."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine()
    main = async_sessionmaker(owner, expire_on_commit=False)
    try:
        ws = await _stored_world(main, store, owner)
        rt = runtime(main, store, DemoPorts(now=lambda: NOW))
        mcp = FastMCP("demo")
        register_demo_workspace_tools(mcp, rt)
        mcp.add_middleware(_SeedAuth(ws.auth("alice", "s-alice")))
        async with (
            asking(main, ws, "alice", ALICES_DM, "s-alice"),
            asking(main, ws, "bob", GENERAL, "s-bob"),
            Client(mcp) as alice,
        ):
            bob = ws.auth("bob", "s-bob")

            async def said(tool: str, arguments: dict[str, int | str]) -> str:
                return str((await alice.call_tool(tool, arguments)).data)

            days = days_by_title(await said("read_demo_records", {"limit": 20}))
            team, dm = days["team 2026-12-05"], days["alice-dm 2026-12-05"]
            assert await rename_for_caller(rt, bob, dm, "Mine") == NOT_FOUND
            assert await said("rename_demo_record", {"day": team, "title": "\u202e"}) == (
                TITLE_REFUSED
            )
            reply = await said("rename_demo_record", {"day": team, "title": "  Plan "})
            done = 'Renamed "team 2026-12-05" to "Plan". I can undo this if you ask.'
            change = RENAMED.fullmatch(reply)
            assert change and change[1] == done, reply
            assert "Plan" in titles(await said("read_demo_records", {"limit": 20}))
            again = await said("rename_demo_record", {"day": team, "title": "Plan"})
            assert again == 'That day is already called "Plan". Nothing changed.'
            assert await undo_for_caller(rt, bob, change[2]) == NO_SUCH
            nobody = ws.auth("alice", "no-such-session")
            assert await rename_for_caller(rt, nobody, team, "x") == NOTHING
            assert await undo_for_caller(rt, nobody, change[2]) == NOTHING
            undone = await said("undo_change", {"change": change[2]})
            assert undone == 'Put the title back to "team 2026-12-05".'
            assert await said("undo_change", {"change": change[2]}) == ALREADY
            assert await said("undo_change", {"change": "nope"}) == NO_SUCH
            assert "team 2026-12-05" in titles(await said("read_demo_records", {"limit": 20}))
    finally:
        await owner.dispose()
        await store.dispose()


class _Meanwhile:
    """A rename's act that runs ``meanwhile`` just before it writes, after the decision taken
    under its locks."""

    def __init__(
        self, act: ToolAct[TitleState, NewTitle], meanwhile: Callable[[], Awaitable[None]]
    ) -> None:
        self._act, self._meanwhile = act, meanwhile

    @property
    def state_model(self) -> type[TitleState]:
        return self._act.state_model

    @property
    def noun(self) -> str:
        return self._act.noun

    async def readable(self, conn: AsyncConnection, tenant_id: TenantId, target: RecordId) -> bool:
        return await self._act.readable(conn, tenant_id, target)

    async def capture(
        self, conn: AsyncConnection, tenant_id: TenantId, target: RecordId
    ) -> TitleState | None:
        return await self._act.capture(conn, tenant_id, target)

    async def apply(
        self,
        conn: AsyncConnection,
        tenant_id: TenantId,
        target: RecordId,
        intent: NewTitle,
        before: TitleState,
    ) -> TitleState:
        await self._meanwhile()
        return await self._act.apply(conn, tenant_id, target, intent, before)

    async def restore(
        self,
        conn: AsyncConnection,
        tenant_id: TenantId,
        target: RecordId,
        before: TitleState,
        after: TitleState,
    ) -> TitleState:
        await self._meanwhile()
        return await self._act.restore(conn, tenant_id, target, before, after)

    def unchanged(self, before: TitleState, intent: NewTitle) -> str | None:
        return self._act.unchanged(before, intent)

    def words(self, before: TitleState, after: TitleState, *, undone: bool) -> str:
        return self._act.words(before, after, undone=undone)


@pytest.mark.parametrize("op", ["rename", "undo"])
async def test_main_cannot_limit_a_room_while_a_rename_or_its_undo_holds_its_rule(
    store_db: DataDb, op: str
) -> None:
    """Everything real. alice, asking from her DM, renames team's day, or undoes that rename.
    Just before the write, main's own login, on another connection, tries to limit team's
    readers to conversations inside it. The change holds main's per-room rule through its
    commit, so main's save finds the rule busy and the change commits under the rule it was
    decided by; the limit lands after it, and alice's next read no longer shows team's day."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine()
    main = async_sessionmaker(owner, expire_on_commit=False)
    team = WORLD.team.rsplit(":", 1)[1]
    limited = TenantAccessPolicy(channel_rules={team: ChannelRule(readers="inside")})
    saves: list[str] = []
    try:
        ws = await _stored_world(main, store, owner)

        async def limit() -> None:
            try:
                async with main.begin() as other:
                    await set_access_policy(other, tenant_id=ws.tenant.id, policy=limited)
            except PolicyBusyError:
                saves.append("busy")
            else:
                saves.append("limited")

        real = DemoPorts(now=lambda: NOW)

        async def rename_meanwhile(
            engine: AsyncEngine, request: ChangeRequest[TitleState, NewTitle]
        ) -> Receipt:
            return await real.run_change(
                engine, replace(request, act=_Meanwhile(request.act, limit))
            )

        async def undo_meanwhile(
            engine: AsyncEngine, request: UndoRequest[TitleState, NewTitle]
        ) -> Receipt:
            return await real.undo_change(
                engine, replace(request, act=_Meanwhile(request.act, limit))
            )

        plain = runtime(main, store, real)
        rt = runtime(main, store, replace(real, run_change=rename_meanwhile))
        if op == "undo":
            rt = runtime(main, store, replace(real, undo_change=undo_meanwhile))
        async with asking(main, ws, "alice", ALICES_DM, "s-alice"):
            alice = ws.auth("alice", "s-alice")
            day = days_by_title(await read_for_caller(plain, alice, 20))["team 2026-12-05"]
            if op == "rename":
                got = await rename_for_caller(rt, alice, day, "Plan")
                done = 'Renamed "team 2026-12-05" to "Plan".'
            else:
                change = RENAMED.fullmatch(await rename_for_caller(plain, alice, day, "Plan"))
                assert change
                got = await undo_for_caller(rt, alice, change[2])
                done = 'Put the title back to "team 2026-12-05".'
            assert got.startswith(done), got
            assert saves == ["busy"], "main's save committed under the change"
            await limit()
            assert saves == ["busy", "limited"]
            assert titles(await read_for_caller(plain, alice, 20)) == [
                "alice-dm 2026-12-05",
                "general 2026-12-05",
            ]
    finally:
        await owner.dispose()
        await store.dispose()


async def test_a_change_that_keeps_meeting_stale_reads_answers_as_a_missing_one(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """When the attempts run out, a rename answers as for a day that is not there and an undo
    as for a change that is not there; only a read says the demo chat was changing. Each
    attempt builds the caller anew."""
    ws, store = await workspace(db_session), FakeStore(stale=ATTEMPTS)

    async def stale_rename(
        engine: AsyncEngine, request: ChangeRequest[TitleState, NewTitle]
    ) -> Receipt:
        raise StaleRead("the directory moved")

    async def stale_undo(
        engine: AsyncEngine, request: UndoRequest[TitleState, NewTitle]
    ) -> Receipt:
        raise StaleRead("the directory moved")

    ports = replace(store.ports(), run_change=stale_rename, undo_change=stale_undo)
    rt = runtime(sessionmaker, data_engine, ports)
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-bob"):
        auth = ws.auth("bob", "s-bob")
        renamed = await rename_for_caller(rt, auth, str(uuid.uuid4()), "Mine")
        undone = await undo_for_caller(rt, auth, str(uuid.uuid4()))
        read = await read_for_caller(rt, auth)
    assert (renamed, undone, read) == (NOT_FOUND, NO_SUCH, MOVING)
    assert len(store.asked) == 3 * ATTEMPTS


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
    for name in ("read_demo_records", "rename_demo_record", "undo_change"):
        assert await bare.get_tool(name) is None, name


async def linked_and_grouped(
    sessionmaker: async_sessionmaker[AsyncSession], ws: Workspace, name: str
) -> None:
    """``name`` linked to an account at an outside tool, and in the finance group of the
    workspace file's head, as main records them."""
    tenant_id, account_id = TenantId(ws.tenant.id), AccountId(ws.members[name].id)
    async with sessionmaker.begin() as db:
        made = await link_account(
            db, tenant_id, account_id, IdentityRef.parse(f"notes::u-{name}"), came_from="test"
        )
        assert isinstance(made, Link)
        written = await add_revision(
            db,
            NewRevision(
                tenant_id=tenant_id, revision=1, parent=None, body={},
                groups={"finance": [account_id]}, readers={}, people={}, digest="d",
                applied_by="test",
            ),
        )  # fmt: skip
        assert written


#: Each path the demo chat is not built for, and why a call from it reads nothing. A Discord
#: room or DM, asked by a person, is the one path built.
NOT_BUILT: dict[str, tuple[str, TurnStarter | None, str]] = {
    "slack": ("slack", "person", "the directory knows Discord rooms only"),
    "teams": ("teams", "person", "the directory knows Discord rooms only"),
    "web": ("web", "person", "the web app's conversations are in no chat room"),
    "cli": ("cli", "person", "a terminal session is in no chat room"),
    "mcp_client": ("", "person", "a coding client's call names no live chat turn"),
    "routines": ("discord", "routine", "a routine's turn is not a person asking"),
    "keys": ("discord", "key", "a turn a key started is not a person asking"),
    "unrecorded": ("discord", None, "an origin that does not say what started it"),
}


@pytest.mark.parametrize("path", sorted(NOT_BUILT))
async def test_each_path_that_is_not_built_reads_nothing(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
    path: str,
) -> None:
    """The same person in the same room reads the room's day from a Discord turn they started,
    and reads, renames and undoes nothing from a path that is not built, though they are linked
    to an outside account and in a group of the workspace's file. The audience is the real one,
    on a store that cannot be reached: a path that is not built never gets as far as the
    store, and each call's receipt says ``refused``."""
    platform, started_by, why = NOT_BUILT[path]
    ws, store = await workspace(db_session), FakeStore()
    await linked_and_grouped(sessionmaker, ws, "bob")
    nowhere = create_async_engine(
        "postgresql+asyncpg://nobody@127.0.0.1:1/none", poolclass=NullPool
    )
    ports = replace(store.ports(), build_audience=DemoPorts().build_audience)
    rt = runtime(sessionmaker, nowhere, ports)
    built = runtime(sessionmaker, data_engine, store.ports())
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-built"):
        assert "general" in await read_for_caller(built, ws.auth("bob", "s-built"))

    async def each_tool(auth: AuthIdentity) -> list[str]:
        number = str(uuid.uuid4())
        return [
            await read_for_caller(rt, auth),
            await rename_for_caller(rt, auth, number, "Mine"),
            await undo_for_caller(rt, auth, number),
        ]

    async with AsyncExitStack() as turn:
        if platform:
            await turn.enter_async_context(
                asking(sessionmaker, ws, "bob", GENERAL, "s-path", platform=platform,
                       started_by=started_by)
            )  # fmt: skip
        auth = ws.auth("bob", "s-path" if platform else None, platform=platform)
        assert await each_tool(auth) == [NOTHING] * 3, why
    assert len(store.reads) == 1, "only the built path read"
    assert store.settled == ["refused"] * 3, why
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
    """The read takes only how many days to show and the words to look for, the rename only the
    day and its title, the undo only the change's number: an argument that names a person, a
    room, a workspace or a change's maker is refused, and each call is the asker's own."""
    ws, store = await workspace(db_session), FakeStore()
    mcp = FastMCP("demo")
    register_demo_workspace_tools(mcp, runtime(sessionmaker, data_engine, store.ports()))
    takes = {
        "read_demo_records": {"limit": 5, "query": "team"},
        "rename_demo_record": {"day": str(uuid.uuid4()), "title": "Mine"},
        "undo_change": {"change": str(uuid.uuid4())},
    }
    for name, arguments in takes.items():
        tool = await mcp.get_tool(name)
        assert tool is not None and set(tool.parameters["properties"]) == set(arguments), name
    mcp.add_middleware(_SeedAuth(ws.auth("bob", "s-bob")))
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-bob"), Client(mcp) as client:
        plain = await client.call_tool("read_demo_records", {"limit": 5})
        assert titles(str(plain.data)) == ["general 2026-12-05"]
        searched = await client.call_tool("read_demo_records", {"query": "in team"})
        assert searched.data == NO_MATCH, "bob does not read team"
        for claim in ({"user_id": "1001"}, {"channel_id": TEAM}, {"tenant_id": str(uuid.uuid4())},
                      {"guild": "200", "person": "alice"}, {"maker": "alice"}):  # fmt: skip
            for name, arguments in takes.items():
                with pytest.raises(ToolError):
                    await client.call_tool(name, {**arguments, **claim})
    assert {a.user_id for a in store.asked} == {"1002"}
