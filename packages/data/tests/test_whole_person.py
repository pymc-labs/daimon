"""A read decided with the whole person: each person's outside accounts, command-line
principals and the workspace file's groups, for the asker and every listed reader of the room,
read in one statement inside the read's own transaction (`load_identity_facts`, `open_for`).

Main's rows (accounts, principals, links, the file's revisions) are written by main's own
login, links and revisions through main's stores; the directory and the records by the
store's login. Every read is the store's, on the test world.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import timedelta

import pytest
from daimon.core.audience import (
    AccessExpr,
    AudienceContext,
    FamilyBinding,
    decide,
    group_holder,
    load_identity_facts,
    person_holder,
    scope,
)
from daimon.core.directory import (
    AskedFrom,
    DirectoryRoomReaders,
    Freshness,
    PersonFacts,
    PlatformOrigin,
    Reader,
    ReaderVia,
    build_audience,
    publish_people,
    publish_room,
    publish_workspace,
)
from daimon.core.ids import (
    AccountId,
    IdentityRef,
    RoomKey,
    TenantId,
    cli_identity,
    person_identity,
)
from daimon.core.stores import account_identities as links
from daimon.core.stores import workspace_file_revisions as revisions
from daimon.data.read_tool import read_demo_records
from daimon.data.store import RECORDS_VIEW, open_for, stale_reads
from daimon.testing.data_world import DataDb, World
from daimon.testing.embedder import MadeUpEmbedder
from daimon.testing.sources.chat_world import NOW, Publication, publish
from daimon.testing.sources.made_up_chat import MadeUpChat
from daimon.testing.world import WORLD
from pydantic import JsonValue
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

#: Each person's own direct chat with Daimon: a room of kind ``dm`` that lists only them.
DM: Mapping[str, RoomKey] = {
    login: WORLD.room(str(5000 + n)) for n, login in enumerate(WORLD.with_person)
}
#: The world's people with an account: sam has none, so the directory knows him and main
#: does not.
WITH_ACCOUNTS = tuple(login for login in WORLD.with_person if login != "sam")
NOTES = "notes"
FINANCE, ALICES, BOBS = "finance sheet", "alice's draft", "bob's list"


def outside(subject: str, namespace: str = "") -> IdentityRef:
    """An account at the made-up notes tool."""
    return IdentityRef.parse(f"{NOTES}:{namespace}:{subject}")


IN_FINANCE = group_holder("finance")
U_ALICE, U_BOB = person_holder(outside("u-alice")), person_holder(outside("u-bob"))
#: Each record by its title: one held by a group, and one by each of alice's and bob's
#: accounts at the notes tool.
HELD = {
    FINANCE: AccessExpr.of([IN_FINANCE]),
    ALICES: AccessExpr.of([U_ALICE]),
    BOBS: AccessExpr.of([U_BOB]),
}


@dataclass
class Main:
    """Main's rows for the world's people, each change in its own transaction by main's own
    login: accounts and Discord principals, links to outside accounts, command-line principals
    and the file's revisions (groups by login, the head's add-on families and reader lines)."""

    sessions: async_sessionmaker[AsyncSession]
    tenant_id: TenantId
    accounts: dict[str, AccountId] = field(default_factory=dict[str, AccountId])
    revision: int = 0

    @classmethod
    async def of(
        cls, world: World, tenant_id: TenantId | None = None, logins: Iterable[str] = WITH_ACCOUNTS
    ) -> Main:
        """An account and a Discord principal for each of ``logins``, in ``tenant_id`` (the
        world's workspace by default)."""
        main = cls(async_sessionmaker(world.owner), tenant_id or world.tenant_id)
        async with main.sessions.begin() as session:
            for login in logins:
                account = AccountId(uuid.uuid4())
                args = {"a": account, "t": main.tenant_id, "u": WORLD.people[login].discord_id}
                for sql in (
                    "INSERT INTO accounts (id, tenant_id) VALUES (:a, :t)",
                    "INSERT INTO platform_principals (tenant_id, platform, external_id, "
                    "account_id) VALUES (:t, 'discord', :u, :a)",
                ):
                    await session.execute(text(sql), args)
                main.accounts[login] = account
        return main

    async def link(self, login: str, to: IdentityRef) -> None:
        async with self.sessions.begin() as session:
            made = await links.link_account(
                session, self.tenant_id, self.accounts[login], to, came_from="test"
            )
        assert isinstance(made, links.Link), made

    async def unlink(self, login: str) -> None:
        async with self.sessions.begin() as session:
            assert await links.unlink_account(
                session, self.tenant_id, self.accounts[login], NOTES, ""
            )

    async def cli(self, login: str, os_user: str) -> None:
        async with self.sessions.begin() as session:
            await session.execute(
                text(
                    "INSERT INTO cli_principals (id, tenant_id, os_user, account_id) "
                    "VALUES (gen_random_uuid(), :t, :o, :a)"
                ),
                {"t": self.tenant_id, "o": os_user, "a": self.accounts[login]},
            )

    async def apply(
        self,
        groups: Mapping[str, Sequence[str]],
        *,
        families: Sequence[JsonValue] = (),
        readers: Mapping[str, Sequence[str]] | None = None,
    ) -> int:
        """The file's next revision: its groups by login, its add-on families as its body
        holds them, and its reader lines (``<family>:<label>`` to groups)."""
        self.revision += 1
        new = revisions.NewRevision(
            tenant_id=self.tenant_id,
            revision=self.revision,
            parent=self.revision - 1 or None,
            body={"tool_families": list(families)},
            groups={g: [self.accounts[p] for p in people] for g, people in groups.items()},
            readers=readers or {},
            people={},
            digest=f"d{self.revision}",
            applied_by="test",
        )
        async with self.sessions.begin() as session:
            assert await revisions.add_revision(session, new)
        return self.revision


async def published(world: World, readers: Mapping[RoomKey, tuple[str, ...]] | None = None) -> Main:
    """The world's directory, the records of ``HELD``, and an account for each person with
    one. With ``readers``, the world's rooms that it names list those people instead, and no
    one has a direct chat; without, each person has theirs (``DM``)."""
    chat = MadeUpChat()
    if readers is None:
        for login, key in DM.items():
            chat.add_room(key, f"{login}-dm", kind="dm")
        readers = {key: (login,) for login, key in DM.items()}
    await publish(world, chat, Publication(readers=readers))
    for title, expr in HELD.items():
        await world.write(expr, title=title)
    return await Main.of(world)


def asked(login: str, place: RoomKey) -> AskedFrom:
    """``login`` asking in ``place``, a room or a thread of the world's server."""
    channel, _, thread = place.rsplit(":", 1)[1].partition("/")
    return AskedFrom(
        "discord", WORLD.guild, channel, thread or None, WORLD.people[login].discord_id
    )


async def audience_of(world: World, login: str, place: RoomKey) -> AudienceContext:
    got = await build_audience(world.engine, world.tenant_id, asked(login, place), now=NOW)
    assert got is not None, (login, place)
    return got


async def titles(world: World, audience: AudienceContext) -> set[str]:
    return {r.title for r in await world.read(audience)}


async def test_a_change_committed_before_the_read_holds_on_an_audience_built_before_it(
    world: World,
) -> None:
    """bob's audience in his direct chat is built once. A revision that adds him to finance,
    the next that removes him, a link and an unlink each hold for the next read with it, with
    no epoch moved and no read gone stale."""
    main = await published(world)
    bob = await audience_of(world, "bob", DM["bob"])
    shown: list[set[str]] = []
    for change in (
        main.apply({"finance": ["alice"]}),
        main.apply({"finance": ["alice", "bob"]}),
        main.apply({"finance": ["alice"]}),
        main.link("bob", outside("u-bob")),
        main.unlink("bob"),
    ):
        await change
        shown.append(await titles(world, bob) & set(HELD))
    assert shown == [set(), {FINANCE}, set(), {BOBS}, set()]


#: A directory where alice and bob read the same rooms, so in a room they both read they hold
#: the same room keys.
SAME_ROOMS: Mapping[RoomKey, tuple[str, ...]] = {
    WORLD.build: ("alice", "bob", "carol"),
    WORLD.finance: ("alice", "bob", "fiona"),
    WORLD.acme: ("alice", "bob", "dave"),
}
EVERYONE = WITH_ACCOUNTS
#: Where alice asks, who is in finance, and what she is shown of ``HELD``. Linked to the
#: notes tool: alice as u-alice, bob as u-bob.
ROOMS: Mapping[str, tuple[RoomKey, tuple[str, ...], set[str]]] = {
    # alice and bob only; equal room keys never merge them, so alice's own draft never shows.
    "same-reach": (WORLD.inbound, ("alice", "bob"), {FINANCE}),
    "same-reach-one-reader-lacks-the-group": (WORLD.inbound, ("alice",), set()),
    "population-whole-workspace": (WORLD.lobby, EVERYONE, set()),
    "population-anyone": (WORLD.announce, EVERYONE, set()),
    "unresolved-reader": (WORLD.tailspin, EVERYONE, set()),
}


@pytest.mark.parametrize("case", list(ROOMS))
async def test_a_room_shows_group_content_only_while_every_listed_reader_holds_it(
    world: World, case: str
) -> None:
    """A record held by a group, or by alice's outside account, shows where alice asks only
    when every reader of the room holds it too: each listed reader with their own outside
    accounts and groups, a reader with no account with their room keys alone, and a room open
    to a population by its own key, which holds no one's groups or accounts."""
    place, finance, expected = ROOMS[case]
    main = await published(world, SAME_ROOMS)
    await main.link("alice", outside("u-alice"))
    await main.link("bob", outside("u-bob"))
    await main.apply({"finance": finance})
    audience = await audience_of(world, "alice", place)
    if case.startswith("same-reach"):
        held = {r.key: r.held for r in audience.room_readers or () if r.key is not None}
        assert held[WORLD.did("alice")] == held[WORLD.did("bob")], "the same room keys"
    assert await titles(world, audience) & set(HELD) == expected


async def test_a_change_after_the_facts_statement_is_not_seen_by_that_read_and_nothing_stales(
    world: World,
) -> None:
    """The window is from the facts statement to the read's commit: bob leaving finance after
    the statement, inside the read, is not seen by it, and nothing makes it stale. The next
    read sees it. The read returns the facts it decided with."""
    main = await published(world)
    await main.apply({"finance": ["bob"]})
    bob = await audience_of(world, "bob", DM["bob"])
    async with stale_reads(), world.engine.begin() as conn:
        facts, _ = await open_for(conn, bob, now=bob.use_time())
        await main.apply({"finance": []})
        rows = await conn.execute(text(f"SELECT title FROM {RECORDS_VIEW}"))
        shown = set(rows.scalars().all())
    assert FINANCE in shown
    assert (facts.revision, IN_FINANCE in facts.of(WORLD.did("bob"))) == (1, True)
    assert FINANCE not in await titles(world, bob)


class _HeldEmbedder:
    """An outside call the test holds: it says it started, then waits to be let go."""

    def __init__(self) -> None:
        self.started, self.go = asyncio.Event(), asyncio.Event()

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        self.started.set()
        await self.go.wait()
        return await MadeUpEmbedder().embed(texts)


#: What bob loses while the search's outside call is held: the record it held for him, the
#: change that gives it to him before the call, and the change that takes it away during it.
REMOVED: Mapping[
    str, tuple[str, Callable[[Main], Awaitable[object]], Callable[[Main], Awaitable[object]]]
] = {
    "group-removed": (
        FINANCE,
        lambda main: main.apply({"finance": ["bob"]}),
        lambda main: main.apply({"finance": []}),
    ),
    "link-removed": (
        BOBS,
        lambda main: main.link("bob", outside("u-bob")),
        lambda main: main.unlink("bob"),
    ),
}


@pytest.mark.parametrize("case", list(REMOVED))
async def test_access_removed_during_a_slow_outside_call_holds_for_that_call(
    world: World, case: str
) -> None:
    """A search embeds its words with another service before its read. bob is in finance, or
    linked to his outside account, when the search starts, and loses it while the embedding is
    held: the read decides after it, so the record is not shown."""
    title, grant, remove = REMOVED[case]
    main = await published(world)
    await grant(main)
    bob = await audience_of(world, "bob", DM["bob"])
    found = await world.read(bob, query="hello")
    assert title in {r.title for r in found}, "found before the change"
    held = _HeldEmbedder()
    search = asyncio.create_task(world.read(bob, query="hello", embedder=held))
    await held.started.wait()
    await remove(main)
    held.go.set()
    assert title not in {r.title for r in await search}


#: A bad reader on purpose: facts in two statements, each writing its keys by hand.
TWO_STATEMENTS = (
    "SELECT 'p:' || i.provider || ':' || i.namespace || ':' || i.subject "
    "FROM data.ws_principals p JOIN data.ws_identities i ON i.account_id = p.account_id "
    "WHERE p.external_id = :u",
    "SELECT 'g:' || g.key FROM data.ws_principals p CROSS JOIN data.ws_file_head h "
    "CROSS JOIN LATERAL jsonb_each(h.groups) g "
    "WHERE p.external_id = :u AND g.value ? CAST(p.account_id AS text)",
)


@pytest.mark.parametrize("statements", ["two", "one"])
async def test_two_fact_statements_can_mix_two_committed_states_and_one_cannot(
    world: World, statements: str
) -> None:
    """alice is linked as X and not in finance; then X is unlinked, and she joins finance. No
    committed state gave her both, so a record held by X and finance must never show. Read in
    two statements with the changes committed between them, it does; read by the one facts
    statement, it never does."""
    main = await published(world)
    await main.link("alice", outside("X"))
    await main.apply({"finance": []})
    both = AccessExpr.of([person_holder(outside("X"))], [IN_FINANCE])
    alice = WORLD.did("alice")
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        if statements == "two":
            held: set[str] = set()
            for n, sql in enumerate(TWO_STATEMENTS):
                if n:
                    await main.unlink("alice")
                    await main.apply({"finance": ["alice"]})
                found = await conn.execute(text(sql), {"u": alice.subject})
                held |= set(found.scalars().all())
        else:
            held = set((await load_identity_facts(conn, world.tenant_id, [alice])).of(alice))
            await main.unlink("alice")
            await main.apply({"finance": ["alice"]})
    assert decide(both, held, []) is (statements == "two")


async def test_the_facts_statement_returns_the_heads_families_reader_lines_and_principals(
    world: World,
) -> None:
    """One statement gives, besides each person's links and groups, their command-line
    principals, the head's number, its reader lines and each add-on family's binding with its
    namespace. A revision an erasure changed is still the head, without the person erased."""
    main = await published(world)
    await main.link("alice", outside("u-alice", "team-a"))
    await main.cli("alice", "alice")
    notes: JsonValue = {"key": NOTES, "connection": "notes-demo", "namespace": "team-a"}
    await main.apply({"crew": ["bob"]})
    await main.apply(
        {"finance": ["alice", "bob"]}, families=[notes], readers={"notes:deals": ["finance"]}
    )
    alice, bob = WORLD.did("alice"), WORLD.did("bob")
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        with recorded(world.engine) as ran:
            facts = await load_identity_facts(conn, world.tenant_id, [alice, bob, alice])
    assert len(ran) == 1, "one statement"
    assert facts.accounts == {alice: main.accounts["alice"], bob: main.accounts["bob"]}
    assert facts.of(alice) == {
        person_holder(alice),
        person_holder(outside("u-alice", "team-a")),
        person_holder(cli_identity(world.tenant_id, "alice")),
        IN_FINANCE,
    }
    assert (facts.revision, facts.readers_of(NOTES, "deals")) == (2, {IN_FINANCE})
    assert facts.families == {NOTES: FamilyBinding("notes-demo", "team-a")}
    at_notes = [facts.account_at(who, NOTES, ns) for who, ns in ((alice, "team-a"), (alice, ""))]
    assert (at_notes, facts.account_at(bob, NOTES, "team-a")) == (
        [outside("u-alice", "team-a"), None],
        None,
    )
    async with main.sessions.begin() as session:
        assert await revisions.erase_account(session, account_id=main.accounts["bob"]) == 2
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        erased = await load_identity_facts(conn, world.tenant_id, [bob])
    assert (erased.revision, IN_FINANCE in erased.of(bob)) == (2, False)


async def test_a_directory_key_maps_to_an_account_by_one_unique_lookup(world: World) -> None:
    """A person's key resolves through the workspace's principal by platform and user id; one
    the workspace has no account for resolves to nothing."""
    main = await published(world)
    alice, sam = WORLD.did("alice"), WORLD.did("sam")
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        facts = await load_identity_facts(conn, world.tenant_id, [alice, sam])
    assert facts.accounts == {alice: main.accounts["alice"]}
    assert facts.of(sam) == frozenset()


async def test_a_read_never_uses_another_workspaces_links_or_groups(world: World) -> None:
    """Another workspace has the same people by Discord id, the same outside account linked
    to bob, a finance group holding him and a family on the same connection name with another
    namespace. A read here uses none of it."""
    main = await published(world)
    await main.apply(
        {"finance": []}, families=[{"key": NOTES, "connection": "notes-demo", "namespace": ""}]
    )
    other = await world.other_workspace()
    theirs = await Main.of(world, other)
    await theirs.link("bob", outside("u-bob"))
    await theirs.apply(
        {"finance": ["bob"]},
        families=[{"key": NOTES, "connection": "notes-demo", "namespace": "theirs"}],
    )
    bob = await audience_of(world, "bob", DM["bob"])
    assert await titles(world, bob) & set(HELD) == set()
    async with world.engine.begin() as conn:
        facts, _ = await open_for(conn, bob, now=bob.use_time())
    assert facts.families == {NOTES: FamilyBinding("notes-demo", "")}
    assert facts.of(WORLD.did("bob")) == {person_holder(WORLD.did("bob"))}


@contextmanager
def recorded(engine: AsyncEngine) -> Iterator[list[str]]:
    """Each statement ``engine`` runs while the block is open, by its text."""
    ran: list[str] = []

    def record(_c: object, _cur: object, statement: str, *_: object) -> None:
        ran.append(statement)

    event.listen(engine.sync_engine, "before_cursor_execute", record)
    try:
        yield ran
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", record)


async def _room_of(world: World, size: int, channel: str) -> tuple[RoomKey, IdentityRef]:
    """A room listing ``size`` made-up people, and one of them."""
    fresh = Freshness(NOW, NOW + timedelta(days=1))
    people = [person_identity("discord", WORLD.guild, f"9{channel}{n:04d}") for n in range(size)]
    room = WORLD.room(channel)
    async with world.engine.begin() as conn:
        await publish_people(
            conn,
            world.tenant_id,
            [PersonFacts(who, PlatformOrigin.HOME, fresh) for who in people],
            now=NOW,
        )
        listed = frozenset(Reader(who, PlatformOrigin.HOME, ReaderVia.MEMBER) for who in people)
        await publish_room(
            conn,
            world.tenant_id,
            DirectoryRoomReaders(room, "channel", listed, frozenset(), fresh),
            now=NOW,
        )
    return room, people[0]


async def test_the_audience_and_the_read_cost_the_same_for_2_listed_readers_as_for_200(
    world: World,
) -> None:
    """Counted with a cursor listener: building the audience runs the same statements for a
    room of 2 listed readers as for one of 200, and so does the read, whose facts are one
    statement."""
    async with world.engine.begin() as conn:
        await publish_workspace(conn, world.tenant_id, WORLD.discord_name, now=NOW)
    await world.write(AccessExpr.of([IN_FINANCE]), title=FINANCE)
    counts: list[tuple[int, int, int]] = []
    for size, channel in ((2, "601"), (200, "602")):
        room, asker = await _room_of(world, size, channel)
        where = AskedFrom("discord", WORLD.guild, channel, None, asker.subject)
        with recorded(world.engine) as ran:
            audience = await build_audience(world.engine, world.tenant_id, where, now=NOW)
            built = len(ran)
            assert audience is not None and len(audience.room_readers or ()) == size, room
            await world.read(audience)
        facts = sum("data.ws_file_head" in statement for statement in ran[built:])
        counts.append((built, len(ran) - built, facts))
    assert counts[0] == counts[1] and counts[0][2] == 1, counts


def _contract(tenant_id: TenantId) -> dict[str, AccessExpr]:
    """Every expression the contract reads, by title: groups, outside accounts, a
    command-line principal, a chat key, rooms, and their ANDs and ORs."""
    alice_cli = person_holder(cli_identity(tenant_id, "alice"))
    return {
        "public": AccessExpr.of(["public"]),
        "team-x": AccessExpr.of([group_holder("team-x")]),
        "alice's terminal": AccessExpr.of([alice_cli]),
        "alice's chat key": AccessExpr.of([person_holder(WORLD.did("alice"))]),
        "team room": AccessExpr.of([f"r:{WORLD.team}"]),
        "finance and general": AccessExpr.of([IN_FINANCE], [f"r:{WORLD.general}"]),
        "u-alice or finance": AccessExpr.of([U_ALICE, IN_FINANCE]),
        "lobby or team-x": AccessExpr.of([f"r:{WORLD.lobby}", group_holder("team-x")]),
    }


async def _decided(
    conn: AsyncConnection, audience: AudienceContext, exprs: Mapping[str, AccessExpr]
) -> set[str]:
    """What the predicate an add-on's live read uses shows, with facts of its own."""
    await scope(conn, audience.tenant_id)
    whole = (await load_identity_facts(conn, audience.tenant_id, audience.people())).widened(
        audience
    )
    readers = [r.held for r in whole.room_readers or ()]
    return {title for title, expr in exprs.items() if decide(expr, whole.held, readers)}


async def test_the_stored_read_and_the_live_predicate_agree_for_every_person_place_and_expression(
    world: World, data_db: DataDb
) -> None:
    """Over the world: every person, asking in every room and direct chat the directory gives
    them an audience in, is shown by the store's read exactly the records the one predicate
    allows, with the whole person of the asker and of every reader. It runs on one pooled
    connection, as a server does."""
    main = await published(world)
    await main.link("alice", outside("u-alice"))
    await main.link("bob", outside("u-bob"))
    await main.cli("alice", "alice")
    await main.apply({"finance": ["bob", "fiona"], "team-x": ["alice", "mara"]})
    exprs = _contract(world.tenant_id)
    for title, expr in exprs.items():
        await world.write(expr, title=title)
    every = {**HELD, **exprs}
    store = data_db.engine(pooled=True)
    checked: list[tuple[str, RoomKey]] = []
    try:
        for login in WORLD.with_person:
            for place in (*WORLD.rooms, DM[login]):
                where = asked(login, place)
                audience = await build_audience(store, world.tenant_id, where, now=NOW)
                if audience is None:
                    continue
                async with store.begin() as conn:
                    expected = await _decided(conn, audience, every)
                shown = await read_demo_records(store, audience, receipt=world.call())
                assert {r.title for r in shown} == expected, (login, place)
                checked.append((login, place))
    finally:
        await store.dispose()
    assert {login for login, _ in checked} == set(WORLD.with_person)
