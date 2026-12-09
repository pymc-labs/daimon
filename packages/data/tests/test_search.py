"""Search over the stored chat days: it applies the read rule before it ranks.

Everything runs as the app's test login (not a superuser, owns nothing); the search functions
run as the read role, under the same read context and row policy as a plain read. The search
by meaning needs pgvector: the template installs it where the server offers it, and the migrate
step adds the search by meaning after the upgrade. Its parts skip where the server lacks it.
"""

from __future__ import annotations

import asyncio
import math
import os
import re
import sys
import time
from collections.abc import Awaitable, Callable, Sequence
from datetime import timedelta
from pathlib import Path

import pytest
from daimon.adapters.mcp.data_store import prepare_data_store
from daimon.core.audience import AccessExpr, AudienceContext, room_holder, scope
from daimon.core.directory import AskedFrom, build_audience
from daimon.core.ids import HolderKey, RecordId, RoomKey, TenantId
from daimon.data.embed import Embedder
from daimon.data.read_tool import DemoRecord, read_demo_records
from daimon.data.store import (
    Hit,
    SearchSetupError,
    StaleRead,
    content_epoch,
    delete_records,
    embed_pending,
    has_vector_search,
    install_optional,
    search_text,
    search_vectors,
)
from daimon.data.store import install as install_module
from daimon.data.store.search import embedding_type
from daimon.testing.data_template import (
    DataTemplate,
    migrate,
    superuser,
)
from daimon.testing.data_world import DataDb, World, make_world, reads
from daimon.testing.embedder import WIDTH, MadeUpEmbedder, made_up_vector
from daimon.testing.migrations import load_migration
from daimon.testing.sources.chat_world import NOW, Publication, at, publish, run
from daimon.testing.sources.made_up_chat import MadeUpChat
from daimon.testing.world import WORLD
from sqlalchemy import event, text
from sqlalchemy.engine import Connection
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, async_sessionmaker
from sqlalchemy.util import await_only
from structlog.testing import capture_logs

OPEN, CREW, BOARD = (room_holder(r) for r in (WORLD.general, WORLD.team, WORLD.finance))
PUBLIC = AccessExpr.of(["public"])
NOBODY = AccessExpr.of([])
LIMIT = 50
REPO = Path(__file__).resolve().parents[3]

type Held = frozenset[HolderKey]


#: Set on CI's leg whose server offers pgvector: there, a test that would skip for its lack
#: fails, so the search by meaning cannot go untested without anyone seeing.
REQUIRE_VECTOR = os.environ.get("DAIMON_REQUIRE_VECTOR") == "1"
#: The search's migration, which the migrate step's tests take down and up again.
SEARCH = load_migration("data_search")


async def has_vectors(app: AsyncEngine) -> bool:
    """Whether the database searches by meaning: always where the server offers pgvector, as
    the template installs it there, so a search by meaning that went missing fails a test
    instead of skipping it. With ``DAIMON_REQUIRE_VECTOR=1``, a server without pgvector
    fails it too."""
    async with app.connect() as conn:
        offered = await conn.execute(
            text("SELECT EXISTS (SELECT FROM pg_available_extensions WHERE name = 'vector')")
        )
        found = await has_vector_search(conn)
    assert found == offered.scalar(), "the template adds the search by meaning with pgvector"
    if REQUIRE_VECTOR and not found:
        pytest.fail("DAIMON_REQUIRE_VECTOR=1, but this server does not offer pgvector")
    return found


async def text_hits(
    world: World, held: Held, query: str, limit: int = LIMIT, *, on: AsyncConnection | None = None
) -> list[Hit]:
    """``search_text`` in a transaction of its own, on ``on`` (default: a new connection)."""
    if on is not None:
        async with on.begin():
            return await search_text(on, world.tenant_id, held, query, limit=limit)
    async with world.engine.connect() as conn:
        return await text_hits(world, held, query, limit, on=conn)


async def vector_hits(
    world: World,
    held: Held,
    embedding: Sequence[float],
    limit: int = LIMIT,
    *,
    on: AsyncConnection | None = None,
) -> list[Hit]:
    """``search_vectors`` as ``text_hits`` runs ``search_text``."""
    if on is not None:
        async with on.begin():
            return await search_vectors(on, world.tenant_id, held, embedding, limit=limit)
    async with world.engine.connect() as conn:
        return await vector_hits(world, held, embedding, limit, on=conn)


def ids(hits: Sequence[Hit]) -> list[RecordId]:
    return [hit.id for hit in hits]


async def embed_all(world: World) -> int:
    return await embed_pending(world.engine, MadeUpEmbedder(), world.tenant_id, limit=1000)


# --- A day that may not be read changes nothing ------------------------------------------------

#: Words and the search operators a person may type: a phrase, a negation, an OR, operators
#: alone, nothing, a query of thousands of words, and one word too long to be indexed.
QUERIES = (
    "launch",
    "launch budget",
    '"launch plan"',
    "launch -budget",
    "launch or board",
    "!!! &| <-> ()",
    "",
    "launch " * 2000,
    "x" * 3000,
)
HELD: tuple[Held, ...] = (
    frozenset(),
    frozenset({OPEN}),
    frozenset({CREW}),
    frozenset({OPEN, CREW}),
)
#: A readable chunk's own words, the query's, and words no chunk has: a hidden chunk with the
#: same words is at distance 0, so it would come first.
PROBE_TEXTS = ("the launch plan is set", "launch", "words of a hidden day")
#: What a hidden day says: every query's words, many times, and each probe's words.
HIDDEN_CHUNKS = ("launch launch launch launch budget plan board party", *PROBE_TEXTS)
#: More than to_tsvector takes in one text: matching it by words raises an error.
TOO_LONG = " ".join(f"w{i:07d}" for i in range(130_000))

type Seen = tuple[tuple[RecordId, str, str, float], ...] | str


type Search = Callable[[AsyncConnection], Awaitable[list[Hit]]]


async def seen(conn: AsyncConnection, search: Search) -> Seen:
    """Each hit in full, or the error the search raised, from a transaction of its own."""
    try:
        async with conn.begin():
            hits = await search(conn)
    except DBAPIError as exc:
        return f"error {type(exc.orig).__name__}"
    return tuple((h.id, h.title, h.text, h.score) for h in hits)


def by_words(world: World, held: Held, query: str, limit: int) -> Search:
    return lambda conn: search_text(conn, world.tenant_id, held, query, limit=limit)


def by_meaning(world: World, held: Held, probe: Sequence[float], limit: int) -> Search:
    return lambda conn: search_vectors(conn, world.tenant_id, held, probe, limit=limit)


async def observe(world: World, vectors: bool) -> list[Seen]:
    """Everything a reader holding each of ``HELD`` is told by each arm, at each limit."""
    probes = [made_up_vector(t) for t in PROBE_TEXTS] if vectors else []
    found: list[Seen] = []
    async with world.engine.connect() as conn:
        for held in HELD:
            for limit in (1, 2, LIMIT):
                found += [await seen(conn, by_words(world, held, q, limit)) for q in QUERIES]
                found += [await seen(conn, by_meaning(world, held, p, limit)) for p in probes]
    return found


async def test_a_match_the_asker_may_not_read_never_ranks(
    world: World, app: AsyncEngine, owner: AsyncEngine
) -> None:
    """Days the readers may read, then days that match every query better that they may not
    (another room's, two rooms' together, nobody's, one whose words make matching raise, and
    a public day of another workspace): no reader sees any change in either arm, not in the
    hits, their order, their scores, their matched parts, the limit's cut or an error."""
    vectors = await has_vectors(app)
    mine = await world.write(
        AccessExpr.of([OPEN]), title="open", chunks=("the launch plan is set", "lunch")
    )
    await world.write(AccessExpr.of([OPEN]), title="second", chunks=("a launch budget review",))
    await world.write(AccessExpr.of([CREW]), title="crew", chunks=("crew launch", "budget board"))
    await world.write(PUBLIC, title="party", chunks=("launch party",))
    await embed_all(world)
    before = await observe(world, vectors)

    board = await world.write(AccessExpr.of([BOARD]), title="aaa board", chunks=HIDDEN_CHUNKS)
    await world.write(AccessExpr.of([OPEN], [BOARD]), title="aab both", chunks=HIDDEN_CHUNKS)
    await world.write(NOBODY, title="aac nobody", chunks=(*HIDDEN_CHUNKS, TOO_LONG))
    elsewhere = await make_world(app, owner=owner)
    await elsewhere.write(PUBLIC, title="aad elsewhere", chunks=HIDDEN_CHUNKS)
    await embed_all(world)
    await embed_all(elsewhere)
    assert await observe(world, vectors) == before

    # The hidden days do match better: a reader who may read them is shown them first.
    assert ids(await text_hits(world, frozenset({OPEN}), "launch", limit=1)) == [mine.id]
    assert ids(await text_hits(world, frozenset({BOARD}), "launch", limit=1)) == [board.id]
    assert ids(await text_hits(elsewhere, frozenset(), "launch", limit=1)) != []
    if vectors:
        probe = made_up_vector("launch")
        assert ids(await vector_hits(world, frozenset({BOARD}), probe, limit=1)) == [board.id]


# --- Each arm agrees with a plain scan ---------------------------------------------------------

PLAN: tuple[tuple[AccessExpr, tuple[str, ...]], ...] = (
    (AccessExpr.of([OPEN]), ("the launch plan", "lunch is at noon")),
    (AccessExpr.of([OPEN]), ("budget review", "a launch budget")),
    (AccessExpr.of([CREW]), ("launch crew only", "secret budget")),
    (AccessExpr.of([CREW], [BOARD]), ("launch needs crew and board",)),
    (AccessExpr.of([BOARD]), ("board launch notes", "budget budget")),
    (AccessExpr.of([OPEN, BOARD]), ("nothing relevant here",)),
    (AccessExpr.of([OPEN]), ("Launches are not launch", "LAUNCH launch in capitals")),
    (AccessExpr.of([OPEN]), ("launch", "launch")),
)
EVERY_HELD: tuple[Held, ...] = (
    *HELD,
    frozenset({BOARD}),
    frozenset({CREW, BOARD}),
    frozenset({OPEN, CREW, BOARD}),
)


async def planned(world: World) -> dict[RecordId, tuple[AccessExpr, str, tuple[str, ...]]]:
    """``PLAN``'s days; each id with its expression, title and chunks."""
    stored: dict[RecordId, tuple[AccessExpr, str, tuple[str, ...]]] = {}
    for n, (expr, chunks) in enumerate(PLAN):
        title = f"day {n}"
        stored[(await world.write(expr, title=title, chunks=chunks)).id] = (expr, title, chunks)
    return stored


def words(text_: str) -> list[str]:
    return re.findall(r"\w+", text_.lower())


async def test_the_text_arm_agrees_with_a_plain_scan(world: World) -> None:
    """For each reader and word: the days they may read with a chunk holding it, each shown by
    the chunk that holds it most (the earlier on a tie), ordered by how often, then title, then
    id; a query of two words needs one chunk holding both."""
    stored = await planned(world)
    async with world.engine.connect() as conn:
        for held in EVERY_HELD:
            await _agrees_by_words(world, conn, stored, held)


async def _agrees_by_words(
    world: World,
    conn: AsyncConnection,
    stored: dict[RecordId, tuple[AccessExpr, str, tuple[str, ...]]],
    held: Held,
) -> None:
    for word in ("launch", "budget", "nothing", "lunch", "absent"):
        best: list[tuple[int, str, RecordId, str]] = []
        for rid, (expr, title, chunks) in stored.items():
            counts = [words(c).count(word) for c in chunks]
            if reads(expr, held) and max(counts) > 0:
                best.append((-max(counts), title, rid, chunks[counts.index(max(counts))]))
        want = [(rid, chunk) for _, _, rid, chunk in sorted(best)]
        got = [(h.id, h.text) for h in await text_hits(world, held, word, on=conn)]
        assert got == want, (held, word)
        assert ids(await text_hits(world, held, word, limit=2, on=conn)) == [r for r, _ in want[:2]]
    both = {
        rid
        for rid, (expr, _, chunks) in stored.items()
        if reads(expr, held) and any({"launch", "budget"} <= set(words(c)) for c in chunks)
    }
    assert set(ids(await text_hits(world, held, "launch budget", on=conn))) == both, held


def cosine(a: Sequence[float], b: Sequence[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    return dot / (math.sqrt(sum(x * x for x in a)) * math.sqrt(sum(y * y for y in b)))


async def test_the_vector_arm_agrees_with_a_plain_scan(world: World, app: AsyncEngine) -> None:
    """For each reader: every day they may read, each shown by its chunk nearest the probe (the
    earlier on a tie), nearest first, scored 1 - cosine distance; and the limit's cut."""
    if not await has_vectors(app):
        pytest.skip("this server does not offer pgvector")
    stored = await planned(world)
    assert await embed_all(world) == sum(len(c) for _, c in PLAN)
    probe = made_up_vector("a probe unlike any chunk")
    for held in EVERY_HELD:
        best: list[tuple[float, str, RecordId, str]] = []
        for rid, (expr, title, chunks) in stored.items():
            if reads(expr, held):
                scores = [cosine(probe, made_up_vector(c)) for c in chunks]
                best.append((-max(scores), title, rid, chunks[scores.index(max(scores))]))
        best.sort()
        got = await vector_hits(world, held, probe)
        assert [(h.id, h.text) for h in got] == [(rid, chunk) for _, _, rid, chunk in best], held
        assert [h.score for h in got] == pytest.approx([-s for s, *_ in best], abs=1e-5)
        assert ids(await vector_hits(world, held, probe, limit=2)) == [r for _, _, r, _ in best][:2]


# --- Embeddings come after the write -----------------------------------------------------------


class Failing:
    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        raise ConnectionError(f"the embedder is down; it was sent {list(texts)}")


class Narrow:
    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        return [[1.0, 0.0] for _ in texts]


class Constant:
    """Every vector all one number."""

    def __init__(self, number: float) -> None:
        self.number = number

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        return [[self.number] * WIDTH for _ in texts]


#: Embedders that fail, or answer what the store cannot keep or compare: pgvector keeps each
#: number, and sums the squares for a cosine, in single precision. With the kind logged.
CANNOT_KEEP = [
    pytest.param(Failing(), "ConnectionError", id="raises"),
    pytest.param(Narrow(), "BadEmbedding", id="too_narrow"),
    pytest.param(Constant(math.nan), "BadEmbedding", id="not_a_number"),
    pytest.param(Constant(math.inf), "BadEmbedding", id="infinite"),
    pytest.param(Constant(0.0), "BadEmbedding", id="all_zeros"),
    pytest.param(Constant(1e100), "BadEmbedding", id="beyond_single_precision"),
    pytest.param(Constant(1e-100), "BadEmbedding", id="rounds_to_zeros"),
    pytest.param(Constant(1e30), "BadEmbedding", id="length_overflows"),
    pytest.param(Constant(1e-30), "BadEmbedding", id="length_underflows"),
]


async def embedded(world: World) -> int:
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        found = await conn.execute(
            text("SELECT count(*) FROM data.chunks WHERE embedding IS NOT NULL")
        )
        return found.scalar_one()


@pytest.mark.parametrize(("broken", "kind"), CANNOT_KEEP)
async def test_an_embedding_the_store_cannot_keep_is_never_written(
    world: World, app: AsyncEngine, broken: Embedder, kind: str
) -> None:
    """An embedder that fails, or answers a vector pgvector cannot keep or compare, is logged
    by its kind alone and fills nothing; the day stays found by its words."""
    day = await world.write(AccessExpr.of([OPEN]), chunks=("alpha beta", "gamma"))
    vectors = await has_vectors(app)
    with capture_logs() as logs:
        assert await embed_pending(app, broken, world.tenant_id, limit=10) == 0
    assert [(e["event"], e["error"]) for e in logs] == (
        [("embedding_failed", kind)] if vectors else []
    )
    assert "alpha" not in repr(logs), "what the chunks say is not logged"
    if vectors:
        assert await embedded(world) == 0, "a failure changes nothing"
    assert ids(await text_hits(world, frozenset({OPEN}), "alpha")) == [day.id]


async def test_embeddings_are_written_after_the_write(world: World, app: AsyncEngine) -> None:
    """A write embeds nothing. The embedder fills the chunks without one, oldest first, up to
    its limit, and moves no content epoch: no reader goes stale."""
    day = await world.write(AccessExpr.of([OPEN]), chunks=("alpha beta", "gamma"))
    vectors = await has_vectors(app)
    if not vectors:
        assert await embed_pending(app, MadeUpEmbedder(), world.tenant_id, limit=10) == 0
        return
    assert await embedded(world) == 0, "the write embeds nothing"
    async with app.begin() as conn:
        epoch = await content_epoch(conn, world.tenant_id)
    assert await embed_pending(app, MadeUpEmbedder(), world.tenant_id, limit=1) == 1
    assert await embed_pending(app, MadeUpEmbedder(), world.tenant_id, limit=10) == 1
    assert await embedded(world) == 2
    assert await embed_pending(app, MadeUpEmbedder(), world.tenant_id, limit=10) == 0
    async with app.begin() as conn:
        assert await content_epoch(conn, world.tenant_id) == epoch
    found = await vector_hits(world, frozenset({OPEN}), made_up_vector("gamma"))
    assert [(h.id, h.text, round(h.score, 4)) for h in found] == [(day.id, "gamma", 1.0)]


# --- The read tool -----------------------------------------------------------------------------

DM = WORLD.room("5000")


async def said(world: World, chat: MadeUpChat | None = None) -> MadeUpChat:
    """On 5 December alice said one thing in general, in build (her and carol's) and in her
    own direct chat with Daimon."""
    chat = chat or MadeUpChat()
    chat.add_room(DM, "alice-dm", kind="dm")
    chat.say(WORLD.general, at(5), "alice", "hello all, the launch is soon")
    chat.say(WORLD.build, at(5), "alice", "build only launch plans")
    chat.say(DM, at(5), "alice", "private note: launch budget")
    await publish(world, chat, Publication(readers={DM: ("alice",)}))
    await run(world, chat)
    return chat


async def audience(world: World, login: str, place: RoomKey) -> AudienceContext | None:
    channel = place.rsplit(":", 1)[1]
    user = WORLD.people[login].discord_id if login in WORLD.people else login
    asked = AskedFrom("discord", WORLD.guild, channel, None, user)
    return await build_audience(world.engine, world.tenant_id, asked, now=NOW)


def titles(records: Sequence[DemoRecord]) -> list[str]:
    return [r.title for r in records]


async def test_both_arms_of_a_search_rest_on_one_read_decision(
    world: World, app: AsyncEngine
) -> None:
    """The query is embedded first, then both arms run in one transaction under one read
    context. build's day goes while the query is embedded: no arm shows it, though the words
    arm would have ranked it under a context opened before. Then a day goes between the two
    arms: the context is stale, and the call returns no hit at all, not the words arm's."""
    vectors = await has_vectors(app)
    await said(world)
    await embed_all(world)
    asker = await audience(world, "alice", DM)
    every = await read_demo_records(world.engine, asker, query="launch", embedder=MadeUpEmbedder())
    assert sorted(titles(every)) == [
        "alice-dm 2026-12-05",
        "build 2026-12-05",
        "general 2026-12-05",
    ]
    gone = {r.title: r.id for r in every}

    async def delete(title: str) -> None:
        async with world.engine.begin() as conn:
            await delete_records(conn, world.tenant_id, [gone[title]])

    class DeletesMeanwhile(MadeUpEmbedder):
        async def embed(self, texts: Sequence[str]) -> list[list[float]]:
            await delete("build 2026-12-05")
            return await super().embed(texts)

    got = await read_demo_records(world.engine, asker, query="launch", embedder=DeletesMeanwhile())
    assert sorted(titles(got)) == ["alice-dm 2026-12-05", "general 2026-12-05"]
    if not vectors:
        return

    def between_the_arms(conn: Connection, cursor: object, statement: str, *_: object) -> None:
        if "data.search_text" in statement:
            await_only(delete("general 2026-12-05"))

    event.listen(world.engine.sync_engine, "after_cursor_execute", between_the_arms)
    try:
        with pytest.raises(StaleRead):
            await read_demo_records(world.engine, asker, query="launch", embedder=MadeUpEmbedder())
    finally:
        event.remove(world.engine.sync_engine, "after_cursor_execute", between_the_arms)


@pytest.mark.parametrize(("broken", "kind"), CANNOT_KEEP)
async def test_a_query_that_cannot_be_embedded_returns_the_word_matches(
    world: World, broken: Embedder, kind: str
) -> None:
    """An embedder that fails, or answers a vector pgvector cannot keep or compare, is logged
    by its kind alone, without the query's words, and the matches by words come back."""
    await said(world)
    await embed_all(world)
    asker = await audience(world, "alice", DM)
    by_words_only = await read_demo_records(world.engine, asker, query="budget")
    assert titles(by_words_only) == ["alice-dm 2026-12-05"]
    with capture_logs() as logs:
        got = await read_demo_records(world.engine, asker, query="budget", embedder=broken)
    assert got == by_words_only
    assert [(e["event"], e["error"]) for e in logs] == [("query_embedding_failed", kind)]
    assert "budget" not in repr(logs), "the query's words are not logged"


async def test_a_search_by_meaning_the_database_fails_keeps_the_word_matches(
    world: World, app: AsyncEngine
) -> None:
    """Whatever the database raises in the search by meaning, short of a stale read context
    (which voids both arms, as above), the matches by words come back, and the failure is
    logged by its kind alone."""
    if not await has_vectors(app):
        pytest.skip("this server does not offer pgvector")
    await said(world)
    await embed_all(world)
    asker = await audience(world, "alice", DM)
    by_words_only = await read_demo_records(world.engine, asker, query="budget")

    def fail_by_meaning(
        conn: Connection, cursor: object, statement: str, parameters: object, *_: object
    ) -> tuple[str, object]:
        if "FROM data.search_vectors(" in statement:  # its arguments, and a division by zero
            statement = "SELECT CAST($1 AS text), CAST($2 AS integer), 1 / (2 - 2)"
        return statement, parameters

    event.listen(world.engine.sync_engine, "before_cursor_execute", fail_by_meaning, retval=True)
    try:
        with capture_logs() as logs:
            got = await read_demo_records(
                world.engine, asker, query="budget", embedder=MadeUpEmbedder()
            )
    finally:
        event.remove(world.engine.sync_engine, "before_cursor_execute", fail_by_meaning)
    assert got == by_words_only
    assert [(e["event"], e["state"]) for e in logs] == [("search_by_meaning_failed", "22012")]
    assert "budget" not in repr(logs), "the query's words are not logged"


async def test_no_query_reads_as_before(world: World) -> None:
    """No query, or a blank one, with or without an embedder: the newest days, with all their
    text, as the read did before search."""
    await said(world)
    asker = await audience(world, "alice", DM)
    before = await read_demo_records(world.engine, asker)
    assert len(before) == 3
    for query in (None, "", "   "):
        for embedder in (None, MadeUpEmbedder()):
            got = await read_demo_records(world.engine, asker, query=query, embedder=embedder)
            assert got == before, (query, embedder)


async def test_a_query_through_the_read_tool_follows_the_audience(world: World) -> None:
    """The same query from each asker and place: in a room, only what every reader of the room
    may read; in alice's direct chat, all she may; someone the directory does not know, and
    an audience used past its expiry, read nothing. Each day comes with the part that matched,
    by either arm."""
    await said(world)
    await embed_all(world)
    asks = {
        "alice in her dm": ("alice", DM),
        "alice in build": ("alice", WORLD.build),
        "carol in build": ("carol", WORLD.build),
        "bob in general": ("bob", WORLD.general),
        "a stranger in general": ("4242", WORLD.general),
    }
    found: dict[str, list[list[str]]] = {}
    for name, (login, place) in asks.items():
        asker = await audience(world, login, place)
        for embedder in (None, MadeUpEmbedder()):
            got = await read_demo_records(world.engine, asker, query="launch", embedder=embedder)
            found.setdefault(name, []).append(sorted(titles(got)))
    every = ["alice-dm 2026-12-05", "build 2026-12-05", "general 2026-12-05"]
    assert found == {
        "alice in her dm": [every, every],
        "alice in build": [every[1:], every[1:]],
        "carol in build": [every[1:], every[1:]],
        "bob in general": [every[2:], every[2:]],
        "a stranger in general": [[], []],
    }
    asker = await audience(world, "alice", DM)
    assert asker is not None
    budget = await read_demo_records(world.engine, asker, query="budget", embedder=MadeUpEmbedder())
    assert [(r.title, r.text) for r in budget][0] == (
        "alice-dm 2026-12-05",
        "10:00 alice: private note: launch budget\n",
    )
    with pytest.raises(StaleRead, match="expired"):
        await read_demo_records(
            world.engine, asker, query="launch", now=asker.valid_until + timedelta(seconds=1)
        )


async def test_search_in_a_room_never_ranks_what_the_room_may_not_read(world: World) -> None:
    """alice asks in general, where everyone in general may read what she is shown: her own
    direct chat says the words she looks for, general does not. By words she is shown nothing,
    by meaning only general's day, and exactly the same as before her direct chat said
    anything. In her direct chat she is shown it first."""
    chat = MadeUpChat()
    chat.say(WORLD.general, at(5), "alice", "hello all, the offsite is soon")
    await publish(world, chat)
    await run(world, chat)
    await embed_all(world)
    by_meaning = await has_vectors(world.engine)
    shown: dict[str, list[list[tuple[str, str]]]] = {}

    async def ask(place: RoomKey) -> list[list[tuple[str, str]]]:
        asker = await audience(world, "alice", place)
        got: list[list[tuple[str, str]]] = []
        for embedder in (None, MadeUpEmbedder()):
            records = await read_demo_records(
                world.engine, asker, query="offsite budget", embedder=embedder
            )
            got.append([(r.title, r.text) for r in records])
        return got

    shown["before"] = await ask(WORLD.general)
    chat.add_room(DM, "alice-dm", kind="dm")
    chat.say(DM, at(5), "alice", "private note: offsite budget")
    await publish(world, chat, Publication(readers={DM: ("alice",)}))
    await run(world, chat)
    await embed_all(world)
    shown["after"] = await ask(WORLD.general)
    general = [("general 2026-12-05", "10:00 alice: hello all, the offsite is soon\n")]
    meant = general if by_meaning else []
    assert shown["before"] == shown["after"] == [[], meant]
    in_dm = await ask(DM)
    assert in_dm[0] == [("alice-dm 2026-12-05", "10:00 alice: private note: offsite budget\n")]
    assert in_dm[1] == [*in_dm[0], *meant]


# --- The migrate step --------------------------------------------------------------------------


async def alembic(t: DataTemplate, database: str, *args: str) -> None:
    """Alembic on ``database`` as the migration login, in a process of its own, as a deploy's
    migrate step runs it."""
    url = t.url(t.migrate_role, database).render_as_string(hide_password=False)
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "alembic", "-x", f"role_prefix={t.prefix}", *args,
        cwd=REPO, env={**os.environ, "DAIMON_DATABASE_URL": url},
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )  # fmt: skip
    _, err = await proc.communicate()
    assert proc.returncode == 0, err.decode()[-2000:]


#: What the migrate step adds, as it is: the column's type and number (a column dropped and
#: added again takes a new one), the view's and the function's identity, and the table's file
#: (a rewrite would change it).
_ARM = """SELECT
  (SELECT format_type(atttypid, atttypmod) || ' #' || attnum FROM pg_attribute
    WHERE attrelid = 'data.chunks'::regclass AND attname = 'embedding' AND NOT attisdropped),
  (SELECT oid FROM pg_class WHERE oid = to_regclass('data.chunk_vectors_v')),
  (SELECT oid || ':' || xmin FROM pg_proc
    WHERE oid = to_regprocedure('data.search_vectors(text, integer)')),
  to_regprocedure('data.search_text(text, integer)') IS NOT NULL,
  (SELECT relfilenode FROM pg_class WHERE oid = 'data.chunks'::regclass)"""

type Arm = tuple[str | None, int | None, str | None, bool, int]


async def arm(engine: AsyncEngine) -> Arm:
    async with engine.connect() as conn:
        row = (await conn.execute(text(_ARM))).one()
    return (row[0], row[1], row[2], row[3], row[4])


@pytest.mark.usefixtures("view_owner_lent")
async def test_the_vector_arm_comes_from_the_migrate_step_after_the_upgrade(
    data_template: DataTemplate, data_db: DataDb, app: AsyncEngine, owner: AsyncEngine
) -> None:
    """A migration head plus the installed extensions decide the schema. Down past the
    search's migration, nothing of either arm is left; up again, as a deploy's migrate step
    runs it, the step adds the search by meaning after the upgrade. Run again, it changes
    nothing: the same column, view and function. Neither adding the column nor running again
    rewrites the table. A migration login that no longer holds the view owner changes nothing
    and logs the grant to run, and the server starts searching by words only; with that grant
    the step makes the view, and the server searches by meaning."""
    if not await has_vectors(app):
        pytest.skip("this server does not offer pgvector")
    t, name = data_template, data_db.name
    table_file = (await arm(owner))[4]
    try:
        await migrate(t, name, "downgrade", str(SEARCH.down_revision))
        assert (await arm(owner))[:4] == (None, None, None, False)
        async with app.connect() as conn:
            assert not await has_vector_search(conn)
        await alembic(t, name, "upgrade", "head")
        added = await arm(owner)
        assert str(added[0]).startswith(f"vector({WIDTH}) #")
        assert added[1] and added[2] and added[3]
        assert added[4] == table_file, "adding the column did not rewrite the table"
        async with owner.begin() as conn:
            assert await conn.run_sync(install_optional) is True
        assert await arm(owner) == added, "a second run changes nothing"
        async with app.connect() as conn:
            assert await has_vector_search(conn)
    finally:
        await migrate(t, name, "upgrade", "head")

    me, role = t.migrate_role, t.group("daimon_data_view_owner")
    grant = f"GRANT {role} TO {me} WITH INHERIT FALSE, SET TRUE"
    main = async_sessionmaker(owner)
    async with owner.begin() as conn:
        await conn.execute(text("DROP VIEW data.chunk_vectors_v"))
    try:
        async with owner.connect() as conn:
            undone = await conn.begin()  # the server's lend is shared: the REVOKE is rolled back
            await conn.execute(text(f"REVOKE {role} FROM {me} GRANTED BY {me}"))
            with capture_logs() as logs:
                assert await conn.run_sync(install_optional) is False
            view = await conn.execute(text("SELECT to_regclass('data.chunk_vectors_v')"))
            assert view.scalar() is None, "nothing was changed"
            await conn.execute(text(grant))
            assert await conn.run_sync(install_optional) is True, "the grant it names is enough"
            await undone.rollback()
        assert [(e["event"], e["log_level"], e.get("hint")) for e in logs] == [
            (
                "search_by_meaning_unavailable",
                "warning",
                f"as a superuser or an admin of {role}, run {grant}; then migrate again",
            )
        ]
        with capture_logs() as logs:
            await prepare_data_store(main, app)
        assert [(e["event"], e["search_by_meaning"]) for e in logs] == [("data_store_ready", False)]
        assert (await arm(owner))[1] is None, "the server added nothing"
    finally:
        async with owner.begin() as conn:
            assert await conn.run_sync(install_optional) is True
    with capture_logs() as logs:
        await prepare_data_store(main, app)
    assert [(e["event"], e["search_by_meaning"]) for e in logs] == [("data_store_ready", True)]
    again = await arm(owner)
    assert (again[0], *again[2:]) == (added[0], *added[2:]), "only the view was made again"


async def put_back(t: DataTemplate, name: str) -> None:
    """The module's database as the template made it: pgvector in public, the search by
    meaning added by the migrate step."""
    async with superuser(t.server, name) as su:
        for statement in (
            "DROP EXTENSION IF EXISTS vector CASCADE",
            "DROP FUNCTION IF EXISTS data.search_vectors(text, integer)",
            "DROP SCHEMA IF EXISTS vec",
            "CREATE EXTENSION vector",
        ):
            await su.execute(text(statement))
    await migrate(t, name, "upgrade", "head")


@pytest.mark.usefixtures("view_owner_lent")
async def test_without_pgvector_the_upgrade_succeeds_and_search_is_by_words(
    data_template: DataTemplate, data_db: DataDb, world: World, app: AsyncEngine, owner: AsyncEngine
) -> None:
    """Where pgvector is not installed (taken away here where the server offers it), the
    search's migration goes down and up as it does with it; the migrate step adds nothing,
    never installs the extension and says why; the server starts searching by words only; and a
    search given an embedder finds by words. It runs on every server: on one without pgvector
    it is the proof of this half."""
    t, name = data_template, data_db.name
    async with owner.connect() as conn:
        found = await conn.execute(text("SELECT 1 FROM pg_extension WHERE extname = 'vector'"))
        installed = found.first() is not None
    try:
        if installed:
            async with superuser(t.server, name) as su:
                await su.execute(text("DROP EXTENSION vector CASCADE"))
                await su.execute(text("DROP FUNCTION data.search_vectors(text, integer)"))
        await migrate(t, name, "downgrade", str(SEARCH.down_revision))
        with capture_logs() as logs:
            await migrate(t, name, "upgrade", "head")
        said_so = [
            (entry["event"], entry.get("why"))
            for entry in logs
            if str(entry["event"]).startswith("search_by_meaning")
        ]
        assert said_so == [("search_by_meaning_unavailable", "pgvector is not installed here")]
        async with owner.connect() as conn:
            version = await conn.execute(text("SELECT version_num FROM alembic_version"))
            assert version.scalar() == SEARCH.revision
            found = await conn.execute(text("SELECT 1 FROM pg_extension WHERE extname = 'vector'"))
            assert found.first() is None, "the step never installs the extension"
        assert (await arm(owner))[:4] == (None, None, None, True)
        with capture_logs() as logs:
            await prepare_data_store(async_sessionmaker(owner), app)
        assert [(e["event"], e["search_by_meaning"]) for e in logs] == [("data_store_ready", False)]
        await said(world)
        assert await embed_all(world) == 0
        asker = await audience(world, "alice", DM)
        got = await read_demo_records(app, asker, query="budget", embedder=MadeUpEmbedder())
        assert titles(got) == ["alice-dm 2026-12-05"], "by words only"
    finally:
        if installed:
            await put_back(t, name)


@pytest.mark.usefixtures("view_owner_lent")
async def test_the_vector_arm_names_the_schema_the_extension_lives_in(
    data_template: DataTemplate, data_db: DataDb, world: World, app: AsyncEngine, owner: AsyncEngine
) -> None:
    """pgvector is installed in a schema of its own, owned by someone else: the step refuses,
    names the grant to run and leaves nothing half made. With that grant, the next migrate run
    adds the search by meaning, naming that schema wherever it is used, so the store's login
    searches by meaning without it on its path."""
    if not await has_vectors(app):
        pytest.skip("this server does not offer pgvector")
    t, name = data_template, data_db.name
    try:
        async with superuser(t.server, name) as su:
            await su.execute(text("DROP EXTENSION vector CASCADE"))
            await su.execute(text("DROP FUNCTION data.search_vectors(text, integer)"))
            await su.execute(text("CREATE SCHEMA vec"))
            await su.execute(text("CREATE EXTENSION vector SCHEMA vec"))
        await said(world)
        with pytest.raises(SearchSetupError, match="GRANT USAGE ON SCHEMA vec TO") as refused:
            await migrate(t, name, "upgrade", "head")
        assert refused.value.code == "schema_usage"
        assert (await arm(owner))[:3] == (None, None, None), "nothing half made"
        grant = re.search(r"GRANT USAGE ON SCHEMA vec TO [^;]+", str(refused.value))
        assert grant is not None
        assert grant[0].endswith(
            f"TO {t.migrate_role}, {t.group('daimon_data_read')}, {t.group('daimon_data_write')}"
        )
        async with superuser(t.server, name) as su:
            await su.execute(text(grant[0]))
        await alembic(t, name, "upgrade", "head")
        async with app.connect() as conn:
            assert await has_vector_search(conn)
            assert await embedding_type(conn) == f"vec.vector({WIDTH})"
            path = await conn.execute(text("SHOW search_path"))
            assert "vec" not in str(path.scalar())
        assert await embed_all(world) == 3
        asker = await audience(world, "alice", DM)
        got = await read_demo_records(app, asker, query="budget", embedder=MadeUpEmbedder())
        assert sorted(titles(got)) == [
            "alice-dm 2026-12-05",
            "build 2026-12-05",
            "general 2026-12-05",
        ]
    finally:
        await put_back(t, name)


@pytest.mark.usefixtures("view_owner_lent")
async def test_a_busy_store_holds_the_migrate_step_briefly_and_it_changes_nothing(
    data_template: DataTemplate,
    data_db: DataDb,
    app: AsyncEngine,
    owner: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The migration login has no lock timeout of its own here; another session holds a lock
    the step needs after it has made the column and the view. The step gives up after its own
    short wait with a clear message, its transaction undone: no column, no view. Once the lock
    is gone, the next run adds them."""
    if not await has_vectors(app):
        pytest.skip("this server does not offer pgvector")
    t, name = data_template, data_db.name
    monkeypatch.setattr(install_module, "LOCK_WAIT", timedelta(milliseconds=300))
    try:
        async with owner.begin() as conn:
            await conn.execute(text("DROP FUNCTION data.search_vectors(text, integer)"))
            await conn.execute(text("DROP VIEW data.chunk_vectors_v"))
            await conn.execute(text("ALTER TABLE data.chunks DROP COLUMN embedding"))
        async with superuser(t.server, name) as su:
            await su.execute(text("BEGIN"))
            # A change of nothing that holds the view's strongest lock until it rolls back.
            await su.execute(text("ALTER VIEW data.records_v SET (security_barrier = true)"))
            started = time.monotonic()
            with pytest.raises(SearchSetupError, match="Nothing was changed") as refused:
                await migrate(t, name, "upgrade", "head")
            assert time.monotonic() - started < 3
            await su.execute(text("ROLLBACK"))
        assert refused.value.code == "lock_timeout"
        assert (await arm(owner))[:3] == (None, None, None)
        await migrate(t, name, "upgrade", "head")
        assert str((await arm(owner))[0]).startswith(f"vector({WIDTH})")
    finally:
        await put_back(t, name)


# --- The search's objects keep their siblings' rules -------------------------------------------

_FUNCTIONS = """SELECT p.oid::regprocedure::text AS name, p.prosecdef, p.provolatile::text,
  array_to_string(p.proconfig, ';') AS config,
  (SELECT string_agg(CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(a.grantee) END
     || '=' || a.privilege_type, ',' ORDER BY 1)
     FROM aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a
    WHERE a.grantee <> p.proowner) AS grants
  FROM pg_proc p WHERE p.oid IN (to_regprocedure('data.search_text(text, integer)'),
                                 to_regprocedure('data.search_vectors(text, integer)'))
 ORDER BY 1"""
_READER_REACHES = """SELECT c.oid::regclass::text FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace, (SELECT CAST(:r AS name) AS r) me
 WHERE n.nspname IN ('data', 'public')
   AND has_table_privilege(me.r, c.oid, 'SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES')
UNION ALL
SELECT p.oid::regprocedure::text FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace,
  (SELECT CAST(:r AS name) AS r) me
 WHERE n.nspname = 'data' AND p.prorettype <> 'trigger'::regtype
   AND has_function_privilege(me.r, p.oid, 'EXECUTE')"""
_VIEW = """SELECT pg_get_userbyid(c.relowner), array_to_string(c.reloptions, ','),
  (SELECT string_agg(pg_get_userbyid(a.grantee) || '=' || a.privilege_type, ',')
     FROM aclexplode(c.relacl) a WHERE a.grantee <> c.relowner),
  has_column_privilege(CAST(:r AS name), 'data.chunks'::regclass, 'embedding', 'SELECT')
  FROM pg_class c WHERE c.oid = to_regclass('data.chunk_vectors_v')"""


async def test_the_search_objects_keep_the_rules_of_their_siblings(
    data_template: DataTemplate, world: World, app: AsyncEngine, owner: AsyncEngine
) -> None:
    """Both search functions run with their caller's rights on a fixed search path, and only
    the read role may run them. The view of the embeddings belongs to the view owner, is a
    security barrier and only the read role reads it. The read role reaches what a plain read
    does and the two searches: never the table or its embedding column. The table still
    refuses TRUNCATE, and the writer still writes only its workspace's chunks."""
    vectors = await has_vectors(app)
    reader = data_template.group("daimon_data_read")
    async with owner.connect() as conn:
        functions = (await conn.execute(text(_FUNCTIONS))).all()
        reaches = set((await conn.execute(text(_READER_REACHES), {"r": reader})).scalars())
        view = (await conn.execute(text(_VIEW), {"r": reader})).one_or_none()
    rule = (False, "s", "search_path=pg_catalog, pg_temp", f"{reader}=EXECUTE")
    want = {"data.search_text(text,integer)": rule}
    if vectors:
        want["data.search_vectors(text,integer)"] = rule
    assert {f[0]: tuple(f[1:]) for f in functions} == want
    assert reaches == {
        "data.records_v",
        "data.chunks_v",
        "data.ctx_workspace()",
        "data.ctx_acls()",
        "data.search_text(text,integer)",
        *(("data.chunk_vectors_v", "data.search_vectors(text,integer)") if vectors else ()),
    }
    if vectors:
        assert view is not None
        assert tuple(view) == (
            data_template.group("daimon_data_view_owner"),
            "security_barrier=true",
            f"{reader}=SELECT",
            False,
        )
    with pytest.raises(DBAPIError, match="never truncated"):
        async with owner.begin() as conn:
            await conn.execute(text("TRUNCATE data.chunks"))
    day = await world.write(PUBLIC, chunks=("alpha",))
    elsewhere = await world.other_workspace()
    async with app.begin() as conn:
        await scope(conn, TenantId(elsewhere))
        moved = await conn.execute(
            text("UPDATE data.chunks SET text = 'x' WHERE record_id = :r"), {"r": day.id}
        )
        assert moved.rowcount == 0
