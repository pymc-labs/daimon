"""Search over the stored chat days: it applies the read rule before it ranks.

Everything runs as the app's test login (not a superuser, owns nothing); the search functions
run as the read role, under the same read context and row policy as a plain read. The search
by meaning needs pgvector: the template installs it where the server offers it, and the migrate
step adds the search by meaning after the upgrade. Its parts skip where the server lacks it.
"""

from __future__ import annotations

import math
import re
from collections.abc import Awaitable, Callable, Sequence
from datetime import timedelta

import pytest
from daimon.core.audience import AccessExpr, room_holder, scope
from daimon.core.ids import HolderKey, RecordId, RoomKey
from daimon.data.embed import BadEmbedding, Embedder
from daimon.data.read_tool import read_demo_records
from daimon.data.store import (
    Hit,
    MainMoved,
    StaleRead,
    content_epoch,
    delete_records,
    embed_pending,
)
from daimon.data.store import search as search_module
from daimon.testing.data_search import (
    DM,
    audience,
    embed_all,
    has_vectors,
    said,
    search_text,
    search_vectors,
    titles,
)
from daimon.testing.data_world import FRESH_UNTIL, World, make_world, reads
from daimon.testing.embedder import WIDTH, MadeUpEmbedder, made_up_vector
from daimon.testing.sources.chat_world import Publication, at, publish, run
from daimon.testing.sources.made_up_chat import MadeUpChat
from daimon.testing.world import WORLD
from sqlalchemy import event, text
from sqlalchemy.engine import Connection
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from sqlalchemy.util import await_only
from structlog.testing import capture_logs

OPEN, CREW, BOARD = (room_holder(r) for r in (WORLD.general, WORLD.team, WORLD.finance))
PUBLIC = AccessExpr.of(["public"])
NOBODY = AccessExpr.of([])
LIMIT = 50

type Held = frozenset[HolderKey]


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
        assert all(abs(h.score + s) <= 1e-5 for h, (s, *_) in zip(got, best, strict=True))
        assert ids(await vector_hits(world, held, probe, limit=2)) == [r for _, _, r, _ in best][:2]


# --- Embeddings come after the write -----------------------------------------------------------


class Failing:
    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        raise ConnectionError(f"the embedder is down; it was sent {list(texts)}")


class Fixed:
    """Every vector the one given."""

    def __init__(self, vector: list[float]) -> None:
        self.vector = vector

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        return [list(self.vector) for _ in texts]


def some(number: float, many: int = WIDTH) -> Fixed:
    """``many`` of ``number``, then zeros."""
    return Fixed([number] * many + [0.0] * (WIDTH - many))


#: At each boundary, an embedder that fails, and one that answers a vector the store cannot
#: keep (``test_embed.py`` checks every such vector), with the kind logged.
CANNOT_KEEP = [
    pytest.param(Failing(), "ConnectionError", id="raises"),
    pytest.param(some(math.nan), "BadEmbedding", id="not_a_number"),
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


def fail_by_meaning(
    conn: Connection, cursor: object, statement: str, parameters: object, *_: object
) -> tuple[str, object]:
    """The search by meaning's statement, failing in the database before it reads a row: its
    arguments, and a division by zero."""
    if "FROM data.search_vectors(" in statement:
        statement = "SELECT CAST($1 AS text), CAST($2 AS integer), 1 / (2 - 2)"
    return statement, parameters


@pytest.mark.parametrize("failure", ["database_error", "embedding_refused"])
async def test_a_search_by_meaning_that_fails_keeps_the_word_matches(
    world: World, app: AsyncEngine, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """Whatever the database raises in the search by meaning, short of a stale read context
    (which voids both arms, as above), or an embedding it refuses there, the matches by words
    come back, and the failure is logged by its kind alone."""
    if not await has_vectors(app):
        pytest.skip("this server does not offer pgvector")
    await said(world)
    await embed_all(world)
    asker = await audience(world, "alice", DM)
    by_words_only = await read_demo_records(world.engine, asker, query="budget")
    if failure == "embedding_refused":

        def refuse(numbers: Sequence[float]) -> tuple[float, ...]:
            raise BadEmbedding("refused in the search by meaning")

        monkeypatch.setattr(search_module, "checked_embedding", refuse)
    engine = world.engine.sync_engine
    event.listen(engine, "before_cursor_execute", fail_by_meaning, retval=True)
    try:
        with capture_logs() as logs:
            got = await read_demo_records(
                world.engine, asker, query="budget", embedder=MadeUpEmbedder()
            )
    finally:
        event.remove(engine, "before_cursor_execute", fail_by_meaning)
    assert got == by_words_only
    state = "22012" if failure == "database_error" else None
    kind = "DBAPIError" if failure == "database_error" else "BadEmbedding"
    assert [(e["event"], e["error"], e["state"]) for e in logs] == [
        ("search_by_meaning_failed", kind, state)
    ]
    assert "budget" not in repr(logs), "the query's words are not logged"


async def test_a_search_by_meaning_that_fails_still_refuses_a_stale_context(
    world: World, app: AsyncEngine
) -> None:
    """The matched day goes between the two arms, then the search by meaning fails before the
    database checks the read context: the call raises StaleRead, as it does when nothing
    fails, and never returns the words arm's hit. The words' own context is checked as it
    stands; none is opened again around hits already found."""
    if not await has_vectors(app):
        pytest.skip("this server does not offer pgvector")
    await said(world)
    await embed_all(world)
    asker = await audience(world, "alice", DM)
    [day] = await read_demo_records(world.engine, asker, query="budget")

    async def delete() -> None:
        async with world.engine.begin() as conn:
            await delete_records(conn, world.tenant_id, [day.id])

    def between_the_arms(conn: Connection, cursor: object, statement: str, *_: object) -> None:
        if "FROM data.search_text(" in statement:
            await_only(delete())

    engine = world.engine.sync_engine
    event.listen(engine, "after_cursor_execute", between_the_arms)
    event.listen(engine, "before_cursor_execute", fail_by_meaning, retval=True)
    try:
        with pytest.raises(StaleRead):
            await read_demo_records(world.engine, asker, query="budget", embedder=MadeUpEmbedder())
    finally:
        event.remove(engine, "before_cursor_execute", fail_by_meaning)
        event.remove(engine, "after_cursor_execute", between_the_arms)
    assert await read_demo_records(world.engine, asker, query="budget") == []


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
    may read; in alice's direct chat, all she may; someone the directory does not know reads
    nothing, and a search once main's room facts have lapsed is refused. Each day comes with the part that matched,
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
    lapsed = FRESH_UNTIL + timedelta(seconds=1)
    with pytest.raises(MainMoved, match="lapsed"):
        await read_demo_records(world.engine, asker, query="launch", clock=lambda: lapsed)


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
