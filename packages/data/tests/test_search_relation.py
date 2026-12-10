"""Every search reads one protected relation (`data.chunk_search_v`), and no step that depends on
the query runs before the conditions that hide a day: the catalog, the plans under many planner
settings, a checker that fails when one condition is missing, the period and odd input."""

from __future__ import annotations

import ast
import copy
import re
from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from datetime import datetime, timedelta
from pathlib import Path
from typing import Final, NamedTuple, cast

import pytest
import pytest_asyncio
from daimon.core.audience import AccessExpr, room_holder
from daimon.core.ids import HolderKey, RecordId
from daimon.data import read_tool
from daimon.data.sources.word_handling import WordHandling, rewrite_words
from daimon.data.store import SearchRefused, rank_text, reader_role, use_role_prefix
from daimon.data.store.search import REFUSED_STATE
from daimon.testing.data_search import open_reader
from daimon.testing.data_template import migrate
from daimon.testing.data_world import DAY, DataDb, World, make_world
from daimon.testing.migrations import load_migration
from daimon.testing.world import WORLD
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection

OPEN, CREW = room_holder(WORLD.general), room_holder(WORLD.team)
BARRIER = load_migration("data_search_barrier")
ROOT = Path(__file__).resolve().parents[3]

type Plan = Mapping[str, object]


async def days(world: World) -> dict[str, RecordId]:
    """Three days of the open room a day apart, and one of the crew's room on the middle day,
    each saying "we deployed it"; by name."""
    made: dict[str, RecordId] = {}
    for name, room, at in (
        ("first", OPEN, DAY),
        ("second", OPEN, DAY + timedelta(days=1)),
        ("crew", CREW, DAY + timedelta(days=1)),
        ("third", OPEN, DAY + timedelta(days=2)),
    ):
        expr = AccessExpr.of([room])
        written = await world.write(expr, title=name, chunks=("we deployed it",), occurred_at=at)
        made[name] = written.id
    return made


async def found(
    world: World,
    query: str,
    *,
    held: frozenset[HolderKey] = frozenset({OPEN}),
    since: datetime | None = None,
    until: datetime | None = None,
) -> set[RecordId]:
    async with world.engine.connect() as conn, conn.begin():
        await open_reader(conn, world.tenant_id, held)
        hits = await rank_text(conn, query, limit=20, since=since, until=until)
    return {hit.id for hit in hits}


# --- The catalog ------------------------------------------------------------------------------

#: The words a function that reads stored words or vectors names in its source.
_CONTENT_WORDS = r"to_tsvector|\mtsv\M|ts_rank|<=>|\mvec\M|\membedding\M|chunk_embeddings"
_FUNCTIONS = f"""SELECT p.oid::regprocedure::text, p.prosrc FROM pg_proc p
  JOIN pg_namespace n ON n.oid = p.pronamespace
 WHERE n.nspname = 'data' AND (p.prosrc ~ '{_CONTENT_WORDS}'
    OR p.proname IN ('search_text', 'search_vectors'))"""
_COLUMNS = """SELECT c.relname, a.attname FROM pg_attribute a
  JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = 'data' AND a.attnum > 0 AND NOT a.attisdropped
   AND a.attname IN ('tsv', 'vec', 'embedding')
   AND has_column_privilege(:r, c.oid, a.attnum, 'SELECT')"""
#: What the store's code may name only where it is allowed to, outside its tests.
_SEARCH_NAMES = ("data.search_", "chunk_search_v", "to_tsvector")
_MAY_NAME = {
    "packages/data/daimon/data/store/search.py",
    "packages/data/daimon/data/store/search_setup.py",
}


def _names_search(path: Path) -> bool:
    tree = ast.parse(path.read_text())
    return any(
        isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and any(name in node.value for name in _SEARCH_NAMES)
        for node in ast.walk(tree)
    )


#: The search by words with a room, and the one the previous release calls, by signature.
WORDS = "data.search_words(text,integer,timestamp with time zone,timestamp with time zone,text)"
PREVIOUS_WORDS = "data.search_words(text,integer,timestamp with time zone,timestamp with time zone)"


async def test_every_search_reads_only_the_protected_relation(world: World) -> None:
    """Found from the catalog: the functions whose source reads stored words are the two
    `search_words`, with a room and without, and they read no relation but the protected one.
    The previous release's others are what this release made them: `search_text` only calls
    `search_words`, and
    `search_vectors`, where the database has it, reads nothing. The read role may select stored
    words through the protected relation only, and the embeddings through none. Outside its
    tests and migrations, only the store's search modules name a search."""
    async with world.owner.connect() as conn:
        functions = dict((await conn.execute(text(_FUNCTIONS))).tuples().all())
        columns = set((await conn.execute(text(_COLUMNS), {"r": reader_role()})).tuples())
    for signature in (WORDS, PREVIOUS_WORDS):
        words = functions.pop(signature)
        assert set(re.findall(r"\bdata\.(\w+)", words)) == {"chunk_search_v", "english_nostop"}
    assert functions.pop("data.search_text(text,integer)").strip() == (
        "SELECT record_id, title, chunk_text, score FROM data.search_words(q, lim)"
    )
    vectors = functions.pop("data.search_vectors(text,integer)", None)
    assert vectors is None or "FROM" not in vectors and "WHERE false" in vectors
    assert functions == {}, "a function reads stored words outside the protected relation"
    assert columns == {("chunk_search_v", "tsv")}
    product = {
        str(path.relative_to(ROOT))
        for path in (ROOT / "packages").glob("**/daimon/**/*.py")
        if not {"tests", "testing"} & set(path.parts) and _names_search(path)
    }
    assert product == _MAY_NAME


async def test_old_and_new_search_callers_work_under_the_reader_login(world: World) -> None:
    """Under a reader's context, with a stemmed and a plain source and a day the reader may not
    read: `search_text` answers what `search_words` answers, its first four columns, and
    neither shows the hidden day; the previous release's search by meaning answers nothing."""
    made = await days(world)
    plain = await world.add_source()
    await rewrite_words(world.engine, world.tenant_id, plain, WordHandling.PLAIN, lambda _: None)
    as_written = await world.write(AccessExpr.of([OPEN]), source_id=plain, chunks=("deploy",))
    async with world.engine.connect() as conn, conn.begin():
        await open_reader(conn, world.tenant_id, {OPEN})
        new = (await conn.execute(text("SELECT * FROM data.search_words('deploy', 20)"))).all()
        old = (await conn.execute(text("SELECT * FROM data.search_text('deploy', 20)"))).all()
        exists = "SELECT to_regprocedure('data.search_vectors(text, integer)') IS NOT NULL"
        if (await conn.execute(text(exists))).scalar():
            meaning = await conn.execute(text("SELECT * FROM data.search_vectors('x', 20)"))
            assert meaning.all() == []
    assert [tuple(row[:4]) for row in new] == [tuple(row) for row in old]
    assert {row[0] for row in new} == {made["first"], made["second"], made["third"], as_written.id}


_LEAKPROOF = """SELECT p.oid::regprocedure::text FROM pg_proc p
 WHERE p.proleakproof AND EXISTS (
   SELECT 1 FROM unnest(p.proargtypes::oid[] || p.prorettype) t
    WHERE format_type(t, NULL) IN ('tsvector', 'tsquery', 'vector'))"""


async def test_no_function_over_words_or_vectors_is_leakproof(world: World) -> None:
    """The barrier keeps a step that depends on the query above the hiding conditions only
    while that step is not marked leakproof. No function (an operator runs one) that takes or
    gives stored words, a query or a vector is: a server that marks one fails here."""
    async with world.owner.connect() as conn:
        assert (await conn.execute(text(_LEAKPROOF))).scalars().all() == []


# --- Where each step runs ---------------------------------------------------------------------

#: The statement `search_words` with a room runs, with its variables as the parameters of a
#: prepared one.
_ARGUMENTS: Final = {
    **{"plain": "$1", "stemmed": "$2", "lo": "$3", "hi": "$4", "lim": "$5", "room": "$6"},
    **{"since": "$3", "until": "$4", "threads": "($6 || '/')"},
    "thread": "('/' || split_part($6, ':', 3))",
    "home": "regexp_replace($6, '[^:]*$', '')",
}
_PREPARE = "PREPARE search(tsquery, tsquery, timestamptz, timestamptz, integer, text) AS "
#: How the search runs it: EXECUTE takes no bound parameters, so the shapes go in as literals.
_EXECUTE = (
    "EXPLAIN (VERBOSE, FORMAT JSON) EXECUTE search(websearch_to_tsquery('simple', {q}), "
    "websearch_to_tsquery('data.english_nostop', {q}), "
    "coalesce(CAST({s} AS timestamptz), '-infinity'), coalesce(CAST({u} AS timestamptz), "
    "'infinity'), 20, {r})"
)


def _literal(value: object) -> str:
    return "NULL" if value is None else "'" + str(value).replace("'", "''") + "'"


_LATER = DAY + timedelta(days=1)
#: The queries, by what they test: words, operators, the period and a room (the days' own,
#: `data_world`'s).
SHAPES: Final[Mapping[str, tuple[str, datetime | None, datetime | None, str | None]]] = {
    "common word": ("deploy", None, None, None),
    "two words": ("deployed it", None, None, None),
    "phrase, or, not": ('"we deployed" or lunch -absent', None, None, None),
    "since": ("deploy", _LATER, None, None),
    "until": ("deploy", None, _LATER, None),
    "period": ("deploy", DAY, _LATER, None),
    "one room": ("deploy", None, None, "general"),
    "one room's period": ("deploy", DAY, _LATER, "general"),
}
#: Planner settings that each push the planner to another plan.
SETTINGS: Final[Mapping[str, Mapping[str, str]]] = {
    "default": {},
    "workers forced": {"debug_parallel_query": "on"},
    "index scans forced": {"enable_seqscan": "off"},
    "cheap random reads": {"random_page_cost": "1.1"},
    "no hash joins": {"enable_hashjoin": "off"},
    "nested loops only": {"enable_hashjoin": "off", "enable_mergejoin": "off"},
    "merge joins only": {"enable_hashjoin": "off", "enable_nestloop": "off"},
    "large work_mem": {"work_mem": "1GB"},
    "small work_mem": {"work_mem": "64kB"},
    "one plan for every query": {"plan_cache_mode": "force_generic_plan"},
}

#: A node's own expressions that may evaluate the query.
_OWN = (
    "Filter",
    "Join Filter",
    "Index Cond",
    "Recheck Cond",
    "Hash Cond",
    "Merge Cond",
    "Sort Key",
    "Group Key",
    "Output",
    "One-Time Filter",
)
_CONTENT = re.compile(r"@@|ts_rank|<=>")


class Hiding(NamedTuple):
    """A condition that hides a day, as a scan of ``table`` applies it: ``pattern`` in that
    scan's own conditions and, where it is a lookup in another table, through a subplan of that
    scan that reads ``via`` (the subplan's number is the pattern's ``sub`` group)."""

    table: str
    pattern: str
    via: str | None = None


_SUB = r"\((?:hashed )?SubPlan (?P<sub>\d+)\)"
#: Each condition of the row rules a search reads through whose removal from its rule would
#: show a day it hides: the chunks' rule, the days' rule, and the open rooms the days' rule
#: reads (`data.open_rooms` over `data.room_state`), where a room is open once scanned unless a
#: mark hides it or its thread's parent is closed or hidden.
#:
#: Left out, because no plan shows them or removing them hides more:
#: - a source's publication and status and an expression's own checks, inside `data.ctx_acls`,
#:   which a plan shows only as its result; main's facts, which `read_for` checks;
#: - a lookup's own workspace condition: it is matched on a source id, already the workspace's;
#: - a condition that picks a lookup's rows (`day` for a room's marks, `kind <> 'edit'`,
#:   `state = 'cannot_read'`, `access IS NOT NULL`): removing one hides more;
#: - the mark kinds that hide as any kind but an edit does (`delete`, `thread_gone`,
#:   `room_delete`, `review`): no plan names them, and `test_room_readiness.py` reads each;
#: - where a day is placed: decided when it is written.
#:
#: The catalog cannot count these short of parsing the rules' SQL through two views; the tables
#: the plans scan are checked against the ones named here instead.
HIDING: Final[Mapping[str, Hiding]] = {
    "chunks workspace": Hiding("chunks", r"\btenant_id = \(InitPlan \d+\)"),
    "chunks rooms": Hiding("chunks", r"\bacl = ANY \(\(InitPlan \d+\)"),
    "chunks of a readable day": Hiding("chunks", rf"\brecord_id = {_SUB}\.col1", "records"),
    "days workspace": Hiding("records", r"\btenant_id = \(InitPlan \d+\)"),
    "days rooms": Hiding("records", r"\bacl = ANY \(\(InitPlan \d+\)"),
    "source ready at once": Hiding("sources", r"\breadiness = 'atomic'"),
    "source ready room by room": Hiding("sources", r"\breadiness = 'rooms'"),
    "day in an open room": Hiding("records", rf"'room'::text\) = {_SUB}\.col2", "copy_positions"),
    "day's own marks": Hiding("records", rf"'day'::text\) = {_SUB}\.col3", "day_marks"),
    "room scanned": Hiding("copy_positions", r"\bstate = 'scanned'"),
    "room's marks": Hiding("copy_positions", rf"\bchannel_id = {_SUB}\.col2", "day_marks"),
    "parent readable": Hiding("copy_positions", rf"\bparent_key = {_SUB}\.col2", "copy_positions"),
    "parent listed open": Hiding(
        "copy_positions", rf"\bparent_channel = {_SUB}\.col2", "parent_listings"
    ),
    "parent's marks": Hiding("copy_positions", rf"\bparent_channel = {_SUB}\.col2", "day_marks"),
    "refused room edit": Hiding("day_marks", r"\brefused_at IS NOT NULL"),
}
#: Every table a hiding condition reads.
_HIDING_TABLES = {t for h in HIDING.values() for t in (h.table, h.via) if t is not None}


#: The conditions a scan applies to its own rows.
_CUTS = ("Index Cond", "Recheck Cond", "Filter")


def _text(node: Plan, keys: Sequence[str]) -> str:
    parts: list[str] = []
    for key in keys:
        value = node.get(key)
        listed = cast(list[object], value) if isinstance(value, list) else [value or ""]
        parts += [str(v) for v in listed]
    return " ".join(parts)


def _nodes(node: Plan) -> Iterator[Plan]:
    yield node
    for child in cast(list[Plan], node.get("Plans", [])):
        yield from _nodes(child)


def _reads(node: Plan, table: str) -> bool:
    return any(below.get("Relation Name") == table for below in _nodes(node))


def applied(scan: Plan, hiding: Hiding, key: str) -> list[re.Match[str]]:
    """Where ``scan`` applies ``hiding`` in its condition ``key``: none unless it scans the
    condition's table, and a lookup only through a subplan of the scan that reads ``via``."""
    if scan.get("Relation Name") != hiding.table:
        return []
    subplans = {
        str(child.get("Subplan Name")): child for child in cast(list[Plan], scan.get("Plans", []))
    }
    return [
        found
        for found in re.finditer(hiding.pattern, _text(scan, [key]))
        if hiding.via is None or _reads(subplans.get(f"SubPlan {found['sub']}", {}), hiding.via)
    ]


def missing(plan: Plan) -> set[str]:
    """The hiding conditions some step that evaluates the query runs without: those with no
    scan below it, or at it, that applies them."""
    lacking: set[str] = set()
    for node in _nodes(plan):
        if not _CONTENT.search(_text(node, _OWN)):
            continue
        for name, hiding in HIDING.items():
            if not any(applied(below, hiding, key) for below in _nodes(node) for key in _CUTS):
                lacking.add(name)
    return lacking


def statement(source: str) -> str:
    """The query `search_words` returns, from its source, its variables as parameters."""
    body = source[source.index("RETURN QUERY") + len("RETURN QUERY") : source.rindex(";")]
    found = re.sub(
        r"(?<!['.])\b(plain|stemmed|lo|hi|since|until|lim|room|threads|thread|home)\b(?!')",
        lambda m: _ARGUMENTS[m[1]],
        body,
    )
    assert "RETURN" not in found
    return found


async def plans(world: World, held: frozenset[HolderKey]) -> dict[tuple[str, str], Plan]:
    """The plan of the search's statement (with a room) for each shape under each setting, as
    a reader holding ``held``, by setting and shape."""
    got: dict[tuple[str, str], Plan] = {}
    source = f"SELECT prosrc FROM pg_proc WHERE oid = to_regprocedure('{WORDS}')"
    async with world.engine.connect() as conn, conn.begin():
        query = statement(str((await conn.execute(text(source))).scalar()))
        await open_reader(conn, world.tenant_id, held)
        await conn.execute(text(_PREPARE + query))
        for setting, values in SETTINGS.items():
            await _plan_each(conn, setting, values, got)
        # A prepared statement outlives its transaction; the pooled connection does not keep it.
        await conn.execute(text("DEALLOCATE search"))
    return got


async def _plan_each(
    conn: AsyncConnection, setting: str, values: Mapping[str, str], got: dict[tuple[str, str], Plan]
) -> None:
    for name, value in values.items():
        await conn.execute(text(f"SET LOCAL {name} = '{value}'"))
    for shape, (words, since, until, room) in SHAPES.items():
        explain = _EXECUTE.format(
            q=_literal(words), s=_literal(since), u=_literal(until), r=_literal(room)
        )
        got[setting, shape] = (await conn.exec_driver_sql(explain)).scalar()[0]["Plan"]
    for name in values:
        await conn.execute(text(f"RESET {name}"))


type Grid = Mapping[frozenset[HolderKey], Mapping[tuple[str, str], Plan]]
ONE, BOTH = frozenset({OPEN}), frozenset({OPEN, CREW})


@pytest_asyncio.fixture(scope="module")
async def grid(data_db: DataDb) -> AsyncIterator[Grid]:
    """The plans of the module's days, captured once: by what the reader holds (one room or
    both), then by setting and shape. A test that changes a plan changes a copy."""
    use_role_prefix(data_db.template.prefix)
    app, owner = data_db.engine(), data_db.engine(data_db.template.migrate_role)
    try:
        world = await make_world(app, owner=owner)
        await days(world)
        yield {held: await plans(world, held) for held in (ONE, BOTH)}
    finally:
        await app.dispose()
        await owner.dispose()


def test_no_step_that_depends_on_the_query_runs_before_a_hiding_condition(grid: Grid) -> None:
    """For each query shape under each planner setting, and with one plan for every query, as
    a reader of one room and of all of them: every step that matches or ranks the words has
    every hiding condition below it or at it."""
    for held in (ONE, BOTH):
        for case, plan in grid[held].items():
            assert missing(plan) == set(), case
            scanned = {str(n["Relation Name"]) for n in _nodes(plan) if "Relation Name" in n}
            assert scanned == _HIDING_TABLES, (case, "a table no hiding condition names")


@pytest.mark.parametrize("condition", list(HIDING))
def test_the_placement_checker_flags_each_missing_hiding_condition(
    grid: Grid, condition: str
) -> None:
    """Each plan with one hiding condition taken out of its scans: the checker names that
    condition, and no other, in every plan of the grid."""
    for case, plan in grid[ONE].items():
        cut = copy.deepcopy(plan)
        for node in _nodes(cut):
            for key in _CUTS:
                for found in reversed(applied(node, HIDING[condition], key)):
                    was = _text(node, [key])
                    changed = was[: found.start()] + "true" + was[found.end() :]
                    cast(dict[str, object], node)[key] = changed
        assert missing(cut) == {condition}, case


def test_search_statements_get_no_gather(grid: Grid) -> None:
    """The read context is found by the backend's pid, which a worker does not share: even
    with workers forced, no search plan hands a step to one."""
    forced = {case: plan for case, plan in grid[ONE].items() if case[0] == "workers forced"}
    assert forced
    for case, plan in forced.items():
        assert not any(str(n["Node Type"]).startswith("Gather") for n in _nodes(plan)), case


def test_a_range_qual_sits_below_the_barrier(grid: Grid) -> None:
    """The period cuts at the chunks' own scan, in every plan, the one for every query too:
    days outside it are never hidden and matched first."""
    for case, plan in grid[ONE].items():
        cut = [
            n
            for n in _nodes(plan)
            if n.get("Relation Name") == "chunks"
            and re.search(r"occurred_at >= .*occurred_at < ", _text(n, _CUTS))
        ]
        assert cut, case


# --- The period and odd input -----------------------------------------------------------------


async def test_a_range_hides_what_is_outside_it_and_never_what_is_inside_a_hidden_day(
    world: World,
) -> None:
    """The period keeps the days from ``since`` up to, not including, ``until``, in a search
    and in the read of the newest days. A reader of the open room never finds the crew's day
    inside it; its reader does."""
    made = await days(world)
    since, until = _LATER, _LATER + timedelta(days=1)
    assert await found(world, "deploy", since=since, until=until) == {made["second"]}
    async with world.engine.connect() as conn, conn.begin():
        await open_reader(conn, world.tenant_id, {OPEN})
        bounds = {"n": 20, "since": since, "until": until, "room": None}
        newest = await conn.execute(text(read_tool.NEWEST), bounds)
        assert newest.scalars().all() == [made["second"]]
    assert await found(world, "deploy", since=_LATER) == {made["second"], made["third"]}
    assert await found(world, "deploy", until=_LATER) == {made["first"]}
    both = frozenset({OPEN, CREW})
    in_both = await found(world, "deploy", held=both, since=since, until=until)
    assert in_both == {made["second"], made["crew"]}


async def test_a_range_with_equal_bounds_is_refused_in_sql_and_in_python(world: World) -> None:
    """An empty period is a mistake, not a search: the store refuses it before the database,
    and the database refuses it with its own code when called directly."""
    with pytest.raises(SearchRefused) as refused:
        await found(world, "deploy", since=DAY, until=DAY)
    assert refused.value.code == "bad_period"
    async with world.engine.connect() as conn, conn.begin():
        await open_reader(conn, world.tenant_id, {OPEN})
        with pytest.raises(DBAPIError) as raised:
            await conn.execute(
                text("SELECT * FROM data.search_words('deploy', 5, :t, :t)"), {"t": DAY}
            )
    assert getattr(raised.value.orig, "sqlstate", None) == REFUSED_STATE


#: Input a person or a model may send: operators alone, quotes, stray syntax, scripts and
#: emoji, a NUL, a lone surrogate, and one character too many.
ODD: Final = (
    "",
    "   ",
    "&",
    "|",
    "!",
    "<->",
    ":*",
    "'",
    '"',
    "\\",
    "(",
    "a & | b",
    "-",
    "or",
    "日本語",
    "🙂 deploy",
    "a\x00b",
    "\ud800",
    "x" * 501,
)


async def test_bounded_and_odd_input_gives_a_typed_error_with_nothing_of_it(world: World) -> None:
    """Each odd query either searches or is refused with a code; a refusal says nothing of
    what was sent. So does a limit out of range and a time with no zone."""
    await days(world)
    refused: list[str] = []
    for query in ODD:
        try:
            await found(world, query)
        except SearchRefused as error:
            refused.append(error.code)
            assert str(error) == error.code
    assert refused == ["bad_characters", "bad_characters", "too_long"]
    async with world.engine.connect() as conn, conn.begin():
        await open_reader(conn, world.tenant_id, {OPEN})
        for limit in (-1, 101):
            with pytest.raises(SearchRefused, match="^bad_limit$"):
                await rank_text(conn, "deploy", limit=limit)
        with pytest.raises(SearchRefused, match="^bad_period$"):
            await rank_text(conn, "deploy", limit=5, since=datetime(2026, 12, 1))


async def test_the_stored_words_are_built_for_chunks_older_than_the_migration(
    world: World, data_db: DataDb
) -> None:
    """Down below the migration and up again: the chunks stored before it are found by their
    words, stemmed, with nothing written again."""
    made = await days(world)
    t = data_db.template
    await migrate(t, data_db.name, "downgrade", str(BARRIER.down_revision))
    await migrate(t, data_db.name, "upgrade", t.revision)
    assert await found(world, "deploy") == {made["first"], made["second"], made["third"]}
