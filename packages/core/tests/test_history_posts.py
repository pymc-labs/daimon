"""Copied company posts in the history store's one search, release and status.

A public post of the company page is found, opened and counted from every place Daimon can
decide, only while the posts copy is fresh, and only as its text now. The copy is written by
the store's own write functions, as the worker does (`test_posts_source` runs the worker's
pass on it).
"""

from __future__ import annotations

# pyright: reportPrivateUsage=false
import ast
import uuid
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from daimon.core import history_search
from daimon.core.call_place import CallPlace
from daimon.core.history_copy import POSTS_UNIT
from daimon.core.history_search import Filters, Found
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

from . import test_history_search as chat
from .stores.test_discord_raw_facts import GENERAL, SMALL
from .test_history_search import MIGRATIONS, Copy, _axis, _dm, _room
from .test_history_store import _one, _run

copy = chat.copy  # the copied chat corpus, as the chat search's tests use it
P1, P2 = "urn:li:share:7001", "urn:li:ugcPost:7002"


def _post(post: str, words: str, *, title: str = "", at: str = "now()") -> Any:
    async def step(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        await conn.execute(
            text(
                f"SELECT {schema}.put_post(:t, :u, :id, {at}, :title, :words,"
                f" {schema}.next_stamp())"
            ),
            {"t": tenant, "u": POSTS_UNIT, "id": post, "title": title, "words": words},
        )

    return step


def _sql(sql: str, **params: Any) -> Any:
    async def step(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        await conn.execute(text(sql.format(s=schema)), {"t": tenant, "u": POSTS_UNIT, **params})

    return step


def _complete(started: str = "now()") -> Any:
    return _sql(
        "SELECT {s}.put_posts_listed(:t, :u, '{{}}', false),"
        f" {{s}}.end_pass(:t, 'posts', :u, {{s}}.next_stamp(), true, {started}, NULL)"
    )


async def _copied(copy: Copy) -> None:
    await copy.write(
        _post(P1, "The budget for the offsite is approved."),
        _post(P2, "We are growing the team.", title="Hiring engineers"),
        _complete(),
        lock="posts",
    )


async def _found(copy: Copy, place: CallPlace, query: str = "budget", **filters: Any) -> Found:
    return await history_search.search(copy.ask(place), query, Filters(**filters), limit=10)


def _posts(found: Found) -> list[str]:
    return sorted(part.post for part in found.posts)


async def _status(copy: Copy) -> dict[str, history_search.RoomCopy]:
    return {r.room: r for r in await history_search.copy_status(copy.ask(_room(copy, SMALL)))}


async def test_a_company_post_is_found_from_every_place(copy: Copy) -> None:
    """The team room, the narrow room and a DM all find the post, with its link and its
    article's title; a search for a room or a person finds chat only. The receipt counts
    each released post."""
    await _copied(copy)
    for place in (_room(copy, GENERAL), _room(copy, SMALL), _dm(copy)):
        assert _posts(await _found(copy, place)) == [P1]
    (post,) = (await _found(copy, _room(copy, SMALL), "hiring")).posts
    assert (post.post, post.title, post.text) == (
        P2,
        "Hiring engineers",
        "We are growing the team.",
    )
    assert post.link == f"https://www.linkedin.com/feed/update/{P2}/" and post.matched
    assert _posts(await _found(copy, _dm(copy), room=(GENERAL,))) == []
    assert _posts(await _found(copy, _dm(copy), author="730000000000000001")) == []
    counted = await copy.one(
        "SELECT count(*) FROM {s}.receipt_items r JOIN {s}.parts p ON p.id = r.part_id"
        " WHERE p.origin = 'posts'"
    )
    assert counted == [(4,)], "each released post is on its receipt"


async def test_posts_show_only_while_their_copy_is_complete_and_fresh(copy: Copy) -> None:
    """Nothing of the posts is listed in the status until a listing begins; then they are
    being copied and show nothing; once complete they are searchable; a copy older than a
    day shows nothing and is stale. A key that needs connecting again, and keys for two
    pages, say so."""
    await copy.write(_post(P1, "The budget is approved."), lock="posts")
    assert POSTS_UNIT not in await _status(copy), "no posts listed before any listing"
    await copy.write(_sql("SELECT {s}.put_posts_listed(:t, :u, '{{}}', true)"), lock="posts")
    assert (await _status(copy))[POSTS_UNIT].state == "copying"
    assert _posts(await _found(copy, _dm(copy))) == []

    await copy.write(_complete(), lock="posts")
    status = (await _status(copy))[POSTS_UNIT]
    assert (status.state, status.posts, status.meetings) == ("shown", True, False)
    assert _posts(await _found(copy, _dm(copy))) == [P1]

    await copy.write(
        _sql("UPDATE {s}.passes SET complete_at = now() - interval '25 hours' WHERE unit = :u")
    )
    assert _posts(await _found(copy, _dm(copy))) == []
    assert (await _status(copy))[POSTS_UNIT].state == "stale"
    for note in ("sign_in", "two_pages"):
        await copy.write(_sql("UPDATE {s}.passes SET note = :n WHERE unit = :u", n=note))
        assert (await _status(copy))[POSTS_UNIT].state == note


async def test_an_edit_shows_its_new_text_at_once_and_a_removal_is_at_once(copy: Copy) -> None:
    """An edited post is found by its new words at once, never its old ones; the same copy
    again writes nothing. A dropped post, and one a whole listing did not show, go at
    once."""
    await _copied(copy)
    place = _dm(copy)
    when = "timestamptz '2026-11-02 09:00Z'"
    await copy.write(_post(P1, "The offsite moved to spring.", at=when), lock="posts")
    assert _posts(await _found(copy, place)) == []
    assert _posts(await _found(copy, place, "spring")) == [P1]
    unchanged = await copy.one(
        "SELECT stamp FROM {s}.items WHERE ext_id = :p", p=P1
    )  # fmt: skip
    await copy.write(_post(P1, "The offsite moved to spring.", at=when), lock="posts")
    assert await copy.one("SELECT stamp FROM {s}.items WHERE ext_id = :p", p=P1) == unchanged

    await copy.write(_sql("SELECT {s}.drop_post(:t, :p)", p=P1), lock="posts")
    assert _posts(await _found(copy, place, "spring")) == []
    await copy.write(
        _sql("SELECT {s}.put_posts_listed(:t, :u, ARRAY['elsewhere'], true),"
             " {s}.sweep_posts(:t, :u)"),
        lock="posts",
    )  # fmt: skip
    assert _posts(await _found(copy, place, "hiring")) == []
    assert await copy.one("SELECT count(*) FROM {s}.parts WHERE origin = 'posts'") == [(0,)]


async def test_a_post_opens_whole_from_any_place(copy: Copy) -> None:
    await _copied(copy)
    (part,) = (await _found(copy, _room(copy, GENERAL))).posts
    opened = await history_search.open_window(copy.ask(_room(copy, SMALL)), part.window)
    assert [p.text for p in opened.posts] == [part.text] and opened.more_after is None
    assert opened.windows == () and opened.meetings == ()


async def test_meaning_finds_a_post_and_an_edit_empties_its_vector(copy: Copy) -> None:
    """A post gets its vector on the same path as a chat window, under the posts source's
    meaning lock, with its article's title first, and is then found by meaning alone. An
    edit empties its vector with the old text."""
    await chat._needs_pgvector(copy)
    await _copied(copy)

    async def embed(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        rows = await conn.execute(
            text(f"SELECT id, version, body FROM {schema}.unembedded(:t, 'posts', 10)"),
            {"t": tenant},
        )
        bodies: list[str] = []
        for part, version, body in rows.all():
            bodies.append(body)
            await conn.execute(
                text(f"SELECT {schema}.put_vector(:t, 'posts', :p, :v, CAST(:e AS real[]))"),
                {"t": tenant, "p": part, "v": version, "e": _axis(9)},
            )
        assert "Hiring engineers\nWe are growing the team." in bodies

    await copy.write(embed, lock="posts/meaning")

    async def meaning(_words: str) -> list[float]:
        return _axis(9)

    ask = replace(copy.ask(_room(copy, SMALL)), meaning=meaning)
    found = await history_search.search(ask, "a celebration", Filters(), limit=10)
    assert _posts(found) == [P1, P2]
    await copy.write(_post(P1, "New words."), lock="posts")
    left = await copy.one(
        "SELECT count(embedding) FROM {s}.parts p JOIN {s}.items i ON i.id = p.item_id"
        " WHERE i.ext_id = :p", p=P1,
    )  # fmt: skip
    assert left == [(0,)]


async def test_the_earlier_search_release_and_status_never_return_a_post(copy: Copy) -> None:
    """The release before this one never passes the posts unit, so no post reaches it, and
    the functions it calls with no posts answer as before."""
    await _copied(copy)
    async with copy.engine.begin() as conn:
        await conn.execute(text("SELECT set_config('daimon.tenant_id', :t, true)"), {"t": str(copy.tenant)})  # fmt: skip
        parts = await conn.execute(
            text(
                f"SELECT p.origin FROM {copy.schema}.search(CAST(:t AS uuid), '{{}}', '{{}}',"
                " 'budget', NULL::real[], NULL, NULL, NULL, NULL, 10) s"
                f" JOIN {copy.schema}.parts p ON p.id = s.part_id"
            ),
            {"t": copy.tenant},
        )
        assert parts.all() == []
        status = await conn.execute(
            text(f"SELECT unit FROM {copy.schema}.status(CAST(:t AS uuid), '{{}}', NULL)"),
            {"t": copy.tenant},
        )
        assert status.all() == []


async def test_the_posts_migration_undoes_and_redoes_cleanly(db_session: AsyncSession) -> None:
    if await _one(db_session, "SELECT to_regprocedure('history.posts_kept(uuid,text)') IS NULL"):
        pytest.skip("the test database is not at this migration")
    connection = await db_session.connection()
    callers = await _one(db_session, "SELECT count(*) FROM history.callers")
    takes = "SELECT prosrc LIKE '%posts%' FROM pg_proc WHERE oid = CAST('history.status(uuid,text[],text[])' AS regprocedure)"  # fmt: skip
    assert await _one(db_session, takes) is True
    await connection.run_sync(_run(MIGRATIONS[6].downgrade))
    assert await _one(db_session, "SELECT to_regprocedure('history.put_post(uuid,text,text,timestamptz,text,text,bigint)')") is None  # fmt: skip
    assert await _one(db_session, takes) is False, "the meetings body is back"
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers - 5
    await connection.run_sync(_run(MIGRATIONS[6].upgrade))
    assert await _one(db_session, takes) is True
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers


#: Who names each read of the company page key, other than where it is defined.
PAGE_KEY_CALLERS: dict[str, set[str]] = {
    "company_page_key": {"daimon.adapters.history_sync.worker"},
    "workspace_page_key": {"daimon.core.history_copy"},
    "renew_page_key": {"daimon.adapters.history_sync.posts_source"},
    "read_shared_keys": {"daimon.core.key_home"},
}


def test_only_the_posts_worker_reads_the_company_page_key() -> None:
    """Found from the code: the store's read only from the key home, the key home's only
    from the copy's key read, and that only from the posts worker."""
    root = Path(__file__).parents[3] / "packages"
    found: dict[str, set[str]] = {name: set() for name in PAGE_KEY_CALLERS}
    for path in sorted(root.rglob("daimon/**/*.py")):
        parts = path.relative_to(root).with_suffix("").parts
        source = path.read_text()
        if "tests" in parts or not any(name in source for name in found):
            continue
        for node in ast.walk(ast.parse(source)):
            names = (
                [node.attr] if isinstance(node, ast.Attribute)
                else [node.id] if isinstance(node, ast.Name)
                else [a.name for a in node.names] if isinstance(node, ast.ImportFrom)
                else []
            )  # fmt: skip
            for name in names:
                if name in found:
                    found[name].add(".".join(parts[parts.index("daimon") :]))
    assert found == PAGE_KEY_CALLERS
