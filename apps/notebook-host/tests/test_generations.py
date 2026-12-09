"""The host's generation contract outside the model's runs.

Every route that writes a notebook gives the publication a generation, the
three routes Daimon's undo calls need the admin secret, a take-back's kept
result lasts until it is acknowledged, a publication that does not commit puts
the earlier notebook back however it ends, and start-up's repair is safe to
repeat. Driven through the real routes with ``undo_harness``; these are not
runs of ``formal/notebook_undo``, so they live apart from
``test_take_back.py``, whose every test the trace replay expects.

Measured: 16 tests, about 1.7 s at ``-n 0``.
"""

from __future__ import annotations

import asyncio
import runpy
import threading
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from typing import Any, get_args

import notebook_host.admin as admin_mod
import notebook_host.lazy_spawn as lazy_mod
import pytest
from fastapi import APIRouter
from fastapi.routing import APIRoute
from notebook_host.blogs_store import BlogRecord, load_blogs, unregister_blog
from notebook_host.capability import Op
from notebook_host.generations_store import HISTORY_SECONDS
from notebook_host.jail import get_slug_paths
from notebook_host.lazy_spawn import ensure_running, sweep_once

harness = runpy.run_path(str(Path(__file__).parent / "undo_harness.py"))
Host = harness["Host"]
ADMIN: dict[str, str] = harness["ADMIN"]
SLUG: str = harness["SLUG"]
LINK_SECONDS: int = harness["LINK_SECONDS"]
mint: Callable[..., str] = harness["mint"]
source_of: Callable[[str], bytes] = harness["source_of"]


@pytest.fixture
async def host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    h = Host(tmp_path, monkeypatch)
    yield h
    await h.close()


def _writes_a_notebook(route: APIRoute) -> bool:
    """A route writes a notebook when its handler calls ``_publish``, the one
    step every publication goes through."""
    return "_publish" in route.endpoint.__code__.co_names


def _live_generation(h: Any, slug: str) -> str:
    """The generation the host serves at ``slug``: the record's, which must
    agree with the process's, or the editor's process alone."""
    np = h.state.processes[slug]
    record = load_blogs(h.settings.resolved_blogs_file).get(slug)
    if np.mode == "edit":
        assert record is None, "an editor has no record"
    else:
        assert record is not None and record.generation == np.generation
    return str(np.generation)


async def _through_admin_notebooks(h: Any) -> list[tuple[str, str]]:
    seen: list[tuple[str, str]] = []
    for slug, editable in (("admin-run", False), ("admin-edit", True)):
        r = await h.client.put(
            f"/admin/notebooks/{slug}",
            json={"source": source_of("A").decode(), "editable": editable},
            headers=ADMIN,
        )
        assert r.status_code == 200, r.text
        seen.append((str(r.json()["generation"]), _live_generation(h, slug)))
    return seen


async def _through_admin_blogs(h: Any) -> list[tuple[str, str]]:
    r = await h.client.put(
        "/admin/blogs/admin-blog", json={"source": source_of("A").decode()}, headers=ADMIN
    )
    assert r.status_code == 200, r.text
    return [(str(r.json()["generation"]), _live_generation(h, "admin-blog"))]


async def _through_upload_links(h: Any) -> list[tuple[str, str]]:
    seen: list[tuple[str, str]] = []
    for op in (o for o in get_args(Op) if o != "data"):
        jti, slug = f"G-{op}", f"up-{op}"
        token = mint(jti, exp=h.exp_of(jti), op=op, slug=slug)
        r = await h.client.put(f"/upload/{token}", content=source_of(jti))
        assert r.status_code == 200, r.text
        seen.append((jti, _live_generation(h, slug)))
    return seen


_DRIVERS: dict[tuple[str, str], Callable[[Any], Awaitable[list[tuple[str, str]]]]] = {
    ("PUT", "/admin/notebooks/{slug}"): _through_admin_notebooks,
    ("PUT", "/admin/blogs/{slug}"): _through_admin_blogs,
    ("PUT", "/upload/{token}"): _through_upload_links,
}


async def test_every_publishing_route_records_a_generation(host: Any) -> None:
    """Found from the live router: each route that writes a notebook, through each
    of its modes, records the generation it answered on the record or process."""
    h = host
    routes = [r for r in admin_mod.create_admin_router(h.state).routes if isinstance(r, APIRoute)]
    publishing = {(m, r.path) for r in routes if _writes_a_notebook(r) for m in r.methods}
    assert publishing, "no route calls _publish: the finder is broken"
    missing = publishing - set(_DRIVERS)
    assert not missing, f"publishing routes with no driver here: {sorted(missing)}"
    stray = [r.path for r in routes if "_spawn_tracked" in r.endpoint.__code__.co_names]
    assert not stray, f"routes that write a notebook around _publish: {stray}"
    for key in sorted(publishing):
        for answered, live in await _DRIVERS[key](h):
            assert answered and answered == live, key
            if key[1].startswith("/admin/"):
                assert answered.startswith("admin-"), "an admin route's own generation"
    # A stopped read-only notebook started again on a visit keeps its record's
    # generation (``lazy_spawn``), the one path that publishes nothing new.
    h.state.processes.clear()
    await ensure_running(h.state, "up-notebook", now=h.now())
    assert _live_generation(h, "up-notebook") == "G-notebook"


async def test_all_three_routes_refuse_without_the_admin_secret(host: Any) -> None:
    h = host
    undo = APIRouter()
    admin_mod._add_generation_routes(undo, h.state, lambda _authorization: None)
    routes = [r for r in undo.routes if isinstance(r, APIRoute)]
    assert len(routes) == 3
    for route in routes:
        (method,) = route.methods
        path = route.path.format(slug=SLUG, generation="G1")
        for headers in ({}, {"Authorization": "Bearer wrong"}):
            r = await h.client.request(
                method,
                path,
                params={"exp": 0},
                json={"generation": "G1", "exp": 0},
                headers=headers,
            )
            assert r.status_code == 401, (method, path, headers)
    assert not h.links(), "a refused call records nothing"


async def test_a_generation_of_another_name_is_refused_by_all_three_routes(host: Any) -> None:
    """Each route holds only its own name's lock, so it never acts on a link of
    another name: an in-flight upload there is not stopped, nor its record read."""
    h = host
    g1 = await h.start_upload("G1")
    other = f"/admin/notebooks/not-{SLUG}"
    answers = [
        await h.client.post(
            f"{other}/take-back", json={"generation": "G1", "exp": h.exp_of("G1")}, headers=ADMIN
        ),
        await h.client.post(f"{other}/generations/G1/ack", headers=ADMIN),
        await h.client.get(
            f"{other}/generations/G1", params={"exp": h.exp_of("G1")}, headers=ADMIN
        ),
    ]
    assert [r.status_code for r in answers] == [409, 409, 409]
    assert h.links()["G1"].back is None, "nothing kept for the other name"
    assert await h.finish_upload(g1) == 200
    assert await h.served() == "G1"


async def test_a_kept_result_survives_a_restart_until_it_is_acknowledged(host: Any) -> None:
    h = host
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    assert (await h.take_back("G1"))["result"] == "removed"
    h.boot()
    h.advance(LINK_SECONDS + HISTORY_SECONDS + 1)
    g2 = await h.start_upload("G2")  # an admission prunes what is due
    assert await h.finish_upload(g2) == 200
    assert h.links()["G1"].back == "removed"
    assert (await h.take_back("G1"))["result"] == "removed"
    assert await h.served() == "G2", "asking again removes nothing else"
    assert await h.ack("G1") is True
    assert "G1" not in h.links()


async def test_an_acknowledgement_is_safe_to_repeat(host: Any) -> None:
    h = host
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    assert (await h.take_back("G1"))["result"] == "removed"
    assert [await h.ack("G1"), await h.ack("G1")] == [True, True]
    assert (await h.take_back("G1"))["result"] == "removed", "kept until its history ends"
    h.advance(LINK_SECONDS + HISTORY_SECONDS + 1)
    assert await h.ack("G1") is True  # due now, so pruned
    assert await h.ack("G1") is False, "nothing left to acknowledge"
    assert (await h.take_back("G1"))["result"] == "gone"


async def test_an_unknown_generation_is_not_acknowledged(host: Any) -> None:
    h = host
    assert await h.ack("never-made") is False
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    assert await h.ack("G1") is False, "a link with no take-back has nothing to acknowledge"
    assert set(h.links()) == {"G1"} and h.links()["G1"].acked is False


async def test_a_visit_never_starts_a_notebook_whose_generation_was_taken_back(
    host: Any,
) -> None:
    """The record outlived the take-back's kept result (its removal never ran):
    a visit serves nothing rather than start it."""
    h = host
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    result, live = vars(admin_mod)["_take_back_now"](h.state, SLUG, "G1", h.exp_of("G1"))
    assert (result, live) == ("removed", True)
    h.state.processes.clear()
    assert load_blogs(h.settings.resolved_blogs_file)[SLUG].generation == "G1"
    assert await h.served() == "none"


async def _published_then_held(h: Any, gen: str) -> Any:
    """G1 published; ``gen``'s upload sent and held inside its readiness wait."""
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    up = await h.start_upload(gen)
    h.hold = asyncio.Event()
    h.spawned.clear()
    up.release.set()
    for _ in range(500):
        if h.spawned.is_set():
            break
        await asyncio.sleep(0)
    assert h.spawned.is_set(), "the commit never started"
    return up


async def test_a_cancelled_publish_leaves_the_earlier_notebook(host: Any) -> None:
    """The request is cancelled while G2 waits to be ready: G2's process is
    stopped and untracked, and G1 is what a visit gets."""
    h = host
    g2 = await _published_then_held(h, "G2")
    g2.task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await g2.task
    h.hold = None
    assert SLUG not in h.state.processes, "G2's process is stopped and untracked"
    assert await h.served() == "G1"
    assert await h.says("G2") == "not_published"


async def test_a_failed_record_write_rolls_the_publication_back(
    host: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """G2 is ready, and writing its record fails: G2 is stopped, G1's record and
    source go back, and G2's link is refused."""
    h = host
    real = vars(admin_mod)["register_blog"]

    def failing(path: Path, record: BlogRecord) -> None:
        if record.generation == "G2":
            raise OSError("disk full")
        real(path, record)

    monkeypatch.setattr(admin_mod, "register_blog", failing)
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    g2 = await h.start_upload("G2")
    with pytest.raises(OSError, match="disk full"):
        await h.finish_upload(g2)
    assert SLUG not in h.state.processes
    assert load_blogs(h.settings.resolved_blogs_file)[SLUG].generation == "G1"
    assert await h.served() == "G1"
    assert await h.says("G2") == "not_published"


async def test_an_editor_reap_never_removes_a_newer_publications_files(
    host: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The sweep reaps a dead editor and is held inside its kill while G2 is
    published at the name. G2 waits for the reap, and keeps its files."""
    h = host
    editor = await h.start_upload("G1", editor=True)
    assert await h.finish_upload(editor) == 200
    h.state.processes[SLUG].process.dead = True
    entered, gate = threading.Event(), threading.Event()

    def held_kill(np: Any) -> None:
        entered.set()
        assert gate.wait(5), "the test never let the kill finish"
        np.process.dead = True

    monkeypatch.setattr(lazy_mod, "kill", held_kill)
    sweep = asyncio.create_task(sweep_once(h.state, now=h.now()))
    assert await asyncio.to_thread(entered.wait, 5)
    g2 = await h.start_upload("G2")
    published = asyncio.create_task(h.finish_upload(g2))
    for _ in range(50):
        await asyncio.sleep(0)
    gate.set()
    assert [r["slug"] for r in (await sweep).reaped] == [SLUG]
    assert await published == 200
    assert get_slug_paths(h.settings.data_dir, SLUG).notebook.read_bytes() == source_of("G2")
    assert await h.served() == "G2"


class _Crash(Exception):
    pass


@pytest.mark.parametrize("cut_before", ["register_blog", "_end_commit"])
async def test_a_recovery_cut_short_is_finished_by_the_next_start_up(
    host: Any, monkeypatch: pytest.MonkeyPatch, cut_before: str
) -> None:
    """An editor G2 was ready and had dropped G1's record when the host died.
    Start-up dies too, before the record goes back or before the marker is
    removed; the next start-up puts back both the record and the source."""
    h = host
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    blogs = h.settings.resolved_blogs_file
    record = load_blogs(blogs)[SLUG]
    paths = get_slug_paths(h.settings.data_dir, SLUG)
    vars(admin_mod)["_begin_commit"](paths, "G2", source_of("G1"), record)
    paths.notebook.write_bytes(source_of("G2"))
    unregister_blog(blogs, SLUG)
    real = vars(admin_mod)[cut_before]
    calls: list[int] = []

    def cut(*args: Any, **kwargs: Any) -> Any:
        calls.append(1)
        if len(calls) == 1:
            raise _Crash
        return real(*args, **kwargs)

    monkeypatch.setattr(admin_mod, cut_before, cut)
    with pytest.raises(_Crash):
        admin_mod.recover_commits(h.settings)
    assert admin_mod.recover_commits(h.settings) == [SLUG]
    assert load_blogs(blogs).get(SLUG) == record
    assert paths.notebook.read_bytes() == source_of("G1")
    assert not (paths.root / ".commit.json").exists()


@pytest.mark.parametrize("saved", [True, False])
async def test_an_unreadable_commit_marker_never_deletes_the_source(host: Any, saved: bool) -> None:
    """A marker that does not parse: the saved source goes back when there is
    one, and otherwise the source is left as it is."""
    h = host
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    paths = get_slug_paths(h.settings.data_dir, SLUG)
    if saved:
        (paths.root / ".commit-previous.py").write_bytes(source_of("G1"))
    (paths.root / ".commit.json").write_bytes(b"{not json")
    paths.notebook.write_bytes(source_of("G2"))
    assert admin_mod.recover_commits(h.settings) == [SLUG]
    assert paths.notebook.read_bytes() == source_of("G1" if saved else "G2")
    assert not (paths.root / ".commit.json").exists()


async def _state_of(h: Any, generation: str, *, exp: int) -> str:
    r = await h.client.get(
        f"/admin/notebooks/{SLUG}/generations/{generation}", params={"exp": exp}, headers=ADMIN
    )
    assert r.status_code == 200, r.text
    return str(r.json()["state"])


async def test_the_state_of_an_admins_publication(host: Any) -> None:
    """An admin's editor is live while its process runs, though it has no
    record; once replaced, its generation has no link, so the host cannot
    tell: ``unknown``, never ``not_published``."""
    h = host
    elapsed = int(h.now()) - 1
    answers: list[str] = []
    for editable in (True, False):
        r = await h.client.put(
            f"/admin/notebooks/{SLUG}",
            json={"source": source_of("A").decode(), "editable": editable},
            headers=ADMIN,
        )
        assert r.status_code == 200, r.text
        answers.append(str(r.json()["generation"]))
    editor, read_only = answers
    assert await _state_of(h, read_only, exp=elapsed) == "live"
    assert await _state_of(h, editor, exp=elapsed) == "unknown"
    r = await h.client.put(
        f"/admin/notebooks/{SLUG}",
        json={"source": source_of("A").decode(), "editable": True},
        headers=ADMIN,
    )
    assert r.status_code == 200, r.text
    assert await _state_of(h, str(r.json()["generation"]), exp=elapsed) == "live"
    assert await _state_of(h, read_only, exp=elapsed) == "unknown"
    r = await h.client.post(
        f"/admin/notebooks/{SLUG}/take-back",
        json={"generation": read_only, "exp": int(h.now()) + LINK_SECONDS},
        headers=ADMIN,
    )
    assert r.json()["result"] == "gone", "never a link, so never an unused one to stop"


async def test_a_data_file_of_another_publication_lands_while_one_is_taken_back(
    host: Any,
) -> None:
    """G1 is taken back and G2 published at the name: a data file bound to G1 is
    refused, one bound to G2 lands."""
    h = host
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    assert (await h.take_back("G1"))["result"] == "removed"
    g2 = await h.start_upload("G2")
    assert await h.finish_upload(g2) == 200
    data = get_slug_paths(h.settings.data_dir, SLUG).data / "table.csv"
    d1 = await h.start_upload("D1", bound="G1")
    assert await h.finish_upload(d1) == 409
    assert not data.exists()
    d2 = await h.start_upload("D2", bound="G2")
    assert await h.finish_upload(d2) == 200
    assert data.read_bytes() == source_of("D2")
