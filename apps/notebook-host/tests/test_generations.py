"""The host's generation contract outside the model's runs.

Every route that writes a notebook gives the publication a generation, the
three routes Daimon's undo calls need the admin secret, a take-back's kept
result lasts until it is acknowledged, a publication that does not commit puts
the earlier notebook back however it ends, start-up's repair is safe to
repeat, a name whose commit marker cannot be read is held, and every disk
write on the publish, rollback, take-back and start-up paths can fail without
breaking the name's invariants. Driven through the real routes with
``undo_harness``; these are not runs of ``formal/notebook_undo``, so they live
apart from ``test_take_back.py``, whose every test the trace replay expects.

Measured: 101 tests, about 7 s at ``-n 0``, over the 5 s a test file aims for
because 81 of them each fail one disk write, then restart the host once or
twice (about 0.07 s each). Finding those writes runs the ten paths once at
import, about 1 s. Nothing waits on a real interval.
"""

from __future__ import annotations

import asyncio
import builtins
import errno
import io
import os
import runpy
import shutil
import sys
import tempfile
import threading
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from types import FrameType
from typing import Any, get_args

import notebook_host.admin as admin_mod
import notebook_host.lazy_spawn as lazy_mod
import pytest
from fastapi import APIRouter, HTTPException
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


async def _record_and_source(h: Any) -> tuple[str | None, bytes]:
    record = load_blogs(h.settings.resolved_blogs_file).get(SLUG)
    source = get_slug_paths(h.settings.data_dir, SLUG).notebook.read_bytes()
    return (record.generation if record is not None else None), source


@pytest.mark.parametrize("saved", [True, False])
async def test_an_unreadable_commit_marker_holds_the_name(host: Any, saved: bool) -> None:
    """Start-up finds a marker it cannot read, with G1's record and G2's source:
    it leaves the source, the saved source and the marker as they are, serves
    nothing there, says ``held`` for every generation, and refuses a take-back,
    an acknowledgement and a publication with 503."""
    h = host
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    paths = get_slug_paths(h.settings.data_dir, SLUG)
    if saved:
        paths.commit_previous.write_bytes(source_of("G1"))
    paths.commit_marker.write_bytes(b"{not json")
    paths.notebook.write_bytes(source_of("G2"))
    h.boot()
    assert await _record_and_source(h) == ("G1", source_of("G2")), "left as it is"
    assert paths.commit_marker.read_bytes() == b"{not json"
    assert paths.commit_previous.exists() is saved
    assert await h.served() == "none", "the record and the source disagree: nothing served"
    assert [await h.says("G1"), await h.says("G2")] == ["held", "held"]
    exp = h.exp_of("G1")
    refused = [
        await h.client.post(
            f"/admin/notebooks/{SLUG}/take-back",
            json={"generation": "G1", "exp": exp},
            headers=ADMIN,
        ),
        await h.client.post(f"/admin/notebooks/{SLUG}/generations/G1/ack", headers=ADMIN),
    ]
    assert [r.status_code for r in refused] == [503, 503]
    assert h.links()["G1"].back is None, "no result kept for a held name"
    g3 = await h.start_upload("G3")
    assert await h.finish_upload(g3) == 503
    assert await _record_and_source(h) == ("G1", source_of("G2"))


async def test_a_committed_publication_whose_marker_cannot_be_read_is_not_rolled_back(
    host: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """G2 commits but its marker is not removed; at the next start-up the marker
    cannot be read. G2's record and source stay, and nothing is served until the
    marker is looked at."""
    h = host
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    real_end = vars(admin_mod)["_end_commit"]
    calls: list[int] = []

    def end_fails_once(paths: Any) -> None:
        calls.append(1)
        if len(calls) == 1:
            raise OSError("disk error")
        real_end(paths)

    monkeypatch.setattr(admin_mod, "_end_commit", end_fails_once)
    g2 = await h.start_upload("G2")
    assert await h.finish_upload(g2) == 200
    assert await h.served() == "G2", "committed, and its process serves it"
    marker = get_slug_paths(h.settings.data_dir, SLUG).commit_marker
    assert marker.exists()
    real_read = Path.read_bytes

    def unreadable(self: Path) -> bytes:
        if self.name == marker.name:
            raise OSError("cannot read")
        return real_read(self)

    with monkeypatch.context() as mp:
        mp.setattr(Path, "read_bytes", unreadable)
        h.boot()
    assert await _record_and_source(h) == ("G2", source_of("G2")), "G2 is not rolled back"
    assert marker.exists()
    assert await h.served() == "none"


async def test_a_failed_pid_snapshot_still_puts_back_the_earlier_notebook(
    host: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The pid list cannot be saved while G2 is published: G2 fails, and the
    rollback, whose own pid snapshot fails too, still puts G1 back, which the
    next visit starts."""
    h = host
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200

    def save_fails(*_: Any) -> None:
        raise OSError("pids write failed")

    with monkeypatch.context() as mp:
        mp.setattr(admin_mod, "save_pids", save_fails)
        g2 = await h.start_upload("G2")
        with pytest.raises(OSError, match="pids write failed"):
            await h.finish_upload(g2)
    assert SLUG not in h.state.processes
    assert await _record_and_source(h) == ("G1", source_of("G1"))
    assert await h.served() == "G1"
    assert await h.says("G2") == "not_published"


async def test_a_failed_unregister_in_a_take_back_serves_nothing_and_asks_again(
    host: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Writing the registry fails after the take-back kept ``removed``: the route
    fails, so Daimon asks again; meanwhile a visit serves nothing, and asking
    again says removed and removes it."""
    h = host
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    real = vars(admin_mod)["unregister_blog"]
    calls: list[int] = []

    def unregister_fails_once(path: Path, slug: str) -> bool:
        calls.append(1)
        if len(calls) == 1:
            raise OSError("disk error")
        return bool(real(path, slug))

    monkeypatch.setattr(admin_mod, "unregister_blog", unregister_fails_once)
    with pytest.raises(OSError, match="disk error"):
        await h.take_back("G1")
    assert h.links()["G1"].back == "removed"
    assert await h.served() == "none"
    answer = await h.take_back("G1")
    assert (answer["result"], answer["other_live"]) == ("removed", False)
    assert load_blogs(h.settings.resolved_blogs_file).get(SLUG) is None
    assert await h.served() == "none"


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


# ---- every disk write, failed in turn -------------------------------------
#
# Each path below (publish, rollback, take-back, start-up) runs once at import
# with every disk write recorded, so a write added to the host later is found
# and failed here with no new test. A write is found at the operating-system
# call (``os.open`` for writing, ``os.replace``, ``os.unlink`` and the rest), and
# named by its call site: the host's own frames from the route down to the
# first helper outside ``admin`` and ``lazy_spawn`` (a store, ``files``,
# ``jail``), with the line each frame is on. One call to that helper is one
# write, however many system calls it makes; a site reached twice in a run is
# two writes. Each test fails one write once and checks, after the failure and
# after a start-up that follows it, that a generation with a kept removed or
# stopped result is not served, that what is served is what the record names,
# and that no earlier record is lost.

_HOST_SRC = Path(admin_mod.__file__).parent
_PATH_FILES = {"admin.py", "lazy_spawn.py"}
_WRITE_FLAGS = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
_WRITE_CALLS = ("replace", "rename", "unlink", "remove", "rmdir", "mkdir")

Site = tuple[str, ...]


@dataclass
class _Writes:
    """The host's disk writes while armed; fails the one named ``fail`` once."""

    armed: bool = False
    fail: Site | None = None
    failed: bool = False
    seen: list[Site] = field(default_factory=list[Site])
    _counts: dict[Site, int] = field(default_factory=dict[Site, int])
    # The helper frame of each write in progress, so its system calls are one write.
    _open: list[tuple[FrameType, Site]] = field(default_factory=list[tuple[FrameType, Site]])

    def _site(self) -> tuple[Site, FrameType] | None:
        frames: list[FrameType] = []
        frame = sys._getframe(2)
        while frame is not None:
            code = frame.f_code
            if Path(code.co_filename).parent == _HOST_SRC and code.co_name != "best_effort":
                frames.append(frame)
            frame = frame.f_back
        key: list[str] = []
        for frame in reversed(frames):
            name = Path(frame.f_code.co_filename).name
            key.append(f"{name[:-3]}.{frame.f_code.co_name}:{frame.f_lineno}")
            if name not in _PATH_FILES:
                key[-1] = key[-1].rsplit(":", 1)[0]
                return tuple(key), frame
        return (tuple(key), frames[0]) if frames else None

    def write(self, call: str) -> None:
        if not self.armed:
            return
        found = self._site()
        if found is None:
            return
        key, leaf = found
        site = next((s for f, s in self._open if f is leaf and s[: len(key)] == key), None)
        if site is None:
            n = self._counts.get(key, 0) + 1
            self._counts[key] = n
            site = key if n == 1 else (*key, f"#{n}")
            self._open.append((leaf, site))
            self.seen.append(site)
        if site == self.fail and not self.failed:
            self.failed = True
            raise OSError(errno.EIO, f"injected failure of {call}")


def _watch(mp: pytest.MonkeyPatch, writes: _Writes) -> None:
    real_open = os.open

    def open_(path: Any, flags: int, *args: Any, **kwargs: Any) -> int:
        if flags & _WRITE_FLAGS:
            writes.write("open")
        return real_open(path, flags, *args, **kwargs)

    mp.setattr(os, "open", open_)
    for call in _WRITE_CALLS:
        real = getattr(os, call)

        def guarded(*args: Any, _real: Any = real, _call: str = call, **kwargs: Any) -> Any:
            # Making a directory that is there changes nothing, and
            # ``mkdir(exist_ok=True)`` swallows the error: not a write.
            if not (_call == "mkdir" and "dir_fd" not in kwargs and os.path.isdir(args[0])):
                writes.write(_call)
            return _real(*args, **kwargs)

        mp.setattr(os, call, guarded)
    real_io_open = io.open

    def io_open(file: Any, mode: str = "r", *args: Any, **kwargs: Any) -> Any:
        if set(mode) & set("wax+"):
            writes.write("open")
        return real_io_open(file, mode, *args, **kwargs)

    mp.setattr(io, "open", io_open)
    mp.setattr(builtins, "open", io_open)


@dataclass(frozen=True)
class _Path:
    name: str
    setup: Callable[[Any], Awaitable[object]]
    run: Callable[[Any], Awaitable[object]]
    # The generation the record names before the run, and the one the run
    # publishes ("A" for an admin's).
    earlier: str | None
    new: str | None = None
    editor: bool = False
    # The run is a start-up: when it fails the host does not start.
    boots: bool = False


async def _upload(h: Any, gen: str, *, editor: bool = False, ready: bool = True) -> None:
    up = await h.start_upload(gen, editor=editor)
    await h.finish_upload(up, ready=ready)


async def _nothing(_h: Any) -> None:
    return None


async def _g1(h: Any) -> None:
    await _upload(h, "G1")
    assert await h.served() == "G1"


async def _crash_inside_commit(h: Any, *, editor: bool) -> None:
    """G1, then G2's commit cut by a crash: its marker, its source, and for an
    editor that was ready, G1's record dropped."""
    await _g1(h)
    await h.start_upload("G2", editor=editor)
    blogs = h.settings.resolved_blogs_file
    paths = get_slug_paths(h.settings.data_dir, SLUG)
    vars(admin_mod)["_begin_commit"](paths, "G2", source_of("G1"), load_blogs(blogs)[SLUG])
    paths.notebook.write_bytes(source_of("G2"))
    if editor:
        unregister_blog(blogs, SLUG)


async def _cut_take_back(h: Any) -> None:
    await _g1(h)
    vars(admin_mod)["_take_back_now"](h.state, SLUG, "G1", h.exp_of("G1"))


async def _admin_publish(h: Any) -> None:
    await h.client.put(
        f"/admin/notebooks/{SLUG}", json={"source": source_of("A").decode()}, headers=ADMIN
    )


async def _take_back(h: Any) -> None:
    await h.client.post(
        f"/admin/notebooks/{SLUG}/take-back",
        json={"generation": "G1", "exp": h.exp_of("G1")},
        headers=ADMIN,
    )


async def _boot(h: Any) -> None:
    h.boot()


_PATHS = [
    _Path("first publication", _nothing, lambda h: _upload(h, "G1"), None, "G1"),
    _Path("re-publish", _g1, lambda h: _upload(h, "G2"), "G1", "G2"),
    _Path("re-publish times out", _g1, lambda h: _upload(h, "G2", ready=False), "G1", "G2"),
    _Path("editor", _g1, lambda h: _upload(h, "G2", editor=True), "G1", "G2", editor=True),
    _Path(
        "editor times out",
        _g1,
        lambda h: _upload(h, "G2", editor=True, ready=False),
        "G1",
        "G2",
        editor=True,
    ),
    _Path("admin re-publish", _g1, _admin_publish, "G1", "A"),
    _Path("take-back", _g1, _take_back, "G1"),
    _Path(
        "start-up after a crash in a commit",
        lambda h: _crash_inside_commit(h, editor=False),
        _boot,
        "G1",
        "G2",
        boots=True,
    ),
    _Path(
        "start-up after a crash in an editor's commit",
        lambda h: _crash_inside_commit(h, editor=True),
        _boot,
        "G1",
        "G2",
        editor=True,
        boots=True,
    ),
    _Path("start-up after a cut take-back", _cut_take_back, _boot, "G1", boots=True),
]
_BY_NAME = {p.name: p for p in _PATHS}


async def _run(path: _Path, root: Path, mp: pytest.MonkeyPatch, writes: _Writes) -> Any:
    h = Host(root, mp)
    await path.setup(h)
    _watch(mp, writes)
    writes.armed = True
    try:
        await path.run(h)
    except Exception:  # the injected failure, as the route or start-up raised it
        if not writes.failed:
            raise
    finally:
        writes.armed = False
    return h


async def _record(path: _Path, root: Path, mp: pytest.MonkeyPatch, writes: _Writes) -> None:
    h = await _run(path, root, mp, writes)
    await h.close()


def _discover() -> list[tuple[str, Site]]:
    """Every write each path makes, in order, from one recorded run of each."""
    found: list[tuple[str, Site]] = []
    for path in _PATHS:
        with tempfile.TemporaryDirectory() as tmp, pytest.MonkeyPatch.context() as mp:
            writes = _Writes()
            asyncio.run(_record(path, Path(tmp) / "host", mp, writes))
        found += [(path.name, site) for site in writes.seen]
    return found


_SITES = _discover()


def _named(generation: str | None) -> str | None:
    return "A" if generation is not None and generation.startswith("admin-") else generation


def _named_record(record: BlogRecord | None) -> str | None:
    return _named(record.generation) if record is not None else None


async def _served(h: Any) -> str:
    try:
        return str(await h.served())
    except HTTPException:
        return "none"


async def _check(h: Any, path: _Path, when: str) -> None:
    served = await _served(h)
    links = h.links()
    record = load_blogs(h.settings.resolved_blogs_file).get(SLUG)
    named = _named_record(record)
    for gen, link in links.items():
        assert not (link.back in ("removed", "stopped") and served == gen), (
            f"{when}: {gen} is served though it was taken back"
        )
    if served != "none":
        np = h.state.processes.get(SLUG)
        source = get_slug_paths(h.settings.data_dir, SLUG).notebook.read_bytes()
        assert source == source_of(served), f"{when}: {served} served from another source"
        editor = record is None and np is not None and np.mode == "edit"
        assert named == served or editor, f"{when}: {served} served under the record of {named}"
    if path.earlier is not None and named != path.earlier:
        taken_back = path.earlier in links and links[path.earlier].back == "removed"
        new = links.get(path.new or "")
        committed = path.new == "A" or (new is not None and new.state == "committed")
        replaced = committed and (named == path.new or (named is None and path.editor))
        # A held name keeps it in the commit marker start-up left for its operator.
        marker = vars(admin_mod)["_read_marker"](
            get_slug_paths(h.settings.data_dir, SLUG).commit_marker
        )
        held = marker is not None and _named_record(marker.previous_record) == path.earlier
        assert taken_back or replaced or held, (
            f"{when}: the earlier record of {path.earlier} is lost"
        )


def test_the_write_finder_finds_writes_on_every_path() -> None:
    """The finder sees the host's writes: none found would make the test below
    pass by checking nothing."""
    for path in _PATHS:
        assert any(name == path.name for name, _ in _SITES), f"no write found on {path.name}"
    leaves = {site[-1] for _, site in _SITES}
    for known in (
        "blogs_store.register_blog",
        "generations_store.take_back",
        "files.write_private_file",
    ):
        assert any(leaf.startswith(known) for leaf in leaves), f"{known} not found"


@pytest.mark.parametrize(
    ("path_name", "site"), _SITES, ids=[f"{n}: {' > '.join(s)}" for n, s in _SITES]
)
async def test_a_failed_write_keeps_the_names_invariants(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, path_name: str, site: Site
) -> None:
    path = _BY_NAME[path_name]
    writes = _Writes(fail=site)
    h = await _run(path, tmp_path / "host", monkeypatch, writes)
    try:
        assert writes.failed, f"the write {site} was not reached: the paths changed"
        if not path.boots:
            await _check(h, path, "after the failure")
        marker = get_slug_paths(h.settings.data_dir, SLUG).commit_marker
        kept = tmp_path / "at-failure"
        if marker.exists():
            shutil.copytree(h.root, kept)
        h.boot()
        await _check(h, path, "after a start-up")
        if kept.exists():  # and a start-up that cannot read the marker left
            shutil.rmtree(h.root)
            shutil.copytree(kept, h.root)
            real_read = Path.read_bytes

            def unreadable(self: Path) -> bytes:
                if self.name == marker.name:
                    raise OSError(errno.EIO, "cannot read")
                return real_read(self)

            with monkeypatch.context() as mp:
                mp.setattr(Path, "read_bytes", unreadable)
                h.boot()
            await _check(h, path, "after a start-up that cannot read the marker")
    finally:
        await h.close()
