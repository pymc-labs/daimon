"""The host's generation contract outside the model's runs.

Every route that writes a notebook gives the publication a generation, the
three routes Daimon's undo calls need the admin secret, and a take-back's kept
result lasts until it is acknowledged, across restarts and a crash between the
kept result and the removal. Driven through the real routes with
``undo_harness``; these are not runs of ``formal/notebook_undo``, so they live
apart from ``test_take_back.py``, whose every test the trace replay expects.

Measured: 7 tests, 1.0 s at ``-n 0``.
"""

from __future__ import annotations

import runpy
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from typing import Any, get_args

import notebook_host.admin as admin_mod
import pytest
from fastapi import APIRouter
from fastapi.routing import APIRoute
from notebook_host.blogs_store import load_blogs
from notebook_host.capability import Op
from notebook_host.generations_store import HISTORY_SECONDS
from notebook_host.lazy_spawn import ensure_running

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


async def test_a_crash_between_the_kept_result_and_the_removal_removes_it_on_the_next_take_back(
    host: Any,
) -> None:
    """The take-back's two steps: ``removed`` is kept, then the host dies before
    it removes the notebook. Live is checked before the kept result, so the
    redrive removes it."""
    h = host
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    result, live = admin_mod._take_back_now(h.state, SLUG, "G1", h.exp_of("G1"))
    assert (result, live) == ("removed", True)
    h.boot()  # the crash: the result is kept, the notebook was never removed
    assert h.links()["G1"].back == "removed"
    assert await h.says("G1") == "live"
    answer = await h.take_back("G1")
    assert (answer["result"], answer["other_live"]) == ("removed", False)
    assert await h.served() == "none"
    assert await h.says("G1") == "published"
