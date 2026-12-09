"""Replay formal/notebook_undo's counterexamples and witnesses against the real notebook host.

Each named test is one counterexample or witness of the model, run through the
real admin and upload routes (``undo_harness``, which also says where a visit
and a restart stand in for the proxy and the app's start-up). The last test runs
every ordering of two uploads and one undo, with restarts and failed commits,
and checks the model's invariants on each real run. With
``NOTEBOOK_UNDO_TRACES=<file>`` every run's steps are written out, for
``formal/notebook_undo/trace_check.py`` to replay through TLC. Traces need one
process (``-n 0``): the file also names every run this module defines, and the
replay refuses a file that lacks one.

Every ``test_*`` function here is a run the replay expects, so a test that is
not a run of the model belongs in ``test_generations.py``.

Measured: 31 tests, about 22 s at ``-n 0``, over the 5 s a test file aims for
because the sweep is 270 real host runs. No run waits on a real interval (the
clock, readiness and the body timeout are injected); each sweep variant is 30
runs and takes under 3 s, and every named test under 0.1 s.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import os
import runpy
import shutil
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any, cast

import pytest

harness = runpy.run_path(str(Path(__file__).parent / "undo_harness.py"))
Host = harness["Host"]
ADMIN: dict[str, str] = harness["ADMIN"]
SLUG: str = harness["SLUG"]
LINK_SECONDS: int = harness["LINK_SECONDS"]

TRACES: list[dict[str, object]] = []
NO_DATA = {"WithData": False, "EditorG2": False}


def _expected_runs() -> list[str]:
    """Every run id this module defines: each named test, and each ordering of
    the sweep under each variant."""
    named = [n for n in globals() if n.startswith("test_") and n != _SWEEP]
    return named + [f"{o} {v[0]}" for v in VARIANTS for o in sorted(set(_orders()))]


@pytest.fixture(scope="module", autouse=True)
def _write_traces() -> Iterator[None]:
    out = os.environ.get("NOTEBOOK_UNDO_TRACES")
    if out and os.environ.get("PYTEST_XDIST_WORKER"):
        pytest.fail("NOTEBOOK_UNDO_TRACES needs one process: run pytest with -n 0")
    yield
    if out:
        Path(out).write_text(json.dumps({"expected": _expected_runs(), "runs": TRACES}))


@pytest.fixture
async def host(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest
) -> AsyncIterator[Any]:
    h = Host(tmp_path, monkeypatch)
    h.consts = dict(NO_DATA)
    yield h
    name = cast("str", request.node.name)  # pyright: ignore[reportUnknownMemberType]
    TRACES.append({"id": name, "consts": h.consts, "events": h.events})
    await h.close()


async def test_undo_leaves_a_newer_publication_at_the_name(host: Any) -> None:
    """UnsafeByName: a newer notebook made another way stays."""
    h = host
    await h.publish_admin()
    g2 = await h.start_upload("G2")  # another turn, or the feature off: no journal row
    assert await h.finish_upload(g2) == 200
    answer = await h.take_back("G1")
    assert answer == {"slug": SLUG, "generation": "G1", "result": "stopped", "other_live": True}
    assert await h.served() == "G2"
    late = await h.start_upload("G1")  # G1's link was never used; now it never will be
    assert await h.finish_upload(late) == 409
    assert await h.says("G1") == "not_published"


async def test_delete_by_name_removes_whatever_is_there(host: Any) -> None:
    """Why a take-back must not call DELETE /admin/notebooks/{slug}: it deletes by name."""
    h = host
    g2 = await h.start_upload("G2")
    assert await h.finish_upload(g2) == 200
    r = await h.client.delete(f"/admin/notebooks/{SLUG}", headers=ADMIN)
    h.events.append({"a": "AdminDelete"})
    assert r.json()["deleted"] is True
    assert await h.served() == "none"


async def test_an_upload_taken_back_after_admission_never_commits(host: Any) -> None:
    """UnsafeLateCommit and WitnessRacedUpload: an upload let in before the take-back."""
    h = host
    g1 = await h.start_upload("G1")  # admitted; its body still arriving
    g2 = await h.start_upload("G2")
    assert await h.finish_upload(g2) == 200
    assert (await h.take_back("G1"))["result"] == "stopped"
    assert await h.finish_upload(g1) == 409
    assert await h.served() == "G2"
    assert await h.says("G1") == "not_published"


async def test_a_take_back_waits_for_a_commit_in_progress(host: Any) -> None:
    """The lock: an undo pressed while G1 commits runs after it and removes it."""
    h = host
    g1 = await h.start_upload("G1")
    h.hold = asyncio.Event()
    g1.release.set()
    for _ in range(500):
        if h.spawned.is_set():
            break
        await asyncio.sleep(0)
    pressed = asyncio.create_task(h.take_back("G1"))
    for _ in range(50):
        await asyncio.sleep(0)
    assert not pressed.done(), "the take-back must wait for the slug lock"
    h.hold.set()
    h.hold = None
    assert (await g1.task).status_code == 200
    assert (await pressed)["result"] == "removed"
    assert await h.served() == "none"
    assert await h.says("G1") == "published"


async def test_a_live_notebook_is_taken_back_after_its_history_is_gone(host: Any) -> None:
    """UnsafeHistoryFirst, UnsafeForgetOnTakeBack, WitnessForgottenLive: live past
    its kept history, including a host restart before the undo."""
    from notebook_host.generations_store import HISTORY_SECONDS

    h = host
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    h.advance(300 + HISTORY_SECONDS + 1)  # G1's link expired long ago
    g2 = await h.start_upload("G2")  # any admission prunes old records
    assert "G1" not in h.links()
    assert await h.finish_upload(g2, ready=False) == 504  # and G1 stays live
    h.boot()
    assert await h.says("G1") == "live"
    assert (await h.take_back("G1"))["result"] == "removed"
    assert await h.says("G1") == "published"
    assert await h.served() == "none"
    assert (await h.take_back("G1", press="p2"))["result"] == "removed"


async def test_history_is_kept_while_an_upload_is_in_flight(host: Any) -> None:
    """UnsafePruneAtExpiry: consumed.json forgets an upload at expiry, even one
    still sending its body; generations.json does not."""
    from notebook_host import generations_store as store
    from notebook_host.consumed_store import load_consumed, prune_consumed

    h = host
    g1 = await h.start_upload("G1")
    far = int(h.now()) + 300 + store.HISTORY_SECONDS + 1
    assert "G1" not in prune_consumed(load_consumed(h.settings.resolved_consumed_file), now=far)
    assert store._prune(h.links(), now=far)["G1"].state == "admitted"  # pyright: ignore[reportPrivateUsage]
    assert await h.finish_upload(g1) == 200


async def test_a_republish_that_times_out_leaves_the_old_notebook_served(host: Any) -> None:
    """UnsafeKeepSource. Uses only routes the host had before generations, so it
    runs on that host too, where it fails: the timed-out source is what the next
    visit gets."""
    h = host
    g2 = await h.start_upload("G2")
    assert await h.finish_upload(g2) == 200
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1, ready=False) == 504
    h.state.processes.clear()  # the next visit starts it from disk
    assert await h.served() == "G2"


async def test_a_failed_commit_reads_as_not_published_and_is_not_taken_back(host: Any) -> None:
    h = host
    g2 = await h.start_upload("G2")
    assert await h.finish_upload(g2) == 200
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1, ready=False) == 504
    assert await h.says("G1") == "not_published"
    answer = await h.take_back("G1")
    assert answer["result"] == "gone" and answer["other_live"] is True
    assert await h.served() == "G2"


async def test_a_crash_inside_a_commit_serves_the_old_notebook_after_boot(host: Any) -> None:
    """RestoreOnFail at a crash: the boot step puts the saved source back."""
    h = host
    g2 = await h.start_upload("G2")
    assert await h.finish_upload(g2) == 200
    g1 = await h.start_upload("G1")
    await h.crash_inside_commit(g1)
    assert await h.served() == "G2"
    assert await h.says("G1") == "not_published"


async def test_a_take_back_cut_short_by_a_crash_is_finished_before_a_visit(host: Any) -> None:
    """UnsafeStartIgnoresBack: the take-back of a live G1 keeps ``removed``, and
    the host dies before the removal. Start-up finishes it, so a visit before
    Daimon asks again serves nothing, and asking again says removed."""
    h = host
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    assert h.crash_inside_take_back("G1") == "removed"
    assert await h.served() == "none"
    assert await h.says("G1") == "published"
    answer = await h.take_back("G1")
    assert (answer["result"], answer["other_live"]) == ("removed", False)
    assert await h.served() == "none"


async def test_boot_marks_an_upload_in_flight_lost(host: Any) -> None:
    """UnsafeNoBootLost: without the boot step G1 reads as uploading for ever."""
    h = host
    await h.start_upload("G1")
    h.boot()
    assert await h.says("G1") == "not_published"


async def test_two_presses_and_a_racing_republish_each_end_in_one_result(host: Any) -> None:
    """Invariant 6: a second press says the same; a re-publish after the undo stays."""
    h = host
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    g2 = await h.start_upload("G2")  # re-publish of the same name, admitted
    answers = cast(
        "list[dict[str, Any]]",
        await asyncio.gather(h.take_back("G1"), h.take_back("G1", press="p2")),
    )
    assert [a["result"] for a in answers] == ["removed", "removed"]
    assert await h.finish_upload(g2) == 200
    assert await h.served() == "G2"


async def test_the_link_after_undo_shows_link_unavailable(host: Any) -> None:
    """Invariant 7: the visitor's page after an undo."""
    h = host
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    token = h.state.processes[SLUG].access_token
    await h.take_back("G1")
    r = await h.client.get(
        f"/n/{SLUG}/", params={"access_token": token}, headers={"accept": "text/html"}
    )
    assert r.status_code == 404
    assert "This link is unavailable. Ask the sender to share a new link." in r.text


async def test_a_state_query_cannot_miss_an_upload_let_in_during_it(host: Any) -> None:
    """UnsafeSplitQuery: the query paused between its history read and its clock
    read, while G1's upload is let in and the link expires. One section under
    the slug lock: the upload comes after the query, and is refused as expired."""
    h = host
    h.exp_of("G1")
    h.advance(LINK_SECONDS - 1)  # G1's link is about to expire
    started: list[Any] = []

    def pause() -> None:
        if h.on_thread():  # a sync route's worker: the loop admits G1 meanwhile
            started.append(
                asyncio.run_coroutine_threadsafe(h.start_upload("G1"), loop).result(timeout=5)
            )
        else:
            started.append(asyncio.ensure_future(h.start_upload("G1")))
        h.advance(2)

    loop = asyncio.get_running_loop()
    h.in_query = pause
    said = await h.says("G1")
    first: Any = started[0]
    up: Any = first
    if isinstance(first, asyncio.Future):
        up = await cast("asyncio.Future[Any]", first)
    status = await h.finish_upload(up)
    assert not (said == "not_published" and status == 200), "settled failed, then published"
    assert (said, status) == ("not_published", 403)


async def test_a_lost_answer_is_answered_the_same_after_the_history_horizon(host: Any) -> None:
    """UnsafeNoAck and WitnessLateRedrive: the answer of a take-back that removed
    G1 is lost; G1's link history passes its horizon and another upload prunes;
    the redrive still says removed. Only after the acknowledgement is it pruned."""
    from notebook_host.generations_store import HISTORY_SECONDS

    h = host
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    assert (await h.take_back("G1"))["result"] == "removed"  # the answer is lost
    h.advance(LINK_SECONDS + HISTORY_SECONDS + 1)
    g2 = await h.start_upload("G2")  # an admission prunes old records
    assert h.links()["G1"].back == "removed"
    assert (await h.take_back("G1", press="p2"))["result"] == "removed"
    h.advance(HISTORY_SECONDS + 1)
    assert "G1" in h.links()
    assert await h.ack("G1") is True  # pruned now that it is acknowledged
    assert "G1" not in h.links()
    assert (await h.take_back("G1"))["result"] == "gone"
    assert await h.finish_upload(g2) == 200


async def test_a_data_file_of_a_taken_back_publication_never_lands(host: Any) -> None:
    """UnsafeDataUnchecked and UnsafeDataClockSkew: D is bound to G1's generation,
    let in before the undo, its body after. No clock is compared."""
    h = host
    h.consts = {"WithData": True, "EditorG2": False}
    d = await h.start_upload("D1", bound="G1")
    assert (await h.take_back("G1"))["result"] == "stopped"
    assert await h.finish_upload(d) == 409
    data = h.settings.data_dir / SLUG / "data" / "table.csv"
    assert not data.exists()


async def test_a_data_link_from_before_binding_is_refused_once_the_name_has_a_mark(
    host: Any,
) -> None:
    """UnsafeDataClockLegacy: a link without a generation is refused once any
    generation of the name was taken back; one bound to a newer one lands."""
    h = host
    h.consts = {"WithData": True, "EditorG2": False}
    d = await h.start_upload("D1")
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    assert (await h.take_back("G1"))["result"] == "removed"
    assert await h.finish_upload(d) == 409


async def test_a_data_file_that_landed_before_the_take_back_goes_with_it(host: Any) -> None:
    """D, bound to G1, lands while G1 is live; taking G1 back removes it too."""
    h = host
    h.consts = {"WithData": True, "EditorG2": False}
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    d = await h.start_upload("D1", bound="G1")
    assert await h.finish_upload(d) == 200
    assert (h.settings.data_dir / SLUG / "data" / "table.csv").exists()
    assert (await h.take_back("G1"))["result"] == "removed"
    assert not (h.settings.data_dir / SLUG / "data" / "table.csv").exists()


async def test_a_failed_editor_republish_leaves_the_read_only_notebook(host: Any) -> None:
    """UnsafeEditorEarly: an editor's commit that dropped G1's record before it
    was ready left nothing at the name when it timed out."""
    h = host
    h.consts = {"WithData": False, "EditorG2": True}
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    g2 = await h.start_upload("G2", editor=True)
    assert await h.finish_upload(g2, ready=False) == 504
    assert await h.served() == "G1"
    assert await h.says("G1") == "live"


async def test_a_crash_after_the_editor_is_ready_puts_the_read_only_notebook_back(
    host: Any,
) -> None:
    """UnsafeMarkerNoRecord: a crash after the editor dropped G1's record and
    before its commit point. The marker kept the record; boot restores it."""
    h = host
    h.consts = {"WithData": False, "EditorG2": True}
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    g2 = await h.start_upload("G2", editor=True)
    files, crash = h.root.parent / "at-crash", {"at": -1}

    def snapshot(path: Path, slug: str) -> bool:  # the files as the crash leaves them
        dropped = real(path, slug)
        crash["at"] = len(h.events)
        shutil.copytree(h.root, files)
        return dropped

    import notebook_host.admin as admin_mod

    real = vars(admin_mod)["unregister_blog"]  # the harness's hook, so the step is recorded
    h.monkeypatch.setattr(admin_mod, "unregister_blog", snapshot)
    assert await h.finish_upload(g2) == 200
    shutil.rmtree(h.root)
    shutil.copytree(files, h.root)
    del h.events[crash["at"] :]
    h.boot()
    assert await h.served() == "G1"
    assert await h.says("G2") == "not_published"


async def test_an_undo_under_an_editor_removes_nothing_and_says_so(host: Any) -> None:
    """WitnessUndoUnderEditor: G1 is replaced by an editor; the undo of G1 is
    gone, with the newer version left."""
    h = host
    h.consts = {"WithData": False, "EditorG2": True}
    g1 = await h.start_upload("G1")
    assert await h.finish_upload(g1) == 200
    g2 = await h.start_upload("G2", editor=True)
    assert await h.finish_upload(g2) == 200
    answer = await h.take_back("G1")
    assert (answer["result"], answer["other_live"]) == ("gone", True)
    assert await h.served() == "G2"


async def test_a_stalled_body_is_refused_and_recorded(host: Any) -> None:
    """The body timeout: an upload let in never stays in flight."""
    h = host
    h.settings.upload_body_timeout_seconds = 0.05
    g1 = await h.start_upload("G1")
    assert (await g1.task).status_code == 408
    assert h.links()["G1"].state == "refused"
    assert await h.says("G1") == "not_published"


def _orders() -> Iterator[tuple[str, ...]]:
    """Every interleaving of G1's upload, G2's upload and one undo of G1."""
    for pos in itertools.permutations(range(5)):
        steps = ["a1", "c1", "a2", "c2", "t"]
        order = tuple(steps[i] for i in pos)
        if order.index("a1") < order.index("c1") and order.index("a2") < order.index("c2"):
            yield order


VARIANTS = [
    ("plain", None, None, None),
    ("G1 times out", "G1", None, None),
    ("G2 times out", "G2", None, None),
    *[(f"restart before step {n}", None, n, None) for n in range(1, 5)],
    ("crash inside G1's commit", None, None, "G1"),
    ("crash inside G2's commit", None, None, "G2"),
]


_SWEEP = "test_every_ordering_keeps_the_models_invariants"


@pytest.mark.parametrize(("label", "fails", "restart_at", "crash_in"), VARIANTS)
async def test_every_ordering_keeps_the_models_invariants(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    label: str,
    fails: str | None,
    restart_at: int | None,
    crash_in: str | None,
) -> None:
    orders = sorted(set(_orders()))
    assert len(orders) == 30
    for runs, order in enumerate(orders):
        with monkeypatch.context() as mp:
            h = Host(tmp_path / f"run{runs}", mp)
            try:
                await _run(h, order, fails, restart_at, crash_in)
            except AssertionError as err:
                raise AssertionError(f"{order} {label}: {err}\n{h.events}") from err
            finally:
                TRACES.append({"id": f"{order} {label}", "consts": NO_DATA, "events": h.events})
                await h.close()


async def _run(
    h: Any,
    order: tuple[str, ...],
    fails: str | None,
    restart_at: int | None,
    crash_in: str | None,
) -> None:
    ups: dict[str, Any] = {}
    last_ok: str | None = None
    confirmed = False
    for n, step in enumerate(order):
        if restart_at == n:
            h.boot()
        gen = "G1" if step.endswith("1") else "G2"
        if step.startswith("a"):
            ups[gen] = await h.start_upload(gen)
        elif step.startswith("c"):
            if crash_in == gen:
                if ups[gen].task.done() or ups[gen].boot != h.boots:
                    continue
                await h.crash_inside_commit(ups[gen])
                continue
            status = await h.finish_upload(ups[gen], ready=fails != gen)
            if status == 200:
                last_ok = gen
                assert not (gen == "G1" and confirmed), "G1 committed after a confirmed undo"
        else:
            answer = await h.take_back("G1")
            if answer["result"] in ("removed", "stopped"):
                confirmed = True
                if last_ok == "G1":
                    last_ok = None
    seen = await h.served()
    if confirmed:
        assert seen != "G1", "G1 served after a confirmed undo"
    if last_ok == "G2":
        assert seen == "G2", "the undo, a failure or a crash removed G2"
    if last_ok is None:
        assert seen == "none"
    said = await h.says("G1")
    if said == "not_published":
        assert seen != "G1"
    again = await h.take_back("G1", press="p2")
    assert again["result"] in ("removed", "stopped", "gone")
    assert await h.served() == ("G2" if last_ok == "G2" else "none")
