"""Tests for notebook_host.pids_store — orphan-process recovery (D.7)."""

from __future__ import annotations

import json
import os
import select
import subprocess
import sys
import time
from pathlib import Path

import pytest
from notebook_host.jail import get_slug_paths
from notebook_host.lifecycle import NotebookProcess, kill, spawn_marimo, wait_for_port
from notebook_host.pids_store import (
    PidRecord,
    load_pids,
    reap_orphans,
    record_from_process,
    save_pids,
)


def test_load_pids_returns_empty_when_file_missing(tmp_path: Path) -> None:
    """No file → empty dict, never raises."""
    assert load_pids(tmp_path / "missing.json") == {}, (
        "missing pids file must produce an empty map, not an error"
    )


def test_load_pids_returns_empty_when_file_malformed(tmp_path: Path) -> None:
    """A truncated / non-JSON file produces empty map — we never crash on it."""
    path = tmp_path / "pids.json"
    path.write_text("{not valid json")
    assert load_pids(path) == {}, (
        "malformed file must produce empty map; the host can't trust unparseable state"
    )


def test_save_then_load_pids_round_trips(tmp_path: Path) -> None:
    """save_pids + load_pids preserves PidRecord fields."""
    path = tmp_path / "pids.json"
    records = {
        "slug-a": PidRecord(slug="slug-a", pid=1234, port=8100, started_at=1700000000.5),
        "slug-b": PidRecord(slug="slug-b", pid=5678, port=8101, started_at=1700000001.0),
    }
    save_pids(path, records)
    loaded = load_pids(path)
    assert loaded == records, "round-trip must preserve every PidRecord field exactly"


def test_save_pids_is_atomic(tmp_path: Path) -> None:
    """The .tmp file is renamed onto the target — no partial writes survive."""
    path = tmp_path / "pids.json"
    save_pids(path, {"x": PidRecord(slug="x", pid=1, port=8100, started_at=1.0)})
    assert path.exists(), "pids file must exist after save"
    assert not (tmp_path / "pids.json.tmp").exists(), (
        "no .tmp file should remain after a successful save"
    )
    # Sanity: the JSON is well-formed
    data = json.loads(path.read_text())
    assert data["x"]["pid"] == 1, "saved JSON must be readable"


def test_save_pids_creates_parent_directory(tmp_path: Path) -> None:
    """save_pids mkdir -p's the parent so callers don't have to."""
    path = tmp_path / "nested" / "deep" / "pids.json"
    save_pids(path, {})
    assert path.exists(), "save_pids should create missing parent directories"


def test_reap_orphans_returns_empty_when_no_file(tmp_path: Path) -> None:
    """Missing pids file → empty reap, no errors."""
    assert reap_orphans(tmp_path / "missing.json") == [], (
        "no prior state means nothing to reap; must not raise"
    )


def test_reap_orphans_skips_dead_pids(tmp_path: Path) -> None:
    """A record whose PID is already dead is skipped, not reported as reaped."""
    path = tmp_path / "pids.json"
    save_pids(
        path,
        {
            "ghost": PidRecord(
                # An unreachably high PID — guaranteed dead on any system.
                slug="ghost",
                pid=999_999,
                port=8100,
                started_at=1.0,
            )
        },
    )
    reaped = reap_orphans(path)
    assert reaped == [], "dead PIDs should not appear in the reaped list"
    # File must be cleared regardless — we never want stale entries to
    # be reaped twice on a subsequent restart.
    assert load_pids(path) == {}, "pids file must be cleared after sweep"


def _process_state(child: subprocess.Popen[bytes]) -> str:
    """What the reaper saw of ``child``, for a failure message: exit status and /proc argv."""
    try:
        cmdline = Path(f"/proc/{child.pid}/cmdline").read_bytes().split(b"\x00")
    except OSError as err:
        cmdline = [repr(err).encode()]
    return f"returncode={child.poll()!r}, /proc cmdline={cmdline!r}"


@pytest.mark.skipif(sys.platform != "linux", reason="identity check reads /proc, Linux only")
@pytest.mark.parametrize(
    "marimo_args",
    [
        ["uv", "run", "--with", "marimo==0.23.8", "marimo", "-q", "edit"],
        ["/opt/notebook-host/bin/marimo", "-q", "edit"],
    ],
    ids=["previous-uv-command", "installed-command"],
)
def test_reap_orphans_kills_live_process_whose_cmdline_matches_slug(
    tmp_path: Path, marimo_args: list[str]
) -> None:
    """A live PID whose cmdline still identifies it as that slug's marimo is SIGTERM'd."""
    # Spawn a real child we can prove was killed. Its argv carries the same
    # markers from the previous uv command or installed marimo command, plus
    # the exact notebook base URL. This does not require marimo installed.
    argv = [
        sys.executable,
        "-c",
        "import sys; print('ready', flush=True); sys.stdin.read()",
        *marimo_args,
        "--base-url",
        "/n/live",
    ]
    with subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as child:
        try:
            assert child.stdout is not None
            readable, _, _ = select.select([child.stdout], [], [], 30)
            assert readable and child.stdout.readline() == b"ready\n", _process_state(child)
            cmdline = Path(f"/proc/{child.pid}/cmdline").read_bytes().split(b"\x00")[:-1]
            assert cmdline == [os.fsencode(arg) for arg in argv], _process_state(child)
            path = tmp_path / "pids.json"
            save_pids(
                path,
                {"live": PidRecord(slug="live", pid=child.pid, port=8100, started_at=time.time())},
            )

            reaped = reap_orphans(path, term_wait_seconds=0.0)

            assert [r.slug for r in reaped] == ["live"], (
                "a live PID whose cmdline still names this slug's marimo must be reaped; "
                f"the child's {_process_state(child)}"
            )
            # Confirm the child has exited under SIGTERM.
            rc = child.wait(timeout=30)
            assert rc is not None, "reaped child should have a returncode"
            assert load_pids(path) == {}, (
                "pids file must be cleared so the next host start sees clean state"
            )
        finally:
            if child.poll() is None:
                child.kill()


@pytest.mark.skipif(sys.platform != "linux", reason="identity check reads /proc, Linux only")
@pytest.mark.asyncio
async def test_reap_orphans_stops_a_real_installed_notebook(tmp_path: Path) -> None:
    paths = get_slug_paths(tmp_path, "orphan")
    paths.notebook.parent.mkdir(parents=True, exist_ok=True)
    paths.notebook.write_text("import marimo\napp = marimo.App()\n", encoding="utf-8")
    proc = spawn_marimo("orphan", paths, 8198, access_token="t")
    notebook = NotebookProcess(
        slug="orphan", port=8198, process=proc, public_host="localhost", host_port=8001
    )
    try:
        assert await wait_for_port(8198, "orphan", 5.0, access_token="t")
        path = tmp_path / "pids.json"
        save_pids(
            path,
            {"orphan": PidRecord(slug="orphan", pid=proc.pid, port=8198, started_at=time.time())},
        )
        assert [r.slug for r in reap_orphans(path, term_wait_seconds=0.0)] == ["orphan"]
        assert proc.wait(timeout=5) is not None
        assert load_pids(path) == {}
    finally:
        kill(notebook)


@pytest.mark.skipif(sys.platform != "linux", reason="identity check reads /proc, Linux only")
def test_reap_orphans_does_not_signal_live_pid_whose_cmdline_does_not_match_slug(
    tmp_path: Path,
) -> None:
    """A live PID whose cmdline does not name the recorded slug must not be signalled.

    Regression test for the defect: PIDs are recycled by the OS, so a
    persisted record's PID can now belong to an unrelated process (here, the
    test process itself). Liveness alone must not be treated as proof of
    identity.
    """
    path = tmp_path / "pids.json"
    own_pid = os.getpid()
    save_pids(
        path,
        {"stale": PidRecord(slug="stale", pid=own_pid, port=8100, started_at=time.time())},
    )

    reaped = reap_orphans(path, term_wait_seconds=0.2)

    assert reaped == [], "a PID whose cmdline does not match the recorded slug must not be reaped"
    assert os.kill(own_pid, 0) is None, "the test process itself must still be alive"
    assert load_pids(path) == {}, "the stale record is still cleared from the file"


@pytest.mark.skipif(sys.platform != "linux", reason="identity check reads /proc, Linux only")
def test_reap_orphans_does_not_signal_installed_marimo_for_another_slug(tmp_path: Path) -> None:
    argv = [
        sys.executable,
        "-c",
        "import sys; print('ready', flush=True); sys.stdin.read()",
        "/opt/notebook-host/bin/marimo",
        "-q",
        "edit",
        "--base-url",
        "/n/another",
    ]
    with subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as child:
        try:
            assert child.stdout is not None
            readable, _, _ = select.select([child.stdout], [], [], 5)
            assert readable and child.stdout.readline() == b"ready\n"
            path = tmp_path / "pids.json"
            save_pids(
                path,
                {
                    "stale": PidRecord(
                        slug="stale", pid=child.pid, port=8100, started_at=time.time()
                    )
                },
            )
            assert reap_orphans(path, term_wait_seconds=0.0) == []
            assert child.poll() is None, "a different notebook must stay alive"
        finally:
            if child.poll() is None:
                child.kill()


def test_reap_orphans_on_non_linux_platform_signals_nothing_and_still_empties_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On a platform without /proc, no identity can be confirmed, so nothing is signalled."""
    import notebook_host.pids_store as pids_store_mod

    monkeypatch.setattr(pids_store_mod.sys, "platform", "darwin")
    path = tmp_path / "pids.json"
    own_pid = os.getpid()
    save_pids(
        path,
        {"stale": PidRecord(slug="stale", pid=own_pid, port=8100, started_at=time.time())},
    )

    reaped = reap_orphans(path, term_wait_seconds=0.2)

    assert reaped == [], "non-Linux platforms cannot verify identity, so nothing is signalled"
    assert os.kill(own_pid, 0) is None, "the test process itself must still be alive"
    assert load_pids(path) == {}, "the file is still emptied even when nothing was signalled"


def test_record_from_process_accepts_float_timestamp() -> None:
    """The convenience constructor accepts the float NotebookProcess uses."""
    rec = record_from_process("s", 1234, 8100, 1700000000.5)
    assert rec.started_at == 1700000000.5, (
        "record_from_process must preserve the float epoch timestamp verbatim"
    )
