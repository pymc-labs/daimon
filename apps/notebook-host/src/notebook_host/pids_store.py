"""Persistent record of running marimo subprocesses.

The host writes ``{slug: PidRecord}`` to a JSON file on every spawn /
kill so a restarted host can reap orphans the previous instance left
behind. ``spawn_marimo`` uses ``start_new_session=True``, which means
SIGKILL'ing the host doesn't take the children with it — without
this sweep, restarting the host leaves zombie marimo processes
holding ports from the pool until the OS reaps them or the machine
restarts.

Pure functions only — I/O is the file read/write, but no clock, no
process control, no network. ``main.py`` calls ``reap_orphans`` at
lifespan startup; admin.py calls ``save_pids`` after register/unregister.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import re
import signal
import sys
import time
from datetime import datetime
from pathlib import Path

from pydantic import BaseModel

from notebook_host.files import write_private_file

_log = logging.getLogger(__name__)

_REGISTRY_MODE = 0o600
"""Explicit mode for pids.json — host-owned process state, not meant to be
readable by any jailed slug now that ``data_dir`` is traversable (0711)."""

_PYTHON_EXECUTABLE = re.compile(r"python(?:\d+(?:\.\d+)?)?")


class PidRecord(BaseModel):
    slug: str
    pid: int
    port: int
    started_at: float  # unix epoch seconds (matches NotebookProcess.started_at)


def load_pids(path: Path) -> dict[str, PidRecord]:
    """Read the pids file. Returns empty dict if missing or malformed.

    A malformed file means the previous instance died mid-write — we
    can't trust any of its claims, so the safest move is to forget
    everything and let the OS clean up. Operators who care can keep
    backups; we don't.
    """
    if not path.exists():
        return {}
    try:
        raw = json.loads(path.read_text())
    except (json.JSONDecodeError, OSError):
        return {}
    if not isinstance(raw, dict):
        return {}
    out: dict[str, PidRecord] = {}
    for slug_obj, entry in raw.items():  # pyright: ignore[reportUnknownVariableType]
        if not isinstance(slug_obj, str):
            continue
        try:
            out[slug_obj] = PidRecord.model_validate(entry)
        except (ValueError, TypeError):
            continue
    return out


def save_pids(path: Path, records: dict[str, PidRecord]) -> None:
    """Atomically rewrite the pids file (tmp + rename).

    The rename is atomic on the same filesystem, so a host crash mid-write
    leaves either the old file or the new — never a truncated file. The tmp
    file is created at ``_REGISTRY_MODE`` (0600) with ``O_EXCL | O_NOFOLLOW``
    (``files.write_private_file``), so it is never readable by another uid.
    """
    payload = {slug: rec.model_dump() for slug, rec in records.items()}
    write_private_file(path, json.dumps(payload, indent=2).encode(), mode=_REGISTRY_MODE)


def _pid_alive(pid: int) -> bool:
    """Return True if `pid` is a live process. kill(pid, 0) is the standard probe."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        # PID exists but we can't signal it (different user). Conservative:
        # treat as alive — we'll fall through to SIGTERM which will raise
        # again and the caller's contextlib.suppress will swallow it.
        return True
    return True


def _matches_notebook_argv(argv: list[str], slug: str) -> bool:
    """Recognize only commands used by this host, with their own base URL."""
    if not argv or argv.count("--base-url") != 1:
        return False
    base_url = argv.index("--base-url")
    if base_url + 1 >= len(argv) or argv[base_url + 1] != f"/n/{slug}":
        return False

    executable = Path(argv[0]).name
    if executable == "marimo":
        command = argv[1:]
    elif (
        _PYTHON_EXECUTABLE.fullmatch(executable)
        and len(argv) > 1
        and "/" in argv[1]
        and Path(argv[1]).name == "marimo"
    ):
        command = argv[2:]
    elif (
        executable == "uv"
        and len(argv) >= 5
        and argv[1:3] == ["run", "--with"]
        and argv[3].startswith("marimo==")
        and argv[4] == "marimo"
    ):
        command = argv[5:]
    else:
        return False
    return len(command) >= 2 and command[0] == "-q" and command[1] in ("edit", "run")


def _pid_matches_record(rec: PidRecord) -> bool:
    """True when ``/proc/<pid>/cmdline`` still identifies the process as ``rec``'s marimo.

    Liveness alone is not identity — PIDs are recycled by the OS, so a
    persisted record can point at a number the kernel has since handed to an
    unrelated process. This reads the live process's argv and requires one
    of the host's command prefixes and the exact ``/n/<slug>`` value directly
    after ``--base-url`` (``spawn_marimo``), so the check is specific to *that*
    slug's subprocess, not merely "some marimo". A PID we cannot identify —
    ``/proc`` entry gone, or unreadable — must not be signalled.

    Linux only (``/proc``). On any other platform this always returns False;
    ``reap_orphans`` logs once that orphan reaping is unavailable there,
    preferring a leaked orphan on a dev host over a wrong-process kill.
    """
    if sys.platform != "linux":
        return False
    try:
        raw = Path(f"/proc/{rec.pid}/cmdline").read_bytes()
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return False
    argv = [part.decode("utf-8", errors="replace") for part in raw.split(b"\x00") if part]
    return _matches_notebook_argv(argv, rec.slug)


def reap_orphans(path: Path, *, term_wait_seconds: float = 5.0) -> list[PidRecord]:
    """Read pids file, SIGTERM each live *matching* entry (escalating to SIGKILL), clear file.

    A record is only signalled when its PID is both alive and still
    identifiable, via ``/proc/<pid>/cmdline``, as that slug's marimo process
    (see ``_pid_matches_record``) — liveness alone used to be treated as proof
    of identity, which meant a PID recycled onto an unrelated process would be
    SIGTERM'd then SIGKILL'd with only a log line claiming N orphans reaped.

    Returns the list of records that were both live and identity-matched at
    sweep time (caller may log them). Records whose PID is already dead, or
    whose cmdline no longer matches, are skipped silently (well, at debug
    level) — not signalled, not returned. Called exactly once at host startup
    before any new spawn — leaves the pids file empty on exit so the next
    register starts from a clean slate, regardless of what was or wasn't
    signalled.
    """
    records = load_pids(path)
    if not records:
        # Still ensure the file doesn't linger as stale on a clean boot
        # with no prior state. No-op if missing.
        return []

    if sys.platform != "linux":
        _log.warning(
            "orphan reaping requires /proc to verify process identity before "
            "signalling; platform=%s cannot provide that, so %d persisted "
            "record(s) will not be signalled",
            sys.platform,
            len(records),
        )

    reaped: list[PidRecord] = []
    for rec in records.values():
        if not _pid_alive(rec.pid):
            continue
        if not _pid_matches_record(rec):
            _log.debug(
                "pid %d for slug %r no longer identifies as that slug's marimo; not signalling",
                rec.pid,
                rec.slug,
            )
            continue
        reaped.append(rec)
        try:
            os.kill(rec.pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            continue
        deadline = time.monotonic() + term_wait_seconds
        while time.monotonic() < deadline and _pid_alive(rec.pid):
            time.sleep(0.1)
        if _pid_alive(rec.pid):
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.kill(rec.pid, signal.SIGKILL)

    save_pids(path, {})
    return reaped


def record_from_process(slug: str, pid: int, port: int, started_at: float | datetime) -> PidRecord:
    """Build a PidRecord from the values AdminState already has on hand."""
    ts = started_at.timestamp() if isinstance(started_at, datetime) else started_at
    return PidRecord(slug=slug, pid=pid, port=port, started_at=ts)
