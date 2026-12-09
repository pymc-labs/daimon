"""One notebook host process per data directory.

The host's safety rests on two things that live in one process: the per-name
``asyncio.Lock`` every publication, take-back and state query holds, and the
whole-file read-check-write of its stores (``consumed.json``,
``generations.json``, ``blogs.json``). A second process over the same files
could commit an upload the first one just took back, or lose a take-back's
kept result in a concurrent rewrite (``formal/notebook_undo`` models one host).
So the host takes an exclusive ``flock`` on ``<data dir>/.host.lock`` before it
touches anything else there, and a second process refuses to start.
"""

from __future__ import annotations

import fcntl
import os
from pathlib import Path

LOCK_NAME = ".host.lock"


class HostAlreadyRunningError(RuntimeError):
    """Another notebook host process holds this data directory."""


def hold_data_dir(data_dir: Path) -> int:
    """Take the data directory's lock for this process; returns the descriptor.

    Non-blocking: a held lock raises ``HostAlreadyRunningError`` at once rather
    than queueing a second host behind the first. Keep the descriptor open for
    the life of the process. It is close-on-exec, so a marimo subprocess never
    inherits it: an orphaned notebook must not keep the directory locked after
    the host that started it has died. The kernel drops the lock when the
    process exits, however it exits.
    """
    data_dir.mkdir(parents=True, exist_ok=True)
    flags = os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC
    fd = os.open(data_dir / LOCK_NAME, flags, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as err:
        os.close(fd)
        raise HostAlreadyRunningError(
            f"another notebook host is already using {data_dir}; "
            "run one host process per data directory"
        ) from err
    return fd


def release_data_dir(fd: int) -> None:
    """Release the lock ``hold_data_dir`` took, at shutdown."""
    os.close(fd)
