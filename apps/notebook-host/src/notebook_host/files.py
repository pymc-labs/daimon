"""Private, atomic, no-follow writes of what the host persists, and the source reader."""

from __future__ import annotations

import contextlib
import errno
import fcntl
import hashlib
import os
import shutil
import stat
from pathlib import Path


def write_private_file(
    path: Path, content: bytes, *, owner_uid: int | None = None, mode: int = 0o600
) -> None:
    """Atomically replace ``path`` with ``content``, private from the first byte.

    The tmp file is created ``O_CREAT | O_EXCL | O_NOFOLLOW`` with ``mode``
    already applied, so there is no moment, under any umask, when another uid
    can open it (``data_dir`` is traversable and the tmp names are
    predictable). A stale tmp is removed first, never opened; a symlink an
    attacker planted there or at ``path`` is never written through, because the
    content goes into the new fd and a rename replaces a link rather than
    following it. Ownership (``owner_uid``) is set through the fd before the
    rename.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    _remove_stale(tmp)
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, mode)
    try:
        try:
            os.fchmod(fd, mode)
            if owner_uid is not None:
                os.fchown(fd, owner_uid, owner_uid)
            view = memoryview(content)
            while view:
                view = view[os.write(fd, view) :]
        finally:
            os.close(fd)
        os.replace(tmp, path)
    except OSError:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise


def read_published_source(path: Path, *, max_bytes: int) -> bytes | None:
    """Read only a single-link regular source, never a jail-planted link.

    The jail uid owns the file and can grow it, so the read is bounded: a
    source over ``max_bytes`` was never a valid upload and counts as none.
    The type is checked on the descriptor, so a directory is none too. Any
    other failure to read raises ``OSError``: unreadable is not absent.
    """
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except OSError as err:
        if err.errno in (errno.ENOENT, errno.ELOOP):
            return None
        raise
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            return None
        with os.fdopen(fd, "rb", closefd=False) as source:
            content = source.read(max_bytes + 1)
        return content if len(content) <= max_bytes else None
    finally:
        os.close(fd)


def published_digest(path: Path, *, max_bytes: int) -> str | None:
    """The sha256 of the source ``read_published_source`` reads, or None if it reads none."""
    source = read_published_source(path, max_bytes=max_bytes)
    return None if source is None else hashlib.sha256(source).hexdigest()


def _remove_stale(path: Path) -> None:
    try:
        st = path.lstat()
    except FileNotFoundError:
        return
    if stat.S_ISDIR(st.st_mode):
        shutil.rmtree(path)
    else:
        path.unlink()


def lock_data_dir(data_dir: Path) -> int:
    """Hold ``<data_dir>/.host.lock`` for this process; closing the returned fd releases it.

    The host's per-name locks live in memory, so a second process over the
    same directory could publish and delete under them unseen. It refuses to
    start instead.
    """
    fd = os.open(data_dir / ".host.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        raise RuntimeError(
            f"another notebook host process is using {data_dir}; only one may use it at a time"
        ) from None
    return fd
