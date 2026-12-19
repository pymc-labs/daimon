"""Count the disk space a conversation's files take, or what its processes wrote, with the
tool's file access only."""

from __future__ import annotations

import os
import resource
import stat
import sys

from .checkpoint_archive import EXPORT_UID, isolate_exporter
from .kill_uid import PROC_VERIFY_GID

ENTRY_MIN = 4096  # a file or folder counts as at least the one block most filesystems give it
OPEN = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
GONE = (FileNotFoundError, NotADirectoryError)
UNREADABLE = -1  # `written`: a process of the conversation whose writes cannot be read


def count(roots: list[str], uid: int) -> int:
    """Bytes of every file and folder `uid` owns below `roots`, a hard-linked file once.

    A folder of its own it cannot read or enter is opened for the count and gets its mode
    back after, so a mode never hides files. Other owners' folders it cannot read are skipped:
    nothing of `uid` can be in them."""
    total = 0
    linked: set[tuple[int, int]] = set()

    def scan(directory: int) -> list[tuple[str, int, int]]:
        nonlocal total
        folders: list[tuple[str, int, int]] = []
        with os.scandir(directory) as entries:
            for entry in entries:
                try:
                    info = entry.stat(follow_symlinks=False)
                except (*GONE, PermissionError):
                    continue
                folder = stat.S_ISDIR(info.st_mode)
                if info.st_uid == uid and (folder or info.st_nlink == 1 or _first(info, linked)):
                    total += max(info.st_blocks * 512, ENTRY_MIN)
                if folder:
                    folders.append((entry.name, info.st_mode, info.st_uid))
        return folders

    def enter(parent: int, name: str, mode: int, owner: int) -> tuple[int, int | None] | None:
        restore = None
        if owner == uid and mode & 0o500 != 0o500:
            os.chmod(name, mode | 0o500, dir_fd=parent)
            restore = stat.S_IMODE(mode)
        try:
            return os.open(name, OPEN, dir_fd=parent), restore
        except (*GONE, OSError) as error:
            if isinstance(error, PermissionError) and owner == uid:
                raise
            return None

    frames: list[tuple[int, int | None, list[tuple[str, int, int]]]] = []
    try:
        for root in roots:
            try:
                descriptor = os.open(root, OPEN)
            except GONE:
                continue
            frames.append((descriptor, None, scan(descriptor)))
            while frames:
                descriptor, restore, folders = frames[-1]
                if folders:
                    if (child := enter(descriptor, *folders.pop())) is not None:
                        frames.append((*child, scan(child[0])))
                    continue
                frames.pop()
                _close(descriptor, restore)
    finally:
        for descriptor, restore, _ in frames:
            _close(descriptor, restore)
    return total


def written(uid: int, home: str | None) -> list[tuple[int, int, int]]:
    """Each live process of `uid`: its pid, its session and the bytes it (and the children it
    reaped) wrote to disk, from `/proc/<pid>/io`. With `home`, only processes started with that
    HOME count: tools that share the service's user. A process of the conversation whose files
    under `/proc` it may not read, one that made itself non-dumpable, gets `UNREADABLE` for its
    bytes. Its owner comes from `status`, as `/proc/<pid>` itself then belongs to root. With
    `home`, such a process cannot be told from another conversation's, so every one counts."""
    found: list[tuple[int, int, int]] = []
    for name in os.listdir("/proc"):
        if not name.isdecimal():
            continue
        try:
            with open(f"/proc/{name}/status") as file:
                if next(int(line.split()[1]) for line in file if line[:4] == "Uid:") != uid:
                    continue
            with open(f"/proc/{name}/stat") as file:
                session = int(file.read().rpartition(")")[2].split()[3])
            try:
                if home is not None:
                    with open(f"/proc/{name}/environ", "rb") as file:
                        if f"HOME={home}".encode() not in file.read().split(b"\0"):
                            continue
                with open(f"/proc/{name}/io") as file:
                    wrote = sum(int(line[12:]) for line in file if line[:12] == "write_bytes:")
            except PermissionError:
                wrote = UNREADABLE
        except (OSError, ValueError, IndexError, StopIteration):
            continue
        found.append((int(name), session, wrote))
    return found


def _first(info: os.stat_result, linked: set[tuple[int, int]]) -> bool:
    identity = (info.st_dev, info.st_ino)
    found = identity in linked
    linked.add(identity)
    return not found


def _close(descriptor: int, restore: int | None) -> None:
    try:
        if restore is not None:
            os.fchmod(descriptor, restore)
    finally:
        os.close(descriptor)


def main() -> None:
    uid, isolated, roots = int(sys.argv[1]), sys.argv[2] == "1", sys.argv[3:]
    if isolated:
        isolate_exporter(uid, EXPORT_UID, "disk counter", (PROC_VERIFY_GID,))
    if roots[:1] == ["--written"]:
        for line in written(uid, None if isolated else roots[1]):
            print(*line)
        return
    _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))  # one open folder per level
    print(count(roots, uid))


if __name__ == "__main__":
    main()
