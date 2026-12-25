"""List and read session output files and mark them sent, run only as the tool identity.

A sent file stays in the workspace: a record beside it keeps it out of every listing until the
agent saves it again. The record is in the workspace so that it moves with the files.

Every step from `work` on opens by descriptor with O_NOFOLLOW, so a symlink, hard link or
mount inside `work/outputs` never reaches another file.
"""

from __future__ import annotations

import base64
import json
import os
import resource
import stat
import sys
from contextlib import suppress
from pathlib import Path
from typing import cast

DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
MAX_ENTRIES = 2048
RECORD_DIRECTORY, RECORD = ".daimon", "sent-outputs.json"
RECORD_MAX_BYTES = 4 * 1024 * 1024  # tens of thousands of sent files
SECOND = 10**9
Sent = dict[str, list[str]]


class Refused(Exception):
    """A safe failure code; paths and contents never leave this process."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def version(info: os.stat_result) -> str:
    return f"{info.st_mtime_ns}-{info.st_size}-{info.st_ino}"


def deliverable(info: os.stat_result, device: int) -> bool:
    return stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_dev == device


def open_outputs(home: Path) -> tuple[int, int] | None:
    """The workspace and its outputs folder."""
    try:
        # By path: the tool identity may enter the service's session home, not list it.
        work = os.open(home / "work", DIRECTORY)
        try:
            return work, os.open("outputs", DIRECTORY, dir_fd=work)
        except OSError:
            os.close(work)
            raise
    except FileNotFoundError:
        return None
    except OSError:
        raise Refused("refused") from None


def parse_sent(data: bytes) -> Sent:
    """The agent owns the record: anything unexpected in it counts as nothing sent."""
    try:
        entries = json.loads(data)
    except (ValueError, RecursionError):
        return {}
    if not isinstance(entries, dict):
        return {}
    known = cast(dict[str, object], entries)
    return {
        path: cast(list[str], marks) for path, marks in known.items() if isinstance(marks, list)
    }


def read_sent(work: int) -> Sent:
    try:
        folder = os.open(RECORD_DIRECTORY, DIRECTORY, dir_fd=work)
        try:
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
            descriptor = os.open(RECORD, flags, dir_fd=folder)
        finally:
            os.close(folder)
        with os.fdopen(descriptor, "rb") as file:
            return parse_sent(file.read(RECORD_MAX_BYTES))
    except OSError:
        return {}


def mark(modified_ns: int, size: int) -> str:
    return f"{modified_ns}-{size}"


def was_sent(sent: Sent, path: str, info: os.stat_result) -> bool:
    return mark(info.st_mtime_ns, info.st_size) in sent.get(path, ())


def record_sent(work: int, sent: Sent, path: str, info: os.stat_result) -> None:
    # A checkpoint or a moved workspace keeps whole seconds only.
    whole = info.st_mtime_ns // SECOND * SECOND
    sent[path] = [mark(time, info.st_size) for time in (info.st_mtime_ns, whole)]
    with suppress(FileExistsError):
        os.mkdir(RECORD_DIRECTORY, 0o700, dir_fd=work)
    folder = os.open(RECORD_DIRECTORY, DIRECTORY, dir_fd=work)
    try:
        flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW | os.O_NONBLOCK
        with os.fdopen(os.open(f"{RECORD}.new", flags, 0o600, dir_fd=folder), "w") as file:
            json.dump(sent, file)
        os.replace(f"{RECORD}.new", RECORD, src_dir_fd=folder, dst_dir_fd=folder)
    finally:
        os.close(folder)


def walk(root: int, limit: int, sent: Sent) -> tuple[list[dict[str, object]], bool]:
    device = os.fstat(root).st_dev
    found: list[dict[str, object]] = []
    pending: list[tuple[int, str]] = [(os.dup(root), "")]
    seen = 0
    try:
        while pending:
            descriptor, prefix = pending.pop()
            try:
                for name in sorted(os.listdir(descriptor)):
                    seen += 1
                    if seen > MAX_ENTRIES + len(sent):
                        return found, True
                    if "\x00" in name or "\\" in name or name in {".", ".."}:
                        continue
                    with suppress(FileNotFoundError):
                        info = os.stat(name, dir_fd=descriptor, follow_symlinks=False)
                        path = f"{prefix}{name}"
                        if stat.S_ISDIR(info.st_mode) and info.st_dev == device:
                            with suppress(OSError):
                                pending.append(
                                    (os.open(name, DIRECTORY, dir_fd=descriptor), f"{path}/")
                                )
                        elif deliverable(info, device) and not was_sent(sent, path, info):
                            if len(found) >= limit:
                                return found, True
                            found.append(
                                {
                                    "path": path,
                                    "size_bytes": info.st_size,
                                    "modified_ns": info.st_mtime_ns,
                                    "version": version(info),
                                }
                            )
            finally:
                os.close(descriptor)
        return found, False
    finally:
        for descriptor, _ in pending:
            os.close(descriptor)


def open_parent(root: int, path: str) -> tuple[int, str]:
    parts = path.split("/")
    if not path or any(part in {"", ".", ".."} or "\x00" in part for part in parts):
        raise Refused("refused")
    descriptor = os.dup(root)
    try:
        for part in parts[:-1]:
            try:
                child = os.open(part, DIRECTORY, dir_fd=descriptor)
            except FileNotFoundError:
                raise Refused("not_found") from None
            except OSError:
                raise Refused("refused") from None
            os.close(descriptor)
            descriptor = child
        result, descriptor = descriptor, -1
        return result, parts[-1]
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def pinned(root: int, path: str, expected: str, sent: Sent) -> tuple[int, os.stat_result]:
    """The file opened, if it is still the one listed and not sent yet."""
    parent, name = open_parent(root, path)
    try:
        descriptor = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    except FileNotFoundError:
        raise Refused("not_found") from None
    except OSError:
        raise Refused("refused") from None
    finally:
        os.close(parent)
    info = os.fstat(descriptor)
    code = None
    if not deliverable(info, os.fstat(root).st_dev):
        code = "refused"
    elif version(info) != expected:
        code = "changed"
    elif was_sent(sent, path, info):
        code = "not_found"
    if code is not None:
        os.close(descriptor)
        raise Refused(code)
    return descriptor, info


def read(root: int, path: str, expected: str, max_bytes: int, sent: Sent) -> dict[str, object]:
    descriptor, info = pinned(root, path, expected, sent)
    with os.fdopen(descriptor, "rb") as file:
        if info.st_size > max_bytes:
            raise Refused("too_large")
        content = file.read(info.st_size + 1)
    if len(content) != info.st_size:
        raise Refused("changed")
    return {"size_bytes": len(content), "content_b64": base64.b64encode(content).decode()}


def dismiss(work: int, root: int, path: str, expected: str, sent: Sent) -> dict[str, object]:
    """The file stays: only the version listed counts as sent, so a later save is listed."""
    descriptor, info = pinned(root, path, expected, sent)
    os.close(descriptor)
    try:
        record_sent(work, sent, path, info)
    except OSError:
        raise Refused("refused") from None
    return {"deleted": True}


def operate(home: Path, operation: str, path: str, version: str, limit: int) -> dict[str, object]:
    try:
        opened = open_outputs(home.absolute())
    except Refused:
        # A linked or replaced outputs directory delivers nothing.
        if operation != "list":
            raise
        opened = None
    if opened is None:
        if operation == "list":
            return {"outputs": [], "truncated": False}
        raise Refused("not_found")
    work, root = opened
    try:
        sent = read_sent(work)
        if operation == "list":
            found, truncated = walk(root, limit, sent)
            return {"outputs": found, "truncated": truncated}
        if operation == "read":
            return read(root, path, version, limit, sent)
        if operation == "delete":
            return dismiss(work, root, path, version, sent)
        raise Refused("refused")
    finally:
        os.close(root)
        os.close(work)


def main() -> None:
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    resource.setrlimit(resource.RLIMIT_CPU, (10, 10))
    resource.setrlimit(resource.RLIMIT_AS, (1024 * 1024 * 1024, 1024 * 1024 * 1024))
    resource.setrlimit(resource.RLIMIT_NOFILE, (64, 64))
    try:
        payload = json.load(sys.stdin)
        print(json.dumps({"result": operate(Path(sys.argv[1]), **payload)}))
    except Refused as exc:
        print(json.dumps({"error": exc.code}))
    except Exception:
        print(json.dumps({"error": "refused"}))


if __name__ == "__main__":
    main()
