"""Write a turn's inputs into the tool home and clone checkouts, run only as the tool identity.

Standard library only (`python -I`). Every write opens by descriptor with O_NOFOLLOW. File
contents and keys never reach stderr, and no repository token ever reaches this process. On
stdout the caller learns the saved paths, the checkouts that failed and, for a continued
turn's redaction set only, the keys file read back.
"""

from __future__ import annotations

import base64
import ctypes
import json
import os
import resource
import shutil
import stat
import subprocess
import sys
from contextlib import suppress
from pathlib import Path
from typing import NotRequired, TypedDict

CLONE_TIMEOUT = 120
READ_MAX = 1024 * 1024
DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
GIT_INCLUDE = "~/.daimon/gitconfig"


class Checkout(TypedDict):
    url: str
    path: str
    ref: str | None


class Payload(TypedDict):
    """A turn's inputs; a steer input's payload holds `files` only and leaves the rest as is."""

    files: list[tuple[str, str]]
    keys_file: NotRequired[str | None]
    forward: NotRequired[dict[str, str]]  # repository URL: the forwarder URL git uses instead
    repositories: NotRequired[list[Checkout]]
    read: NotRequired[bool]  # also report the keys file, for a continued turn's redaction


def open_directory(parent: int, name: str, *, create: bool) -> int | None:
    if create:
        with suppress(FileExistsError):
            os.mkdir(name, 0o700, dir_fd=parent)
    try:
        return os.open(name, DIRECTORY, dir_fd=parent)
    except FileNotFoundError:
        return None


def write_private(directory: int, name: str, data: bytes) -> None:
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW
    with os.fdopen(os.open(name, flags, 0o600, dir_fd=directory), "wb") as output:
        os.fchmod(output.fileno(), 0o600)
        output.write(data)


def replace_private(parent: int, directory: str, name: str, data: bytes | None) -> None:
    """Write `directory/name` with mode 0600, or remove it when `data` is None."""
    descriptor = (
        open_directory(parent, directory, create=data is not None) if directory else os.dup(parent)
    )
    if descriptor is None:
        return
    try:
        if data is None:
            with suppress(FileNotFoundError):
                os.unlink(name, dir_fd=descriptor)
        else:
            write_private(descriptor, name, data)
    finally:
        os.close(descriptor)


def save_upload(uploads: int, filename: str, data: bytes) -> str:
    """Save under a free name: `report.pdf`, then `report-1.pdf`, `report-2.pdf`."""
    stem, suffix = os.path.splitext(filename)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    for attempt in range(1000):
        name = f"{stem}-{attempt}{suffix}" if attempt else filename
        try:
            descriptor = os.open(name, flags, 0o600, dir_fd=uploads)
        except FileExistsError:
            continue
        with os.fdopen(descriptor, "wb") as output:
            output.write(data)
        return name
    raise FileExistsError("no free upload name")


def git_config(forward: dict[str, str]) -> bytes:
    """Git reaches each granted repository through the harness's forwarder, never a proxy."""
    lines: list[str] = []
    for url, base in forward.items():
        origin = base.rsplit("/", 1)[0]
        lines += [f'[url "{base}"]\n\tinsteadOf = "{url.removesuffix(".git")}"\n']
        lines += [f'[http "{origin}"]\n\tproxy = ""\n']
    return "".join(lines).encode()


def configure_git(work: int, forward: dict[str, str]) -> None:
    # Grants change every turn, so the file is rewritten; a turn without one removes it.
    replace_private(work, "", ".git-credentials", None)  # written by earlier versions
    replace_private(work, ".daimon", "gitconfig", git_config(forward) if forward else None)
    if forward:
        subprocess.run(
            ["git", "config", "--global", "--fixed-value", "--replace-all"]
            + ["include.path", GIT_INCLUDE, GIT_INCLUDE],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=10,
            check=True,
        )


def clone(work: Path, url: str, path: str, ref: str | None) -> bool:
    """Clone into `work/path` unless it exists; a present checkout belongs to the agent."""
    target = work / path
    if os.path.lexists(target):
        return True
    if not target.parent.resolve().is_relative_to(work.resolve()):
        return False
    try:
        target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        subprocess.run(
            ["git", "clone", "--quiet", "--filter=blob:none"]
            + (["--branch", ref] if ref else [])
            + ["--", url, str(target)],
            cwd=work,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=CLONE_TIMEOUT,
            check=True,
        )
    except (OSError, subprocess.SubprocessError):
        shutil.rmtree(target, ignore_errors=True)
        return False
    return True


def prepare(work: Path, payload: Payload) -> dict[str, object]:
    root = os.open(work, DIRECTORY)
    saved: list[str] = []
    keys = ""
    try:
        with suppress(OSError):  # there from an earlier turn, or replaced by the agent's own
            os.mkdir("outputs", 0o700, dir_fd=root)
        if payload["files"]:
            uploads = open_directory(root, "uploads", create=True)
            assert uploads is not None
            try:
                for filename, data in payload["files"]:
                    name = save_upload(uploads, filename, base64.b64decode(data, validate=True))
                    saved.append("uploads/" + name)
            finally:
                os.close(uploads)
        if "keys_file" in payload:
            text = payload["keys_file"]
            replace_private(root, ".daimon", ".env", None if text is None else text.encode())
        if "forward" in payload:
            configure_git(root, payload["forward"])
        if payload.get("read"):
            keys = read_private(root, ".daimon", ".env")
    finally:
        os.close(root)
    failed = [
        checkout["path"]
        for checkout in payload.get("repositories", [])
        if not clone(work, checkout["url"], checkout["path"], checkout["ref"])
    ]
    return {"saved": saved, "failed": failed, "keys_file": keys}


def read_private(parent: int, directory: str, name: str) -> str:
    """A regular file's text up to `READ_MAX`; empty when missing or anything else."""
    descriptor = open_directory(parent, directory, create=False) if directory else os.dup(parent)
    if descriptor is None:
        return ""
    try:
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        file = os.open(name, flags, dir_fd=descriptor)
    except OSError:
        return ""
    finally:
        os.close(descriptor)
    with os.fdopen(file, "rb") as source:
        if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
            return ""
        return source.read(READ_MAX).decode(errors="replace")


def main() -> None:
    for limit, value in (
        (resource.RLIMIT_CORE, 0),
        (resource.RLIMIT_CPU, 300),
        (resource.RLIMIT_AS, 4 * 1024 * 1024 * 1024),
        (resource.RLIMIT_FSIZE, 256 * 1024 * 1024),
    ):
        resource.setrlimit(limit, (value, value))
    try:
        if ctypes.CDLL(None, use_errno=True).prctl(38, 1, 0, 0, 0) != 0:  # PR_SET_NO_NEW_PRIVS
            raise OSError("cannot disable privilege escalation")
        payload, work = json.load(sys.stdin), Path(sys.argv[1])
        print(json.dumps(prepare(work, payload)))
    except Exception:
        # Paths, contents and tokens can be in an exception; the caller needs only failure.
        print(json.dumps({"error": "workspace setup failed"}))
        sys.exit(1)


if __name__ == "__main__":
    main()
