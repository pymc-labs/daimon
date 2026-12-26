"""Bounded file operations, executed only after dropping to the tool identity."""

from __future__ import annotations

import base64
import errno
import json
import os
import resource
import stat
import subprocess
import sys
from contextlib import suppress
from pathlib import Path

SEARCHES = frozenset({"glob", "grep"})
SEARCH_TIMEOUT = 30
TEXT_LIMIT = 100_000
IMAGE_LIMIT = 5 * 1024 * 1024
GLOB_LIMIT = 1000
# What the model reads when an operation fails: fixed text, never a path or file content.
FAILED = "File operation refused or failed"
REASONS = {
    errno.ENOENT: "no such file or directory",
    errno.ENOTDIR: "a part of the path is not a directory",
    errno.EISDIR: "the path is a directory",
    errno.ELOOP: "symbolic links are not followed",
    errno.EACCES: "permission denied",
    errno.EPERM: "permission denied",
    errno.EFBIG: "the file is too large",
    errno.ENOSPC: "the workspace is full",
}
IMAGE_TYPES = (
    (b"\x89PNG\r\n\x1a\n", "image/png"),
    (b"\xff\xd8\xff", "image/jpeg"),
    (b"GIF87a", "image/gif"),
    (b"GIF89a", "image/gif"),
)


class Refused(ValueError):
    """A refusal whose fixed text the model reads."""


def reason(error: Exception) -> str:
    """The text the model reads for `error`; one with no fixed text gets `FAILED`."""
    if isinstance(error, Refused):
        return str(error)
    if isinstance(error, UnicodeDecodeError):
        return "the file is not UTF-8 text; open it with a program or a Python library in bash"
    if isinstance(error, OSError) and error.errno in REASONS:
        return REASONS[error.errno]
    return FAILED


def open_parent(root: Path, parts: tuple[str, ...], *, create: bool) -> tuple[int, str]:
    if not parts or any(part in {"", ".", ".."} for part in parts):
        raise Refused("invalid file path")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    descriptor = os.open(root, flags)
    try:
        for part in parts[:-1]:
            if create:
                with suppress(FileExistsError):
                    os.mkdir(part, mode=0o700, dir_fd=descriptor)
            child = os.open(part, flags, dir_fd=descriptor)
            os.close(descriptor)
            descriptor = child
        return descriptor, parts[-1]
    except BaseException:
        os.close(descriptor)
        raise


def image_type(head: bytes) -> str | None:
    if head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        return "image/webp"
    return next((media for magic, media in IMAGE_TYPES if head.startswith(magic)), None)


def from_work(home: Path, path: str) -> str:
    """`path` without the workspace's own path or `~`, as a shell in the workspace reads it."""
    for prefix in ("~/", f"{home / 'work'}/"):
        if path.startswith(prefix):
            return path[len(prefix) :].lstrip("/") or "."
    return "." if path == "~" else path


def confined(home: Path, operation: str, path: str) -> tuple[Path, Path]:
    """The target and the root it sits in; reads and searches may also use skills."""
    work = home / "work"
    target = Path(os.path.abspath(work / path))
    roots = (work, home / "skills") if operation == "read" or operation in SEARCHES else (work,)
    root = next((root for root in roots if target.is_relative_to(root)), None)
    if root is None:
        raise Refused("path is outside workspace and skills")
    return target, root


def search(
    home: Path,
    operation: str,
    path: str,
    pattern: str,
    glob: str,
    ignore_case: bool,
    context: int,
) -> str:
    """List files or grep them with ripgrep, never leaving the roots `read` may use."""
    target, root = confined(home, operation, path)
    parts = target.relative_to(root).parts
    if parts:
        parent, name = open_parent(root, parts, create=False)
        try:
            if stat.S_ISLNK(os.stat(name, dir_fd=parent, follow_symlinks=False).st_mode):
                raise Refused("search path must not be a symlink")
        finally:
            os.close(parent)
    else:
        os.close(os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW))
    work = home / "work"
    os.chdir(os.open(work, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW))
    # Work paths stay relative to work; skills paths are absolute. No path searches work.
    argument = [] if target == work else [str(target.relative_to(work) if root == work else target)]
    argv = ["rg", "--no-config", "--no-ignore-parent", "--no-mmap", "--sort", "path"]
    if operation == "glob":
        argv += ["--files", *(["--glob", pattern] if pattern else [])]
    else:
        argv += ["--no-heading", "--color", "never", "-n", "--max-columns", "500"]
        argv += ["--max-columns-preview", *(["-i"] if ignore_case else [])]
        argv += ["-C", str(max(0, min(context, 10)))] if context else []
        argv += ["--glob", glob] if glob else []
        argv += ["-e", pattern]
    # Ripgrep reads stdin when it is a pipe and no path is given, so close it.
    with subprocess.Popen(
        [*argv, "--", *argument],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    ) as process:
        assert process.stdout is not None
        data = process.stdout.read(4 * TEXT_LIMIT)
        capped = len(data) == 4 * TEXT_LIMIT
        if capped:
            process.kill()
        elif process.wait() not in (0, 1):
            raise Refused("search failed")
    text = data.decode(errors="replace")
    if operation == "glob":
        lines = sorted(text.splitlines()[: -1 if capped else None])
        capped = capped or len(lines) > GLOB_LIMIT
        text = "\n".join(lines[:GLOB_LIMIT])
    else:
        capped = capped or len(text) > TEXT_LIMIT
        text = text[:TEXT_LIMIT].rstrip("\n")
    return (text + ("\n[truncated]" if capped else "")) if text else "no matches"


def operate(
    home: Path,
    operation: str,
    path: str,
    content: str = "",
    old: str = "",
    new: str = "",
    pattern: str = "",
    glob: str = "",
    ignore_case: bool = False,
    context: int = 0,
) -> dict[str, object]:
    home = home.absolute()
    path = from_work(home, path)
    if operation in SEARCHES:
        if operation == "glob":
            pattern = from_work(home, pattern)
        glob = from_work(home, glob)
        return {"output": search(home, operation, path, pattern, glob, ignore_case, context)}
    target, root = confined(home, operation, path)
    parent, name = open_parent(root, target.relative_to(root).parts, create=operation == "write")
    descriptor = -1
    try:
        flags = os.O_NOFOLLOW | os.O_NONBLOCK
        flags |= os.O_RDONLY if operation == "read" else os.O_RDWR
        if operation == "write":
            flags |= os.O_CREAT
        descriptor = os.open(name, flags, 0o600, dir_fd=parent)
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode):
            raise Refused("file tools require a regular file")
        if operation != "read":
            os.fchown(descriptor, os.geteuid(), os.getegid())
        media = image_type(os.pread(descriptor, 12, 0)) if operation == "read" else None
        if media:
            if info.st_size > IMAGE_LIMIT:
                raise Refused("image exceeds 5 MiB")
            with os.fdopen(descriptor, "rb") as image:
                descriptor = -1
                data = image.read(IMAGE_LIMIT + 1)
            if len(data) > IMAGE_LIMIT:
                raise Refused("image exceeds 5 MiB")
            marker = f"[image {media} {len(data)}]"
            return {"output": marker, "images": [[media, base64.b64encode(data).decode()]]}
        with os.fdopen(descriptor, "r" if operation == "read" else "r+", encoding="utf-8") as file:
            descriptor = -1
            if operation == "read":
                text = file.read(TEXT_LIMIT + 1)
                if len(text) > TEXT_LIMIT:
                    cut = f"[truncated at {TEXT_LIMIT} characters; read the rest with grep or bash]"
                    text = f"{text[:TEXT_LIMIT]}\n{cut}"
                return {"output": text}
            if operation == "edit":
                if info.st_size > 1_048_576:
                    raise Refused("edit file exceeds 1 MiB")
                original = file.read(1_048_577)
                found = original.count(old) if old else 0
                if found != 1:
                    raise Refused(
                        f"old text occurs {found} times; include more of the text around it"
                        if found
                        else "old text not found; read the file and copy the text exactly"
                    )
                content = original.replace(old, new, 1)
            elif operation != "write":
                raise Refused("unknown file operation")
            file.seek(0)
            file.write(content)
            file.truncate()
        return {"output": "edited" if operation == "edit" else "written"}
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        os.close(parent)


def limit(resource_id: int, value: int) -> None:
    resource.setrlimit(resource_id, (value, value))


def main() -> None:
    limit(resource.RLIMIT_CORE, 0)
    limit(resource.RLIMIT_AS, 512 * 1024 * 1024)
    limit(resource.RLIMIT_FSIZE, 256 * 1024 * 1024)
    try:
        payload = json.load(sys.stdin)
        searching = payload.get("operation") in SEARCHES
        limit(resource.RLIMIT_CPU, SEARCH_TIMEOUT if searching else 3)
        limit(resource.RLIMIT_NOFILE, 256 if searching else 64)
        print(json.dumps(operate(Path(sys.argv[1]), **payload)))
    except Exception as error:
        # Paths and file contents can carry secrets: the model reads a fixed reason only.
        print(json.dumps({"error": reason(error)}))
        sys.exit(1)


if __name__ == "__main__":
    main()
