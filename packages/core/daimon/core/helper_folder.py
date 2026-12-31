"""The folder a turn's agent shares with its helpers: its limits, paths, archives and commands.

Pure, no database: `daimon.core.stores.helper_folder` keeps the files and the MCP server's
`/helper-folder` route moves them. The folder lives as long as the asking turn. People send
it as a tar.gz of their whole copy, so reading an archive is the one parser of outside input
here: anything wrong with it raises `BadArchiveError`, nothing else.
"""

from __future__ import annotations

import gzip
import tarfile
import zlib
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from itertools import count
from pathlib import PurePosixPath
from typing import IO, NamedTuple, Protocol, cast
from urllib.parse import quote

from daimon.core.stores.file_uploads import MAX_UPLOAD_BYTES

#: What the whole folder may hold.
MAX_FOLDER_BYTES = 200_000_000
MAX_FOLDER_FILES = 1_000
MAX_PATH_CHARS = 300
_NO_ROOM = (
    f"There is no room left in the folder: it holds at most {MAX_FOLDER_BYTES // 1_000_000} MB "
    f"and {MAX_FOLDER_FILES:,} files."
)
#: Why a write is refused, and what whoever wrote can do about it.
FOLDER_FULL = (
    f"{_NO_ROOM} Delete the files nobody needs any more with the folder's "
    "delete_file command, then try again."
)
#: The same for an agent whose sandbox can't reach the folder, so can't delete from it.
FOLDER_FULL_BLOCKED = (
    f"{_NO_ROOM} They stay until you have answered this message, so ask for fewer or smaller files."
)
#: What an archive may unpack to: the folder, and a few headers for each of its files.
MAX_UNPACKED_BYTES = MAX_FOLDER_BYTES + MAX_FOLDER_FILES * 4096
#: What may be read between two entries of an archive: the parser holds all of it at once.
MAX_HEADER_BYTES = 1_000_000
#: Files and folders in one archive, those left out too.
MAX_ARCHIVE_ENTRIES = 10_000


class BadArchiveError(Exception):
    """The upload is not a tar.gz, or takes more to read than a folder is worth."""


def clean_path(raw: str) -> str | None:
    """A path in the folder in its one spelling, or None when it is not a plain relative path.

    A leading `./` goes (`tar -cz -C shared .` writes it); `..`, an empty part, a leading `/`
    and control characters are refused, and so is a name that is not valid text (a tar entry
    can hold any bytes).
    """
    if len(raw) > MAX_PATH_CHARS:  # first: splitting a very long name takes seconds
        return None
    try:
        raw.encode()
    except UnicodeEncodeError:
        return None
    parts = raw.split("/")
    while parts[:1] == ["."]:
        parts.pop(0)
    if (
        not parts
        or any(part in ("", ".", "..") for part in parts)
        or any(ord(char) < 32 or ord(char) == 127 for char in raw)
    ):
        return None
    return "/".join(parts)


def numbered_paths(path: str) -> Iterator[str]:
    """`path`, then `name-2.csv`, `name-3.csv`: the names a file takes when others have its own."""
    yield path
    folder, slash, name = path.rpartition("/")
    file = PurePosixPath(name)
    for number in count(2):
        yield f"{folder}{slash}{file.stem}-{number}{file.suffix}"


@dataclass(frozen=True)
class ArchiveFile:
    path: str
    content: bytes


@dataclass(frozen=True)
class LeftOut:
    """An archive entry that was not taken, and why, in words for the sender."""

    name: str
    why: str


class _Reads(Protocol):
    def read(self, size: int = -1, /) -> bytes: ...


class _Capped:
    """A file that refuses to be read past `stop` or past `limit`, so both the headers of one
    entry and all that an archive unpacks to are bounded, not only what was sent."""

    def __init__(self, inner: _Reads, limit: int) -> None:
        self._inner, self._limit, self._seen = inner, limit, 0
        self.stop = MAX_HEADER_BYTES

    def read(self, size: int = -1) -> bytes:
        # Ask for one byte past what is left, so a long header cannot fill memory first.
        left = min(self.stop, self._limit) - self._seen
        data = self._inner.read(left + 1 if size < 0 else min(size, left + 1))
        self._seen += len(data)
        if self._seen > self._limit:
            raise BadArchiveError(
                f"The archive unpacks to more than {MAX_FOLDER_BYTES // 1_000_000} MB."
            )
        if self._seen > self.stop:
            raise BadArchiveError(
                "A file in the archive has a name or other details over 1 MB. "
                "Send the files one by one."
            )
        return data


def _entries(tar: tarfile.TarFile, reader: _Capped) -> Iterator[tarfile.TarInfo]:
    """The archive's entries, none kept, with at most `MAX_HEADER_BYTES` read to reach each."""
    count = 0
    while True:
        # From where the last entry ends: passing over a large file is not a header.
        reader.stop = tar.offset + MAX_HEADER_BYTES
        member = tar.next()
        reader.stop = MAX_UNPACKED_BYTES
        if member is None:
            return
        # tarfile keeps every header it read, in a list its type stubs leave out.
        tar.members.clear()  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType]
        count += 1
        if count > MAX_ARCHIVE_ENTRIES:
            raise BadArchiveError(
                f"The archive holds more than {MAX_ARCHIVE_ENTRIES:,} files and folders. "
                "Send only the files that are needed."
            )
        yield member


def read_archive(
    source: IO[bytes], limit: int = MAX_UNPACKED_BYTES
) -> Iterator[ArchiveFile | LeftOut]:
    """The plain files of a tar.gz, one at a time; links, devices, paths outside the folder and
    files over `MAX_UPLOAD_BYTES` come out as `LeftOut`. Only one file is held at once."""
    try:
        reader = _Capped(gzip.GzipFile(fileobj=source), limit)
        # A stream reader calls read() and nothing else, which is all `_Capped` has.
        with tarfile.open(fileobj=cast(IO[bytes], reader), mode="r|") as tar:
            for member in _entries(tar, reader):
                if member.isdir():
                    continue
                path = clean_path(member.name)
                # A name that is not text still has to read as words to its sender.
                name = member.name[:MAX_PATH_CHARS].encode("utf-8", "replace").decode()
                if member.sparse is not None:
                    # A few bytes sent can stand for gaps of any size.
                    raise BadArchiveError(
                        f"{name!r} has gaps in it (a sparse file). Send that file on its own."
                    )
                if member.issym() or member.islnk():
                    yield LeftOut(name, "it is a link")
                elif member.type not in (tarfile.REGTYPE, tarfile.AREGTYPE):
                    yield LeftOut(name, "it is not a plain file")
                elif path is None:
                    yield LeftOut(name, "its path is not allowed")
                elif member.size > MAX_UPLOAD_BYTES:
                    yield LeftOut(name, f"it is over {MAX_UPLOAD_BYTES // 1_000_000} MB")
                else:
                    file = tar.extractfile(member)
                    yield ArchiveFile(path, b"" if file is None else file.read())
    # The one boundary for outside bytes: whatever the parsers raise is one answer. Headers
    # that follow one another without end are read by recursion.
    except (
        tarfile.TarError,
        OSError,
        EOFError,
        zlib.error,
        ValueError,
        RecursionError,
    ) as error:
        raise BadArchiveError("That is not a tar.gz archive.") from error


class FolderCommands(NamedTuple):
    """The shell commands that work on the folder, for a link's base URL."""

    pull: str
    push: str
    push_file: str
    delete_file: str


def folder_commands(base_url: str) -> FolderCommands:
    """The commands for the folder at `base_url` (`.../helper-folder/<token>`). The same for
    the asking agent and its helpers; only the token in the URL differs."""
    return FolderCommands(
        pull=f'mkdir -p shared && curl -sSf "{base_url}" | tar -xz -C shared',
        # No -f on an upload: a refusal's own words are the answer; the pull keeps it, so an
        # error text never reaches tar.
        push=f'tar -cz -C shared . | curl -sS -T - "{base_url}"',
        push_file=f'curl -sS -T <file> "{base_url}/<path>"',
        delete_file=f'curl -sS -X DELETE "{base_url}/<path>"',
    )


def file_url(base_url: str, path: str) -> str:
    """The link to one file of the folder."""
    return f"{base_url}/{quote(path, safe='/')}"


async def one_file(path: str, content: bytes) -> AsyncIterator[tuple[str, bytes]]:
    """A single file as the stream the folder store takes."""
    yield path, content
