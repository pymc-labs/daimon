"""`/helper-folder/{token}` and `/helper-folder/{token}/{path}`: the folder a turn's agent
shares with its helpers, as one tar.gz or one file at a time.

The token is the authorization (`daimon.core.stores.helper_folder`) and is checked before any
body is read. Like `/helper-files` it bypasses IdentityMiddleware.
"""

from __future__ import annotations

import asyncio
import io
import os
import tarfile
import tempfile
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from datetime import UTC, datetime
from typing import IO

import structlog
from daimon.adapters.mcp.uploads import capped_body
from daimon.core.helper_folder import (
    FOLDER_FULL,
    MAX_UNPACKED_BYTES,
    BadArchiveError,
    LeftOut,
    clean_path,
    one_file,
    read_archive,
)
from daimon.core.media.filenames import attachment_disposition
from daimon.core.stores import helper_folder
from daimon.core.stores.file_uploads import MAX_UPLOAD_BYTES
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response, StreamingResponse

log = structlog.get_logger(__name__)

_NOT_FOUND = "unknown or expired link\n"
_FULL = f"Nothing was saved. {FOLDER_FULL}\n"
_HEADERS = {
    "Cache-Control": "private, no-store",
    "Content-Security-Policy": "sandbox",
    "X-Content-Type-Options": "nosniff",
}
#: Names listed back to the sender before "and N more".
_LISTED = 5
_CHUNK = 1 << 16


def _say(names: list[str]) -> str:
    # Names are the sender's text; keep the answer to plain printable lines.
    shown = ["".join(c if c.isprintable() else "?" for c in name) for name in names[:_LISTED]]
    more = f" and {len(names) - _LISTED} more" if len(names) > _LISTED else ""
    return ", ".join(shown) + more


def _report_lines(report: helper_folder.WriteReport, left_out: list[LeftOut]) -> str:
    saved = len(report.saved)
    first = f"Saved {saved} file{'' if saved == 1 else 's'}." if saved else "Nothing new to save."
    notes: list[str] = []
    if report.kept_newer:
        notes.append(f"Kept the newer version of {_say(report.kept_newer)}.")
    if report.stay_deleted:
        notes.append(f"Left out, because it was deleted: {_say(report.stay_deleted)}.")
    if report.blocked:
        notes.append(f"A file and a folder can't share a name: {_say(report.blocked)}.")
    if left_out:
        notes.append(f"Left out {_say([f'{o.name} ({o.why})' for o in left_out])}.")
    return "\n".join([first, *([" ".join(notes)] if notes else [])]) + "\n"


async def _spool(request: Request, limit: int) -> IO[bytes] | None:
    """The request body in a temporary file, or None once it passes `limit`. Counts as it
    reads: a chunked body has no Content-Length to refuse on."""
    declared = request.headers.get("content-length")
    if declared is not None and declared.isdigit() and int(declared) > limit:
        return None
    spool = tempfile.TemporaryFile()  # noqa: SIM115  # closed by the caller
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > limit:
            spool.close()
            return None
        await asyncio.to_thread(spool.write, chunk)
    spool.seek(0)
    return spool


async def _entries(source: IO[bytes], left_out: list[LeftOut]) -> AsyncIterator[tuple[str, bytes]]:
    """The archive's files, each read in a thread, one at a time."""
    entries = read_archive(source)
    while (entry := await asyncio.to_thread(next, entries, None)) is not None:
        if isinstance(entry, LeftOut):
            left_out.append(entry)
        else:
            yield entry.path, entry.content


def _chunks(file: IO[bytes]) -> Iterator[bytes]:
    with file:
        while chunk := file.read(_CHUNK):
            yield chunk


def _add(tar: tarfile.TarFile, path: str, content: bytes, mtime: datetime) -> None:
    info = tarfile.TarInfo(path)
    info.size, info.mtime, info.mode = len(content), int(mtime.timestamp()), 0o644
    tar.addfile(info, io.BytesIO(content))


def build_helper_folder_route(
    session_factory: async_sessionmaker[AsyncSession],
) -> Callable[[Request], Awaitable[Response]]:
    """Build `GET|PUT /helper-folder/{token}[/{path}]`, and `DELETE` for one file."""

    async def pull(access: helper_folder.FolderAccess) -> Response:
        spool = tempfile.TemporaryFile()  # noqa: SIM115  # streamed, then closed, below
        try:
            async with session_factory() as session:
                with tarfile.open(fileobj=spool, mode="w:gz", compresslevel=1) as tar:
                    async for file, content in helper_folder.stream_files(
                        session, origin_id=access.origin_id
                    ):
                        await asyncio.to_thread(_add, tar, file.path, content, file.updated_at)
            size = spool.seek(0, os.SEEK_END)
            spool.seek(0)
        except BaseException:
            spool.close()
            raise
        return StreamingResponse(
            _chunks(spool),
            media_type="application/gzip",
            headers={
                "Content-Length": str(size),
                "Content-Disposition": attachment_disposition("shared.tar.gz"),
                **_HEADERS,
            },
        )

    async def push(request: Request, access: helper_folder.FolderAccess) -> Response:
        spool = await _spool(request, MAX_UNPACKED_BYTES)
        if spool is None:
            return PlainTextResponse(_FULL, status_code=413)
        left_out: list[LeftOut] = []
        try:
            async with session_factory.begin() as session:
                report = await helper_folder.write_files(
                    session,
                    access=access,
                    files=_entries(spool, left_out),
                    keep_newer=True,
                    now=datetime.now(UTC),
                )
        except BadArchiveError as error:
            return PlainTextResponse(f"{error} Nothing was saved.\n", status_code=400)
        except helper_folder.FolderFullError:
            return PlainTextResponse(_FULL, status_code=413)
        except helper_folder.LinkEndedError:
            return PlainTextResponse(_NOT_FOUND, status_code=404)
        finally:
            spool.close()
        log.info("helper_folder.pushed", saved=len(report.saved), left_out=len(left_out))
        return PlainTextResponse(_report_lines(report, left_out))

    async def get_file(access: helper_folder.FolderAccess, path: str) -> Response:
        async with session_factory() as session:
            content = await helper_folder.read_file(session, origin_id=access.origin_id, path=path)
        if content is None:
            return PlainTextResponse("There is no such file in the folder.\n", status_code=404)
        return Response(
            content,
            media_type="application/octet-stream",
            headers={
                "Content-Disposition": attachment_disposition(path.rsplit("/", 1)[-1]),
                **_HEADERS,
            },
        )

    async def put_file(request: Request, access: helper_folder.FolderAccess, path: str) -> Response:
        body = await capped_body(request)
        if body is None:
            return PlainTextResponse(
                f"A file may be at most {MAX_UPLOAD_BYTES // 1_000_000} MB.\n", status_code=413
            )
        try:
            async with session_factory.begin() as session:
                report = await helper_folder.write_files(
                    session,
                    access=access,
                    files=one_file(path, body),
                    keep_newer=False,
                    now=datetime.now(UTC),
                )
        except helper_folder.FolderFullError:
            return PlainTextResponse(_FULL, status_code=413)
        except helper_folder.LinkEndedError:
            return PlainTextResponse(_NOT_FOUND, status_code=404)
        if report.blocked:
            return PlainTextResponse(
                f"{path} was not saved: a file and a folder can't share a name.\n", status_code=409
            )
        return PlainTextResponse(f"Saved {path}.\n", status_code=201)

    async def delete_file(access: helper_folder.FolderAccess, path: str) -> Response:
        try:
            async with session_factory.begin() as session:
                deleted = await helper_folder.delete_file(
                    session, access=access, path=path, now=datetime.now(UTC)
                )
        except helper_folder.LinkEndedError:
            return PlainTextResponse(_NOT_FOUND, status_code=404)
        # Gone either way, so a second delete is no error.
        return PlainTextResponse(
            f"Deleted {path}.\n" if deleted else f"There is no {path} in the folder.\n"
        )

    async def helper_folder_route(request: Request) -> Response:
        token = request.path_params["token"]
        raw = request.path_params.get("path", "")
        async with session_factory() as session:
            access = await helper_folder.resolve_access(session, token=token, now=datetime.now(UTC))
        if access is None:
            return PlainTextResponse(_NOT_FOUND, status_code=404)
        if not raw:
            if request.method == "DELETE":
                return PlainTextResponse("Name the one file to delete.\n", status_code=400)
            return await (pull(access) if request.method == "GET" else push(request, access))
        path = clean_path(raw)
        if path is None:
            return PlainTextResponse("That is not a path in the folder.\n", status_code=400)
        if request.method == "GET":
            return await get_file(access, path)
        if request.method == "DELETE":
            return await delete_file(access, path)
        return await put_file(request, access, path)

    return helper_folder_route
