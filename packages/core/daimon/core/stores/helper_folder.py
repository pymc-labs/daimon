"""The folder a running turn's agent shares with its helpers (`daimon.core.helper_folder`).

A link's token is the authorization: the origin's `helper_folder_token` (the asking agent,
while its turn runs) or a helper ask's `files_token` (that helper, only while its ask runs).
Every write says whose it is (`FolderAccess.ask_id`, None for the asking agent). Rows go with
the origin.
"""

from __future__ import annotations

import asyncio
import hashlib
import uuid
from collections.abc import AsyncIterable, AsyncIterator
from dataclasses import dataclass, field
from datetime import datetime

from daimon.core._models import HelperAsk, HelperFolderFile, TurnOrigin
from daimon.core.helper_folder import MAX_FOLDER_BYTES, MAX_FOLDER_FILES
from daimon.core.stores.domain import HelperFolderFileRow
from sqlalchemy import func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncSession

#: Hashes of earlier versions kept per file, to tell an old copy from a new file.
MAX_OLD_VERSIONS = 64


class FolderFullError(Exception):
    """The write would take the folder past its limits; nothing was saved."""


class LinkEndedError(Exception):
    """The link stopped working while the write waited: its turn or its ask ended."""


@dataclass(frozen=True)
class FolderAccess:
    """Who a token lets into which folder."""

    origin_id: uuid.UUID
    tenant_id: uuid.UUID
    ask_id: uuid.UUID | None = None


@dataclass
class WriteReport:
    saved: list[str] = field(default_factory=list[str])
    kept_newer: list[str] = field(default_factory=list[str])
    """Entries equal to an earlier version of a file: an old copy, not an edit."""
    blocked: list[str] = field(default_factory=list[str])
    """Entries whose name is already a file's folder, or whose folder is already a file."""


async def resolve_access(
    session: AsyncSession, *, token: str, now: datetime
) -> FolderAccess | None:
    """Who `token` is, while its turn is live: the asking agent's, or a running helper's."""
    origin = (
        await session.execute(
            select(TurnOrigin.id, TurnOrigin.tenant_id).where(
                TurnOrigin.helper_folder_token == token, TurnOrigin.expires_at > now
            )
        )
    ).first()
    if origin is not None:
        return FolderAccess(origin.id, origin.tenant_id)
    ask = (
        await session.execute(
            select(HelperAsk.id, HelperAsk.origin_id, HelperAsk.tenant_id)
            .join(TurnOrigin, TurnOrigin.id == HelperAsk.origin_id)
            .where(
                HelperAsk.files_token == token,
                HelperAsk.status == "running",
                TurnOrigin.expires_at > now,
                # A turn the previous release serves has no folder, whatever its asks hold.
                TurnOrigin.helper_folder_token.is_not(None),
            )
        )
    ).first()
    return None if ask is None else FolderAccess(ask.origin_id, ask.tenant_id, ask.id)


async def _still_allowed(session: AsyncSession, access: FolderAccess, now: datetime) -> bool:
    live = select(TurnOrigin.id).where(
        TurnOrigin.id == access.origin_id,
        TurnOrigin.expires_at > now,
        TurnOrigin.helper_folder_token.is_not(None),
    )
    if access.ask_id is not None:
        live = live.join(HelperAsk, HelperAsk.origin_id == TurnOrigin.id).where(
            HelperAsk.id == access.ask_id, HelperAsk.status == "running"
        )
    return await session.scalar(live) is not None


async def list_files(session: AsyncSession, *, origin_id: uuid.UUID) -> list[HelperFolderFileRow]:
    """The folder's files by path, without their bytes (the query never reads them)."""
    rows = await session.execute(
        select(
            HelperFolderFile.path,
            HelperFolderFile.size,
            HelperFolderFile.sha256,
            HelperFolderFile.ask_id,
            HelperFolderFile.updated_at,
        )
        .where(HelperFolderFile.origin_id == origin_id)
        .order_by(HelperFolderFile.path)
    )
    return [HelperFolderFileRow.model_validate(row, from_attributes=True) for row in rows]


async def read_file(session: AsyncSession, *, origin_id: uuid.UUID, path: str) -> bytes | None:
    return await session.scalar(
        select(HelperFolderFile.content).where(
            HelperFolderFile.origin_id == origin_id, HelperFolderFile.path == path
        )
    )


async def stream_files(
    session: AsyncSession, *, origin_id: uuid.UUID
) -> AsyncIterator[tuple[HelperFolderFileRow, bytes]]:
    """Every file with its bytes, one at a time, from one query: a snapshot that never holds
    the whole folder in memory."""
    result = await session.stream(
        select(HelperFolderFile)
        .where(HelperFolderFile.origin_id == origin_id)
        .order_by(HelperFolderFile.path)
        .execution_options(yield_per=4)
    )
    async for file in result.scalars():
        yield HelperFolderFileRow.model_validate(file), file.content


def _folders_of(path: str) -> list[str]:
    parts = path.split("/")[:-1]
    return ["/".join(parts[: i + 1]) for i in range(len(parts))]


async def write_files(
    session: AsyncSession,
    *,
    access: FolderAccess,
    files: AsyncIterable[tuple[str, bytes]],
    keep_newer: bool,
    now: datetime,
) -> WriteReport:
    """Save `files` (clean paths, `MAX_UPLOAD_BYTES` at most each) in the folder, in the
    caller's transaction, one writer to a folder at a time.

    A file equal to the current version is left as it is. With `keep_newer` (an archive: its
    sender's copy holds files it never touched) one equal to an earlier version is left too.
    Raises `FolderFullError` before the folder passes its limits; the caller's transaction
    then drops everything this call saved. `LinkEndedError` when the link stopped working.
    """
    # Its own lock, never the origin's row: the asking turn's other writes do not wait.
    await session.execute(
        select(
            func.pg_advisory_xact_lock(
                func.hashtextextended(f"helper_folder:{access.origin_id}", 0)
            )
        )
    )
    if not await _still_allowed(session, access, now):
        raise LinkEndedError
    held = {
        row.path: row
        for row in await session.execute(
            select(
                HelperFolderFile.path,
                HelperFolderFile.size,
                HelperFolderFile.sha256,
                HelperFolderFile.old_sha256s,
            ).where(HelperFolderFile.origin_id == access.origin_id)
        )
    }
    sizes = {path: row.size for path, row in held.items()}
    folders = {folder for path in sizes for folder in _folders_of(path)}
    report = WriteReport()
    async for path, content in files:
        digest = (await asyncio.to_thread(hashlib.sha256, content)).hexdigest()
        current = held.get(path)
        if current is not None and current.sha256 == digest:
            continue
        if keep_newer and current is not None and digest in current.old_sha256s:
            report.kept_newer.append(path)
            continue
        if path in folders or any(folder in sizes for folder in _folders_of(path)):
            report.blocked.append(path)
            continue
        sizes[path] = len(content)
        if len(sizes) > MAX_FOLDER_FILES or sum(sizes.values()) > MAX_FOLDER_BYTES:
            raise FolderFullError
        folders.update(_folders_of(path))
        values = {
            "content": content,
            "size": len(content),
            "sha256": digest,
            "ask_id": access.ask_id,
            "updated_at": now,
        }
        if current is None:
            await session.execute(
                insert(HelperFolderFile).values(
                    origin_id=access.origin_id,
                    tenant_id=access.tenant_id,
                    path=path,
                    old_sha256s=[],
                    **values,
                )
            )
        else:
            older = [*dict.fromkeys([*current.old_sha256s, current.sha256])][-MAX_OLD_VERSIONS:]
            await session.execute(
                update(HelperFolderFile)
                .where(
                    HelperFolderFile.origin_id == access.origin_id, HelperFolderFile.path == path
                )
                .values(old_sha256s=older, **values)
            )
        report.saved.append(path)
    return report
