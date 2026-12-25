"""Files shared with a message that a self-hosted agent receives in its workspace.

Other backends hand a shared file over as a download link, which the agent fetches. A
self-hosted agent may have no route to that link, so its turn carries the bytes instead:
`workspace_file_blocks` is the one rule, for every chat path, the helper asks and the files a
conversation brings along when it moves here. A file over a cap, or one that cannot be read,
keeps its link in the turn text, so nothing is lost.
"""

from __future__ import annotations

import asyncio
import base64
import mimetypes
import re
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Literal, TypedDict

import structlog
from mux.profiles import get_profile

log = structlog.get_logger(__name__)

#: Files one turn may carry, and the bytes of one and of all; the caps a conversation's
#: files carry over under (`daimon.core.turn.replace_binding`).
MAX_FILES = 20
MAX_FILE_BYTES = 10 * 1024 * 1024
MAX_TOTAL_BYTES = 50 * 1024 * 1024

#: Where the harness saves a turn's files in the agent's workspace.
UPLOADS_DIR = "~/uploads"

#: How long one file's read may take before the turn goes on with its link only.
READ_TIMEOUT_S = 30.0

_UNSAFE = re.compile(r"[^A-Za-z0-9._-]")


class FileSourceParam(TypedDict):
    type: Literal["base64"]
    media_type: str
    data: str


class FileBlockParam(TypedDict):
    """A file in a host `user.message`. Daimon's own shape, never sent to Managed Agents."""

    type: Literal["file"]
    filename: str
    source: FileSourceParam


@dataclass(frozen=True)
class WorkspaceFile:
    """A file that came with a message, and how to read its bytes."""

    name: str
    size: int | None
    read: Callable[[], Awaitable[bytes | None]]
    media_type: str | None = None


def safe_filename(name: str) -> str:
    """`name` as a plain file name: no folders, and only letters, digits, `.`, `_` and `-`."""
    base = _UNSAFE.sub("_", name.rsplit("/", 1)[-1])[-120:].lstrip(".")
    return base or "file"


def saves_files(profile: str) -> bool:
    """Whether a turn on `profile` carries shared files as bytes, to save in the workspace."""
    return get_profile(profile).provider == "selfhosted"


def kept(data: bytes) -> Callable[[], Awaitable[bytes | None]]:
    """A reader for bytes already in hand."""

    async def read() -> bytes | None:
        return data

    return read


async def workspace_file_blocks(
    profile: str, files: Sequence[WorkspaceFile]
) -> list[FileBlockParam]:
    """The files a turn on `profile` carries, in order, within the caps; none elsewhere."""
    blocks: list[FileBlockParam] = []
    if not files or not saves_files(profile):
        return blocks
    total = 0
    for file in files:
        if len(blocks) >= MAX_FILES:
            break
        if file.size is not None and (
            file.size > MAX_FILE_BYTES or total + file.size > MAX_TOTAL_BYTES
        ):
            continue
        try:
            async with asyncio.timeout(READ_TIMEOUT_S):
                data = await file.read()
        # A failed or stalled read means a link only; the turn must still run.
        except Exception as error:
            log.warning("files.read_failed", err_type=type(error).__name__)
            continue
        if not data or len(data) > MAX_FILE_BYTES or total + len(data) > MAX_TOTAL_BYTES:
            continue
        media_type = (file.media_type or mimetypes.guess_type(file.name)[0] or "").split(";")[0]
        blocks.append(
            FileBlockParam(
                type="file",
                filename=safe_filename(file.name),
                source=FileSourceParam(
                    type="base64",
                    media_type=media_type.strip() or "application/octet-stream",
                    data=base64.standard_b64encode(data).decode(),
                ),
            )
        )
        total += len(data)
    return blocks
