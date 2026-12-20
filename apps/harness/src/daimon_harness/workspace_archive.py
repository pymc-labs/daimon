"""A session's working files as one gzipped tar (`workspace`), read from one session and
written into a new one before its first turn, so a replaced conversation keeps its files."""

from __future__ import annotations

import base64
import gzip
import hashlib
import io
import tarfile
from pathlib import Path
from typing import BinaryIO, cast

from mux.drivers.selfhosted.wire import WORKSPACE_MAX_BYTES, WorkspaceArchive

from .checkpoint_archive import MAX_BYTES, OverLimit, restore_work
from .checkpoints import export_archive, place_work, scratch
from .isolation import tool_identity


def _packed(source: Path) -> bytes:
    """`source` gzipped, stopping once it passes the carry limit."""
    buffer = io.BytesIO()
    with source.open("rb") as raw, gzip.GzipFile(fileobj=buffer, mode="wb", mtime=0) as packed:
        while chunk := raw.read(1024 * 1024):
            packed.write(chunk)
            if buffer.tell() > WORKSPACE_MAX_BYTES:
                raise OverLimit("workspace exceeds the carry limit")
    if buffer.tell() > WORKSPACE_MAX_BYTES:
        raise OverLimit("workspace exceeds the carry limit")
    return buffer.getvalue()


def export_workspace(home: Path, sandbox: tuple[Path, int] | None) -> WorkspaceArchive:
    """The work directory through the checkpoint exporter: secret files are skipped, links
    and files past its limits are left out and named."""
    with scratch(home) as stage:
        if sandbox is None:
            with tarfile.open(stage / "work.tar", "w"):
                report: dict[str, object] = {}
        else:
            path, uid = sandbox
            report = export_archive(path, *tool_identity(path, uid), stage)
        data = _packed(stage / "work.tar")
    skipped = report.get("skipped")
    items = cast(list[dict[str, object]], skipped) if isinstance(skipped, list) else []
    paths = [str(item["path"]) for item in items]
    return WorkspaceArchive(
        content_b64=base64.b64encode(data).decode("ascii"),
        sha256=hashlib.sha256(data).hexdigest(),
        left_out=paths,
        left_out_count=int(str(report.get("skipped_count", 0))),
    )


def import_workspace(home: Path, sandbox: tuple[Path, int], data: bytes, limit: int) -> None:
    """Unpack into the session's empty work directory, refusing more than `limit` bytes."""
    path, uid = sandbox
    user = tool_identity(path, uid)[0]
    with scratch(home) as stage, gzip.GzipFile(fileobj=io.BytesIO(data)) as source:
        try:
            restore_work(cast(BinaryIO, source), stage / "work", min(limit, MAX_BYTES))
        except (OSError, EOFError, tarfile.TarError) as exc:
            raise ValueError("invalid workspace archive") from exc
        place_work(stage / "work", path, user)
