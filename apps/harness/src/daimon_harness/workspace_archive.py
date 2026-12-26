"""A session's working files as one gzipped tar (`workspace`), read from one session and
written into a new one before its first turn, so a replaced conversation keeps its files."""

from __future__ import annotations

import base64
import gzip
import hashlib
import io
import tarfile
from contextlib import suppress
from pathlib import Path
from typing import BinaryIO, cast

from mux.drivers.selfhosted.wire import OUTPUT_DIRECTORY, WORKSPACE_MAX_BYTES, WorkspaceArchive

from .checkpoint_archive import MAX_BYTES, OverLimit, restore_work
from .checkpoints import export_archive, place_work, scratch
from .isolation import tool_identity
from .output_exec import (
    RECORD,
    RECORD_DIRECTORY,
    RECORD_MAX_BYTES,
    SECOND,
    Sent,
    mark,
    parse_sent,
)

LEFT_OUT_MAX = 100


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


def _unsent(source: Path, target: Path) -> list[str]:
    """Copy the archive without the output files already sent, and name those."""
    dropped: list[str] = []
    with tarfile.open(source, "r:") as archive, tarfile.open(target, "w") as kept:
        sent: Sent = {}
        with suppress(KeyError):
            if record := archive.extractfile(f"{RECORD_DIRECTORY}/{RECORD}"):
                sent = parse_sent(record.read(RECORD_MAX_BYTES))
        for member in archive.getmembers():
            path = member.name.removeprefix(f"{OUTPUT_DIRECTORY}/")
            stamp = mark(int(member.mtime) * SECOND, member.size)
            if path != member.name and member.isfile() and stamp in sent.get(path, ()):
                dropped.append(member.name)
            else:
                kept.addfile(member, archive.extractfile(member) if member.isfile() else None)
    return dropped


def export_workspace(home: Path, sandbox: tuple[Path, int] | None) -> WorkspaceArchive:
    """The work directory through the checkpoint exporter: secret files are skipped, links
    and files past its limits are left out and named. Over the carry limit, output files the
    person already has are left out too."""
    with scratch(home) as stage:
        if sandbox is None:
            with tarfile.open(stage / "work.tar", "w"):
                report: dict[str, object] = {}
        else:
            path, uid = sandbox
            report = export_archive(path, *tool_identity(path, uid), stage)
        sent: list[str] = []
        try:
            data = _packed(stage / "work.tar")
        except OverLimit:
            sent = _unsent(stage / "work.tar", stage / "unsent.tar")
            if not sent:
                raise
            data = _packed(stage / "unsent.tar")
    skipped = report.get("skipped")
    items = cast(list[dict[str, object]], skipped) if isinstance(skipped, list) else []
    paths = [*(str(item["path"]) for item in items), *sent][:LEFT_OUT_MAX]
    return WorkspaceArchive(
        content_b64=base64.b64encode(data).decode("ascii"),
        sha256=hashlib.sha256(data).hexdigest(),
        left_out=paths,
        left_out_count=int(str(report.get("skipped_count", 0))) + len(sent),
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
