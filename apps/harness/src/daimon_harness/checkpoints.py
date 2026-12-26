"""Service-owned SQLite/workspace snapshots stored in Azure Blob, never by tools."""

from __future__ import annotations

import hashlib
import io
import json
import logging
import os
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, Protocol, cast
from urllib.parse import urlsplit

import zstandard
from mux.drivers.selfhosted.transport import sandbox_id
from mux.drivers.selfhosted.wire import Event, TurnRequest
from pydantic import BaseModel, ConfigDict, Field

from .checkpoint_archive import EXPORT_UID, MAX_BYTES, LimitedReader, restore_work
from .errors import HarnessError
from .identity import CapturedIdentity
from .isolation import tool_identity, validate_credential_sources
from .journal import MAX_CURSOR, Journal, identifier, request_body

logger = logging.getLogger("daimon_harness.checkpoints")

MAX_ARCHIVE_BYTES = MAX_BYTES + 64 * 1024 * 1024
MAX_MANIFEST_BYTES = 128 * 1024
# Raise it when the archive's files change; a manifest without one is from before it had any.
LAYOUT = 1
UNREADABLE = ".unreadable"


@dataclass
class Snapshot:
    stage: Path
    session_id: str
    seq: int
    sandbox: Path
    user: int | None
    group: int | None
    groups: list[int] | None

    def close(self) -> None:
        shutil.rmtree(self.stage)


class CheckpointStore(Protocol):
    def list(self, prefix: str) -> list[str]: ...
    def upload(self, name: str, source: BinaryIO) -> None: ...
    def download(self, name: str, target: BinaryIO) -> None: ...
    def delete(self, name: str) -> None: ...
    def close(self) -> None: ...


class AzureCheckpointStore:
    def __init__(
        self, account_url: str, container: str, identity: CapturedIdentity | None = None
    ) -> None:
        parsed = urlsplit(account_url)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username
            or parsed.password
            or parsed.path not in {"", "/"}
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("checkpoint storage requires an HTTPS account origin")
        validate_credential_sources()
        if not (os.environ.get("IDENTITY_ENDPOINT") and os.environ.get("IDENTITY_HEADER")):
            raise RuntimeError("checkpoint managed identity requires a header-protected endpoint")
        # Only this store needs it, and a pool conversation starts without its import time.
        from azure.storage.blob import ContainerClient

        self.credential = identity or CapturedIdentity()
        self.client = ContainerClient(
            account_url,
            container,
            credential=self.credential,
            connection_timeout=10,
            read_timeout=30,
            retry_total=1,
        )

    def list(self, prefix: str) -> list[str]:
        return [item.name for item in self.client.list_blobs(name_starts_with=prefix)]

    def upload(self, name: str, source: BinaryIO) -> None:
        self.client.upload_blob(name, source, overwrite=True, timeout=60)

    def download(self, name: str, target: BinaryIO) -> None:
        # Streaming bounds apply even if storage returns a malicious compressed blob.
        size = 0
        for chunk in self.client.download_blob(name, timeout=60).chunks():
            size += len(chunk)
            if size > MAX_ARCHIVE_BYTES:
                raise ValueError("checkpoint exceeds compressed size limit")
            target.write(chunk)

    def delete(self, name: str) -> None:
        self.client.delete_blob(name, timeout=60)

    def close(self) -> None:
        self.client.close()
        self.credential.close()


class FileCheckpointStore:
    """Checkpoints as files under one directory; a name never leaves it."""

    def __init__(self, root: Path) -> None:
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.root = root.resolve()

    def _path(self, name: str) -> Path:
        parts = name.split("/")
        # Dot-leading parts also cover `.` and `..`; temporary uploads start with a dot.
        if any(not part or part.startswith(".") or "\0" in part for part in parts):
            raise ValueError("invalid checkpoint name")
        path = self.root.joinpath(*parts)
        if not path.resolve().is_relative_to(self.root):
            raise ValueError("invalid checkpoint name")
        return path

    def list(self, prefix: str) -> list[str]:
        # Like blob listing: every file whose name starts with the prefix, however deep.
        directory = prefix.rpartition("/")[0]
        base = self._path(directory) if directory else self.root
        names: list[str] = []
        for path in base.rglob("*") if base.is_dir() else ():
            name = path.relative_to(self.root).as_posix()
            if name.startswith(prefix) and path.is_file() and not path.is_symlink():
                try:
                    self._path(name)
                except ValueError:
                    continue
                names.append(name)
        return sorted(names)

    def upload(self, name: str, source: BinaryIO) -> None:
        path = self._path(name)
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        descriptor, temporary = tempfile.mkstemp(dir=path.parent, prefix=".upload-")
        try:
            with os.fdopen(descriptor, "wb") as target:
                shutil.copyfileobj(source, target)
                target.flush()
                os.fsync(target.fileno())
            os.replace(temporary, path)
        except BaseException:
            Path(temporary).unlink(missing_ok=True)
            raise
        sync_directory(path.parent)

    def download(self, name: str, target: BinaryIO) -> None:
        size = 0
        with self._path(name).open("rb") as source:
            while chunk := source.read(1024 * 1024):
                size += len(chunk)
                if size > MAX_ARCHIVE_BYTES:
                    raise ValueError("checkpoint exceeds compressed size limit")
                target.write(chunk)

    def delete(self, name: str) -> None:
        self._path(name).unlink()

    def close(self) -> None:
        pass


def configured_checkpoints(identity: CapturedIdentity | None = None) -> Checkpoints | None:
    account = os.environ.get("HARNESS_CHECKPOINT_ACCOUNT_URL")
    container = os.environ.get("HARNESS_CHECKPOINT_CONTAINER")
    directory = os.environ.get("HARNESS_CHECKPOINT_DIR")
    if directory and (account or container):
        raise ValueError("configure either a checkpoint directory or blob storage, not both")
    if not (account or container or directory):
        return None
    keep = int(os.environ.get("HARNESS_CHECKPOINT_KEEP", "3"))
    if not 1 <= keep <= 100:
        raise ValueError("checkpoint retention must be between 1 and 100")
    if directory:
        return Checkpoints(FileCheckpointStore(Path(directory)), keep=keep)
    if not account or not container:
        raise ValueError("checkpoint account URL and container must both be configured")
    return Checkpoints(AzureCheckpointStore(account, container, identity), keep=keep)


def _backup(source: sqlite3.Connection, target: Path) -> None:
    with closing(sqlite3.connect(target)) as destination:
        source.backup(destination)


@contextmanager
def scratch(home: Path) -> Iterator[Path]:
    # The parent is service-owned, so tool UIDs cannot discover or read snapshots.
    root = home / ".daimon" / "checkpoints"
    root.mkdir(mode=0o700, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="snapshot-", dir=root) as directory:
        yield Path(directory)


def sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _remove_work(path: Path) -> None:
    os.chown(path, os.geteuid(), os.getegid(), follow_symlinks=False)
    if path.is_symlink() or not path.is_dir():
        path.unlink()
        return
    path.chmod(0o700)
    for child in path.iterdir():
        _remove_work(child)
    path.rmdir()


class WriteAhead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request: TurnRequest
    digest: str = Field(pattern=r"^[a-f0-9]{64}$")
    high_water: int = Field(ge=0, le=MAX_CURSOR)
    inventory: list[Event]


def inventory_key(event: Event) -> tuple[str, ...]:
    """What an inventory holds once. An estimate and the outcome that settles it are two
    (`Journal.late_usage`)."""
    if event.type == "turn_ended":
        return ("turn_ended",)
    request_id = event.data.get("request_id")
    if not isinstance(request_id, str):
        raise ValueError("write-ahead inventory has no request id")
    if event.type == "usage":
        awaiting = event.data.get("estimated") is True and bool(event.data.get("generation_id"))
        return ("estimate" if awaiting else "usage", request_id)
    if event.type == "model_request_started":
        return (event.type, request_id)
    if event.type == "error" and event.data.get("kind") == "usage_unavailable":
        return ("unknown", request_id)
    raise ValueError("invalid write-ahead inventory")


def inventory_events(journal: Journal, session_id: str, turn_id: str) -> list[Event]:
    """The turn's inventory, withheld events included."""
    rows = journal.connection(session_id).execute(
        "SELECT body FROM events WHERE turn_id=? AND type IN "
        "('model_request_started', 'usage', 'error', 'turn_ended') ORDER BY seq",
        (turn_id,),
    )
    events = [Event.model_validate_json(row[0]) for row in rows]
    return [e for e in events if e.type != "error" or e.data.get("kind") == "usage_unavailable"]


def drop_superseded_usage(journal: Journal, record: WriteAhead) -> None:
    """Drop a withheld (so never served) local usage when the remote record already has that
    request's cost under another sequence: it was asked for twice around a lost sandbox."""
    db = journal.connection(record.request.session_id)
    turn_id = record.request.turn_id
    withheld = db.execute("SELECT seq FROM pending_inventory WHERE turn_id=?", (turn_id,))
    if (row := withheld.fetchone()) is None:
        return
    remote = {event.seq for event in record.inventory}
    held = {inventory_key(event) for event in record.inventory if event.type == "usage"}
    with db:
        for event in inventory_events(journal, record.request.session_id, turn_id):
            if event.type != "usage" or event.seq < row[0] or event.seq in remote:
                continue
            if held & {inventory_key(event), ("usage", str(event.data["request_id"]))}:
                db.execute("DELETE FROM events WHERE seq=?", (event.seq,))


def merge_write_ahead(remote: WriteAhead, local: WriteAhead) -> WriteAhead:
    """Union immutable inventory; a billed outcome always dominates unknown."""
    if remote.request != local.request or remote.digest != local.digest:
        raise ValueError("write-ahead claim changed")
    inventory: dict[tuple[str, ...], Event] = {}
    for event in [*remote.inventory, *local.inventory]:
        if (
            event.session_id != local.request.session_id
            or event.turn_id != local.request.turn_id
            or event.seq > max(remote.high_water, local.high_water)
        ):
            raise ValueError("foreign write-ahead inventory")
        if inventory.setdefault(inventory_key(event), event) != event:
            raise ValueError("write-ahead changed an immutable event")
    billed = {key[1] for key in inventory if key[0] in {"estimate", "usage"}}
    for request_id in billed:
        inventory.pop(("unknown", request_id), None)
    events = sorted(inventory.values(), key=lambda event: event.seq)
    if len({event.seq for event in events}) != len(events):
        raise ValueError("write-ahead reused an event sequence")
    return remote.model_copy(
        update={
            "high_water": max(remote.high_water, local.high_water),
            "inventory": events,
        }
    )


def export_archive(
    sandbox: Path, user: int | None, group: int | None, groups: list[int] | None, stage: Path
) -> dict[str, object]:
    """Write `stage/work.tar` from the session's work directory with the isolated exporter,
    and return its report of what was left out. The service never reads tool files itself."""
    with (
        (stage / "work.tar").open("wb") as output,
        (stage / "file.stage").open("w+b") as staged,
    ):
        command = [
            sys.executable,
            "-I",
            str(Path(__file__).with_name("checkpoint_archive.py")),
            str(sandbox / "work"),
            str(staged.fileno()),
        ]
        if user is not None:
            command.extend((str(user), str(EXPORT_UID)))
        for attempt in range(2):
            try:
                output.seek(0)
                output.truncate()
                exported = subprocess.run(
                    command,
                    stdout=output,
                    pass_fds=(staged.fileno(),),
                    stderr=subprocess.PIPE,
                    check=True,
                    timeout=60,
                    user=0 if user is not None else None,
                    group=0 if group is not None else None,
                    extra_groups=groups,
                    env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"},
                )
                return json.loads(exported.stderr)
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                if attempt:
                    raise
    raise AssertionError("unreachable")


def place_work(incoming: Path, sandbox: Path, user: int | None) -> None:
    """Replace the session's work directory with `incoming` (on the same filesystem), durably,
    owned by the tool user. No tool runs meanwhile; links in the old one are never followed."""
    work = sandbox / "work"
    _remove_work(work)
    paths = sorted(incoming.rglob("*"), key=lambda p: len(p.parts), reverse=True)
    for path in [*paths, incoming]:
        if path.is_file():
            with path.open("rb") as source:
                os.fsync(source.fileno())
        else:
            sync_directory(path)
    incoming.replace(work)
    if user is not None:
        for path in [*sorted(work.rglob("*"), key=lambda p: len(p.parts), reverse=True), work]:
            os.chown(path, user, user)
    sync_directory(sandbox)
    sync_directory(sandbox.parent)


def leave_notice(root: Path, session_id: str) -> None:
    """Have the session's next turn say that messages and files may be lost."""
    with (root / "checkpoint.notice").open("w") as output:
        output.write(session_id)
        output.flush()
        os.fsync(output.fileno())
    sync_directory(root)


def told(journal: Journal, session_id: str) -> bool:
    return any(event.type == "checkpoint_warning" for event in journal.events(session_id))


def newer_version() -> HarnessError:
    return HarnessError("checkpoint_newer", "A newer harness version saved this conversation")


class UnreadableCheckpoint(ValueError):
    """A checkpoint read in full whose content is unusable: no later read mends it."""

    def __init__(self, name: str, reason: str) -> None:
        super().__init__(reason)
        self.name = name


@contextmanager
def content_of(name: str) -> Iterator[None]:
    """Only the content's own faults: a full disk or a failing store passes through, to be
    tried again."""
    try:
        yield
    except sqlite3.OperationalError:
        raise
    except (ValueError, tarfile.TarError, zstandard.ZstdError, sqlite3.DatabaseError) as exc:
        raise UnreadableCheckpoint(name, f"{type(exc).__name__}: {exc}") from exc


class Checkpoints:
    def __init__(self, store: CheckpointStore, *, keep: int = 3) -> None:
        if not 1 <= keep <= 100:
            raise ValueError("checkpoint retention must be between 1 and 100")
        self.store, self.keep = store, keep
        self.restored_seq: int | None = None

    def reserve_sequences(self, session_id: str, high_water: int) -> None:
        if not 0 < high_water <= MAX_CURSOR:
            raise ValueError("sequence reservation exceeds the wire cursor range")
        record = json.dumps(
            {"session_id": identifier(session_id), "reserved_high_water": high_water}
        ).encode()
        self.store.upload(
            f"sessions/{sandbox_id(session_id)}/reservations/{high_water}.json", io.BytesIO(record)
        )

    def reservation_high_water(self, session_id: str) -> int:
        prefix = f"sessions/{sandbox_id(session_id)}/reservations/"
        high_water = 0
        for name in self.store.list(prefix):
            suffix = name.removeprefix(prefix).removesuffix(".json")
            if not name.startswith(prefix) or not suffix.isascii() or not suffix.isdigit():
                raise ValueError("invalid sequence reservation path")
            value = int(suffix)
            output = io.BytesIO()
            self.store.download(name, output)
            if output.tell() > 1024:
                raise ValueError("sequence reservation too large")
            if (
                json.loads(output.getvalue())
                != {"session_id": session_id, "reserved_high_water": value}
                or not 0 < value <= MAX_CURSOR
            ):
                raise ValueError("invalid sequence reservation")
            high_water = max(high_water, value)
        return high_water

    def write_ahead(self, journal: Journal, request: TurnRequest) -> bytes:
        journal.require_converged()
        # The claim is the request as journaled: a resumed turn runs with less time left.
        request = journal.find(request.turn_id) or request
        body = request_body(request)
        minimal = request.model_copy(
            update={
                "secrets": None,
                "instructions": "",
                "input": [],
                "skills": [],
                "mcp_servers": [],
                "tool_policy": {},
            }
        )
        recovered = journal.db.execute(
            "SELECT digest FROM recovery_digests WHERE turn_id=?", (request.turn_id,)
        ).fetchone()
        return (
            WriteAhead(
                request=minimal,
                digest=recovered[0] if recovered else hashlib.sha256(body.encode()).hexdigest(),
                high_water=journal.latest_seq(request.session_id),
                inventory=inventory_events(journal, request.session_id, request.turn_id),
            )
            .model_dump_json()
            .encode()
        )

    def upload_write_ahead(self, session_id: str, turn_id: str, record: bytes) -> None:
        name = f"sessions/{sandbox_id(session_id)}/wal/{identifier(turn_id)}.json"
        incoming = WriteAhead.model_validate_json(record)
        if incoming.request.session_id != session_id or incoming.request.turn_id != turn_id:
            raise ValueError("foreign write-ahead claim")
        if name in self.store.list(name):
            output = io.BytesIO()
            self.store.download(name, output)
            if output.tell() > 8 * 1024 * 1024:
                raise ValueError("write-ahead record too large")
            remote = WriteAhead.model_validate_json(output.getvalue())
            incoming = merge_write_ahead(remote, incoming)
        else:
            incoming = merge_write_ahead(incoming, incoming)
        self.store.upload(name, io.BytesIO(incoming.model_dump_json().encode()))

    def restore(self, journal: Journal, session_id: str, after_seq: int = 0) -> Journal:
        after_seq = journal.record_cursor(session_id, after_seq)
        pending = journal.root / "restore.pending"
        cursor_file = journal.root / "restore.cursor"
        if cursor_file.exists():
            saved = json.loads(cursor_file.read_bytes())
            if saved["session_id"] != session_id:
                raise ValueError("restore cursor belongs to another session")
            after_seq = max(after_seq, int(saved["after_seq"]))
            self.restored_seq = int(saved["checkpoint_seq"])
        prefix = f"sessions/{sandbox_id(identifier(session_id))}/wal/"
        records: list[WriteAhead] = []
        for name in self.store.list(prefix):
            if not name.startswith(prefix) or not name.endswith(".json"):
                raise ValueError("invalid write-ahead path")
            output = io.BytesIO()
            self.store.download(name, output)
            if output.tell() > 8 * 1024 * 1024:
                raise ValueError("write-ahead record too large")
            record = WriteAhead.model_validate_json(output.getvalue())
            if record.request.session_id != session_id or name != (
                prefix + identifier(record.request.turn_id) + ".json"
            ):
                raise ValueError("foreign write-ahead record")
            if any(
                event.session_id != session_id
                or event.turn_id != record.request.turn_id
                or event.seq > record.high_water
                or event.type not in {"model_request_started", "usage", "error", "turn_ended"}
                for event in record.inventory
            ):
                raise ValueError("invalid write-ahead inventory")
            records.append(record)
        remote_seq = max(
            self.reservation_high_water(session_id),
            max((record.high_water for record in records), default=0),
        )
        # No checkpoint yet: a journal that still has the conversation was never lost, so its
        # parked turn waits on. An unfinished restore still counts as lost.
        intact = not cursor_file.exists() and bool(journal.turns(session_id))
        while True:
            fence = (
                bool(records or remote_seq or after_seq)
                and not intact
                and not self.names(session_id)
                and not pending.exists()
            )
            try:
                if not fence:
                    journal = self.restore_checkpoint(journal, session_id, after_seq, remote_seq)
                break
            except UnreadableCheckpoint as exc:
                # It stays unreadable at every start, so go on from the one before it, or from
                # none. The write-ahead records still name every turn and cost since.
                logger.warning("checkpoint_unreadable name=%s reason=%s", exc.name, exc)
                self.set_aside(session_id, exc.name)
        if fence:
            cursor_file = journal.root / "restore.cursor"
            stage = cursor_file.with_suffix(".next")
            with stage.open("w") as output_file:
                json.dump(
                    {
                        "session_id": session_id,
                        "after_seq": after_seq,
                        "checkpoint_seq": 0,
                        "remote_seq": remote_seq,
                    },
                    output_file,
                )
                output_file.flush()
                os.fsync(output_file.fileno())
            stage.replace(cursor_file)
            sync_directory(journal.root)
            self.restored_seq = 0
        # The copy says what was lost, so a start that failed since, or a lost disk, cannot hide
        # it. The turn that tells it is numbered above it.
        damaged = self.names(session_id, UNREADABLE)
        if damaged and damaged[-1][0] > journal.latest_seq(session_id):
            leave_notice(journal.root, session_id)
        Journal.record_cursor_db(journal.connection(session_id), after_seq, remote_seq)
        for record in sorted(records, key=lambda value: value.high_water):
            request = record.request
            existing = journal.find(request.turn_id)
            ended = next((e.seq for e in record.inventory if e.type == "turn_ended"), None)
            late = ended is not None and any(
                event.type == "usage" and event.seq > ended for event in record.inventory
            )
            # Only usage reported after its turn ended can be missing from an ended turn.
            if existing is not None and journal.ended(request.turn_id) and not late:
                continue
            if existing is None:
                journal.remember_recovery(request, record.digest)
            Journal.record_cursor_db(journal.connection(session_id), after_seq, remote_seq)
            drop_superseded_usage(journal, record)
            known = {
                inventory_key(event)
                for event in inventory_events(journal, session_id, request.turn_id)
            }
            for event in record.inventory:
                if (
                    event.type in {"model_request_started", "usage", "turn_ended"}
                    or (event.type == "error" and event.data.get("kind") == "usage_unavailable")
                ) and inventory_key(event) not in known:
                    # Import an existing event, never allocate a new identity or
                    # sequence for WAL replay (acknowledged or not).
                    db = journal.connection(session_id)
                    with db:
                        prior = db.execute(
                            "SELECT body FROM events WHERE seq=?", (event.seq,)
                        ).fetchone()
                        if prior is not None and Event.model_validate_json(prior[0]) != event:
                            raise ValueError("write-ahead changed a committed event")
                        db.execute(
                            "INSERT OR IGNORE INTO events(seq, body, turn_id, type) "
                            "VALUES (?, ?, ?, ?)",
                            (event.seq, event.model_dump_json(), event.turn_id, event.type),
                        )
                    known.add(inventory_key(event))
            if any(event.type == "turn_ended" for event in record.inventory):
                with journal.db:
                    journal.db.execute(
                        "UPDATE turns SET ended=1 WHERE turn_id=?", (request.turn_id,)
                    )
        return journal

    def set_aside(self, session_id: str, name: str) -> None:
        """Keep the newest unreadable checkpoint's bytes under a name no restore looks at."""
        with tempfile.TemporaryFile() as content:
            self.store.download(name, content)
            content.seek(0)
            self.store.upload(name + UNREADABLE, content)
        for _, copy in self.names(session_id, UNREADABLE)[:-1]:
            self.store.delete(copy)
        self.store.delete(name)

    def names(self, session_id: str, kind: str = "") -> list[tuple[int, str]]:
        prefix = f"sessions/{sandbox_id(identifier(session_id))}/"
        result: list[tuple[int, str]] = []
        for name in self.store.list(prefix):
            suffix = name.removeprefix(prefix)
            if name.startswith(prefix) and suffix.endswith(".tar.zst" + kind):
                seq = suffix.removesuffix(".tar.zst" + kind)
                if seq.isascii() and seq.isdigit():
                    result.append((int(seq), name))
        return sorted(result)

    def capture(self, journal: Journal, session_id: str) -> Snapshot:
        """Only this short SQLite backup step runs on the journal worker."""
        seq = journal.latest_seq(session_id)
        sandbox, uid = journal.sandbox(session_id)
        user, group, groups = tool_identity(sandbox, uid)
        root = journal.root / "checkpoints"
        root.mkdir(mode=0o700, exist_ok=True)
        stage = Path(tempfile.mkdtemp(prefix="snapshot-", dir=root))
        snapshot = Snapshot(stage, session_id, seq, sandbox, user, group, groups)
        try:
            _backup(journal.db, stage / "turns.sqlite3")
            _backup(journal.connection(session_id), stage / "journal.sqlite3")
        except BaseException:
            snapshot.close()
            raise
        return snapshot

    def save(self, journal: Journal, session_id: str) -> dict[str, object]:
        return self.upload(self.capture(journal, session_id))

    def upload(self, snapshot: Snapshot) -> dict[str, object]:
        """Export, compression, storage and retention never own the journal worker."""
        stage, session_id, seq = snapshot.stage, snapshot.session_id, snapshot.seq
        sandbox, user, group, groups = (
            snapshot.sandbox,
            snapshot.user,
            snapshot.group,
            snapshot.groups,
        )
        try:
            report = export_archive(sandbox, user, group, groups, stage)
            files = ("turns.sqlite3", "journal.sqlite3", "work.tar")
            if (
                sum((stage / filename).stat().st_size for filename in files)
                > MAX_ARCHIVE_BYTES - 1024 * 1024
            ):
                with tarfile.open(stage / "work.tar", "w"):
                    pass
                report.update(
                    degraded=True,
                    included_bytes=0,
                    included_files=0,
                    skipped_count=int(str(report["skipped_count"])) + 1,
                    skipped=[{"path": ".", "reason": "combined_archive_cap"}],
                )
            digests: dict[str, str] = {}
            total = 0
            for filename in files:
                total += (stage / filename).stat().st_size
                with (stage / filename).open("rb") as source:
                    digests[filename] = hashlib.file_digest(source, "sha256").hexdigest()
            if total > MAX_ARCHIVE_BYTES - 1024 * 1024:
                raise ValueError("checkpoint exceeds archive size limit")
            manifest = {
                "layout": LAYOUT,
                "session_id": session_id,
                "seq": seq,
                "sha256": digests,
                "workspace": report,
            }
            encoded = json.dumps(manifest).encode("utf-8")
            skipped = cast(list[object], report["skipped"])
            while len(encoded) > MAX_MANIFEST_BYTES and skipped:
                skipped.pop()
                encoded = json.dumps(manifest).encode("utf-8")
            if len(encoded) > MAX_MANIFEST_BYTES:
                raise ValueError("checkpoint metadata exceeds manifest budget")
            (stage / "manifest.json").write_bytes(encoded)
            archive = stage / "checkpoint.tar.zst"
            with (
                archive.open("wb") as output,
                zstandard.ZstdCompressor().stream_writer(output) as compressed,
                tarfile.open(fileobj=compressed, mode="w|") as tar,
            ):
                for name in (*files, "manifest.json"):
                    tar.add(stage / name, arcname=name, recursive=False)
            with archive.open("rb") as source:
                self.store.upload(f"sessions/{sandbox_id(session_id)}/{seq}.tar.zst", source)
            # Prune only after the new block blob is committed successfully.
            for _, name in self.names(session_id)[: -self.keep]:
                self.store.delete(name)
            return report
        finally:
            snapshot.close()

    def restore_checkpoint(
        self, journal: Journal, session_id: str, after_seq: int = 0, remote_seq: int = 0
    ) -> Journal:
        """Restore before claiming a turn, keeping the same session/seq/request ids."""
        home = journal.root.parent
        pending = journal.root / "restore.pending"
        if pending.exists() and pending.read_text() != session_id:
            raise ValueError("interrupted restore belongs to another session")
        if journal.turns() and not pending.exists():
            return journal
        checkpoints = self.names(session_id)
        if not checkpoints:
            if pending.exists():
                raise ValueError("observed session has no remote checkpoint")
            return journal
        if not pending.exists():
            workspace_name = hashlib.sha256(session_id.encode()).hexdigest()[:32]
            work = home / "sessions" / workspace_name / "work"
            if work.exists() and any(work.iterdir()):
                raise ValueError("restore refuses to overwrite a nonempty local workspace")
            if journal.events(session_id):
                raise ValueError("restore refuses to overwrite partial local journal state")
        seq, name = checkpoints[-1]
        cursor_file = journal.root / "restore.cursor"
        if cursor_file.exists():
            saved = json.loads(cursor_file.read_bytes())
            if saved["session_id"] != session_id:
                raise ValueError("restore cursor belongs to another session")
            after_seq = max(after_seq, int(saved["after_seq"]))
        if not 0 <= after_seq <= MAX_CURSOR:
            raise ValueError("restore cursor exceeds permitted range")
        # Keep the client high-water across a crash during publication/retry.
        cursor_stage = cursor_file.with_suffix(".next")
        with cursor_stage.open("w") as output:
            json.dump(
                {
                    "session_id": session_id,
                    "after_seq": after_seq,
                    "checkpoint_seq": seq,
                    "remote_seq": remote_seq,
                },
                output,
            )
            output.flush()
            os.fsync(output.fileno())
        cursor_stage.replace(cursor_file)
        sync_directory(journal.root)
        with scratch(home) as stage:
            archive = stage / "checkpoint.tar.zst"
            with archive.open("wb") as target:
                self.store.download(name, target)
            with content_of(name):
                expected = {"manifest.json", "turns.sqlite3", "journal.sqlite3", "work.tar"}
                seen: set[str] = set()
                size = 0
                with (
                    archive.open("rb") as source,
                    zstandard.ZstdDecompressor().stream_reader(source) as decoded,
                    tarfile.open(
                        fileobj=cast(BinaryIO, LimitedReader(decoded, MAX_ARCHIVE_BYTES)), mode="r|"
                    ) as tar,
                ):
                    for member in tar:
                        size += member.size
                        if member.name not in expected:
                            raise newer_version()
                        if (
                            member.name in seen
                            or not member.isfile()
                            or member.size < 0
                            or size > MAX_ARCHIVE_BYTES
                            or (member.name == "manifest.json" and member.size > MAX_MANIFEST_BYTES)
                        ):
                            raise ValueError("invalid checkpoint archive")
                        seen.add(member.name)
                        content = tar.extractfile(member)
                        if content is None:
                            raise ValueError("missing checkpoint file")
                        with (stage / member.name).open("xb") as output:
                            shutil.copyfileobj(content, output, length=1024 * 1024)
                if "manifest.json" not in seen:
                    raise ValueError("checkpoint has no manifest")
                manifest = json.loads((stage / "manifest.json").read_bytes())
                if manifest.get("layout", LAYOUT) != LAYOUT:
                    raise newer_version()
                if seen != expected:
                    raise ValueError("incomplete checkpoint archive")
                if manifest.get("session_id") != session_id or manifest.get("seq") != seq:
                    raise ValueError("checkpoint session or sequence mismatch")
                for filename in expected - {"manifest.json"}:
                    with (stage / filename).open("rb") as source:
                        digest = hashlib.file_digest(source, "sha256").hexdigest()
                    if manifest.get("sha256", {}).get(filename) != digest:
                        raise ValueError("checkpoint digest mismatch")
                with closing(sqlite3.connect(stage / "turns.sqlite3")) as db:
                    sessions = {
                        row[0]
                        for row in db.execute(
                            "SELECT session_id FROM turns UNION "
                            "SELECT session_id FROM session_binding UNION "
                            "SELECT session_id FROM sandboxes"
                        )
                    }
                    if sessions != {session_id} or db.execute(
                        "PRAGMA integrity_check"
                    ).fetchone() != ("ok",):
                        raise ValueError("checkpoint contains invalid session state")
                with closing(sqlite3.connect(stage / "journal.sqlite3")) as db:
                    if (
                        db.execute("PRAGMA integrity_check").fetchone() != ("ok",)
                        or db.execute("SELECT COALESCE(MAX(seq), 0) FROM events").fetchone()[0]
                        != seq
                    ):
                        raise ValueError("checkpoint journal is inconsistent")
                with (stage / "work.tar").open("rb") as source:
                    restore_work(source, stage / "work")
            with closing(sqlite3.connect(stage / "turns.sqlite3")) as db:
                # Whole, but maybe from a newer harness: refused, never set aside.
                latest = db.execute(
                    "SELECT request FROM turns ORDER BY rowid DESC LIMIT 1"
                ).fetchone()
                TurnRequest.model_validate_json(latest[0])
            with closing(sqlite3.connect(stage / "journal.sqlite3")) as db:
                Journal.record_cursor_db(db, after_seq, remote_seq)
            # A marker makes publication restartable if the process dies between renames.
            with pending.open("w") as marker:
                marker.write(session_id)
                marker.flush()
                os.fsync(marker.fileno())
            sync_directory(journal.root)
            journal.close()
            for path in (
                journal.root / "turns.sqlite3",
                journal.root / "sessions" / session_id / "journal.sqlite3",
            ):
                path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                for suffix in ("-wal", "-shm"):
                    path.with_name(path.name + suffix).unlink(missing_ok=True)
                (stage / path.name).replace(path)
                path.chmod(0o600)
                with path.open("rb") as source:
                    os.fsync(source.fileno())
                sync_directory(path.parent)
            restored = Journal(home)
            sandbox, uid = restored.sandbox(session_id)
            # No tool is running during restore. Reclaim any partial publication
            # before replacing it, without following workspace links.
            place_work(stage / "work", sandbox, tool_identity(sandbox, uid)[0])
            sync_directory(journal.root / "sessions")
            sync_directory(home)
            workspace_report = manifest.get("workspace", {})
            if (
                workspace_report.get("degraded")
                or workspace_report.get("skipped_count")
                or workspace_report.get("skipped")
            ) and not told(restored, session_id):
                # The local notice is not archived. Recreate it from the durable
                # omission report before publishing a completed restore.
                leave_notice(restored.root, session_id)
            pending.unlink()
            sync_directory(journal.root)
            self.restored_seq = seq
            return restored

    def close(self) -> None:
        self.store.close()
