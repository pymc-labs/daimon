"""Durable turn claims and indexed session journals; called through a serial worker."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from collections.abc import Callable
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from pathlib import Path

from mux.drivers.selfhosted.wire import Event, EventType, FilePart, Part, SteerRequest, TurnRequest
from pydantic import JsonValue

from .errors import HarnessError
from .isolation import TOOL_UID_MAX

MAX_CURSOR = 2**53
BLOCK = 1024


def identifier(value: str) -> str:
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,200}", value):
        raise ValueError("identifier must contain only letters, digits, underscores or hyphens")
    return value


def digested(parts: list[Part]) -> list[Part]:
    """File bytes replaced by their digest; idempotent, and a digest never decodes."""
    return [
        part.model_copy(update={"data_b64": "sha256:" + hashlib.sha256(part.decoded()).hexdigest()})
        if isinstance(part, FilePart) and not part.data_b64.startswith("sha256:")
        else part
        for part in parts
    ]


def stored_request(request: TurnRequest) -> TurnRequest:
    """The request as journaled and compared on replay: no secrets, file bytes as a digest.

    A replay that differs only in its secrets is the same turn; the bytes live in the tool home.
    Idempotent: a stored request is digested again when its inventory is flushed, and a
    digest never decodes, so the submission path refuses it as input.
    """
    return request.model_copy(update={"secrets": None, "input": digested(request.input)})


def input_body(steer: SteerRequest) -> str:
    """A steer input as journaled and compared on retry: file bytes as a digest."""
    stored = steer.model_copy(update={"input": digested(steer.input)})
    return json.dumps(stored.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))


def request_body(request: TurnRequest) -> str:
    return json.dumps(
        stored_request(request).model_dump(mode="json"), sort_keys=True, separators=(",", ":")
    )


class ConflictError(Exception):
    pass


@dataclass(frozen=True)
class Parked:
    """A main-thread approval a pi turn waits on; while undecided it survives a restart."""

    action_id: str
    call_id: str  # the harness's id for the call, as its events name it
    tool_call_id: str  # pi's id for the call, which its result answers in pi's session
    arguments: dict[str, JsonValue]  # as the bridge sent them and the person approved them
    decision: str | None = None  # "allow", "deny" or "result" once recorded


def connect(path: Path) -> sqlite3.Connection:
    db = sqlite3.connect(path, check_same_thread=False)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    return db


class Journal:
    def __init__(self, home: Path) -> None:
        self.root = home / ".daimon"
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.root.chmod(0o700)
        self.db = connect(self.root / "turns.sqlite3")
        self.connections: dict[str, sqlite3.Connection] = {}
        # A remote upload may commit even when the following local commit fails.
        # A restart always reconciles; in-process repair must do so as well.
        self.diverged = False
        self.reserve: Callable[[str, int], None] | None = None
        self.commit_inventory: Callable[[TurnRequest], None] | None = None
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS turns (turn_id TEXT PRIMARY KEY, "
            "session_id TEXT NOT NULL, key TEXT UNIQUE NOT NULL, request TEXT NOT NULL, "
            "ended INTEGER NOT NULL DEFAULT 0)"
        )
        if "ended" not in {row[1] for row in self.db.execute("PRAGMA table_info(turns)")}:
            self.db.execute("ALTER TABLE turns ADD COLUMN ended INTEGER NOT NULL DEFAULT 0")
        self.db.execute("CREATE INDEX IF NOT EXISTS turns_active ON turns(session_id, ended)")
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS sandboxes (ordinal INTEGER PRIMARY KEY AUTOINCREMENT, "
            "session_id TEXT UNIQUE NOT NULL)"
        )
        self.db.commit()
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS session_binding "
            "(id INTEGER PRIMARY KEY CHECK(id=1), session_id TEXT NOT NULL)"
        )
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS recovery_digests "
            "(turn_id TEXT PRIMARY KEY, digest TEXT NOT NULL)"
        )
        self.db.commit()
        # Repair only the terminal-event/global-index crash window, once at startup.
        for turn_id, session_id in self.db.execute(
            "SELECT turn_id, session_id FROM turns WHERE ended=0"
        ).fetchall():
            path = self.root / "sessions" / session_id / "journal.sqlite3"
            if (
                path.exists()
                and self.connection(session_id)
                .execute(
                    "SELECT 1 FROM events WHERE turn_id=? AND type='turn_ended' LIMIT 1", (turn_id,)
                )
                .fetchone()
            ):
                self.db.execute("UPDATE turns SET ended=1 WHERE turn_id=?", (turn_id,))
        self.db.commit()

    def session(self, session_id: str) -> Path:
        path = self.root / "sessions" / identifier(session_id)
        path.mkdir(parents=True, exist_ok=True, mode=0o700)
        return path

    def sandbox(self, session_id: str) -> tuple[Path, int]:
        identifier(session_id)
        with self.db:
            row = self.db.execute(
                "SELECT ordinal FROM sandboxes WHERE session_id=?", (session_id,)
            ).fetchone()
            ordinal = (
                row[0]
                if row
                else self.db.execute("SELECT COALESCE(MAX(ordinal),0)+1 FROM sandboxes").fetchone()[
                    0
                ]
            )
            if 10_000 + ordinal > TOOL_UID_MAX:
                raise ConflictError("session_uid_exhausted")
            if row is None:
                self.db.execute("INSERT INTO sandboxes VALUES (?, ?)", (ordinal, session_id))
        name = hashlib.sha256(session_id.encode()).hexdigest()[:32]
        parent = self.root.parent / "sessions"
        parent.mkdir(exist_ok=True, mode=0o711)
        self.root.parent.chmod(0o711)
        return parent / name, 10_000 + ordinal

    def existing_sandbox(self, session_id: str) -> tuple[Path, int] | None:
        """The sandbox of a session that has one; never allocates an identity."""
        identifier(session_id)
        row = self.db.execute(
            "SELECT ordinal FROM sandboxes WHERE session_id=?", (session_id,)
        ).fetchone()
        name = hashlib.sha256(session_id.encode()).hexdigest()[:32]
        path = self.root.parent / "sessions" / name
        return (path, 10_000 + row[0]) if row and path.is_dir() else None

    def configure_single_session(self) -> None:
        known = {
            row[0]
            for row in self.db.execute(
                "SELECT session_id FROM sandboxes UNION SELECT session_id FROM turns "
                "UNION SELECT session_id FROM session_binding"
            )
        }
        if len(known) > 1:
            raise RuntimeError("single session mode cannot open multi-session state")
        if known:
            self.bind_session(known.pop())

    def bind_session(self, session_id: str) -> None:
        identifier(session_id)
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO session_binding VALUES (1, ?)", (session_id,))
            bound = self.db.execute("SELECT session_id FROM session_binding WHERE id=1").fetchone()
            if bound[0] != session_id:
                raise ConflictError("session_bound")

    def connection(self, session_id: str) -> sqlite3.Connection:
        if session_id not in self.connections:
            db = connect(self.session(session_id) / "journal.sqlite3")
            db.execute(
                "CREATE TABLE IF NOT EXISTS events (seq INTEGER PRIMARY KEY, body TEXT NOT NULL, "
                "turn_id TEXT, type TEXT)"
            )
            columns = {row[1] for row in db.execute("PRAGMA table_info(events)")}
            if "turn_id" not in columns:
                db.execute("ALTER TABLE events ADD COLUMN turn_id TEXT")
                db.execute("ALTER TABLE events ADD COLUMN type TEXT")
                db.execute(
                    "UPDATE events SET turn_id=json_extract(body, '$.turn_id'), "
                    "type=json_extract(body, '$.type')"
                )
            db.execute("CREATE INDEX IF NOT EXISTS events_turn ON events(turn_id, type, seq)")
            db.execute(
                "CREATE TABLE IF NOT EXISTS history (id INTEGER PRIMARY KEY CHECK(id=1), body TEXT)"
            )
            self.sequence_state(db)
            db.execute(
                "CREATE TABLE IF NOT EXISTS pending_inventory "
                "(turn_id TEXT PRIMARY KEY, seq INTEGER NOT NULL)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS pending_usage "
                "(request_id TEXT PRIMARY KEY, turn_id TEXT NOT NULL, body TEXT NOT NULL)"
            )
            # The generation each model request's answer named, so a restart can look it up.
            db.execute(
                "CREATE TABLE IF NOT EXISTS generations "
                "(request_id TEXT PRIMARY KEY, generation_id TEXT NOT NULL)"
            )
            # Steer inputs: queued until delivered or, at turn end, undelivered. The body is the
            # input as the loop takes it: files are a saved-path note, credentials redacted.
            db.execute(
                "CREATE TABLE IF NOT EXISTS pending_inputs (input_id TEXT PRIMARY KEY, "
                "turn_id TEXT NOT NULL, body_sha256 TEXT NOT NULL, body_json TEXT NOT NULL, "
                "state TEXT NOT NULL, created_at TEXT NOT NULL)"
            )
            # The approval a turn waits on; deleted with the turn's end.
            db.execute(
                "CREATE TABLE IF NOT EXISTS parked (turn_id TEXT PRIMARY KEY, body TEXT NOT NULL)"
            )
            db.commit()
            self.connections[session_id] = db
        return self.connections[session_id]

    def is_replay(self, request: TurnRequest) -> bool:
        identifier(request.session_id)
        identifier(request.turn_id)
        body = request_body(request)
        recovered = self.db.execute(
            "SELECT turns.turn_id, turns.session_id, turns.key, recovery_digests.digest "
            "FROM turns JOIN recovery_digests USING(turn_id) WHERE key=? OR turns.turn_id=?",
            (request.idempotency_key, request.turn_id),
        ).fetchall()
        if recovered:
            digest = hashlib.sha256(body.encode()).hexdigest()
            if any(
                row != (request.turn_id, request.session_id, request.idempotency_key, digest)
                for row in recovered
            ):
                raise ConflictError("turn id or idempotency key already has a different request")
            return True
        previous = self.db.execute(
            "SELECT request FROM turns WHERE key=? OR turn_id=?",
            (request.idempotency_key, request.turn_id),
        ).fetchall()
        if previous:
            if any(row[0] != body for row in previous):
                raise ConflictError("turn id or idempotency key already has a different request")
            return True
        return False

    def remember_recovery(self, request: TurnRequest, digest: str) -> None:
        """Recover a compact remote claim without retaining prompts or skill bundles."""
        body = request_body(request)
        with self.db:
            self.db.execute(
                "INSERT INTO turns(turn_id, session_id, key, request) VALUES (?, ?, ?, ?)",
                (request.turn_id, request.session_id, request.idempotency_key, body),
            )
            self.db.execute("INSERT INTO recovery_digests VALUES (?, ?)", (request.turn_id, digest))

    def claim(self, request: TurnRequest) -> bool:
        if self.is_replay(request):
            return False
        if not self.complete(request.session_id):
            raise ConflictError("session already has an active turn")
        body = request_body(request)
        with self.db:
            self.db.execute(
                "INSERT INTO turns(turn_id, session_id, key, request) VALUES (?, ?, ?, ?)",
                (request.turn_id, request.session_id, request.idempotency_key, body),
            )
        return True

    def turns(self, session_id: str | None = None) -> list[TurnRequest]:
        if session_id is None:
            rows = self.db.execute("SELECT request FROM turns").fetchall()
        else:
            rows = self.db.execute(
                "SELECT request FROM turns WHERE session_id=?", (session_id,)
            ).fetchall()
        return [TurnRequest.model_validate_json(row[0]) for row in rows]

    def find(self, turn_id: str) -> TurnRequest | None:
        row = self.db.execute("SELECT request FROM turns WHERE turn_id=?", (turn_id,)).fetchone()
        return TurnRequest.model_validate_json(row[0]) if row else None

    def mark_diverged(self) -> None:
        self.diverged = True

    def require_converged(self) -> None:
        if self.diverged:
            raise HarnessError(
                "durability_unavailable", "Journal diverged; remote reconciliation is required"
            )

    def input_state(self, request: TurnRequest, input_id: str, digest: str) -> str | None:
        """A known input's state; its id with another body or turn is a conflict."""
        row = (
            self.connection(request.session_id)
            .execute(
                "SELECT turn_id, body_sha256, state FROM pending_inputs WHERE input_id=?",
                (input_id,),
            )
            .fetchone()
        )
        if row is not None and (row[0], row[1]) != (request.turn_id, digest):
            raise ConflictError("conflict")
        return None if row is None else str(row[2])

    def queue_input(self, request: TurnRequest, input_id: str, digest: str, body: str) -> str:
        """Record a steer input before it is acknowledged; an ended turn refuses a new one."""
        db = self.connection(request.session_id)
        with db:
            if (state := self.input_state(request, input_id, digest)) is not None:
                return state
            if db.execute(
                "SELECT 1 FROM events WHERE turn_id=? AND type='turn_ended' LIMIT 1",
                (request.turn_id,),
            ).fetchone():
                raise ConflictError("turn_not_running")
            db.execute(
                "INSERT INTO pending_inputs VALUES (?, ?, ?, ?, 'queued', ?)",
                (input_id, request.turn_id, digest, body, datetime.now(UTC).isoformat()),
            )
        return "queued"

    def deliver_input(self, request: TurnRequest, input_id: str, announce: bool) -> None:
        """Mark a queued input delivered, with its `user_input` event when `announce`."""
        db = self.connection(request.session_id)
        row = db.execute(
            "SELECT state FROM pending_inputs WHERE input_id=? AND turn_id=?",
            (input_id, request.turn_id),
        ).fetchone()
        if row is None or row[0] != "queued":
            return
        if announce:
            self.append(request, "user_input", {"input_id": input_id})
        else:
            with db:
                db.execute(
                    "UPDATE pending_inputs SET state='delivered' WHERE input_id=?", (input_id,)
                )

    def queued_inputs(self, request: TurnRequest) -> list[SteerRequest]:
        """The turn's inputs the loop has not taken yet, oldest first, as the loop takes them."""
        rows = self.connection(request.session_id).execute(
            "SELECT body_json FROM pending_inputs WHERE turn_id=? AND state='queued' "
            "ORDER BY rowid",
            (request.turn_id,),
        )
        return [SteerRequest.model_validate_json(row[0]) for row in rows]

    def park(self, request: TurnRequest, history: list[JsonValue], parked: Parked) -> None:
        """The conversation so far and the approval it waits on, in one transaction."""
        self.require_converged()
        db = self.connection(request.session_id)
        with db:
            db.execute("INSERT OR REPLACE INTO history VALUES (1, ?)", (json.dumps(history),))
            db.execute(
                "INSERT OR REPLACE INTO parked VALUES (?, ?)",
                (request.turn_id, json.dumps(asdict(parked))),
            )

    def parked(self, request: TurnRequest) -> Parked | None:
        row = (
            self.connection(request.session_id)
            .execute("SELECT body FROM parked WHERE turn_id=?", (request.turn_id,))
            .fetchone()
        )
        return Parked(**json.loads(row[0])) if row else None

    def decide(self, request: TurnRequest, action_id: str, decision: str) -> None:
        """Record the decision of the turn's parked approval, once; any other action is a no-op."""
        db = self.connection(request.session_id)
        with db:
            parked = self.parked(request)
            if parked is not None and parked.action_id == action_id and parked.decision is None:
                db.execute(
                    "UPDATE parked SET body=? WHERE turn_id=?",
                    (json.dumps(asdict(replace(parked, decision=decision))), request.turn_id),
                )

    def waiting(self, request: TurnRequest) -> Parked | None:
        """The approval the turn still waits on: parked, undecided, announced with
        `requires_action`, its call unanswered and no model request open."""
        parked = self.parked(request)
        if parked is None or parked.decision is not None or self.pending_requests(request):
            return None
        rows = self.connection(request.session_id).execute(
            "SELECT body FROM events WHERE turn_id=? "
            "AND type IN ('requires_action', 'tool_result')",
            (request.turn_id,),
        )
        events = [Event.model_validate_json(row[0]) for row in rows]
        asked = any(e.data.get("action_id") == parked.action_id for e in events)
        answered = any(
            e.type == "tool_result" and e.data.get("call_id") == parked.call_id for e in events
        )
        return parked if asked and not answered else None

    def progress(self, request: TurnRequest) -> tuple[datetime, int, int]:
        """When the turn started running, and its `usage` and `tool_use` counts so far."""
        db = self.connection(request.session_id)
        counts = dict(
            db.execute(
                "SELECT type, COUNT(*) FROM events WHERE turn_id=? AND type IN ('usage', "
                "'tool_use') GROUP BY type",
                (request.turn_id,),
            ).fetchall()
        )
        row = db.execute(
            "SELECT body FROM events WHERE turn_id=? AND type='status_running' "
            "ORDER BY seq LIMIT 1",
            (request.turn_id,),
        ).fetchone()
        started = Event.model_validate_json(row[0]).at if row else datetime.now(UTC)
        return started, counts.get("usage", 0), counts.get("tool_use", 0)

    def append(
        self,
        request: TurnRequest,
        kind: EventType,
        data: dict[str, JsonValue],
        thread_id: str | None = None,
    ) -> Event:
        self.require_converged()
        db = self.connection(request.session_id)

        def refuse_after_end() -> None:
            if db.execute(
                "SELECT 1 FROM events WHERE turn_id=? AND type='turn_ended' LIMIT 1",
                (request.turn_id,),
            ).fetchone() and not (kind == "usage" and self.late_usage(db, request.turn_id, data)):
                raise ConflictError("turn already ended; events refused")

        refuse_after_end()
        try:
            self.reserve_append(request.session_id)
        except Exception:
            if kind == "usage":
                # The paid response survives a failed reservation before it can
                # acquire an event sequence. Recovery drains it before repair.
                with db:
                    db.execute(
                        "INSERT OR REPLACE INTO pending_usage VALUES (?, ?, ?)",
                        (
                            data["request_id"],
                            request.turn_id,
                            json.dumps({"data": data, "thread_id": thread_id}),
                        ),
                    )
            raise
        refuse_after_end()  # the reservation can have appended this very usage, held back before
        remote_attempted = pending_committed = False
        try:
            with db:
                self._announce_gap(db, request.session_id, request.turn_id)
                seq = self._next_seq(db)
                if seq > MAX_CURSOR:
                    raise ValueError("event sequence exceeds the wire cursor range")
                if kind == "user_input":
                    db.execute(
                        "UPDATE pending_inputs SET state='delivered' WHERE input_id=?",
                        (data["input_id"],),
                    )
                if kind == "turn_ended":
                    db.execute("DELETE FROM parked WHERE turn_id=?", (request.turn_id,))
                    # Every ending, recovery included: what the loop never took is undelivered.
                    queued = [
                        row[0]
                        for row in db.execute(
                            "SELECT input_id FROM pending_inputs WHERE turn_id=? "
                            "AND state='queued' ORDER BY rowid",
                            (request.turn_id,),
                        )
                    ]
                    if queued:
                        data = {**data, "undelivered_inputs": list[JsonValue](queued)}
                        db.execute(
                            "UPDATE pending_inputs SET state='undelivered' "
                            "WHERE turn_id=? AND state='queued'",
                            (request.turn_id,),
                        )
                event = Event(
                    seq=seq,
                    session_id=request.session_id,
                    turn_id=request.turn_id,
                    at=datetime.now(UTC),
                    type=kind,
                    data=data,
                    thread_id=thread_id,
                )
                db.execute(
                    "INSERT INTO events(seq, body, turn_id, type) VALUES (?, ?, ?, ?)",
                    (seq, event.model_dump_json(), request.turn_id, kind),
                )
                if kind in {"tool_use", "tool_result"}:
                    # Recovery summaries avoid dangling provider function-call items.
                    # Committing with the event preserves known side effects after a crash.
                    history = self.history(request.session_id)
                    history.append(
                        {
                            "role": "user",
                            "content": "Interrupted-turn tool record: " + json.dumps(data),
                        }
                    )
                    db.execute(
                        "INSERT OR REPLACE INTO history VALUES (1, ?)", (json.dumps(history),)
                    )
                if self.commit_inventory is not None and (
                    kind in {"model_request_started", "usage", "turn_ended"}
                    or (kind == "error" and data.get("kind") == "usage_unavailable")
                ):
                    # Remote outcome commits before this transaction can become visible.
                    remote_attempted = True
                    try:
                        self.commit_inventory(request)
                    except Exception:
                        # Keep the immutable event locally, but withhold it from
                        # replay until its remote inventory commit is confirmed.
                        db.execute(
                            "INSERT OR REPLACE INTO pending_inventory VALUES (?, ?)",
                            (request.turn_id, seq),
                        )
                        db.commit()
                        pending_committed = True
                        raise
            if kind == "turn_ended":
                with self.db:
                    self.db.execute("UPDATE turns SET ended=1 WHERE turn_id=?", (request.turn_id,))
        except BaseException:
            if remote_attempted and not pending_committed:
                # Includes a failed pending-inventory commit after a lost ack.
                # Nothing may rebuild the remote WAL from these stale rows.
                self.mark_diverged()
            raise
        return event

    @staticmethod
    def late_usage(db: sqlite3.Connection, turn_id: str, data: dict[str, JsonValue]) -> bool:
        """Whether an ended turn takes this `usage`: once, for a request it closed as
        `usage_unavailable` that its provider reported later (`relay.report_late`), and once
        more for one billed by its estimate: measured, or the estimate naming no generation when
        the provider's record is unusable (`relay.keep_looking`)."""
        found = db.execute(
            "SELECT type, json_extract(body, '$.data.kind'), "
            "json_extract(body, '$.data.estimated') FROM events WHERE turn_id=? "
            "AND type IN ('usage', 'error') "
            "AND json_extract(body, '$.data.request_id')=?",
            (turn_id, data.get("request_id")),
        ).fetchall()
        usages = [bool(estimated) for kind, _, estimated in found if kind == "usage"]
        if usages:
            final = data.get("estimated") is not True or data.get("generation_id") is None
            return usages == [True] and final
        return ("error", "usage_unavailable", None) in found

    def events(
        self, session_id: str, after: int = 0, *, include_pending: bool = False
    ) -> list[Event]:
        identifier(session_id)
        if not (self.root / "sessions" / session_id / "journal.sqlite3").exists():
            return []
        db = self.connection(session_id)
        upper = (
            2**63 - 1
            if include_pending
            else db.execute(
                "SELECT COALESCE(MIN(seq), 9223372036854775807) FROM pending_inventory"
            ).fetchone()[0]
        )
        rows = db.execute(
            "SELECT body FROM events WHERE seq>? AND seq<? ORDER BY seq", (after, upper)
        ).fetchall()
        return [Event.model_validate_json(row[0]) for row in rows]

    def terminal_outcome(self, turn_id: str) -> str | None:
        request = self.find(turn_id)
        if request is None:
            return None
        row = (
            self.connection(request.session_id)
            .execute(
                "SELECT body FROM events WHERE turn_id=? AND type='turn_ended' "
                "ORDER BY seq DESC LIMIT 1",
                (turn_id,),
            )
            .fetchone()
        )
        return str(Event.model_validate_json(row[0]).data["outcome"]) if row else None

    def ended(self, turn_id: str) -> bool:
        row = self.db.execute("SELECT ended FROM turns WHERE turn_id=?", (turn_id,)).fetchone()
        return bool(row and row[0])

    def complete(self, session_id: str) -> bool:
        return (
            self.db.execute(
                "SELECT 1 FROM turns WHERE session_id=? AND ended=0 LIMIT 1", (session_id,)
            ).fetchone()
            is None
        )

    def history(self, session_id: str) -> list[JsonValue]:
        row = self.connection(session_id).execute("SELECT body FROM history WHERE id=1").fetchone()
        return json.loads(row[0]) if row else []

    def latest_seq(self, session_id: str) -> int:
        return (
            self.connection(session_id)
            .execute("SELECT COALESCE(MAX(seq),0) FROM events")
            .fetchone()[0]
        )

    @staticmethod
    def sequence_state(db: sqlite3.Connection) -> None:
        """Migrate old checkpoints without discarding their reserved high-water."""
        db.execute(
            "CREATE TABLE IF NOT EXISTS event_sequence "
            "(id INTEGER PRIMARY KEY CHECK(id=1), floor INTEGER, "
            "max_client_cursor INTEGER NOT NULL DEFAULT 0)"
        )
        if "max_client_cursor" not in {
            row[1] for row in db.execute("PRAGMA table_info(event_sequence)")
        }:
            db.execute(
                "ALTER TABLE event_sequence ADD COLUMN max_client_cursor INTEGER NOT NULL DEFAULT 0"
            )
        columns = {row[1] for row in db.execute("PRAGMA table_info(event_sequence)")}
        for name, definition in (
            ("reserved_high_water", "INTEGER NOT NULL DEFAULT 0"),
            ("gap_from", "INTEGER"),
        ):
            if name not in columns:
                db.execute(f"ALTER TABLE event_sequence ADD COLUMN {name} {definition}")
        db.execute("INSERT OR IGNORE INTO event_sequence(id, floor) VALUES (1, 0)")

    @staticmethod
    def record_cursor_db(db: sqlite3.Connection, cursor: int, reserved: int = 0) -> None:
        if not 0 <= cursor <= MAX_CURSOR:
            raise ValueError("invalid client cursor")
        latest = db.execute("SELECT COALESCE(MAX(seq), 0) FROM events").fetchone()[0]
        # Ahead-of-local fences need room for the gap and a reserved block.
        # A cursor for an event we actually emitted remains a valid read cursor.
        if cursor > latest and cursor > MAX_CURSOR - BLOCK - 1:
            raise ValueError("client cursor leaves no sequence reservation capacity")
        with db:
            Journal.sequence_state(db)
            local_next = db.execute("SELECT COALESCE(MAX(seq), 0)+1 FROM events").fetchone()[0]
            if reserved >= local_next:
                db.execute(
                    "UPDATE event_sequence SET gap_from=MIN(COALESCE(gap_from, ?), ?) WHERE id=1",
                    (local_next, local_next),
                )
            db.execute(
                "UPDATE event_sequence SET max_client_cursor=MAX(max_client_cursor, ?), "
                "floor=MAX(floor, ?) WHERE id=1",
                (cursor, reserved + 1),
            )

    def client_cursor(self, session_id: str) -> int:
        db = self.connection(session_id)
        row = db.execute("SELECT max_client_cursor FROM event_sequence WHERE id=1").fetchone()
        if row is None:
            # A failed restore/rolled-back schema transaction can leave an open
            # cached connection without the singleton. Repair it durably.
            with db:
                self.sequence_state(db)
            row = db.execute("SELECT max_client_cursor FROM event_sequence WHERE id=1").fetchone()
        return row[0]

    def reserved_high_water(self, session_id: str) -> int:
        db = self.connection(session_id)
        with db:
            self.sequence_state(db)
        return db.execute("SELECT reserved_high_water FROM event_sequence WHERE id=1").fetchone()[0]

    def flush_inventory(self, session_id: str) -> None:
        self.require_converged()
        if getattr(self, "flushing_inventory", False):
            return
        self.flushing_inventory = True
        try:
            self._flush_inventory(session_id)
        finally:
            self.flushing_inventory = False

    def _flush_inventory(self, session_id: str) -> None:
        db = self.connection(session_id)
        for (turn_id,) in db.execute(
            "SELECT turn_id FROM pending_inventory ORDER BY seq"
        ).fetchall():
            request = self.find(turn_id)
            if request is None:
                raise HarnessError("durability_unavailable", "Pending inventory has no turn claim")
            if self.commit_inventory is not None:
                self.commit_inventory(request)
            with db:
                db.execute("DELETE FROM pending_inventory WHERE turn_id=?", (turn_id,))
            if any(
                event.turn_id == turn_id and event.type == "turn_ended"
                for event in self.events(session_id, include_pending=True)
            ):
                with self.db:
                    self.db.execute("UPDATE turns SET ended=1 WHERE turn_id=?", (turn_id,))
        for request_id, turn_id, body in db.execute(
            "SELECT request_id, turn_id, body FROM pending_usage"
        ).fetchall():
            request = self.find(turn_id)
            if request is None:
                raise HarnessError("durability_unavailable", "Pending usage has no turn claim")
            record = json.loads(body)
            # A row written before worker threads holds the usage data alone.
            data, thread_id = (
                (record["data"], record["thread_id"]) if "thread_id" in record else (record, None)
            )
            if not any(
                event.type == "usage" and event.data.get("request_id") == request_id
                for event in self.events(session_id, include_pending=True)
            ) or self.late_usage(db, turn_id, data):
                self.append(request, "usage", data, thread_id)
            with db:
                db.execute("DELETE FROM pending_usage WHERE request_id=?", (request_id,))

    def reserve_append(self, session_id: str) -> None:
        self.flush_inventory(session_id)
        if self.reserve is None:
            return
        db = self.connection(session_id)
        next_seq = self._next_seq(db)
        local_next = db.execute("SELECT COALESCE(MAX(seq), 0)+1 FROM events").fetchone()[0]
        # A gap itself consumes a sequence before the requested event.
        needed = next_seq + int(next_seq > local_next)
        if needed > self.reserved_high_water(session_id):
            if needed > MAX_CURSOR:
                raise HarnessError("durability_unavailable", "Event sequence range is exhausted")
            high_water = min(next_seq + BLOCK - 1, MAX_CURSOR)
            try:
                self.reserve(session_id, high_water)
            except Exception:
                raise HarnessError(
                    "durability_unavailable", "Sequence reservation is unavailable"
                ) from None
            with db:
                db.execute(
                    "UPDATE event_sequence SET reserved_high_water=? WHERE id=1", (high_water,)
                )

    def record_cursor(self, session_id: str, cursor: int) -> int:
        # FULL SQLite commit precedes restore, recovery or request side effects.
        db = self.connection(session_id)
        self.record_cursor_db(db, cursor)
        return self.client_cursor(session_id)

    @staticmethod
    def _next_seq(db: sqlite3.Connection) -> int:
        Journal.sequence_state(db)
        local_next = db.execute("SELECT COALESCE(MAX(seq), 0)+1 FROM events").fetchone()[0]
        # floor is the legacy column name for the local next-position
        # reservation retained in checkpoints and remote write-ahead records.
        floor, cursor = db.execute(
            "SELECT floor, max_client_cursor FROM event_sequence WHERE id=1"
        ).fetchone()
        return max(local_next, floor, cursor + 1)

    @staticmethod
    def _announce_gap(db: sqlite3.Connection, session_id: str, turn_id: str) -> None:
        Journal.sequence_state(db)
        local_next = db.execute("SELECT COALESCE(MAX(seq), 0)+1 FROM events").fetchone()[0]
        gap_from = db.execute("SELECT gap_from FROM event_sequence WHERE id=1").fetchone()[0]
        if gap_from is not None:
            local_next = min(local_next, gap_from)
        seq = Journal._next_seq(db)
        if seq > local_next:
            if seq > MAX_CURSOR:
                raise ValueError("gap sequence exceeds the wire cursor range")
            event = Event(
                seq=seq,
                session_id=session_id,
                turn_id=turn_id,
                at=datetime.now(UTC),
                type="history_gap",
                data={
                    "from_seq": local_next,
                    "to_seq": seq - 1,
                    "reason": "sandbox_restored",
                },
            )
            db.execute(
                "INSERT INTO events(seq, body, turn_id, type) VALUES (?, ?, ?, ?)",
                (seq, event.model_dump_json(), turn_id, event.type),
            )
            db.execute("UPDATE event_sequence SET gap_from=NULL WHERE id=1")

    def announce_gap(self, session_id: str) -> None:
        self.require_converged()
        requests = self.turns(session_id)
        # A cursor is a valid fence even before this process knows any turn.
        turn_id = requests[-1].turn_id if requests else "session"
        db = self.connection(session_id)
        self.sequence_state(db)
        local_next = db.execute("SELECT COALESCE(MAX(seq),0)+1 FROM events").fetchone()[0]
        gap_from = db.execute("SELECT gap_from FROM event_sequence WHERE id=1").fetchone()[0]
        if gap_from is not None:
            local_next = min(local_next, gap_from)
        if self._next_seq(db) > local_next and self._next_seq(db) > self.reserved_high_water(
            session_id
        ):
            # Compare the actual allocation against reserved capacity, including
            # when imported inventory has already brought MAX(seq) up to floor.
            self.reserve_append(session_id)
        with db:
            self._announce_gap(db, session_id, turn_id)

    def save_history(self, session_id: str, history: list[JsonValue]) -> None:
        with self.connection(session_id) as db:
            db.execute("INSERT OR REPLACE INTO history VALUES (1, ?)", (json.dumps(history),))

    def usages(self, request: TurnRequest) -> list[dict[str, JsonValue]]:
        """Every usage the turn recorded, workers' included, and any paid response still
        waiting for its event sequence."""
        db = self.connection(request.session_id)
        found: dict[str, dict[str, JsonValue]] = {}
        for (body,) in db.execute(
            "SELECT body FROM events WHERE turn_id=? AND type='usage'", (request.turn_id,)
        ):
            data = Event.model_validate_json(body).data
            found[str(data.get("request_id"))] = data
        for request_id, body in db.execute(
            "SELECT request_id, body FROM pending_usage WHERE turn_id=?", (request.turn_id,)
        ):
            record = json.loads(body)
            # A row written before worker threads holds the usage data alone.
            found.setdefault(request_id, record["data"] if "thread_id" in record else record)
        return list(found.values())

    def pending_requests(self, request: TurnRequest) -> dict[str, str | None]:
        """Model requests of the turn without a usage outcome, by request id: their thread."""
        return {key: event.thread_id for key, event in self.pending_starts(request).items()}

    def name_generation(self, request: TurnRequest, request_id: str, generation_id: str) -> None:
        with self.connection(request.session_id) as db:
            db.execute(
                "INSERT OR REPLACE INTO generations VALUES (?, ?)", (request_id, generation_id)
            )

    def pending_starts(self, request: TurnRequest) -> dict[str, Event]:
        """The `model_request_started` event of each model request of the turn without a
        usage outcome, by request id, with the `generation_id` its answer named."""
        pending: dict[str, Event] = {}
        named = dict(self.connection(request.session_id).execute("SELECT * FROM generations"))
        rows = self.connection(request.session_id).execute(
            "SELECT body FROM events WHERE turn_id=? AND type IN "
            "('model_request_started', 'usage', 'error') ORDER BY seq",
            (request.turn_id,),
        )
        for row in rows:
            event = Event.model_validate_json(row[0])
            request_id = event.data.get("request_id")
            if not isinstance(request_id, str):
                continue
            if event.type == "model_request_started":
                if (generation := named.get(request_id)) is not None:
                    event = event.model_copy(
                        update={"data": {**event.data, "generation_id": generation}}
                    )
                pending[request_id] = event
            elif event.type == "usage" or event.data.get("kind") == "usage_unavailable":
                pending.pop(request_id, None)
        for (request_id,) in self.connection(request.session_id).execute(
            "SELECT request_id FROM pending_usage WHERE turn_id=?", (request.turn_id,)
        ):
            pending.pop(request_id, None)
        return pending

    def unmeasured(self, request: TurnRequest) -> int:
        """The turn's model requests with no `usage` yet: running, or closed as
        `usage_unavailable` and waiting for a late report."""
        started = {
            key
            for (key,) in self.connection(request.session_id).execute(
                "SELECT json_extract(body, '$.data.request_id') FROM events WHERE turn_id=? "
                "AND type='model_request_started'",
                (request.turn_id,),
            )
        }
        return len(started - {str(usage.get("request_id")) for usage in self.usages(request)})

    def sessions(self, session_id: str | None) -> list[str]:
        """Every session with a turn, or only `session_id`."""
        return [
            row[0]
            for row in self.db.execute(
                "SELECT DISTINCT session_id FROM turns WHERE ? IS NULL OR session_id=?",
                (session_id, session_id),
            )
        ]

    def unsettled(self, session_id: str | None = None) -> list[tuple[TurnRequest, Event, str]]:
        """Requests closed as `usage_unavailable` with an estimate and no `usage` since: each
        turn, its error event and the model its request named. Billed and started requests are
        each read once per session, not once per error."""
        found: list[tuple[TurnRequest, Event, str]] = []
        for session in self.sessions(session_id):
            db = self.connection(session)
            for body, model in db.execute(
                "SELECT e.body, s.model FROM events e LEFT JOIN (SELECT json_extract(body, "
                "'$.data.request_id') AS id, json_extract(body, '$.data.model') AS model "
                "FROM events WHERE type='model_request_started' GROUP BY id) s "
                "ON s.id=json_extract(e.body, '$.data.request_id') WHERE e.type='error' "
                "AND json_extract(e.body, '$.data.kind')='usage_unavailable' "
                "AND json_extract(e.body, '$.data.estimate') IS NOT NULL "
                "AND coalesce(json_extract(e.body, '$.data.request_id') NOT IN (SELECT "
                "json_extract(body, '$.data.request_id') FROM events WHERE type='usage'), 1) "
                "ORDER BY e.seq"
            ):
                event = Event.model_validate_json(body)
                if (request := self.find(event.turn_id)) is not None:
                    found.append((request, event, str(model or "")))
        return found

    def estimated(self, session_id: str | None = None) -> list[tuple[TurnRequest, Event]]:
        """Requests billed by an estimate that names their generation, with no `usage` since:
        each turn and its estimated `usage` event."""
        found: list[tuple[TurnRequest, Event]] = []
        for session in self.sessions(session_id):
            for (body,) in self.connection(session).execute(
                "SELECT e.body FROM events e WHERE e.type='usage' "
                "AND json_extract(e.body, '$.data.estimated') "
                "AND json_extract(e.body, '$.data.generation_id') IS NOT NULL AND NOT EXISTS "
                "(SELECT 1 FROM events u WHERE u.type='usage' AND u.seq>e.seq AND json_extract("
                "u.body, '$.data.request_id')=json_extract(e.body, '$.data.request_id')) "
                "ORDER BY e.seq"
            ):
                event = Event.model_validate_json(body)
                if (request := self.find(event.turn_id)) is not None:
                    found.append((request, event))
        return found

    def close(self) -> None:
        for db in self.connections.values():
            db.close()
        self.db.close()
