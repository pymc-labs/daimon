"""Delete managed agent memory only when live ownership and approved IDs agree.

The inventory file narrows a live database and provider inventory. Its notes
never authorize a deletion or a pointer clear. A sent request cannot be recalled
for another precondition check.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import tempfile
import time
import uuid
from collections import Counter, defaultdict
from collections.abc import Awaitable, Callable
from contextlib import suppress
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Annotated, Any, cast

import typer
from anthropic import AsyncCallNext, Middleware
from anthropic._request import APIRequest
from anthropic._response import AsyncAPIResponse
from anthropic.types.beta import BetaManagedAgentsMemoryStore
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.anthropic_guard import anthropic_key_configured
from daimon.core.config import load_settings
from daimon.core.errors import DaimonError
from daimon.core.features.deployment import memory_creation_locked_off
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_TENANT
from daimon.core.stores.agent_memory_stores import clear_memory_store_if_matches
from daimon.core.stores.memory_purge import (
    delete_selfhosted_entry,
    deletion_source_matches,
    known_in_use_counts,
    memory_table_counts,
    misplaced_file_count,
    move_store_ids,
    pending_work,
    pending_work_in_session,
    pointer_rows,
    selfhosted_entries,
    workspace_ids,
)
from daimon.core.workspace_move import WorkspaceMoveError
from daimon.core.workspace_move_copy import (
    Workspace,
    memory_store_deletion_outcome,
    resolve_memory_store_deletion,
)
from mux.drivers.anthropic import MemoryStoreDeleteAttempt, retry_after_from_headers
from mux.state.mutation_retry import MAX_RETRY_AFTER_S
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession

MAX_INVENTORY_AGE = timedelta(hours=24)
_MIN_REQUEST_INTERVAL = 0.2
_PROGRESS: ContextVar[dict[str, int] | None] = ContextVar("memory_purge_progress", default=None)
_APPROVAL_FIELDS = (
    "version",
    "created_at",
    "endpoint",
    "key_fingerprint",
    "database_fingerprint",
    "selected_workspace",
    "approved_stores",
    "row_ids",
    "own_counts",
)


class PurgeRefused(DaimonError):
    """The command cannot prove that the requested deletion is safe."""


class _DurabilityRefused(PurgeRefused):
    """The replacement file exists, but its directory sync did not finish."""


class _StorageRefused(PurgeRefused):
    """The previous file remains intact because replacement did not finish."""


def _key(rt: CliRuntime) -> str:
    value = rt.settings.anthropic.api_key
    raw = value.get_secret_value() if value is not None else None
    if not anthropic_key_configured(raw):
        raise PurgeRefused("A managed-agents provider key is required.")
    assert raw is not None
    return raw


def _endpoint(rt: CliRuntime) -> str:
    return str(rt.settings.anthropic.base_url)


def _key_fingerprint(rt: CliRuntime) -> str:
    return hashlib.sha256(f"{_endpoint(rt)}\0{_key(rt)}".encode()).hexdigest()


def _database_fingerprint(rt: CliRuntime) -> str:
    bind = cast(AsyncConnection | AsyncEngine, rt.sessionmaker.kw["bind"])
    engine = bind.engine if isinstance(bind, AsyncConnection) else bind
    connection = engine.url.render_as_string(hide_password=False)
    return hashlib.sha256(connection.encode()).hexdigest()


def _seal(rt: CliRuntime, data: dict[str, Any]) -> str:
    approved = {name: data[name] for name in _APPROVAL_FIELDS}
    body = json.dumps(approved, sort_keys=True, separators=(",", ":")).encode()
    return hmac.digest(_key(rt).encode(), body, "sha256").hex()


def _selected(workspace_id: uuid.UUID | None, all_workspaces: bool) -> str | None:
    if (workspace_id is None) == (not all_workspaces):
        raise PurgeRefused("Choose --workspace-id or --all-workspaces, but not both.")
    return str(workspace_id) if workspace_id is not None else None


def _new_progress() -> dict[str, int]:
    return dict.fromkeys(
        (
            "provider_attempted",
            "provider_sent",
            "provider_confirmed",
            "provider_absent_unconfirmed",
            "provider_failed",
            "provider_uncertain",
            "provider_in_use",
            "rows_cleared",
            "own_deleted",
        ),
        0,
    )


def _deletion_summary() -> str:
    progress = _PROGRESS.get()
    if progress is None:
        return (
            "0 provider requests sent, 0 provider deletes confirmed, "
            "0 pointer rows cleared, 0 own stores deleted"
        )
    summary = (
        f"{progress['provider_sent']} provider requests sent, "
        f"{progress['provider_confirmed']} provider deletes confirmed, "
        f"{progress['rows_cleared']} pointer rows cleared, "
        f"{progress['own_deleted']} own stores deleted"
    )
    unknown_sent = progress["provider_absent_unconfirmed"]
    if unknown_sent:
        summary += f", {unknown_sent} stores gone after an unconfirmed request"
    return summary


def _file_operation[T](operation: Callable[[], T], *, saving: bool) -> T:
    try:
        return operation()
    except _DurabilityRefused:
        raise
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        if saving:
            raise _StorageRefused(
                "The checkpoint was not saved; the previous file is intact. "
                f"This run has {_deletion_summary()}. Fix storage and apply the same file."
            ) from exc
        raise PurgeRefused("The inventory file could not be read; take a new inventory.") from exc


def _file_exists(path: Path) -> bool:
    return _file_operation(lambda: path.exists(), saving=False)


def _write_file(path: Path, data: dict[str, Any], *, new: bool) -> None:
    if new and path.exists():
        raise PurgeRefused("The inventory file already exists; choose a new path.")
    if not new and (path.stat().st_mode & 0o077):
        raise PurgeRefused("The inventory file is accessible by other users.")
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    replaced = False
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as out:
            os.fchmod(out.fileno(), 0o600)
            json.dump(data, out, sort_keys=True, separators=(",", ":"))
            out.write("\n")
            out.flush()
            os.fsync(out.fileno())
        os.replace(temporary, path)
        replaced = True
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    except OSError as exc:
        if replaced:
            raise _DurabilityRefused(
                "The checkpoint was saved, but durability was not confirmed. "
                f"This run has {_deletion_summary()}. Fix storage and apply the same file."
            ) from exc
        raise
    finally:
        if not replaced and os.path.exists(temporary):
            os.unlink(temporary)


def _save(path: Path, data: dict[str, Any], *, new: bool = False) -> None:
    _file_operation(lambda: _write_file(path, data, new=new), saving=True)


def _read_file(path: Path) -> object:
    if path.stat().st_mode & 0o077:
        raise PurgeRefused("The inventory file is accessible by other users.")
    with path.open(encoding="utf-8") as source:
        return json.load(source)


def _uuid(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        return str(uuid.UUID(value)) == value
    except ValueError:
        return False


def _pair(value: object, *, optional_workspace: bool = False) -> bool:
    if not isinstance(value, dict):
        return False
    item = cast(dict[str, object], value)
    return (
        set(item) == {"store_id", "workspace_id"}
        and isinstance(item["store_id"], str)
        and bool(item["store_id"])
        and ((optional_workspace and item["workspace_id"] is None) or _uuid(item["workspace_id"]))
    )


def _own_count(value: object) -> bool:
    if not isinstance(value, dict):
        return False
    item = cast(dict[str, object], value)
    return (
        set(item) == {"workspace_id", "stores", "files"}
        and _uuid(item["workspace_id"])
        and all(type(item[key]) is int and cast(int, item[key]) >= 0 for key in ("stores", "files"))
    )


def _load(rt: CliRuntime, path: Path, selected: str | None) -> dict[str, Any]:
    raw = _file_operation(lambda: _read_file(path), saving=False)
    if not isinstance(raw, dict):
        raise PurgeRefused("The inventory file is invalid; take a new inventory.")
    data = cast(dict[str, Any], raw)
    expected_fields = {*_APPROVAL_FIELDS, "approval_seal", "notes", "observations"}
    if set(data) != expected_fields or data["version"] != 3:
        raise PurgeRefused("The inventory file is invalid; take a new inventory.")
    if not isinstance(data["created_at"], str):
        raise PurgeRefused("The inventory file is invalid; take a new inventory.")
    try:
        if datetime.fromisoformat(data["created_at"]).tzinfo is None:
            raise ValueError
    except ValueError as exc:
        raise PurgeRefused("The inventory file is invalid; take a new inventory.") from exc
    if (
        data["endpoint"] != _endpoint(rt)
        or data["key_fingerprint"] != _key_fingerprint(rt)
        or data["database_fingerprint"] != _database_fingerprint(rt)
        or data["selected_workspace"] != selected
    ):
        raise PurgeRefused("The provider key, endpoint or workspace differs from the inventory.")
    if not all(
        isinstance(data[key], list)
        for key in ("approved_stores", "row_ids", "own_counts", "notes", "observations")
    ):
        raise PurgeRefused("The inventory file is invalid; take a new inventory.")
    if not all(_pair(item, optional_workspace=True) for item in data["approved_stores"]):
        raise PurgeRefused("The inventory file is invalid; take a new inventory.")
    if not all(_pair(item) for item in data["row_ids"]):
        raise PurgeRefused("The inventory file is invalid; take a new inventory.")
    if not all(_own_count(item) for item in data["own_counts"]):
        raise PurgeRefused("The inventory file is invalid; take a new inventory.")
    if not isinstance(data["approval_seal"], str) or not hmac.compare_digest(
        data["approval_seal"], _seal(rt, data)
    ):
        raise PurgeRefused("The inventory approval was changed; take a new inventory.")
    return data


def _note(path: Path, data: dict[str, Any], event: str, store_id: str | None = None) -> None:
    note = {"at": datetime.now(UTC).isoformat(), "event": event}
    if store_id is not None:
        note["store_id"] = store_id
    cast(list[dict[str, str]], data["notes"]).append(note)
    _save(path, data)


def _save_observations(path: Path, data: dict[str, Any], snapshot: dict[str, Any]) -> None:
    data["observations"] = snapshot["observations"]
    _save(path, data)


class _Paced(Middleware):
    """Wait before each HTTP attempt, including each page of a listing."""

    def __init__(
        self,
        *,
        clock: Callable[[], float] | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.next_at = 0.0
        self._clock = clock or time.monotonic
        self._sleep = sleep

    async def wait(self) -> None:
        remaining = self.next_at - self._clock()
        if remaining > 0:
            await self._sleep(remaining)

    async def handle_async(
        self, request: APIRequest, call_next: AsyncCallNext
    ) -> AsyncAPIResponse[Any]:
        await self.wait()
        self.next_at = self._clock() + _MIN_REQUEST_INTERVAL
        response = await call_next(request)
        after = retry_after_from_headers(response.headers)
        if after is not None and after <= MAX_RETRY_AFTER_S:
            self.next_at = max(self.next_at, self._clock() + after)
        return response


class _Provider:
    def __init__(self, rt: CliRuntime, *, paced: _Paced | None = None) -> None:
        self.paced = paced or _Paced()
        self.workspace = Workspace.of(
            rt.anthropic.with_options(max_retries=0).with_middleware(self.paced)
        )

    async def list(self) -> list[BetaManagedAgentsMemoryStore]:
        try:
            return await self.workspace.memory_stores(include_archived=True)
        except WorkspaceMoveError as exc:
            raise PurgeRefused(
                f"The provider listing failed. This run has {_deletion_summary()}."
            ) from exc

    async def fetch(self, store_id: str) -> tuple[str, BetaManagedAgentsMemoryStore | None]:
        read = await self.workspace.read_memory_store(store_id)
        if read.state == "found":
            assert read.store is not None
            return "found", self.workspace.memory_store_model(read.store)
        if read.state == "absent":
            return "not_found", None
        return ("wrong_id" if read.wrong_id else "error"), None

    async def fetched(self, store_id: str) -> bool | None:
        status, _ = await self.fetch(store_id)
        return _fetch_presence(status)

    async def listed(self, store_id: str) -> bool | None:
        try:
            return store_id in _unique_listing(await self.list())
        except PurgeRefused:
            return None

    async def delete(self, store_id: str) -> MemoryStoreDeleteAttempt:
        return await self.workspace.delete_memory_store(store_id)


def _fetch_presence(status: str) -> bool | None:
    if status == "found":
        return True
    if status == "not_found":
        return False
    return None


_FETCH_FAILURES = {
    "error": "provider fetch failed",
    "wrong_id": "provider returned a different store id",
}


def _metadata_workspace(store: BetaManagedAgentsMemoryStore) -> str | None:
    value = (store.metadata or {}).get(MA_METADATA_KEY_TENANT)
    if not isinstance(value, str) or not _uuid(value):
        return None
    return value


def _pair_value(store_id: str, workspace: str | None) -> dict[str, str | None]:
    return {"store_id": store_id, "workspace_id": workspace}


def _within_scope(workspace: str | None, selected: str | None, local: set[str]) -> bool:
    return workspace in local and (selected is None or workspace == selected)


def _observation(
    store_id: str, workspace: str | None, kind: str, reason: str
) -> dict[str, str | None]:
    return {
        "store_id": store_id,
        "workspace_id": workspace,
        "kind": kind,
        "reason": reason,
    }


def _foreign_file_review(entry: dict[str, Any]) -> dict[str, str | None]:
    return _observation(
        entry["store_id"],
        entry["tenant_id"],
        "selfhosted",
        "store has files from another workspace",
    )


def _unique_listing(
    listed: list[BetaManagedAgentsMemoryStore],
) -> dict[str, BetaManagedAgentsMemoryStore]:
    return {store.id: store for store in listed}


async def _derive(rt: CliRuntime, provider: _Provider, selected: str | None) -> dict[str, Any]:
    """Only live database and provider reads classify a candidate."""
    local = await workspace_ids(rt.sessionmaker)
    if selected is not None and selected not in local:
        raise PurgeRefused("The selected workspace is absent from this database.")
    all_rows = await pointer_rows(rt.sessionmaker, None)
    rows = [row for row in all_rows if _within_scope(row["tenant_id"], selected, local)]
    moved = await move_store_ids(rt.sessionmaker)
    listed = _unique_listing(await provider.list())
    fetched: dict[str, tuple[str, BetaManagedAgentsMemoryStore | None]] = {}
    for store_id in sorted(set(listed) | {row["store_id"] for row in rows}):
        fetched[store_id] = await provider.fetch(store_id)
    named = Counter(row["store_id"] for row in all_rows)
    targets: list[dict[str, Any]] = []
    missing: list[str] = []
    review: list[dict[str, str | None]] = []
    observations: list[dict[str, str | None]] = []
    counts: dict[tuple[str, str], Counter[str]] = defaultdict(Counter)
    for row in rows:
        group = counts[(row["tenant_id"], row["kind"])]
        group["rows"] += 1
        status, found = fetched[row["store_id"]]
        absence = memory_store_deletion_outcome(
            fetched=_fetch_presence(status), listed=row["store_id"] in listed
        )
        item: dict[str, str | None]
        if status in _FETCH_FAILURES:
            group["for_person"] += 1
            item = _observation(
                row["store_id"], row["tenant_id"], row["kind"], _FETCH_FAILURES[status]
            )
            review.append(item)
        elif status == "not_found" and absence == "not_deleted":
            group["for_person"] += 1
            item = _observation(
                row["store_id"], row["tenant_id"], row["kind"], "listed store returned not found"
            )
            review.append(item)
        elif absence == "deleted":
            group["not_found_rows"] += 1
            missing.append(row["store_id"])
            item = _observation(row["store_id"], row["tenant_id"], row["kind"], "store not found")
        elif (
            found is not None
            and row["store_id"] in listed
            and named[row["store_id"]] == 1
            and _metadata_workspace(found) == row["tenant_id"]
            and (listed[row["store_id"]].metadata or {}) == (found.metadata or {})
        ):
            group["deletable_by_row"] += 1
            targets.append(
                {
                    "store_id": row["store_id"],
                    "workspace_id": row["tenant_id"],
                    "row": row,
                    "metadata": dict(found.metadata or {}),
                }
            )
            item = _observation(
                row["store_id"], row["tenant_id"], row["kind"], "fetched workspace matches row"
            )
        else:
            group["for_person"] += 1
            reason = (
                "listing metadata changed"
                if found is not None
                and row["store_id"] in listed
                and (listed[row["store_id"]].metadata or {}) != (found.metadata or {})
                else "ownership proof is incomplete"
            )
            item = _observation(row["store_id"], row["tenant_id"], row["kind"], reason)
            review.append(item)
        observations.append(item)
    for store_id, listed_store in listed.items():
        if store_id in named:
            continue
        status, found = fetched[store_id]
        if found is None:
            owner = _metadata_workspace(listed_store)
            if status in _FETCH_FAILURES or selected is None or owner == selected:
                reason = _FETCH_FAILURES.get(status, "listed store not found on fetch")
                item = _observation(store_id, owner, "unbound", reason)
                observations.append(item)
                review.append(item)
                counts[(owner if owner in local else "unknown", "unbound")]["for_person"] += 1
            continue
        owner = _metadata_workspace(found)
        is_move = store_id in moved
        if selected is not None and selected not in (owner, _metadata_workspace(listed_store)):
            continue
        workspace = owner if owner in local else None
        if selected is not None and owner != selected:
            # Listed under the selected workspace, fetched under another: its review.
            workspace = selected
        group = counts[(workspace or "unknown", "unbound")]
        if (listed_store.metadata or {}) != (found.metadata or {}):
            group["for_person"] += 1
            item = _observation(store_id, workspace, "unbound", "listing metadata changed")
            review.append(item)
        elif is_move:
            group["deletable_by_move"] += 1
            targets.append(
                {
                    "store_id": store_id,
                    "workspace_id": workspace,
                    "row": None,
                    "metadata": dict(found.metadata or {}),
                }
            )
            item = _observation(store_id, workspace, "unbound", "move record names store")
        else:
            group["for_person"] += 1
            item = _observation(store_id, owner, "unbound", "no pointer or move record")
            review.append(item)
        observations.append(item)
    entries = await selfhosted_entries(rt.sessionmaker, selected)
    own = [entry for entry in entries if _within_scope(entry["tenant_id"], selected, local)]
    for entry in entries:
        if selected is not None and entry["tenant_id"] != selected:
            item = _observation(
                entry["store_id"],
                selected,
                "selfhosted",
                "another workspace's store holds this workspace's files",
            )
            review.append(item)
            observations.append(item)
    scope = sorted(local if selected is None else {selected})
    own_counts: dict[str, Counter[str]] = {workspace: Counter() for workspace in scope}
    for entry in own:
        own_counts[entry["tenant_id"]]["stores"] += 1
        own_counts[entry["tenant_id"]]["files"] += len(entry["file_ids"])
        if entry["foreign_files"]:
            item = _foreign_file_review(entry)
            review.append(item)
            observations.append(item)
    return {
        "local": local,
        "rows": rows,
        "row_ids": [_pair_value(row["store_id"], row["tenant_id"]) for row in rows],
        "targets": targets,
        "missing_row_ids": sorted(set(missing)),
        "missing_rows": len(missing),
        "review_store_ids": sorted({str(item["store_id"]) for item in review}),
        "for_person": sorted(
            [*review, *[item for item in observations if item["reason"] == "store not found"]],
            key=lambda item: (str(item["workspace_id"]), str(item["kind"]), str(item["store_id"])),
        ),
        "observations": observations,
        "counts": counts,
        "own": own,
        "own_counts": own_counts,
        "listed": list(listed.values()),
        "listed_ids": set(listed),
        "moved": moved,
    }


def _approved_targets(snapshot: dict[str, Any]) -> list[dict[str, str | None]]:
    return sorted(
        (_pair_value(item["store_id"], item["workspace_id"]) for item in snapshot["targets"]),
        key=lambda item: (item["workspace_id"] or "", item["store_id"]),
    )


def _own_count_rows(snapshot: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        {"workspace_id": workspace, "stores": counts["stores"], "files": counts["files"]}
        for workspace, counts in sorted(snapshot["own_counts"].items())
    ]


def _drift(data: dict[str, Any], snapshot: dict[str, Any]) -> dict[str, int]:
    approved = Counter((item["store_id"], item["workspace_id"]) for item in data["approved_stores"])
    current = Counter((item["store_id"], item["workspace_id"]) for item in snapshot["targets"])
    rows_approved = Counter((item["store_id"], item["workspace_id"]) for item in data["row_ids"])
    rows_current = Counter((item["store_id"], item["workspace_id"]) for item in snapshot["row_ids"])
    own_approved = {item["workspace_id"]: item for item in data["own_counts"]}
    own_extra = sum(
        workspace not in own_approved
        or counts["stores"] > own_approved[workspace]["stores"]
        or counts["files"] > own_approved[workspace]["files"]
        for workspace, counts in snapshot["own_counts"].items()
    )
    return {
        "stores": sum((current - approved).values()),
        "rows": sum((rows_current - rows_approved).values()),
        "own_workspaces": own_extra,
    }


def _report(snapshot: dict[str, Any], known: dict[str, int]) -> dict[str, Any]:
    rows: list[dict[str, Any]] = []
    groups = cast(dict[tuple[str, str], Counter[str]], snapshot["counts"])
    for (workspace, kind), count in sorted(groups.items()):
        rows.append(
            {
                "workspace_id": workspace,
                "kind": kind,
                **{
                    name: count[name]
                    for name in (
                        "rows",
                        "deletable_by_row",
                        "deletable_by_move",
                        "for_person",
                        "not_found_rows",
                    )
                },
            }
        )
    own = _own_count_rows(snapshot)
    progress = _PROGRESS.get()
    return {
        "stores": rows,
        "selfhosted": own,
        "missing_row_ids": snapshot["missing_row_ids"],
        "review_stores": len(snapshot["review_store_ids"]),
        "fetch_failures": len(
            {
                item["store_id"]
                for item in snapshot["for_person"]
                if item["reason"] in _FETCH_FAILURES.values()
            }
        ),
        "for_person": snapshot["for_person"],
        "derived_not_approved": {"stores": 0, "rows": 0, "own_workspaces": 0},
        "run_activity": dict(progress) if progress is not None else _new_progress(),
        "in_use": {"label": "known kinds only", **known},
    }


def print_counts(console: Console, report: dict[str, Any], *, as_json: bool) -> None:
    if as_json:
        console.print_json(data=report)
        return
    if "remaining" in report:
        console.print(_remaining(None), markup=False)
        console.print("Run activity: " + json.dumps(report["run_activity"], sort_keys=True))
        if report["for_person"]:
            _print_review(console, report["for_person"])
        return
    console.print(
        "workspace_id  kind  rows  deletable_by_row  deletable_by_move  for_person  not_found_rows",
        markup=False,
    )
    for row in report["stores"]:
        console.print(
            "  ".join(
                str(row[key])
                for key in (
                    "workspace_id",
                    "kind",
                    "rows",
                    "deletable_by_row",
                    "deletable_by_move",
                    "for_person",
                    "not_found_rows",
                )
            ),
            markup=False,
        )
    for row in report["selfhosted"]:
        console.print(
            f"{row['workspace_id']}  selfhosted  {row['stores']} stores  {row['files']} files",
            markup=False,
        )
    _print_review(console, report["for_person"])
    console.print(
        "Derived but not approved: " + json.dumps(report["derived_not_approved"], sort_keys=True),
        markup=False,
    )
    console.print(
        "Run activity: " + json.dumps(report["run_activity"], sort_keys=True), markup=False
    )
    console.print(
        "In use (known kinds only): " + json.dumps(report["in_use"], sort_keys=True), markup=False
    )


def _print_review(console: Console, items: list[dict[str, str | None]]) -> None:
    console.print(f"Items for a person: {len(items)}", markup=False)
    for item in items:
        console.print(
            "  ".join(str(item[key]) for key in ("store_id", "workspace_id", "kind", "reason")),
            markup=False,
        )


def _print_read_report(console: Console, report: dict[str, Any], *, as_json: bool) -> None:
    print_counts(console, report, as_json=as_json)
    if report["fetch_failures"]:
        raise PurgeRefused("A provider fetch failed. Review the listed stores.")


async def inventory(
    rt: CliRuntime, path: Path, *, workspace_id: uuid.UUID | None, all_workspaces: bool
) -> dict[str, Any]:
    selected = _selected(workspace_id, all_workspaces)
    if _file_exists(path):
        raise PurgeRefused("The inventory file already exists; choose a new path.")
    _key(rt)  # Refuse locally before the first provider call.
    provider = _Provider(rt)
    snapshot = await _derive(rt, provider, selected)
    data: dict[str, Any] = {
        "version": 3,
        "created_at": datetime.now(UTC).isoformat(),
        "endpoint": _endpoint(rt),
        "key_fingerprint": _key_fingerprint(rt),
        "database_fingerprint": _database_fingerprint(rt),
        "selected_workspace": selected,
        "approved_stores": _approved_targets(snapshot),
        "row_ids": sorted(
            snapshot["row_ids"], key=lambda row: (row["workspace_id"], row["store_id"])
        ),
        "own_counts": _own_count_rows(snapshot),
        "observations": snapshot["observations"],
        "notes": [],
    }
    data["approval_seal"] = _seal(rt, data)
    _save(path, data, new=True)
    return _report(snapshot, await known_in_use_counts(rt.sessionmaker))


async def dry_run(
    rt: CliRuntime, path: Path, *, workspace_id: uuid.UUID | None, all_workspaces: bool
) -> dict[str, Any]:
    selected = _selected(workspace_id, all_workspaces)
    data = _load(rt, path, selected)
    snapshot = await _derive(rt, _Provider(rt), selected)
    _save_observations(path, data, snapshot)
    report = _report(snapshot, await known_in_use_counts(rt.sessionmaker))
    report["derived_not_approved"] = _drift(data, snapshot)
    return report


def _local_preconditions(rt: CliRuntime, data: dict[str, Any]) -> None:
    if not all(
        memory_creation_locked_off(kind, rt.settings) for kind in ("shared", "channel", "personal")
    ):
        raise PurgeRefused("Deletion refused: all three memory switches must be off and locked.")
    if datetime.now(UTC) - datetime.fromisoformat(data["created_at"]) > MAX_INVENTORY_AGE:
        raise PurgeRefused(
            "Deletion refused: the inventory is older than 24 hours; take a new inventory."
        )


async def _may_delete_now(rt: CliRuntime, data: dict[str, Any], session: AsyncSession) -> None:
    _check_pending_work(*await pending_work_in_session(session))
    _local_preconditions(rt, data)


def _check_pending_work(erasures: int, retirements: int) -> None:
    if erasures or retirements:
        raise PurgeRefused(
            f"Deletion refused: {erasures} erasure jobs and "
            f"{retirements} workspace retirements remain."
        )


async def _delete_live_target(
    rt: CliRuntime,
    provider: _Provider,
    data: dict[str, Any],
    selected: str | None,
    target: dict[str, Any],
) -> MemoryStoreDeleteAttempt:
    """Finish provider reads first and send inside the final ownership session."""
    status, found = await provider.fetch(target["store_id"])
    workspace = target["workspace_id"]
    if status in _FETCH_FAILURES:
        raise _StoreFetchFailed(_FETCH_FAILURES[status])
    if (
        status != "found"
        or found is None
        or (found.metadata or {}) != target["metadata"]
        or (target["row"] is not None and _metadata_workspace(found) != workspace)
        or (selected is not None and workspace != selected)
    ):
        raise PurgeRefused("Current store ownership changed; take a new inventory.")
    await provider.paced.wait()
    async with rt.sessionmaker() as session:
        matches, erasures, retirements = await deletion_source_matches(
            session,
            store_id=target["store_id"],
            workspace_id=workspace,
            row=target["row"],
        )
        _check_pending_work(erasures, retirements)
        if not matches:
            raise PurgeRefused("Current store ownership changed; take a new inventory.")
        _local_preconditions(rt, data)
        return await provider.delete(target["store_id"])


async def _clear_pointer_now(rt: CliRuntime, data: dict[str, Any], row: dict[str, Any]) -> bool:
    async with rt.sessionmaker.begin() as session:
        await _may_delete_now(rt, data, session=session)
        cleared = await clear_memory_store_if_matches(
            session,
            kind=row["kind"],
            tenant_id=uuid.UUID(row["tenant_id"]),
            agent_id=uuid.UUID(row["agent_id"]),
            memory_store_id=row["store_id"],
            account_id=uuid.UUID(row["account_id"]) if row["account_id"] else None,
            platform=row["platform"],
            channel_id=row["channel_id"],
        )
    if cleared:
        progress = _PROGRESS.get()
        if progress is not None:
            progress["rows_cleared"] += 1
    return cleared


class _StoreFetchFailed(PurgeRefused):
    """The final read for one candidate failed before any mutation."""


def _record_review(snapshot: dict[str, Any], item: dict[str, str | None]) -> None:
    def same_entry(other: dict[str, str | None]) -> bool:
        return all(item[key] == other[key] for key in ("store_id", "workspace_id", "kind"))

    if item["store_id"] in snapshot["missing_row_ids"]:
        # The last look proved this store absent: an earlier failed read is not a review.
        return
    known = any(same_entry(other) for other in snapshot["for_person"])
    for field in ("observations", "for_person"):
        snapshot[field] = [other for other in snapshot[field] if not same_entry(other)] + [item]
    if not known and item["kind"] != "selfhosted":
        snapshot["counts"][
            (
                item["workspace_id"] if item["workspace_id"] in snapshot["local"] else "unknown",
                str(item["kind"]),
            )
        ]["for_person"] += 1
    store_id = item["store_id"]
    if store_id not in snapshot["review_store_ids"]:
        snapshot["review_store_ids"].append(store_id)


def _remaining(snapshot: dict[str, Any] | None) -> str:
    if snapshot is None:
        return (
            "Remaining: targets unknown, own memory unknown, "
            "missing rows unknown, stores for a person unknown."
        )
    return (
        f"Remaining: {len(snapshot['targets'])} targets, "
        f"{len(snapshot['own'])} own memory stores, "
        f"{snapshot['missing_rows']} missing rows, "
        f"{len(snapshot['review_store_ids'])} stores for a person."
    )


async def apply(
    rt: CliRuntime,
    path: Path,
    *,
    workspace_id: uuid.UUID | None,
    all_workspaces: bool,
    on_summary: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    selected = _selected(workspace_id, all_workspaces)
    data = _load(rt, path, selected)
    progress = _new_progress()
    token = _PROGRESS.set(progress)
    report: dict[str, Any] | None = None
    run_reviews: list[dict[str, str | None]] = []
    provider: _Provider | None = None
    current: dict[str, Any] | None = None
    try:
        provider = _Provider(rt)
        snapshot = await _derive(rt, provider, selected)
        _save_observations(path, data, snapshot)
        report = _report(snapshot, await known_in_use_counts(rt.sessionmaker))
        drift = _drift(data, snapshot)
        report["derived_not_approved"] = drift
        if any(drift.values()):
            raise PurgeRefused(
                "Derived work exceeds the approved inventory: "
                f"{json.dumps(drift, sort_keys=True)}; "
                "take a new inventory."
            )
        run_reviews.extend(
            item for item in snapshot["for_person"] if item["reason"] in _FETCH_FAILURES.values()
        )

        def remember_review(item: dict[str, str | None]) -> None:
            run_reviews.append(item)
            _record_review(snapshot, item)
            data["observations"] = snapshot["observations"]

        for target in snapshot["targets"]:
            store_id = target["store_id"]
            row = target["row"]
            kind = row["kind"] if row is not None else "unbound"
            try:
                attempt = await _delete_live_target(rt, provider, data, selected, target)
            except _StoreFetchFailed as exc:
                remember_review(_observation(store_id, target["workspace_id"], kind, str(exc)))
                _note(path, data, "provider_fetch_failed", store_id)
                continue
            progress["provider_attempted"] += 1
            progress["provider_sent"] += attempt.transmission_confirmed
            outcome = await resolve_memory_store_deletion(
                attempt,
                fetch=partial(provider.fetched, store_id),
                listing=partial(provider.listed, store_id),
            )
            if outcome != "deleted":
                progress["provider_failed"] += outcome == "not_deleted"
                progress["provider_uncertain"] += outcome == "uncertain"
                progress["provider_in_use"] += attempt.in_use
                reason = {
                    "not_deleted": "provider delete did not remove the store",
                    "uncertain": "provider delete outcome unclear",
                }[outcome]
                if attempt.in_use:
                    reason = "provider refused to delete a store in use"
                remember_review(_observation(store_id, target["workspace_id"], kind, reason))
                _note(path, data, "in_use" if attempt.in_use else f"delete_{outcome}", store_id)
                continue
            if attempt.confirmed:
                note = "provider_deleted"
                progress["provider_confirmed"] += 1
            elif attempt.transmission_confirmed:
                note = "sent_then_not_found"
                progress["provider_confirmed"] += 1
            else:
                note = "not_found_after_unconfirmed_request"
                progress["provider_absent_unconfirmed"] += 1
            if target["row"] is not None:
                cleared = await _clear_pointer_now(rt, data, target["row"])
                _note(path, data, note, target["store_id"])
                if not cleared:
                    raise PurgeRefused(
                        "The pointer row changed after provider deletion; review it."
                    )
            else:
                _note(path, data, note, target["store_id"])
        approved_own = {item["workspace_id"]: item for item in data["own_counts"]}
        completed: dict[str, Counter[str]] = defaultdict(Counter)
        for entry in snapshot["own"]:
            workspace = entry["tenant_id"]
            current_stores, current_files = await memory_table_counts(rt.sessionmaker, workspace)
            allowed = approved_own[workspace]
            if (
                current_stores > allowed["stores"] - completed[workspace]["stores"]
                or current_files > allowed["files"] - completed[workspace]["files"]
            ):
                raise PurgeRefused(
                    "More own-memory rows exist than approved; take a new inventory."
                )

            async def before_delete(session: AsyncSession) -> None:
                await _may_delete_now(rt, data, session=session)

            result = await delete_selfhosted_entry(
                rt.sessionmaker,
                tenant_id=workspace,
                store_id=entry["store_id"],
                file_ids=entry["file_ids"],
                before_delete=before_delete,
            )
            if result == "foreign_files":
                item = _foreign_file_review(entry)
                run_reviews.append(item)
                _record_review(snapshot, item)
                report["for_person"] = snapshot["for_person"]
                report["review_stores"] = len(snapshot["review_store_ids"])
                _save_observations(path, data, snapshot)
                raise PurgeRefused(
                    "An own-memory store has files from another workspace. Review it."
                )
            if result != "done":
                raise PurgeRefused("Own-memory rows changed; take a new inventory.")
            progress["own_deleted"] += 1
            completed[workspace]["stores"] += 1
            completed[workspace]["files"] += len(entry["file_ids"])
            _note(path, data, "own_store_deleted", entry["store_id"])
        final = await _derive(rt, provider, selected)
        for item in run_reviews:
            _record_review(final, item)
        report = _report(final, await known_in_use_counts(rt.sessionmaker))
        drift = _drift(data, final)
        report["derived_not_approved"] = drift
        current = final
        _save_observations(path, data, final)
        if any(drift.values()):
            raise PurgeRefused("Derived work changed during apply; take a new inventory.")
        if (
            final["missing_row_ids"]
            or final["review_store_ids"]
            or final["targets"]
            or final["own"]
        ):
            message = "Work remains."
            if any(item["reason"] == _FETCH_FAILURES["wrong_id"] for item in final["for_person"]):
                message += " The provider returned a different store id."
            if not (progress["provider_attempted"] or progress["own_deleted"]):
                message += f" {_remaining(final)}"
            raise PurgeRefused(message)
        _note(path, data, "apply_finished")
        return report
    except Exception as exc:
        if not (progress["provider_attempted"] or progress["own_deleted"]):
            raise
        if provider is not None and current is None:
            try:
                current = await _derive(rt, provider, selected)
                for item in run_reviews:
                    _record_review(current, item)
                report = _report(current, await known_in_use_counts(rt.sessionmaker))
                report["derived_not_approved"] = _drift(data, current)
                if not isinstance(exc, (_StorageRefused, _DurabilityRefused)):
                    # The original storage refusal still carries the repair instruction.
                    with suppress(PurgeRefused):
                        _save_observations(path, data, current)
            except Exception:
                current = None
        if current is None:
            report = {
                "remaining": dict.fromkeys(
                    ("targets", "own_memory", "missing_rows", "review_stores")
                ),
                "for_person": run_reviews,
            }
        message = (
            str(exc) if isinstance(exc, PurgeRefused) else "Apply stopped after a delete request."
        )
        if "This run has " not in message:
            message += f" This run has {_deletion_summary()}."
        raise PurgeRefused(f"{message} {_remaining(current)}") from exc
    finally:
        if report is not None and on_summary is not None:
            report["run_activity"] = dict(progress)
            on_summary(report)
        _PROGRESS.reset(token)


async def clear_missing(
    rt: CliRuntime,
    path: Path,
    store_id: str,
    *,
    workspace_id: uuid.UUID | None,
    all_workspaces: bool,
) -> None:
    selected = _selected(workspace_id, all_workspaces)
    data = _load(rt, path, selected)
    provider = _Provider(rt)
    snapshot = await _derive(rt, provider, selected)
    matches = [row for row in snapshot["rows"] if row["store_id"] == store_id]
    approved = Counter((row["store_id"], row["workspace_id"]) for row in data["row_ids"])
    if len(matches) != 1 or (store_id, matches[0]["tenant_id"]) not in approved:
        raise PurgeRefused("The named row is absent or changed; no row was cleared.")
    if store_id in snapshot["listed_ids"]:
        raise PurgeRefused("The store is still listed. No row was cleared.")
    if store_id not in snapshot["missing_row_ids"]:
        raise PurgeRefused("The named store is found; no row was cleared.")
    outcome = await resolve_memory_store_deletion(
        None,
        fetch=lambda: provider.fetched(store_id),
        listing=lambda: provider.listed(store_id),
    )
    if outcome == "not_deleted":
        raise PurgeRefused("The store is still listed or found. No row was cleared.")
    if outcome == "uncertain":
        raise PurgeRefused("The store's absence could not be checked. No row was cleared.")
    token = _PROGRESS.set(_new_progress())
    try:
        if not await _clear_pointer_now(rt, data, matches[0]):
            raise PurgeRefused("The named row changed; no row was cleared.")
        _note(path, data, "person_cleared_missing_row", store_id)
    finally:
        _PROGRESS.reset(token)


async def verify(
    rt: CliRuntime,
    path: Path,
    *,
    workspace_id: uuid.UUID | None,
    all_workspaces: bool,
    on_summary: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    selected = _selected(workspace_id, all_workspaces)
    data = _load(rt, path, selected)
    provider = _Provider(rt)
    snapshot = await _derive(rt, provider, selected)
    _save_observations(path, data, snapshot)
    if on_summary is not None:
        on_summary(_report(snapshot, await known_in_use_counts(rt.sessionmaker)))
    checklist = {
        item["store_id"]
        for field in ("approved_stores", "row_ids")
        for item in data[field]
        if selected is None or item["workspace_id"] == selected
    }
    fetched = {store_id: await provider.fetched(store_id) for store_id in sorted(checklist)}
    final = await _derive(rt, provider, selected)
    _save_observations(path, data, final)
    second = final["listed"]
    second_ids = final["listed_ids"]
    outcomes = {
        store_id: memory_store_deletion_outcome(fetched=present, listed=store_id in second_ids)
        for store_id, present in fetched.items()
    }
    found = sum(present is True for present in fetched.values())
    errors = sum(present is None for present in fetched.values())
    listed_approved = len(second_ids & checklist)
    move_ids = await move_store_ids(rt.sessionmaker)
    listed_move = sum(
        store.id in move_ids and (selected is None or _metadata_workspace(store) == selected)
        for store in second
    )
    own_stores, own_files = await memory_table_counts(rt.sessionmaker, selected)
    misplaced_files = await misplaced_file_count(rt.sessionmaker, selected)
    erasures, retirements = await pending_work(rt.sessionmaker)
    result: dict[str, Any] = {
        "approved_still_found": found,
        "fetch_errors": errors,
        "listed_approved": listed_approved,
        "listed_move": listed_move,
        "rows_left": len(final["rows"]),
        "review_stores": len(final["review_store_ids"]),
        "own_stores": own_stores,
        "own_files": own_files,
        "misplaced_files": misplaced_files,
        "erasure_jobs": erasures,
        "workspace_retirements": retirements,
        "derived_not_approved": _drift(data, final),
    }
    if (
        any(outcome != "deleted" for outcome in outcomes.values())
        or listed_move
        or result["rows_left"]
        or result["review_stores"]
        or own_stores
        or own_files
        or misplaced_files
        or erasures
        or retirements
        or any(result["derived_not_approved"].values())
    ):
        raise PurgeRefused(f"Verification failed: {json.dumps(result, sort_keys=True)}")
    return result


def register(memory_app: typer.Typer) -> None:
    @memory_app.command("purge-inventory")
    def inventory_command(  # pyright: ignore[reportUnusedFunction]
        file: Annotated[Path, typer.Option(help="New owner-only inventory file")],
        workspace_id: Annotated[uuid.UUID | None, typer.Option(help="Workspace UUID")] = None,
        all_workspaces: Annotated[bool, typer.Option(help="Select every workspace")] = False,
        as_json: Annotated[bool, typer.Option("--json")] = False,
    ) -> None:
        """List live deletion candidates and write the approved inventory."""
        console = Console(highlight=False)

        async def run() -> None:
            async with build_runtime(load_settings()) as rt:
                report = await inventory(
                    rt, file, workspace_id=workspace_id, all_workspaces=all_workspaces
                )
                _print_read_report(console, report, as_json=as_json)

        run_cli(run(), console=Console(stderr=True) if as_json else console)

    @memory_app.command("purge")
    def purge_command(  # pyright: ignore[reportUnusedFunction]
        file: Annotated[Path, typer.Option(help="Owner-only inventory file")],
        workspace_id: Annotated[uuid.UUID | None, typer.Option(help="Workspace UUID")] = None,
        all_workspaces: Annotated[bool, typer.Option(help="Select every workspace")] = False,
        do_apply: Annotated[
            bool, typer.Option("--apply", help="Permanently delete stores")
        ] = False,
        as_json: Annotated[bool, typer.Option("--json")] = False,
    ) -> None:
        """Show a fresh dry run, or delete approved stores with live proof."""
        console = Console(highlight=False)

        async def run() -> None:
            async with build_runtime(load_settings()) as rt:
                if do_apply:
                    await apply(
                        rt,
                        file,
                        workspace_id=workspace_id,
                        all_workspaces=all_workspaces,
                        on_summary=lambda report: print_counts(console, report, as_json=as_json),
                    )
                else:
                    report = await dry_run(
                        rt, file, workspace_id=workspace_id, all_workspaces=all_workspaces
                    )
                    _print_read_report(console, report, as_json=as_json)

        run_cli(run(), console=Console(stderr=True) if as_json else console)

    @memory_app.command("purge-clear-missing")
    def clear_missing_command(  # pyright: ignore[reportUnusedFunction]
        file: Annotated[Path, typer.Option(help="Owner-only inventory file")],
        store_id: Annotated[str, typer.Option(help="Store ID printed on the missing-row list")],
        workspace_id: Annotated[uuid.UUID | None, typer.Option(help="Workspace UUID")] = None,
        all_workspaces: Annotated[bool, typer.Option(help="Select every workspace")] = False,
    ) -> None:
        """Clear one missing-store pointer only after a person names its ID."""
        console = Console(highlight=False)

        async def run() -> None:
            async with build_runtime(load_settings()) as rt:
                await clear_missing(
                    rt, file, store_id, workspace_id=workspace_id, all_workspaces=all_workspaces
                )
                console.print("The missing-store row was cleared.", markup=False)

        run_cli(run(), console=console)

    @memory_app.command("purge-verify")
    def verify_command(  # pyright: ignore[reportUnusedFunction]
        file: Annotated[Path, typer.Option(help="Owner-only inventory file")],
        workspace_id: Annotated[uuid.UUID | None, typer.Option(help="Workspace UUID")] = None,
        all_workspaces: Annotated[bool, typer.Option(help="Select every workspace")] = False,
        as_json: Annotated[bool, typer.Option("--json")] = False,
    ) -> None:
        """Verify from fresh database reads, fetches and a second listing."""
        console = Console(highlight=False)

        async def run() -> None:
            async with build_runtime(load_settings()) as rt:
                reports: list[dict[str, Any]] = []
                try:
                    result = await verify(
                        rt,
                        file,
                        workspace_id=workspace_id,
                        all_workspaces=all_workspaces,
                        on_summary=reports.append
                        if as_json
                        else (lambda report: print_counts(console, report, as_json=False)),
                    )
                except PurgeRefused as exc:
                    if not as_json:
                        raise
                    console.print_json(
                        data={
                            "summary": reports[0] if reports else None,
                            "error": str(exc),
                        }
                    )
                    raise typer.Exit(1) from exc
                if as_json:
                    console.print_json(data={"summary": reports[0], "verification": result})
                else:
                    console.print(result, markup=False)

        run_cli(run(), console=console)
