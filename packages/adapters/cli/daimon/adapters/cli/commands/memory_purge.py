"""Inventory-led operator deletion of managed agent memory stores.

The inventory is an owner-only checkpoint, not a source of ownership by itself:
apply fetches every candidate again and verifies disappearance before clearing a
binding. No store found only through provider listing is deleted without a move
record. No not-found binding is cleared without positive same-key listing proof.
Each delete checks preconditions as its last step after controlled waits. A
request already sent cannot be rechecked.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
import uuid
from collections import Counter, defaultdict
from collections.abc import Callable
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any, NamedTuple, cast

import typer
from anthropic import APIError, NotFoundError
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
    known_in_use_counts,
    memory_table_counts,
    move_store_id_exists,
    move_store_ids,
    pending_work,
    pending_work_in_session,
    pointer_rows,
    selfhosted_entries,
    workspace_ids,
)
from daimon.core.workspace_move_copy import Workspace
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession

MAX_INVENTORY_AGE = timedelta(hours=24)
_MIN_REQUEST_INTERVAL = 0.2
_DELETION_HAPPENED: ContextVar[bool] = ContextVar("memory_purge_deletion_happened", default=False)


class PurgeRefused(DaimonError):
    """An operator precondition or proof failed; no further deletion is safe."""


def classify_row(workspace: str, fetched_workspace: str | None, *, found: bool) -> str:
    if not found:
        return "not_found"
    return "deletable_row" if workspace == fetched_workspace else "for_person_metadata"


def _key_fingerprint(rt: CliRuntime) -> str:
    key = rt.settings.anthropic.api_key
    raw = key.get_secret_value() if key is not None else None
    if not anthropic_key_configured(raw):
        raise PurgeRefused("A managed-agents provider key is required.")
    assert raw is not None
    # The provider does not expose a workspace identity through this resource API.
    # The digest binds apply and verify to the exact key and endpoint used by inventory.
    endpoint = str(rt.settings.anthropic.base_url)
    return hashlib.sha256(f"{endpoint}\0{raw}".encode()).hexdigest()


def _selected(workspace_id: uuid.UUID | None, all_workspaces: bool) -> str | None:
    if (workspace_id is None) == (not all_workspaces):
        raise PurgeRefused("Choose --workspace-id or --all-workspaces, but not both.")
    return str(workspace_id) if workspace_id is not None else None


def _file_operation[T](operation: Callable[[], T], *, saving: bool) -> T:
    """One fixed, path-free error boundary for inventory filesystem operations."""
    try:
        return operation()
    except FileNotFoundError as exc:
        if not saving:
            raise PurgeRefused("The inventory file was not found.") from exc
        if _DELETION_HAPPENED.get():
            raise PurgeRefused(
                "A deletion happened, but its checkpoint was not saved; "
                "make a new inventory before another apply."
            ) from exc
        raise PurgeRefused("The inventory file could not be saved.") from exc
    except (OSError, UnicodeError, PurgeRefused) as exc:
        if saving and _DELETION_HAPPENED.get():
            raise PurgeRefused(
                "A deletion happened, but its checkpoint was not saved; "
                "make a new inventory before another apply."
            ) from exc
        if isinstance(exc, PurgeRefused):
            raise
        raise PurgeRefused(
            "The inventory file could not be saved."
            if saving
            else "The inventory file could not be read."
        ) from exc
    except json.JSONDecodeError as exc:
        raise PurgeRefused("The inventory file is not valid JSON; make a new inventory.") from exc


def _file_exists(path: Path) -> bool:
    return _file_operation(lambda: path.exists(), saving=True)


def _save(path: Path, data: dict[str, Any], *, new: bool = False) -> None:
    _file_operation(lambda: _write_inventory(path, data, new=new), saving=True)


def _write_inventory(path: Path, data: dict[str, Any], *, new: bool) -> None:
    if new and path.exists():
        raise PurgeRefused("The inventory file already exists; choose a new path.")
    if not new and (path.stat().st_mode & 0o077):
        raise PurgeRefused("The inventory file is accessible by other users.")
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as out:
            os.fchmod(out.fileno(), 0o600)
            json.dump(data, out, sort_keys=True, separators=(",", ":"))
            out.write("\n")
            out.flush()
            os.fsync(out.fileno())
        os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def _read_inventory(path: Path) -> object:
    mode = path.stat().st_mode
    if mode & 0o077:
        raise PurgeRefused("The inventory file is accessible by other users.")
    with path.open(encoding="utf-8") as source:
        return json.load(source)


def _load(path: Path) -> dict[str, Any]:
    loaded = _file_operation(lambda: _read_inventory(path), saving=False)
    if not isinstance(loaded, dict):
        raise PurgeRefused("The inventory file is not valid JSON; make a new inventory.")
    data = cast(dict[str, Any], loaded)
    if data.get("version") != 1:
        raise PurgeRefused("The inventory file has an unsupported version.")
    own_entries = data.get("selfhosted_entries")
    if not isinstance(own_entries, list):
        raise PurgeRefused("The inventory lacks self-hosted file IDs; make a new inventory.")
    for raw_entry in cast(list[Any], own_entries):
        if not isinstance(raw_entry, dict):
            raise PurgeRefused("The inventory lacks self-hosted file IDs; make a new inventory.")
        entry = cast(dict[str, Any], raw_entry)
        tenant_id, store_id, raw_file_ids = (
            entry.get("tenant_id"),
            entry.get("store_id"),
            entry.get("file_ids"),
        )
        if (
            not isinstance(tenant_id, str)
            or not isinstance(store_id, str)
            or not isinstance(raw_file_ids, list)
            or any(not isinstance(file_id, str) for file_id in cast(list[Any], raw_file_ids))
        ):
            raise PurgeRefused("The inventory lacks self-hosted file IDs; make a new inventory.")
        file_ids = cast(list[str], raw_file_ids)
        if len(set(file_ids)) != len(file_ids):
            raise PurgeRefused("The inventory has duplicate self-hosted file IDs.")
        try:
            uuid.UUID(tenant_id)
            uuid.UUID(store_id)
            for file_id in file_ids:
                uuid.UUID(file_id)
        except ValueError as exc:
            raise PurgeRefused(
                "The inventory has invalid self-hosted IDs; make a new inventory."
            ) from exc
        if not isinstance(entry.get("state"), str):
            raise PurgeRefused("The inventory file is incomplete; make a new inventory.")
    raw_entries = data.get("entries")
    if (
        not isinstance(raw_entries, list)
        or not isinstance(data.get("created_at"), str)
        or not isinstance(data.get("key_fingerprint"), str)
        or "selected_workspace" not in data
        or not (
            data.get("selected_workspace") is None or isinstance(data["selected_workspace"], str)
        )
    ):
        raise PurgeRefused("The inventory file is incomplete; make a new inventory.")
    try:
        created_at = datetime.fromisoformat(data["created_at"])
    except ValueError as exc:
        raise PurgeRefused("The inventory file has an invalid date; make a new inventory.") from exc
    if created_at.tzinfo is None:
        raise PurgeRefused("The inventory file has an invalid date; make a new inventory.")
    for raw_entry in cast(list[Any], raw_entries):
        if not isinstance(raw_entry, dict):
            raise PurgeRefused("The inventory file is incomplete; make a new inventory.")
        entry = cast(dict[str, Any], raw_entry)
        keys = ("kind", "tenant_id", "store_id", "class", "state", "provider_workspace")
        if (
            any(key not in entry for key in keys)
            or entry["kind"] not in ("agent", "personal", "room", "unbound")
            or not isinstance(entry["store_id"], str)
            or not isinstance(entry["class"], str)
            or not (entry["tenant_id"] is None or isinstance(entry["tenant_id"], str))
            or not (entry["state"] is None or isinstance(entry["state"], str))
            or not (
                entry["provider_workspace"] is None or isinstance(entry["provider_workspace"], str)
            )
        ):
            raise PurgeRefused("The inventory file is incomplete; make a new inventory.")
        if entry["kind"] != "unbound" and any(key not in entry for key in _ROW_BINDING):
            raise PurgeRefused("The inventory file is incomplete; make a new inventory.")
        if entry["kind"] != "unbound":
            if (
                any(
                    entry[key] is not None and not isinstance(entry[key], str)
                    for key in ("account_id", "platform", "channel_id")
                )
                or (entry["kind"] == "personal" and entry["account_id"] is None)
                or (
                    entry["kind"] == "room"
                    and (entry["platform"] is None or entry["channel_id"] is None)
                )
            ):
                raise PurgeRefused("The inventory file is incomplete; make a new inventory.")
            try:
                uuid.UUID(entry["tenant_id"])
                uuid.UUID(entry["agent_id"])
                if entry["account_id"] is not None:
                    uuid.UUID(entry["account_id"])
            except (TypeError, ValueError) as exc:
                raise PurgeRefused(
                    "The inventory file has invalid row IDs; make a new inventory."
                ) from exc
    return data


class _Provider:
    def __init__(self, rt: CliRuntime) -> None:
        self.workspace = Workspace.of(rt.anthropic)
        self.delete_workspace = Workspace.of(rt.anthropic.with_options(max_retries=0))
        self.next_at = 0.0

    async def _pace(self) -> None:
        remaining = self.next_at - time.monotonic()
        if remaining > 0:
            import asyncio

            await asyncio.sleep(remaining)
        self.next_at = time.monotonic() + _MIN_REQUEST_INTERVAL

    async def list(self) -> list[Any]:
        await self._pace()
        try:
            return await self.workspace.memory_stores(include_archived=True)
        except APIError as exc:
            raise PurgeRefused("The provider listing failed; no deletion was made.") from exc

    async def fetch(self, store_id: str) -> tuple[str, Any | None]:
        await self._pace()
        try:
            return "found", await self.workspace.memory_store(store_id)
        except NotFoundError:
            return "not_found", None
        except APIError:
            return "error", None

    async def delete(self, store_id: str, *, rt: CliRuntime, data: dict[str, Any]) -> None:
        """Pace, check, then send one delete request without automatic retries.

        A request already sent is not rechecked.
        """
        await self._pace()
        await _may_delete_now(rt, data)
        await self.delete_workspace.delete_memory_store(store_id)
        _DELETION_HAPPENED.set(True)


def _metadata_workspace(store: BetaManagedAgentsMemoryStore) -> str | None:
    value = (store.metadata or {}).get(MA_METADATA_KEY_TENANT)
    if not isinstance(value, str):
        return None
    try:
        parsed = uuid.UUID(value)
    except ValueError:
        return None
    # Database workspace IDs are canonical UUIDs. Keep untrusted metadata that
    # is not an exact ID out of both the inventory file and printed counts.
    return value if str(parsed) == value else None


def _delete_refused_in_use(error: APIError) -> bool:
    # The provider accepted attached-store deletion in staging. Keep this
    # contingency narrow: other API failures have an ambiguous outcome.
    return getattr(error, "status_code", None) in (400, 409) and "in use" in str(error).lower()


_KNOWN_ENTRY_STATES = frozenset({"verified_gone", "done", "row_changed", "changed", "in_use"})


class _ApplyAction(NamedTuple):
    name: str
    may_delete_provider: bool


_APPLY_ACTION = {
    "done": _ApplyAction("skip", False),
    "changed": _ApplyAction("review", False),
    "row_changed": _ApplyAction("review", False),
    "verified_gone": _ApplyAction("finish", False),
    "in_use": _ApplyAction("retry", True),
    "pending": _ApplyAction("new", True),
    None: _ApplyAction("new", True),
    "error": _ApplyAction("new", True),  # Earlier files may hold an ambiguous error.
}
_TARGET_CLASSES = frozenset({"deletable_row", "deletable_move", "already_gone"})


def _apply_action(entry: dict[str, Any]) -> _ApplyAction:
    state = entry.get("state", "pending")
    try:
        return _APPLY_ACTION[state]
    except KeyError as exc:
        raise PurgeRefused("The inventory has an unknown entry state.") from exc


def _record_entry_state(entry: dict[str, Any], observation: str | None) -> None:
    """Advance a saved checkpoint only on an observation with a known outcome.

    A failed provider read or ambiguous mutation is unknown, represented by
    None. It must leave an earlier proof such as verified_gone intact.
    """
    if observation is None:
        return
    if observation not in _KNOWN_ENTRY_STATES:
        raise ValueError(f"Unknown memory purge state: {observation}")
    entry["state"] = observation


async def inventory(
    rt: CliRuntime, path: Path, *, workspace_id: uuid.UUID | None, all_workspaces: bool
) -> dict[str, Any]:
    selected = _selected(workspace_id, all_workspaces)
    if _file_exists(path):
        raise PurgeRefused("The inventory file already exists; choose a new path.")
    fingerprint = _key_fingerprint(rt)
    provider = _Provider(rt)
    all_rows = await pointer_rows(rt.sessionmaker, None)
    rows = [row for row in all_rows if selected is None or row["tenant_id"] == selected]
    listed = await provider.list()
    listed_ids = {store.id for store in listed}
    named_ids = {row["store_id"] for row in all_rows}
    duplicate_ids = {
        store_id
        for store_id, count in Counter(row["store_id"] for row in all_rows).items()
        if count > 1
    }
    selected_ids = {row["store_id"] for row in rows}
    moved = await move_store_ids(rt.sessionmaker)
    # Listing overlap is the only evidence that this key sees the pointer rows'
    # provider workspace. A not-found alone is never enough.
    visible_rows = selected_ids & listed_ids
    for row in rows:
        status, found = await provider.fetch(row["store_id"])
        row["fetch"] = status
        row["provider_workspace"] = _metadata_workspace(found) if found else None
        if row["store_id"] in duplicate_ids:
            row["class"] = "for_person_duplicate"
        elif status == "error":
            row["class"] = "for_person_error"
        elif status == "not_found":
            row["class"] = (
                "already_gone" if (visible_rows - {row["store_id"]}) else "for_person_not_found"
            )
        else:
            row["class"] = classify_row(row["tenant_id"], row["provider_workspace"], found=True)
    other: list[dict[str, Any]] = []
    for store in listed:
        if store.id in named_ids:
            continue
        workspace = _metadata_workspace(store)
        in_move_record = store.id in moved
        other.append(
            {
                "kind": "unbound",
                "tenant_id": workspace,
                "store_id": store.id,
                "provider_workspace": workspace,
                "fetch": "listed",
                "class": (
                    "for_person_unbound"
                    if not in_move_record
                    else "deletable_move"
                    if selected is None or workspace == selected
                    else "for_person_move_outside_selection"
                ),
                "state": "pending",
            }
        )
    data: dict[str, Any] = {
        "version": 1,
        "created_at": datetime.now(UTC).isoformat(),
        "key_fingerprint": fingerprint,
        "provider_workspace": None,
        "selected_workspace": selected,
        "local_workspace_ids": sorted(await workspace_ids(rt.sessionmaker)),
        "listed_ids": sorted(listed_ids),
        "entries": [*rows, *sorted(other, key=lambda item: item["store_id"])],
        "selfhosted_entries": await selfhosted_entries(rt.sessionmaker, selected),
        "known_in_use": await known_in_use_counts(rt.sessionmaker),
    }
    _save(path, data, new=True)
    return data


def _counts(data: dict[str, Any]) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str], Counter[str]] = defaultdict(Counter)
    local_ids = set(data.get("local_workspace_ids", []))
    for entry in data["entries"]:
        workspace = entry["tenant_id"] if entry["tenant_id"] in local_ids else "unknown"
        group = groups[(workspace, entry["kind"])]
        if entry["kind"] != "unbound":
            group["rows"] += 1
        group[entry["class"]] += 1
        group["in_use"] += entry["state"] == "in_use"
    groups[("TOTAL", "TOTAL")] = sum(groups.values(), Counter[str]())
    return [
        {"workspace_id": space, "kind": kind, **{key: counts[key] for key in _COUNT_COLUMNS}}
        for (space, kind), counts in sorted(groups.items())
    ]


_COUNT_COLUMNS = (
    "rows",
    "deletable_row",
    "deletable_move",
    "already_gone",
    "for_person_metadata",
    "for_person_not_found",
    "for_person_unbound",
    "for_person_move_outside_selection",
    "for_person_duplicate",
    "for_person_error",
    "in_use",
)

_ROW_BINDING = ("kind", "tenant_id", "agent_id", "account_id", "platform", "channel_id", "store_id")


def _binding(row: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(row[key] for key in _ROW_BINDING)


def _selfhosted_counts(data: dict[str, Any]) -> list[dict[str, Any]]:
    groups: dict[str, Counter[str]] = defaultdict(Counter)
    for entry in data["selfhosted_entries"]:
        group = groups[entry["tenant_id"]]
        group["stores"] += 1
        group["files"] += len(entry["file_ids"])
    selected = data["selected_workspace"]
    if selected is not None:
        groups[selected]  # Show zero counts for an empty selected workspace.
    return [
        {"workspace_id": workspace, "stores": counts["stores"], "files": counts["files"]}
        for workspace, counts in sorted(groups.items())
    ]


def print_counts(console: Console, data: dict[str, Any], *, as_json: bool) -> None:
    rows = _counts(data)
    selfhosted = _selfhosted_counts(data)
    known = data.get("known_in_use", {})
    if as_json:
        console.print_json(
            data={
                "stores": rows,
                "selfhosted": selfhosted,
                "in_use": {"label": "known kinds only", **known},
            }
        )
        return
    columns = ("workspace_id", "kind", *_COUNT_COLUMNS)
    console.print("  ".join(columns), markup=False)
    for row in rows:
        console.print("  ".join(str(row.get(column, 0)) for column in columns), markup=False)
    console.print("selfhosted_memory  workspace_id  stores  files", markup=False)
    for row in selfhosted:
        console.print(
            f"selfhosted_memory  {row['workspace_id']}  {row['stores']}  {row['files']}",
            markup=False,
        )
    console.print("In use (known kinds only): " + json.dumps(known, sort_keys=True), markup=False)


def _check_file(rt: CliRuntime, data: dict[str, Any], selected: str | None) -> None:
    if data["selected_workspace"] != selected:
        raise PurgeRefused("The workspace selection differs from the inventory file.")
    if data["key_fingerprint"] != _key_fingerprint(rt):
        raise PurgeRefused("The provider key or endpoint differs from the inventory run.")


async def _may_delete_now(
    rt: CliRuntime, data: dict[str, Any], *, session: AsyncSession | None = None
) -> None:
    erasures, retirements = (
        await pending_work_in_session(session)
        if session is not None
        else await pending_work(rt.sessionmaker)
    )
    if erasures or retirements:
        raise PurgeRefused(
            f"Memory deletion is blocked by {erasures} erasure jobs and "
            f"{retirements} workspace retirements."
        )
    if not all(
        memory_creation_locked_off(kind, rt.settings) for kind in ("shared", "channel", "personal")
    ):
        raise PurgeRefused("All three memory switches must be off and locked for this deployment.")
    if datetime.now(UTC) - datetime.fromisoformat(data["created_at"]) > MAX_INVENTORY_AGE:
        raise PurgeRefused("The inventory is older than 24 hours; make a new inventory.")


async def _clear_pointer_now(
    rt: CliRuntime, data: dict[str, Any], entry: dict[str, Any], *, checked_delete: bool
) -> bool:
    """Only a saved checked provider delete may clear without preconditions."""
    async with rt.sessionmaker.begin() as session:
        if not checked_delete:
            await _may_delete_now(rt, data, session=session)
        cleared = await clear_memory_store_if_matches(
            session,
            kind=entry["kind"],
            tenant_id=uuid.UUID(entry["tenant_id"]),
            agent_id=uuid.UUID(entry["agent_id"]),
            memory_store_id=entry["store_id"],
            account_id=uuid.UUID(entry["account_id"]) if entry["account_id"] else None,
            platform=entry["platform"],
            channel_id=entry["channel_id"],
        )
    if cleared:
        _DELETION_HAPPENED.set(True)
    return cleared


async def _delete_own_entry_now(rt: CliRuntime, data: dict[str, Any], entry: dict[str, Any]) -> str:
    delete_started = False

    async def before_delete(session: AsyncSession) -> None:
        nonlocal delete_started
        await _may_delete_now(rt, data, session=session)
        delete_started = True

    state = await delete_selfhosted_entry(
        rt.sessionmaker,
        tenant_id=entry["tenant_id"],
        store_id=entry["store_id"],
        file_ids=entry["file_ids"],
        before_delete=before_delete,
    )
    if delete_started and state == "done":
        _DELETION_HAPPENED.set(True)
    return state


async def apply(
    rt: CliRuntime, path: Path, *, workspace_id: uuid.UUID | None, all_workspaces: bool
) -> dict[str, Any]:
    token = _DELETION_HAPPENED.set(False)
    try:
        return await _apply_run(rt, path, workspace_id=workspace_id, all_workspaces=all_workspaces)
    finally:
        _DELETION_HAPPENED.reset(token)


async def _apply_run(
    rt: CliRuntime, path: Path, *, workspace_id: uuid.UUID | None, all_workspaces: bool
) -> dict[str, Any]:
    selected = _selected(workspace_id, all_workspaces)
    data = _load(path)
    _check_file(rt, data, selected)
    targets = [entry for entry in data["entries"] if entry["class"] in _TARGET_CLASSES]
    actions = [(_apply_action(entry), entry) for entry in targets]
    own_entries = data["selfhosted_entries"]
    if any(entry["state"] not in ("pending", "done", "changed") for entry in own_entries):
        raise PurgeRefused("The inventory has an unknown self-hosted entry state.")
    delete_refusal: PurgeRefused | None = None
    provider = _Provider(rt)
    failures = 0
    for action, entry in actions:
        if action.name in ("skip", "review"):
            continue
        # This is a separate durable fact: an old verified_gone state, or one
        # inferred from a missing provider store, never earns the exemption.
        checked_delete = entry.get("checked_provider_delete") is True
        if delete_refusal is not None and not checked_delete:
            failures += 1
            continue
        store_id = entry["store_id"]
        current_rows = await pointer_rows(rt.sessionmaker, None)
        current_names = [row for row in current_rows if row["store_id"] == store_id]
        if action.name == "finish" and not current_names:
            status, _ = await provider.fetch(store_id)
            if status == "error":
                failures += 1
                continue
            replacement = entry["kind"] != "unbound" and any(
                all(row[key] == entry[key] for key in _ROW_BINDING[:-1]) for row in current_rows
            )
            if status == "found":
                _record_entry_state(entry, "changed")
            elif replacement:
                _record_entry_state(entry, "row_changed")
            else:
                if not checked_delete:
                    try:
                        await _may_delete_now(rt, data)
                    except PurgeRefused as exc:
                        delete_refusal = exc
                        failures += 1
                        continue
                _record_entry_state(entry, "done")
            failures += entry["state"] != "done"
            _save(path, data)
            continue
        if entry["class"] == "deletable_move":
            same_binding = not current_names
        else:
            same_binding = len(current_names) == 1 and all(
                current_names[0][key] == entry[key] for key in _ROW_BINDING[:-1]
            )
        if not same_binding:
            _record_entry_state(entry, "row_changed")
            failures += 1
            _save(path, data)
            continue
        status, found = await provider.fetch(store_id)
        if status == "error":
            failures += 1
            continue
        should_finish = False
        if entry["class"] == "already_gone" or action.name == "finish":
            if status == "found":
                _record_entry_state(entry, "changed")
                failures += 1
                _save(path, data)
            else:
                should_finish = True
        elif status == "not_found":
            # A missing store alone does not prove that this command checked
            # a delete. Keep the saved entry untouched if the clear is refused.
            should_finish = True
        elif status != "found" or found is None:
            failures += 1
        elif _metadata_workspace(found) != entry["provider_workspace"] or (
            entry["class"] == "deletable_row" and _metadata_workspace(found) != entry["tenant_id"]
        ):
            _record_entry_state(entry, "changed")
            failures += 1
            _save(path, data)
        else:
            if entry["class"] == "deletable_move":
                still_moved = await move_store_id_exists(rt.sessionmaker, store_id)
                if not still_moved:
                    _record_entry_state(entry, "changed")
                    failures += 1
                    _save(path, data)
                    continue
            try:
                await provider.delete(store_id, rt=rt, data=data)
            except PurgeRefused as exc:
                delete_refusal = exc
                failures += 1
                continue
            except APIError as exc:
                # An ambiguous response is not proof of a checked successful
                # delete. A later not-found still needs the ordinary gate.
                if _delete_refused_in_use(exc):
                    _record_entry_state(entry, "in_use")
                    _save(path, data)
                failures += 1
                continue
            entry["checked_provider_delete"] = True
            _save(path, data)
            checked_delete = True
            status, _ = await provider.fetch(store_id)
            if status == "error" or status != "not_found":
                failures += 1
                continue
            _record_entry_state(entry, "verified_gone")
            _save(path, data)
            should_finish = True
        if not should_finish:
            continue
        if entry["class"] == "deletable_move":
            if not checked_delete:
                try:
                    await _may_delete_now(rt, data)
                except PurgeRefused as exc:
                    delete_refusal = exc
                    failures += 1
                    continue
            _record_entry_state(entry, "done")
            _save(path, data)
            continue
        try:
            cleared = await _clear_pointer_now(rt, data, entry, checked_delete=checked_delete)
        except PurgeRefused as exc:
            delete_refusal = exc
            failures += 1
            continue
        _record_entry_state(entry, "done" if cleared else "row_changed")
        failures += not cleared
        _save(path, data)
    for entry in own_entries:
        if entry["state"] != "pending":
            continue
        if delete_refusal is not None:
            failures += 1
            continue
        try:
            entry["state"] = await _delete_own_entry_now(rt, data, entry)
        except PurgeRefused as exc:
            delete_refusal = exc
            failures += 1
            continue
        failures += entry["state"] != "done"
        _save(path, data)
    incomplete = sum(_apply_action(entry).name != "skip" for entry in targets) + sum(
        entry["state"] != "done" for entry in own_entries
    )
    if failures or incomplete:
        in_use = sum(entry["state"] == "in_use" for entry in targets)
        raise PurgeRefused(
            f"{incomplete} inventory entries remain incomplete ({in_use} in use) "
            "and were left for review."
            + (f" Deletion refused: {delete_refusal}" if delete_refusal is not None else "")
        )
    return data


async def verify(
    rt: CliRuntime, path: Path, *, workspace_id: uuid.UUID | None, all_workspaces: bool
) -> dict[str, Any]:
    selected = _selected(workspace_id, all_workspaces)
    data = _load(path)
    _check_file(rt, data, selected)
    provider = _Provider(rt)
    targets = [entry for entry in data["entries"] if entry["class"] in _TARGET_CLASSES]
    still_found = 0
    fetch_errors = 0
    for entry in data["entries"]:
        status, _ = await provider.fetch(entry["store_id"])
        still_found += status == "found"
        fetch_errors += status == "error"
    listed = await provider.list()
    listed_ids = {store.id for store in listed}
    all_moved = await move_store_ids(rt.sessionmaker)
    local_workspaces = await workspace_ids(rt.sessionmaker)
    own_stores, own_memories = await memory_table_counts(rt.sessionmaker, selected)
    erasures, retirements = await pending_work(rt.sessionmaker)
    moved = (
        all_moved
        if selected is None
        else {entry["store_id"] for entry in data["entries"] if entry["class"] == "deletable_move"}
    )
    inventory_ids = {entry["store_id"] for entry in data["entries"]}
    fresh = [store for store in listed if store.id not in inventory_ids]
    appeared_after_inventory = sorted(
        store.id
        for store in fresh
        if (
            (_metadata_workspace(store) in local_workspaces or store.id in all_moved)
            if selected is None
            else _metadata_workspace(store) == selected
        )
    )
    data["appeared_after_inventory_ids"] = appeared_after_inventory
    _save(path, data)
    no_owner_evidence = sum(
        _metadata_workspace(store) not in local_workspaces and store.id not in all_moved
        for store in fresh
    )
    rows = await pointer_rows(rt.sessionmaker, None)
    deliberately_kept = {
        _binding(entry): entry["class"]
        for entry in data["entries"]
        if entry["kind"] != "unbound" and entry["class"].startswith("for_person")
    }
    remaining_by_class = Counter(deliberately_kept.get(_binding(row), "unexpected") for row in rows)
    unexpected_rows = remaining_by_class["unexpected"]
    selfhosted_incomplete = sum(entry["state"] != "done" for entry in data["selfhosted_entries"])
    incomplete = sum(entry["state"] != "done" for entry in targets) + selfhosted_incomplete
    result = {
        "inventory_fetched": len(data["entries"]),
        "deleted_fetched": sum(entry["state"] == "done" for entry in targets),
        "inventory_still_found": still_found,
        "inventory_fetch_errors": fetch_errors,
        "listed_ids_remaining": len(listed_ids & (inventory_ids | moved)),
        "appeared_after_inventory": len(appeared_after_inventory),
        "no_owner_evidence": no_owner_evidence,
        "incomplete": incomplete,
        "in_use_stores": sum(entry["state"] == "in_use" for entry in targets),
        "rows_left": len(rows),
        "remaining_rows_by_class": dict(sorted(remaining_by_class.items())),
        "unexpected_rows": unexpected_rows,
        "selfhosted_stores": own_stores or 0,
        "selfhosted_memories": own_memories or 0,
        "selfhosted_incomplete": selfhosted_incomplete,
        "erasure_jobs": erasures or 0,
        "workspace_retirements": retirements or 0,
    }
    if (
        still_found
        or fetch_errors
        or result["listed_ids_remaining"]
        or appeared_after_inventory
        or (selected is None and no_owner_evidence)
        or unexpected_rows
        or result["rows_left"]
        or own_stores
        or own_memories
        or erasures
        or retirements
        or incomplete
    ):
        appeared_note = (
            " Newly appeared store IDs were saved in the owner-only inventory file's "
            "appeared_after_inventory_ids field."
            if appeared_after_inventory
            else ""
        )
        raise PurgeRefused(
            f"Verification failed: {json.dumps(result, sort_keys=True)}{appeared_note}"
        )
    return result


def register(memory_app: typer.Typer) -> None:
    @memory_app.command("purge-inventory")
    def inventory_command(  # pyright: ignore[reportUnusedFunction]
        file: Annotated[Path, typer.Option(help="New owner-only inventory file")],
        workspace_id: Annotated[uuid.UUID | None, typer.Option(help="Workspace UUID")] = None,
        all_workspaces: Annotated[bool, typer.Option(help="Select every workspace")] = False,
        as_json: Annotated[bool, typer.Option("--json")] = False,
    ) -> None:
        """Fetch every selected pointer and list all archived and active stores."""
        console = Console(highlight=False)

        async def run() -> None:
            async with build_runtime(load_settings()) as rt:
                data = await inventory(
                    rt, file, workspace_id=workspace_id, all_workspaces=all_workspaces
                )
                print_counts(console, data, as_json=as_json)

        run_cli(run(), console=console)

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
        """Show counts by default, or apply the permanent deletion from the file."""
        console = Console(highlight=False)

        async def run() -> None:
            async with build_runtime(load_settings()) as rt:
                selected = _selected(workspace_id, all_workspaces)
                data = _load(file)
                _check_file(rt, data, selected)
                if do_apply:
                    data = await apply(
                        rt, file, workspace_id=workspace_id, all_workspaces=all_workspaces
                    )
                data["known_in_use"] = await known_in_use_counts(rt.sessionmaker)
                print_counts(console, data, as_json=as_json)

        run_cli(run(), console=console)

    @memory_app.command("purge-verify")
    def verify_command(  # pyright: ignore[reportUnusedFunction]
        file: Annotated[Path, typer.Option(help="Owner-only inventory file")],
        workspace_id: Annotated[uuid.UUID | None, typer.Option(help="Workspace UUID")] = None,
        all_workspaces: Annotated[bool, typer.Option(help="Select every workspace")] = False,
        as_json: Annotated[bool, typer.Option("--json")] = False,
    ) -> None:
        """Fetch every inventoried id and list stores again to check deletion."""
        console = Console(highlight=False)

        async def run() -> None:
            async with build_runtime(load_settings()) as rt:
                result = await verify(
                    rt, file, workspace_id=workspace_id, all_workspaces=all_workspaces
                )
                if as_json:
                    console.print_json(data=result)
                else:
                    console.print(result, markup=False)

        run_cli(run(), console=console)
