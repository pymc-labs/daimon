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
from contextlib import suppress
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
_DELETE_SENT: ContextVar[bool] = ContextVar("memory_purge_delete_sent", default=False)
_OPERATOR_INSTRUCTIONS = {
    "scope": "Choose --workspace-id or --all-workspaces, but not both.",
    "resume": "Fix file storage and run apply again with the same inventory file.",
    "new_inventory": (
        "make a new inventory; rows whose stores are already gone will be listed for a person."
    ),
    "retry": "Resolve the reported problem and run apply again with the same inventory file.",
    "review": "Review the entries left for a person in the owner-only inventory file.",
    "new_path": "choose a new path.",
    "fresh": "start a fresh inventory for unfinished deletions.",
}


class PurgeRefused(DaimonError):
    """An operator precondition or proof failed; no further deletion is safe."""


class _PreconditionRefused(PurgeRefused):
    """Only this refusal permits the apply loop to consider another entry."""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind


class _CheckpointDurabilityRefused(PurgeRefused):
    """The replacement file exists, but its directory sync did not finish."""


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
        raise PurgeRefused(_OPERATOR_INSTRUCTIONS["scope"])
    return str(workspace_id) if workspace_id is not None else None


def _file_operation[T](operation: Callable[[], T], *, saving: bool) -> T:
    """One fixed, path-free error boundary for inventory filesystem operations."""
    try:
        return operation()
    except _CheckpointDurabilityRefused:
        raise
    except FileNotFoundError as exc:
        if not saving:
            raise PurgeRefused(
                "The inventory file was not found; " + _OPERATOR_INSTRUCTIONS["new_inventory"]
            ) from exc
        if _DELETE_SENT.get():
            raise PurgeRefused(
                "A delete may have happened. The checkpoint was not saved; "
                "previous file is intact. " + _OPERATOR_INSTRUCTIONS["resume"]
            ) from exc
        raise PurgeRefused(
            "The checkpoint was not saved; previous file is intact. "
            + _OPERATOR_INSTRUCTIONS["resume"]
        ) from exc
    except (OSError, UnicodeError, PurgeRefused) as exc:
        if saving and _DELETE_SENT.get():
            raise PurgeRefused(
                "A delete may have happened. The checkpoint was not saved; "
                "previous file is intact. " + _OPERATOR_INSTRUCTIONS["resume"]
            ) from exc
        if isinstance(exc, PurgeRefused):
            raise
        raise PurgeRefused(
            "The checkpoint was not saved; previous file is intact. "
            + _OPERATOR_INSTRUCTIONS["resume"]
            if saving
            else "The inventory file could not be read."
        ) from exc
    except json.JSONDecodeError as exc:
        raise PurgeRefused(
            "The inventory file is not valid JSON; " + _OPERATOR_INSTRUCTIONS["new_inventory"]
        ) from exc


def _file_exists(path: Path) -> bool:
    return _file_operation(lambda: path.exists(), saving=True)


def _save(path: Path, data: dict[str, Any], *, new: bool = False) -> None:
    _file_operation(lambda: _write_inventory(path, data, new=new), saving=True)


def _write_inventory(path: Path, data: dict[str, Any], *, new: bool) -> None:
    if new and path.exists():
        raise PurgeRefused(
            "The inventory file already exists; " + _OPERATOR_INSTRUCTIONS["new_path"]
        )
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
            raise _CheckpointDurabilityRefused(
                "The checkpoint was saved, but durability was not confirmed. "
                + _OPERATOR_INSTRUCTIONS["resume"]
            ) from exc
        raise
    finally:
        if not replaced and os.path.exists(temporary):
            os.unlink(temporary)


def _read_inventory(path: Path) -> object:
    mode = path.stat().st_mode
    if mode & 0o077:
        raise PurgeRefused("The inventory file is accessible by other users.")
    with path.open(encoding="utf-8") as source:
        return json.load(source)


def _uuid_string(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        return str(uuid.UUID(value)) == value
    except ValueError:
        return False


def _string(value: object) -> bool:
    return isinstance(value, str) and bool(value)


def _optional_string(value: object) -> bool:
    return value is None or _string(value)


def _optional_uuid(value: object) -> bool:
    return value is None or _uuid_string(value)


def _string_list(value: object) -> bool:
    return isinstance(value, list) and all(_string(item) for item in cast(list[object], value))


def _dict_list(value: object) -> bool:
    return isinstance(value, list) and all(
        isinstance(item, dict) for item in cast(list[object], value)
    )


def _uuid_list(value: object) -> bool:
    if not isinstance(value, list):
        return False
    items = cast(list[object], value)
    return all(_uuid_string(item) for item in items) and len(set(items)) == len(items)


def _date_string(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        return datetime.fromisoformat(value).tzinfo is not None
    except ValueError:
        return False


def _count_map(value: object) -> bool:
    return isinstance(value, dict) and all(
        isinstance(key, str)
        and isinstance(count, int)
        and not isinstance(count, bool)
        and count >= 0
        for key, count in cast(dict[object, object], value).items()
    )


# Every persisted field the command reads belongs to this one validation table.
_INVENTORY_FIELDS: dict[str, dict[str, Callable[[object], bool]]] = {
    "data": {
        "version": lambda value: type(value) is int and value == 1,
        "created_at": _date_string,
        "key_fingerprint": _string,
        "provider_workspace": lambda value: value is None,
        "selected_workspace": _optional_uuid,
        "local_workspace_ids": _uuid_list,
        "listed_ids": _string_list,
        "appeared_after_inventory_ids": _string_list,
        "entries": _dict_list,
        "selfhosted_entries": _dict_list,
        "known_in_use": _count_map,
    },
    "entry": {
        "kind": lambda value: value in ("agent", "personal", "room", "unbound"),
        "tenant_id": _optional_uuid,
        "agent_id": _optional_uuid,
        "account_id": _optional_uuid,
        "platform": _optional_string,
        "channel_id": _optional_string,
        "store_id": _string,
        "provider_workspace": _optional_uuid,
        "fetch": lambda value: value in ("found", "not_found", "error", "listed"),
        "class": lambda value: isinstance(value, str) and value in _INVENTORY_CLASSES,
        "state": lambda value: isinstance(value, str) and value in _KNOWN_ENTRY_STATES,
        "checked_provider_delete": lambda value: type(value) is bool,
    },
    "selfhosted_entry": {
        "tenant_id": _uuid_string,
        "store_id": _uuid_string,
        "file_ids": _uuid_list,
        "state": lambda value: isinstance(value, str) and value in _KNOWN_ENTRY_STATES,
        "checked_own_delete": lambda value: type(value) is bool,
    },
}


def _validate_fields(level: str, item: dict[str, Any]) -> None:
    for key, valid in _INVENTORY_FIELDS[level].items():
        if key not in item or not valid(item[key]):
            raise PurgeRefused(
                "The inventory file is incomplete or invalid; "
                + _OPERATOR_INSTRUCTIONS["new_inventory"]
            )


def _load(path: Path) -> dict[str, Any]:
    loaded = _file_operation(lambda: _read_inventory(path), saving=False)
    if not isinstance(loaded, dict):
        raise PurgeRefused(
            "The inventory file is not valid JSON; " + _OPERATOR_INSTRUCTIONS["new_inventory"]
        )
    data = cast(dict[str, Any], loaded)
    if data.get("version") != 1:
        raise PurgeRefused("The inventory file has an unsupported version.")
    _validate_fields("data", data)
    for raw_entry in data["entries"]:
        entry = cast(dict[str, Any], raw_entry)
        _validate_fields("entry", entry)
        rule = _state_rule(entry)
        if rule.action in ("new", "retry", "finish") and not _entry_in_scope(data, entry):
            raise PurgeRefused("An actionable inventory entry is outside the selected workspace.")
        if (entry["kind"] == "unbound") != (
            entry["class"]
            in ("deletable_move", "for_person_unbound", "for_person_move_outside_selection")
        ):
            raise PurgeRefused(
                "The inventory has an invalid saved entry; "
                + _OPERATOR_INSTRUCTIONS["new_inventory"]
            )
        if entry["kind"] != "unbound":
            if not _uuid_string(entry["tenant_id"]) or not _uuid_string(entry["agent_id"]):
                raise PurgeRefused(
                    "The inventory file has invalid row IDs; "
                    + _OPERATOR_INSTRUCTIONS["new_inventory"]
                )
            if (
                entry["class"] == "deletable_row"
                and entry["provider_workspace"] != entry["tenant_id"]
            ):
                raise PurgeRefused(
                    "The inventory file is incomplete; " + _OPERATOR_INSTRUCTIONS["new_inventory"]
                )
            if entry["kind"] == "personal" and not _uuid_string(entry["account_id"]):
                raise PurgeRefused(
                    "The inventory file is incomplete; " + _OPERATOR_INSTRUCTIONS["new_inventory"]
                )
            if entry["kind"] == "room" and (
                not _string(entry["platform"]) or not _string(entry["channel_id"])
            ):
                raise PurgeRefused(
                    "The inventory file is incomplete; " + _OPERATOR_INSTRUCTIONS["new_inventory"]
                )
        elif any(
            entry[key] is not None for key in ("agent_id", "account_id", "platform", "channel_id")
        ):
            raise PurgeRefused(
                "The inventory file is incomplete; " + _OPERATOR_INSTRUCTIONS["new_inventory"]
            )
    for raw_entry in data["selfhosted_entries"]:
        entry = cast(dict[str, Any], raw_entry)
        _validate_fields("selfhosted_entry", entry)
        _state_rule(entry, own=True)
        if _state_rule(entry, own=True).action != "person" and not _entry_in_scope(data, entry):
            raise PurgeRefused("An actionable inventory entry is outside the selected workspace.")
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

    async def delete(
        self,
        store_id: str,
        *,
        rt: CliRuntime,
        data: dict[str, Any],
        entry: dict[str, Any],
        stage_unknown: Callable[[], None],
    ) -> None:
        """Pace, stage an unknown outcome, check, then send one request.

        A request already sent is not rechecked.
        """
        await self._pace()
        await _may_mutate_now(rt, data, entry)
        stage_unknown()
        await _may_mutate_now(rt, data, entry)
        _DELETE_SENT.set(True)
        await self.delete_workspace.delete_memory_store(store_id)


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


class _SavedRule(NamedTuple):
    action: str
    finished: bool
    column: str
    known_deleted: bool
    unknown_delete: bool
    instruction: str | None
    age_instruction: str | None
    may_delete: bool


def _build_state_table() -> dict[tuple[str, str, bool], _SavedRule]:
    """The only declaration of legal persisted entry states and their meaning."""
    table: dict[tuple[str, str, bool], _SavedRule] = {}

    def add(
        classes: tuple[str, ...],
        state: str,
        flags: tuple[bool, ...],
        action: str,
        finished: bool,
        column: str,
        instruction: str | None,
        age_instruction: str | None,
        may_delete: bool,
        unknown_delete: bool = False,
    ) -> None:
        for entry_class in classes:
            for checked in flags:
                table[(entry_class, state, checked)] = _SavedRule(
                    action,
                    finished,
                    column,
                    checked,
                    unknown_delete or (state == "delete_sent_unknown" and not checked),
                    instruction,
                    age_instruction,
                    may_delete,
                )

    targets = ("deletable_row", "deletable_move")
    add(targets, "pending", (False,), "new", False, "not_started", "retry", "fresh", True)
    add(
        targets,
        "delete_sent_unknown",
        (False, True),
        "retry",
        False,
        "delete_sent_unknown",
        "retry",
        "fresh",
        True,
    )
    add(targets, "in_use", (False, True), "retry", False, "in_use", "retry", "fresh", True)
    add(
        targets,
        "verified_gone",
        (False,),
        "finish",
        False,
        "pending_finish",
        "retry",
        "fresh",
        False,
    )
    add(
        targets,
        "verified_gone",
        (True,),
        "finish",
        False,
        "pending_finish",
        "retry",
        "retry",
        False,
    )
    add(targets, "done", (False,), "none", True, "already_gone_resolved", None, None, False)
    add(targets, "done", (True,), "none", True, "deleted_confirmed", None, None, False)
    for state in ("changed", "row_changed"):
        add(targets, state, (False, True), "person", False, "review", "review", "review", False)
    for state in ("changed_after_unknown", "row_changed_after_unknown"):
        add(
            targets,
            state,
            (False,),
            "person",
            False,
            "review",
            "review",
            "review",
            False,
            unknown_delete=True,
        )
    add(
        targets,
        "done_after_unknown",
        (False,),
        "none",
        True,
        "already_gone_resolved",
        None,
        None,
        False,
        unknown_delete=True,
    )

    gone = ("already_gone",)
    add(gone, "pending", (False,), "finish", False, "not_started", "retry", "fresh", False)
    add(gone, "done", (False,), "none", True, "already_gone_resolved", None, None, False)
    for state in ("changed", "row_changed"):
        add(gone, state, (False,), "person", False, "review", "review", "review", False)

    for entry_class in (
        "for_person_metadata",
        "for_person_not_found",
        "for_person_unbound",
        "for_person_move_outside_selection",
        "for_person_duplicate",
        "for_person_error",
    ):
        add((entry_class,), "pending", (False,), "person", True, "review", None, None, False)

    own = ("selfhosted",)
    add(own, "pending", (False,), "new", False, "not_started", "retry", "fresh", True)
    add(
        own,
        "delete_sent_unknown",
        (False,),
        "retry",
        False,
        "delete_sent_unknown",
        "retry",
        "fresh",
        True,
    )
    add(own, "done", (False,), "none", True, "already_gone_resolved", None, None, False)
    add(own, "done", (True,), "none", True, "deleted_confirmed", None, None, False)
    add(own, "changed", (False, True), "person", False, "review", "review", "review", False)
    add(
        own,
        "changed_after_unknown",
        (False,),
        "person",
        False,
        "review",
        "review",
        "review",
        False,
        unknown_delete=True,
    )
    add(
        own,
        "done_after_unknown",
        (False,),
        "none",
        True,
        "already_gone_resolved",
        None,
        None,
        False,
        unknown_delete=True,
    )
    return table


_STATE_TABLE = _build_state_table()
_TARGET_CLASSES = frozenset(
    entry_class
    for (entry_class, _, _), rule in _STATE_TABLE.items()
    if entry_class != "selfhosted" and rule.action != "person"
)
_INVENTORY_CLASSES = frozenset(
    entry_class for entry_class, _, _ in _STATE_TABLE if entry_class != "selfhosted"
)
_KNOWN_ENTRY_STATES = frozenset(state for _, state, _ in _STATE_TABLE)


def _state_rule(entry: dict[str, Any], *, own: bool = False) -> _SavedRule:
    entry_class = "selfhosted" if own else entry["class"]
    checked = entry["checked_own_delete"] if own else entry["checked_provider_delete"]
    try:
        return _STATE_TABLE[(entry_class, entry["state"], checked)]
    except (KeyError, TypeError) as exc:
        raise PurgeRefused(
            "The inventory has an invalid saved entry; " + _OPERATOR_INSTRUCTIONS["new_inventory"]
        ) from exc


def _entry_in_scope(data: dict[str, Any], entry: dict[str, Any]) -> bool:
    selected = data["selected_workspace"]
    workspace = entry["tenant_id"]
    local = workspace in data["local_workspace_ids"]
    return workspace == selected and local if selected is not None else local


def _require_entry_scope(data: dict[str, Any], entry: dict[str, Any]) -> None:
    if not _entry_in_scope(data, entry):
        raise PurgeRefused("An actionable inventory entry is outside the selected workspace.")


def _write_state(
    entry: dict[str, Any],
    observation: str | None,
    *,
    own: bool = False,
    checked_delete: bool | None = None,
) -> None:
    """An errored provider observation never overwrites a known checkpoint."""
    if observation is None:
        return
    previous = _state_rule(entry, own=own)
    if previous.action in ("none", "person"):
        raise ValueError("A finished or review entry cannot change state")
    if (
        entry["state"] == "delete_sent_unknown"
        and not (
            checked_delete
            if checked_delete is not None
            else entry["checked_own_delete"]
            if own
            else entry["checked_provider_delete"]
        )
        and observation in (("changed", "done") if own else ("changed", "row_changed", "done"))
    ):
        observation += "_after_unknown"
    checked_field = "checked_own_delete" if own else "checked_provider_delete"
    candidate = dict(entry, state=observation)
    if checked_delete is not None:
        candidate[checked_field] = checked_delete
    try:
        next_rule = _state_rule(candidate, own=own)
    except PurgeRefused as exc:
        raise ValueError("Invalid memory purge state transition") from exc
    if next_rule.action == "new":
        raise ValueError("Memory purge state cannot move backward")
    entry["state"] = observation
    if checked_delete is not None:
        entry[checked_field] = checked_delete


def _stage_unknown_delete(path: Path, data: dict[str, Any], entry: dict[str, Any]) -> None:
    previous_state = entry["state"]
    _write_state(entry, "delete_sent_unknown")
    try:
        _save(path, data)
    except PurgeRefused:
        entry["state"] = previous_state
        raise


async def inventory(
    rt: CliRuntime, path: Path, *, workspace_id: uuid.UUID | None, all_workspaces: bool
) -> dict[str, Any]:
    selected = _selected(workspace_id, all_workspaces)
    if _file_exists(path):
        raise PurgeRefused(
            "The inventory file already exists; " + _OPERATOR_INSTRUCTIONS["new_path"]
        )
    fingerprint = _key_fingerprint(rt)
    provider = _Provider(rt)
    all_rows = await pointer_rows(rt.sessionmaker, None)
    local_ids = (await workspace_ids(rt.sessionmaker)) | {row["tenant_id"] for row in all_rows}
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
        row["checked_provider_delete"] = False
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
                    if workspace in local_ids and (selected is None or workspace == selected)
                    else "for_person_move_outside_selection"
                ),
                "state": "pending",
                "agent_id": None,
                "account_id": None,
                "platform": None,
                "channel_id": None,
                "checked_provider_delete": False,
            }
        )
    data: dict[str, Any] = {
        "version": 1,
        "created_at": datetime.now(UTC).isoformat(),
        "key_fingerprint": fingerprint,
        "provider_workspace": None,
        "selected_workspace": selected,
        "local_workspace_ids": sorted(local_ids),
        "listed_ids": sorted(listed_ids),
        "appeared_after_inventory_ids": [],
        "entries": [*rows, *sorted(other, key=lambda item: item["store_id"])],
        "selfhosted_entries": await selfhosted_entries(rt.sessionmaker, selected),
        "known_in_use": await known_in_use_counts(rt.sessionmaker),
    }
    _save(path, data, new=True)
    return data


def _counts(data: dict[str, Any]) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str], Counter[str]] = defaultdict(Counter)
    local_ids = set(data["local_workspace_ids"])
    for entry in data["entries"]:
        workspace = entry["tenant_id"] if entry["tenant_id"] in local_ids else "unknown"
        group = groups[(workspace, entry["kind"])]
        if entry["kind"] != "unbound":
            group["rows"] += 1
        group[entry["class"]] += 1
        rule = _state_rule(entry)
        group[rule.column] += 1
        group["deleted_by_command"] += rule.known_deleted
        group["unknown_delete"] += rule.unknown_delete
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
    "not_started",
    "pending_finish",
    "deleted_confirmed",
    "deleted_by_command",
    "unknown_delete",
    "delete_sent_unknown",
    "review",
    "already_gone_resolved",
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
        rule = _state_rule(entry, own=True)
        group[rule.column] += 1
        group["deleted_by_command"] += rule.known_deleted
        group["unknown_delete"] += rule.unknown_delete
    selected = data["selected_workspace"]
    if selected is not None:
        groups[selected]  # Show zero counts for an empty selected workspace.
    return [
        {
            "workspace_id": workspace,
            "stores": counts["stores"],
            "files": counts["files"],
            **{column: counts[column] for column in _PROGRESS_COLUMNS},
        }
        for workspace, counts in sorted(groups.items())
    ]


_PROGRESS_COLUMNS = (
    "not_started",
    "pending_finish",
    "deleted_confirmed",
    "deleted_by_command",
    "unknown_delete",
    "delete_sent_unknown",
    "review",
    "already_gone_resolved",
    "in_use",
)


def print_counts(console: Console, data: dict[str, Any], *, as_json: bool) -> None:
    rows = _counts(data)
    selfhosted = _selfhosted_counts(data)
    known = data["known_in_use"]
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
    console.print(
        "selfhosted_memory  workspace_id  stores  files  " + "  ".join(_PROGRESS_COLUMNS),
        markup=False,
    )
    for row in selfhosted:
        console.print(
            "selfhosted_memory  "
            + "  ".join(
                str(row[column])
                for column in ("workspace_id", "stores", "files", *_PROGRESS_COLUMNS)
            ),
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
        raise _PreconditionRefused(
            "pending",
            f"Memory deletion is blocked by {erasures} erasure jobs and "
            f"{retirements} workspace retirements.",
        )
    if not all(
        memory_creation_locked_off(kind, rt.settings) for kind in ("shared", "channel", "personal")
    ):
        raise _PreconditionRefused(
            "switch", "All three memory switches must be off and locked for this deployment."
        )
    if datetime.now(UTC) - datetime.fromisoformat(data["created_at"]) > MAX_INVENTORY_AGE:
        raise _PreconditionRefused(
            "age", "The inventory is older than 24 hours; " + _OPERATOR_INSTRUCTIONS["fresh"]
        )


async def _may_mutate_now(
    rt: CliRuntime,
    data: dict[str, Any],
    entry: dict[str, Any],
    *,
    checked_delete: bool = False,
    session: AsyncSession | None = None,
) -> None:
    """The last scope and precondition check before one destructive statement.

    A request already sent cannot be rechecked. Only a saved checked provider
    delete may finish its pointer without another precondition check.
    """
    _require_entry_scope(data, entry)
    if not checked_delete:
        await _may_delete_now(rt, data, session=session)


async def _clear_pointer_now(
    rt: CliRuntime, data: dict[str, Any], entry: dict[str, Any], *, checked_delete: bool
) -> bool:
    """Only a saved checked provider delete may clear without preconditions."""
    async with rt.sessionmaker.begin() as session:
        await _may_mutate_now(rt, data, entry, checked_delete=checked_delete, session=session)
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
        _DELETE_SENT.set(True)
    return cleared


async def _delete_own_entry_now(
    rt: CliRuntime, path: Path, data: dict[str, Any], entry: dict[str, Any]
) -> tuple[str, bool]:
    await _may_mutate_now(rt, data, entry)
    previous_state = entry["state"]
    delete_staged = False
    delete_started = False

    def stage_delete() -> None:
        nonlocal delete_staged
        _write_state(entry, "delete_sent_unknown", own=True)
        try:
            _save(path, data)
        except PurgeRefused:
            entry["state"] = previous_state
            raise
        delete_staged = True

    async def before_delete(session: AsyncSession) -> None:
        nonlocal delete_started
        await _may_mutate_now(rt, data, entry, session=session)
        delete_started = True
        _DELETE_SENT.set(True)

    try:
        state = await delete_selfhosted_entry(
            rt.sessionmaker,
            tenant_id=entry["tenant_id"],
            store_id=entry["store_id"],
            file_ids=entry["file_ids"],
            stage_delete=stage_delete,
            before_delete=before_delete,
        )
    except PurgeRefused:
        if delete_staged and not delete_started:
            entry["state"] = previous_state
            _save(path, data)
        raise
    return state, delete_started and state == "done"


async def apply(
    rt: CliRuntime,
    path: Path,
    *,
    workspace_id: uuid.UUID | None,
    all_workspaces: bool,
    on_summary: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    token = _DELETE_SENT.set(False)
    try:
        return await _apply_run(rt, path, workspace_id=workspace_id, all_workspaces=all_workspaces)
    finally:
        try:
            if on_summary is not None:
                with suppress(PurgeRefused):
                    on_summary(_load(path))
        finally:
            _DELETE_SENT.reset(token)


async def _apply_run(
    rt: CliRuntime, path: Path, *, workspace_id: uuid.UUID | None, all_workspaces: bool
) -> dict[str, Any]:
    selected = _selected(workspace_id, all_workspaces)
    data = _load(path)
    _check_file(rt, data, selected)
    targets = [entry for entry in data["entries"] if entry["class"] in _TARGET_CLASSES]
    actions = [(_state_rule(entry), entry) for entry in targets]
    own_entries = data["selfhosted_entries"]
    delete_refusal: _PreconditionRefused | None = None
    provider = _Provider(rt)
    failures = 0
    for action, entry in actions:
        if action.action in ("none", "person"):
            continue
        # This is a separate durable fact: an old verified_gone state, or one
        # inferred from a missing provider store, never earns the exemption.
        checked_delete = entry["checked_provider_delete"]
        if delete_refusal is not None and not checked_delete:
            failures += 1
            continue
        store_id = entry["store_id"]
        current_rows = await pointer_rows(rt.sessionmaker, None)
        current_names = [row for row in current_rows if row["store_id"] == store_id]
        if entry["kind"] != "unbound" and not current_names:
            status, _ = await provider.fetch(store_id)
            if status == "error":
                failures += 1
                continue
            replacement = entry["kind"] != "unbound" and any(
                all(row[key] == entry[key] for key in _ROW_BINDING[:-1]) for row in current_rows
            )
            if replacement:
                _write_state(entry, "row_changed")
            elif status == "found":
                _write_state(entry, "changed")
            else:
                if not checked_delete:
                    try:
                        await _may_mutate_now(rt, data, entry)
                    except _PreconditionRefused as exc:
                        delete_refusal = exc
                        failures += 1
                        continue
                _write_state(entry, "done")
            failures += not _state_rule(entry).finished
            _save(path, data)
            continue
        if entry["class"] == "deletable_move":
            same_binding = not current_names
        else:
            same_binding = len(current_names) == 1 and all(
                current_names[0][key] == entry[key] for key in _ROW_BINDING[:-1]
            )
        if not same_binding:
            _write_state(entry, "row_changed")
            failures += 1
            _save(path, data)
            continue
        status, found = await provider.fetch(store_id)
        if status == "error":
            failures += 1
            continue
        should_finish = False
        if action.action == "finish":
            if status == "found":
                _write_state(entry, "changed")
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
            _write_state(entry, "changed")
            failures += 1
            _save(path, data)
        else:
            if entry["class"] == "deletable_move":
                still_moved = await move_store_id_exists(rt.sessionmaker, store_id)
                if not still_moved:
                    _write_state(entry, "changed")
                    failures += 1
                    _save(path, data)
                    continue
            previous_state = entry["state"]
            staged = False
            try:

                def stage_unknown(item: dict[str, Any] = entry) -> None:
                    nonlocal staged
                    _stage_unknown_delete(path, data, item)
                    staged = True

                await provider.delete(
                    store_id,
                    rt=rt,
                    data=data,
                    entry=entry,
                    stage_unknown=stage_unknown,
                )
            except _PreconditionRefused as exc:
                if staged:
                    entry["state"] = previous_state
                    _save(path, data)
                delete_refusal = exc
                failures += 1
                continue
            except APIError as exc:
                # A sent request has an unknown outcome until a fresh fetch.
                # It never earns the checked-delete exemption.
                if _delete_refused_in_use(exc):
                    _write_state(entry, "in_use")
                    _save(path, data)
                else:
                    _save(path, data)
                failures += 1
                continue
            _write_state(entry, entry["state"], checked_delete=True)
            _save(path, data)
            checked_delete = True
            status, _ = await provider.fetch(store_id)
            if status == "error" or status != "not_found":
                failures += 1
                continue
            _write_state(entry, "verified_gone")
            _save(path, data)
            should_finish = True
        if not should_finish:
            continue
        if entry["class"] == "deletable_move":
            if not checked_delete:
                try:
                    await _may_mutate_now(rt, data, entry)
                except _PreconditionRefused as exc:
                    delete_refusal = exc
                    failures += 1
                    continue
            _write_state(entry, "done")
            _save(path, data)
            continue
        try:
            cleared = await _clear_pointer_now(rt, data, entry, checked_delete=checked_delete)
        except _PreconditionRefused as exc:
            delete_refusal = exc
            failures += 1
            continue
        _write_state(entry, "done" if cleared else "row_changed")
        failures += not cleared
        _save(path, data)
    for entry in own_entries:
        if _state_rule(entry, own=True).action not in ("new", "retry"):
            continue
        if delete_refusal is not None:
            failures += 1
            continue
        try:
            state, checked = await _delete_own_entry_now(rt, path, data, entry)
            _write_state(entry, state, own=True, checked_delete=checked)
        except _PreconditionRefused as exc:
            delete_refusal = exc
            failures += 1
            continue
        failures += not _state_rule(entry, own=True).finished
        _save(path, data)
    rules = [
        *(_state_rule(entry) for entry in data["entries"]),
        *(_state_rule(entry, own=True) for entry in own_entries),
    ]
    incomplete = sum(not rule.finished for rule in rules)
    if failures or incomplete:
        in_use = sum(rule.column == "in_use" for rule in rules)
        review_count = sum(rule.column == "review" for rule in rules)
        age_refusal = delete_refusal is not None and delete_refusal.kind == "age"
        instruction_keys = {
            rule.age_instruction if age_refusal else rule.instruction
            for rule in rules
            if not rule.finished
        }
        instructions = [
            _OPERATOR_INSTRUCTIONS[key]
            for key in ("review", "fresh", "retry")
            if key in instruction_keys
        ]
        raise PurgeRefused(
            f"{incomplete} inventory entries remain incomplete ({in_use} in use) "
            f"and {review_count} need a person. {' '.join(instructions)}"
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
    deleted_fetched = 0
    already_gone_fetched = 0
    for entry in data["entries"]:
        status, _ = await provider.fetch(entry["store_id"])
        still_found += status == "found"
        fetch_errors += status == "error"
        if status == "not_found":
            deleted_fetched += entry["class"] in ("deletable_row", "deletable_move")
            already_gone_fetched += entry["class"] == "already_gone"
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
    selfhosted_incomplete = sum(
        not _state_rule(entry, own=True).finished for entry in data["selfhosted_entries"]
    )
    incomplete = sum(not _state_rule(entry).finished for entry in targets) + selfhosted_incomplete
    result = {
        "inventory_fetched": len(data["entries"]),
        "deleted_fetched": deleted_fetched,
        "already_gone_fetched": already_gone_fetched,
        "inventory_still_found": still_found,
        "inventory_fetch_errors": fetch_errors,
        "listed_ids_remaining": len(listed_ids & (inventory_ids | moved)),
        "appeared_after_inventory": len(appeared_after_inventory),
        "no_owner_evidence": no_owner_evidence,
        "incomplete": incomplete,
        "in_use_stores": sum(_state_rule(entry).column == "in_use" for entry in targets),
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
                if do_apply:
                    await apply(
                        rt,
                        file,
                        workspace_id=workspace_id,
                        all_workspaces=all_workspaces,
                        on_summary=lambda saved: print_counts(console, saved, as_json=as_json),
                    )
                else:
                    selected = _selected(workspace_id, all_workspaces)
                    data = _load(file)
                    _check_file(rt, data, selected)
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
