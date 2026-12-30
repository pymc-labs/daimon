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
            rule.entry_class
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
        if (
            rule.entry_class in _PROVIDER_TARGETS
            and entry["provider_workspace"] != entry["tenant_id"]
        ):
            raise PurgeRefused(
                "The inventory has conflicting store ownership; "
                + _OPERATOR_INSTRUCTIONS["new_inventory"]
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
        status, found = await self.fetch(store_id)
        if status != "found" or found is None:
            raise PurgeRefused("The provider store could not be rechecked; no delete was sent.")
        owner = _metadata_workspace(found)
        await _may_mutate_now(rt, data, entry, fetched_owner=owner, require_fetched_owner=True)
        stage_unknown()
        await _may_mutate_now(rt, data, entry, fetched_owner=owner, require_fetched_owner=True)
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
    entry_class: str
    action: str
    finished: bool
    column: str
    known_deleted: bool
    unknown_delete: bool
    instruction: str | None
    age_instruction: str | None
    may_delete: bool
    may_finish_without_preconditions: bool


_StateKey = tuple[str, str, bool]
_TransitionKey = tuple[_StateKey, str]
_PROVIDER_TARGETS = ("deletable_row", "deletable_move")
_PERSON_CLASSES = (
    "for_person_metadata",
    "for_person_not_found",
    "for_person_unbound",
    "for_person_move_outside_selection",
    "for_person_duplicate",
    "for_person_error",
)
_INITIAL_STATES: dict[str, _StateKey] = {
    **{entry_class: (entry_class, "pending", False) for entry_class in _PROVIDER_TARGETS},
    "already_gone": ("already_gone", "pending", False),
    **{entry_class: (entry_class, "pending", False) for entry_class in _PERSON_CLASSES},
    "selfhosted": ("selfhosted", "pending", False),
}


def _build_transitions() -> dict[_TransitionKey, _StateKey]:
    """One declaration of what each observation does to a saved entry."""
    transitions: dict[_TransitionKey, _StateKey] = {}

    def edge(
        classes: tuple[str, ...],
        source: str,
        flags: tuple[bool, ...],
        event: str,
        target: str,
        checked: bool,
    ) -> None:
        for entry_class in classes:
            for old_checked in flags:
                transitions[((entry_class, source, old_checked), event)] = (
                    entry_class,
                    target,
                    checked,
                )

    targets = _PROVIDER_TARGETS
    for source in ("pending", "in_use", "retry_present"):
        edge(targets, source, (False,), "stage", "delete_sent_unknown", False)
        edge(targets, source, (False,), "gone_finished", "done", False)
        edge(targets, source, (False,), "changed_present", "changed", False)
        edge(targets, source, (False,), "row_changed_unseen", "row_changed", False)
        edge(targets, source, (False,), "row_changed_present", "row_changed", False)
    edge(targets, "delete_sent_unknown", (False,), "accepted", "delete_sent_unknown", True)
    edge(targets, "delete_sent_unknown", (False,), "refused_in_use", "in_use", False)
    edge(targets, "delete_sent_unknown", (False,), "present", "retry_present", False)
    edge(targets, "delete_sent_unknown", (False,), "gone_finished", "done_after_unknown", False)
    edge(targets, "delete_sent_unknown", (False,), "changed_present", "changed", False)
    edge(
        targets,
        "delete_sent_unknown",
        (False,),
        "row_changed_unseen",
        "row_changed_after_unknown",
        False,
    )
    edge(targets, "delete_sent_unknown", (False,), "row_changed_present", "row_changed", False)
    edge(targets, "delete_sent_unknown", (True,), "present", "retry_present", False)
    edge(targets, "delete_sent_unknown", (True,), "gone_verified", "verified_gone", True)
    edge(targets, "delete_sent_unknown", (True,), "gone_finished", "done", True)
    edge(targets, "delete_sent_unknown", (True,), "changed_present", "changed", False)
    edge(targets, "delete_sent_unknown", (True,), "row_changed_unseen", "row_changed", True)
    edge(targets, "delete_sent_unknown", (True,), "row_changed_present", "row_changed", False)
    edge(targets, "verified_gone", (True,), "gone_finished", "done", True)
    edge(targets, "verified_gone", (True,), "changed_present", "changed", False)
    edge(targets, "verified_gone", (True,), "row_changed_unseen", "row_changed", True)
    edge(targets, "verified_gone", (True,), "row_changed_present", "row_changed", False)

    gone = ("already_gone",)
    edge(gone, "pending", (False,), "gone_finished", "done", False)
    edge(gone, "pending", (False,), "changed_present", "changed", False)
    edge(gone, "pending", (False,), "row_changed_unseen", "row_changed", False)
    edge(gone, "pending", (False,), "row_changed_present", "row_changed", False)

    own = ("selfhosted",)
    edge(own, "pending", (False,), "stage", "delete_sent_unknown", False)
    edge(own, "pending", (False,), "gone_finished", "done", False)
    edge(own, "pending", (False,), "changed_present", "changed", False)
    edge(own, "delete_sent_unknown", (False,), "stage", "delete_sent_unknown", False)
    edge(own, "delete_sent_unknown", (False,), "deleted", "done", True)
    edge(own, "delete_sent_unknown", (False,), "gone_finished", "done_after_unknown", False)
    edge(own, "delete_sent_unknown", (False,), "changed_present", "changed", False)
    return transitions


_TRANSITIONS = _build_transitions()


def _reachable_states() -> frozenset[_StateKey]:
    reached = set(_INITIAL_STATES.values())
    frontier = list(reached)
    while frontier:
        current = frontier.pop()
        for (source, _event), target in _TRANSITIONS.items():
            if source == current and target not in reached:
                reached.add(target)
                frontier.append(target)
    assert all(source in reached for source, _event in _TRANSITIONS)
    return frozenset(reached)


_REACHABLE_STATES = _reachable_states()


def _meaning(key: _StateKey) -> _SavedRule:
    """Derive operator meaning from reachable phase and accepted-delete fact."""
    entry_class, phase, checked = key
    if entry_class in _PERSON_CLASSES or phase in (
        "changed",
        "row_changed",
        "row_changed_after_unknown",
    ):
        action, column = "person", "review"
    elif phase in ("done", "done_after_unknown"):
        action, column = "none", "deleted_confirmed" if checked else "already_gone_resolved"
    elif phase == "verified_gone" or entry_class == "already_gone":
        action, column = "finish", "pending_finish" if phase == "verified_gone" else "not_started"
    elif phase == "pending":
        action, column = "new", "not_started"
    else:
        action = "retry"
        column = {
            "delete_sent_unknown": "delete_sent_unknown",
            "in_use": "in_use",
            "retry_present": "retry_present",
        }[phase]
    finished = action == "none"
    unknown = not checked and phase in (
        "delete_sent_unknown",
        "row_changed_after_unknown",
    )
    instruction = None if finished else "review" if action == "person" else "retry"
    age_instruction = (
        None if finished else "review" if action == "person" else ("retry" if checked else "fresh")
    )
    return _SavedRule(
        entry_class,
        action,
        finished,
        column,
        checked,
        unknown,
        instruction,
        age_instruction,
        action in ("new", "retry"),
        checked,
    )


_STATE_TABLE = {key: _meaning(key) for key in _REACHABLE_STATES}
_TARGET_CLASSES = frozenset((*_PROVIDER_TARGETS, "already_gone"))
_INVENTORY_CLASSES = frozenset(_INITIAL_STATES) - {"selfhosted"}
_KNOWN_ENTRY_STATES = frozenset(state for _, state, _ in _STATE_TABLE)


def _entry_key(entry: dict[str, Any], *, own: bool = False) -> _StateKey:
    """The only reader of persisted phase, class and checked-delete fields."""
    return (
        "selfhosted" if own else entry["class"],
        entry["state"],
        entry["checked_own_delete"] if own else entry["checked_provider_delete"],
    )


def _state_rule(entry: dict[str, Any], *, own: bool = False) -> _SavedRule:
    try:
        return _STATE_TABLE[_entry_key(entry, own=own)]
    except (KeyError, TypeError) as exc:
        raise PurgeRefused(
            "The inventory has an invalid saved entry; " + _OPERATOR_INSTRUCTIONS["new_inventory"]
        ) from exc


def _transition(entry: dict[str, Any], event: str, *, own: bool = False) -> None:
    """Advance only by a declared observation; fetch errors leave the entry untouched."""
    source = _entry_key(entry, own=own)
    try:
        _state_rule(entry, own=own)
        target = _TRANSITIONS[(source, event)]
    except (KeyError, PurgeRefused) as exc:
        raise ValueError("Invalid memory purge transition") from exc
    entry["state"] = target[1]
    entry["checked_own_delete" if own else "checked_provider_delete"] = target[2]


def _restore_entry(entry: dict[str, Any], key: _StateKey, *, own: bool = False) -> None:
    """Restore an unsent request after a failed staging save or precondition."""
    entry["state"] = key[1]
    entry["checked_own_delete" if own else "checked_provider_delete"] = key[2]


def _entry_in_scope(data: dict[str, Any], entry: dict[str, Any]) -> bool:
    selected = data["selected_workspace"]
    workspace = entry["tenant_id"]
    local = workspace in data["local_workspace_ids"]
    return workspace == selected and local if selected is not None else local


def _require_entry_scope(data: dict[str, Any], entry: dict[str, Any]) -> None:
    if not _entry_in_scope(data, entry):
        raise PurgeRefused("An actionable inventory entry is outside the selected workspace.")


def _review_in_scope(data: dict[str, Any], entry: dict[str, Any], rule: _SavedRule) -> bool:
    if rule.entry_class == "for_person_move_outside_selection":
        return False
    if entry["tenant_id"] is None:
        return data["selected_workspace"] is None
    return _entry_in_scope(data, entry)


def _stage_unknown_delete(path: Path, data: dict[str, Any], entry: dict[str, Any]) -> None:
    previous = _entry_key(entry)
    _transition(entry, "stage")
    try:
        _save(path, data)
    except PurgeRefused:
        _restore_entry(entry, previous)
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
        rule = _state_rule(entry)
        group[rule.entry_class] += 1
        group[rule.column] += 1
        group["out_of_scope_review"] += rule.action == "person" and not _review_in_scope(
            data, entry, rule
        )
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
    "out_of_scope_review",
    "already_gone_resolved",
    "in_use",
    "retry_present",
)


_ROW_BINDING = ("kind", "tenant_id", "agent_id", "account_id", "platform", "channel_id", "store_id")


def _binding(row: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(row[key] for key in _ROW_BINDING)


def _selfhosted_counts(data: dict[str, Any]) -> list[dict[str, Any]]:
    groups: dict[str, Counter[str]] = defaultdict(Counter)
    for entry in data["selfhosted_entries"]:
        workspace = (
            entry["tenant_id"] if entry["tenant_id"] in data["local_workspace_ids"] else "unknown"
        )
        group = groups[workspace]
        group["stores"] += 1
        group["files"] += len(entry["file_ids"])
        rule = _state_rule(entry, own=True)
        group[rule.column] += 1
        group["out_of_scope_review"] += rule.action == "person" and not _review_in_scope(
            data, entry, rule
        )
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
    "out_of_scope_review",
    "already_gone_resolved",
    "in_use",
    "retry_present",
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
    fetched_owner: str | None = None,
    require_fetched_owner: bool = False,
    own: bool = False,
) -> None:
    """The last scope and precondition check before one destructive statement.

    A request already sent cannot be rechecked. Only a saved checked provider
    delete may finish its pointer without another precondition check.
    """
    _require_entry_scope(data, entry)
    rule = _state_rule(entry, own=own)
    if rule.entry_class in _PROVIDER_TARGETS and (
        entry["provider_workspace"] != entry["tenant_id"]
        or (require_fetched_owner and fetched_owner != entry["tenant_id"])
    ):
        raise PurgeRefused("The provider store owner differs from the selected workspace.")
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
    await _may_mutate_now(rt, data, entry, own=True)
    previous = _entry_key(entry, own=True)
    delete_staged = False
    delete_started = False

    def stage_delete() -> None:
        nonlocal delete_staged
        _transition(entry, "stage", own=True)
        try:
            _save(path, data)
        except PurgeRefused:
            _restore_entry(entry, previous, own=True)
            raise
        delete_staged = True

    async def before_delete(session: AsyncSession) -> None:
        nonlocal delete_started
        await _may_mutate_now(rt, data, entry, session=session, own=True)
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
            _restore_entry(entry, previous, own=True)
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


async def _remaining_in_scope(rt: CliRuntime, data: dict[str, Any], provider: _Provider) -> int:
    """Final live check: a completed file cannot hide a new in-scope store."""
    selected = data["selected_workspace"]
    rows = await pointer_rows(rt.sessionmaker, selected)
    own_stores, _ = await memory_table_counts(rt.sessionmaker, selected)
    moved = await move_store_ids(rt.sessionmaker)
    listed = await provider.list()
    local = set(data["local_workspace_ids"])
    visible = sum(
        _metadata_workspace(store) == selected
        if selected is not None
        else _metadata_workspace(store) in local
        or store.id in moved
        or _metadata_workspace(store) is None
        for store in listed
    )
    return len(rows) + (own_stores or 0) + visible


async def _apply_run(
    rt: CliRuntime, path: Path, *, workspace_id: uuid.UUID | None, all_workspaces: bool
) -> dict[str, Any]:
    selected = _selected(workspace_id, all_workspaces)
    data = _load(path)
    _check_file(rt, data, selected)
    provider = _Provider(rt)
    delete_refusal: _PreconditionRefused | None = None
    failed_observations = 0
    for entry in data["entries"]:
        rule = _state_rule(entry)
        if rule.entry_class not in _TARGET_CLASSES or rule.action in ("none", "person"):
            continue
        if delete_refusal is not None and not rule.may_finish_without_preconditions:
            continue
        store_id = entry["store_id"]
        current_rows = await pointer_rows(rt.sessionmaker, None)
        current_names = [row for row in current_rows if row["store_id"] == store_id]
        if entry["kind"] != "unbound" and not current_names:
            status, _ = await provider.fetch(store_id)
            if status == "error":
                failed_observations += 1
                continue
            replacement = any(
                all(row[key] == entry[key] for key in _ROW_BINDING[:-1]) for row in current_rows
            )
            if replacement:
                _transition(
                    entry, "row_changed_present" if status == "found" else "row_changed_unseen"
                )
            elif status == "found":
                _transition(entry, "changed_present")
            else:
                try:
                    await _may_mutate_now(
                        rt,
                        data,
                        entry,
                        checked_delete=_state_rule(entry).may_finish_without_preconditions,
                    )
                except _PreconditionRefused as exc:
                    delete_refusal = exc
                    continue
                _transition(entry, "gone_finished")
            _save(path, data)
            continue
        same_binding = (
            not current_names
            if rule.entry_class == "deletable_move"
            else len(current_names) == 1
            and all(current_names[0][key] == entry[key] for key in _ROW_BINDING[:-1])
        )
        if not same_binding:
            _transition(entry, "row_changed_unseen")
            _save(path, data)
            continue
        status, found = await provider.fetch(store_id)
        if status == "error":
            failed_observations += 1
            continue
        should_finish = False
        if rule.action == "finish":
            if status == "found":
                _transition(entry, "changed_present")
                _save(path, data)
            else:
                should_finish = True
        elif status == "not_found":
            should_finish = True
        elif status != "found" or found is None:
            failed_observations += 1
        elif _metadata_workspace(found) != entry["provider_workspace"] or (
            rule.entry_class in _PROVIDER_TARGETS
            and _metadata_workspace(found) != entry["tenant_id"]
        ):
            _transition(entry, "changed_present")
            _save(path, data)
        else:
            if rule.entry_class == "deletable_move" and not await move_store_id_exists(
                rt.sessionmaker, store_id
            ):
                _transition(entry, "changed_present")
                _save(path, data)
                continue
            if rule.column == "delete_sent_unknown":
                # Seeing the store alive contradicts the earlier accepted-delete
                # or unclear-outcome fact. Save that observation before a new try.
                _transition(entry, "present")
                _save(path, data)
            if delete_refusal is not None:
                continue
            previous = _entry_key(entry)
            staged = False

            def stage_unknown(item: dict[str, Any] = entry) -> None:
                nonlocal staged
                _stage_unknown_delete(path, data, item)
                staged = True

            try:
                await provider.delete(
                    store_id, rt=rt, data=data, entry=entry, stage_unknown=stage_unknown
                )
            except _PreconditionRefused as exc:
                if staged:
                    _restore_entry(entry, previous)
                    _save(path, data)
                delete_refusal = exc
                continue
            except APIError as exc:
                if _delete_refused_in_use(exc):
                    _transition(entry, "refused_in_use")
                    _save(path, data)
                # Otherwise the sent request remains saved with unknown outcome.
                continue
            _transition(entry, "accepted")
            _save(path, data)
            status, _ = await provider.fetch(store_id)
            if status == "error":
                failed_observations += 1
                continue
            if status == "found":
                _transition(entry, "present")
                _save(path, data)
                failed_observations += 1
                continue
            _transition(entry, "gone_verified")
            _save(path, data)
            should_finish = True
        if not should_finish:
            continue
        exempt = _state_rule(entry).may_finish_without_preconditions
        if rule.entry_class == "deletable_move":
            try:
                await _may_mutate_now(rt, data, entry, checked_delete=exempt)
            except _PreconditionRefused as exc:
                delete_refusal = exc
                continue
            _transition(entry, "gone_finished")
            _save(path, data)
            continue
        try:
            cleared = await _clear_pointer_now(rt, data, entry, checked_delete=exempt)
        except _PreconditionRefused as exc:
            delete_refusal = exc
            continue
        _transition(entry, "gone_finished" if cleared else "row_changed_unseen")
        _save(path, data)
    for entry in data["selfhosted_entries"]:
        rule = _state_rule(entry, own=True)
        if rule.action not in ("new", "retry") or delete_refusal is not None:
            continue
        try:
            state, checked = await _delete_own_entry_now(rt, path, data, entry)
            event = (
                "deleted" if checked else "gone_finished" if state == "done" else "changed_present"
            )
            _transition(entry, event, own=True)
        except _PreconditionRefused as exc:
            delete_refusal = exc
            continue
        _save(path, data)
    all_entries = [
        *((entry, _state_rule(entry)) for entry in data["entries"]),
        *((entry, _state_rule(entry, own=True)) for entry in data["selfhosted_entries"]),
    ]
    relevant = [
        rule
        for entry, rule in all_entries
        if rule.action != "person" or _review_in_scope(data, entry, rule)
    ]
    incomplete = sum(not rule.finished for rule in relevant)
    review_count = sum(rule.action == "person" for rule in relevant)
    outside_review = sum(
        rule.action == "person" and not _review_in_scope(data, entry, rule)
        for entry, rule in all_entries
    )
    remaining = (
        await _remaining_in_scope(rt, data, provider)
        if not incomplete and not failed_observations
        else 0
    )
    if incomplete or failed_observations or delete_refusal is not None or remaining:
        in_use = sum(rule.column == "in_use" for rule in relevant)
        age_refusal = delete_refusal is not None and delete_refusal.kind == "age"
        instruction_keys = {
            rule.age_instruction if age_refusal else rule.instruction
            for rule in relevant
            if not rule.finished
        }
        if review_count or remaining:
            instruction_keys.add("review")
        instructions = [
            _OPERATOR_INSTRUCTIONS[key]
            for key in ("review", "fresh", "retry")
            if key in instruction_keys
        ]
        raise PurgeRefused(
            f"{incomplete} inventory entries remain incomplete ({in_use} in use) "
            f"and {review_count + remaining} need a person. {outside_review} out of scope. "
            f"{' '.join(instructions)}"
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
    targets = [
        entry for entry in data["entries"] if _state_rule(entry).entry_class in _TARGET_CLASSES
    ]
    still_found = 0
    fetch_errors = 0
    deleted_fetched = 0
    already_gone_fetched = 0
    for entry in data["entries"]:
        rule = _state_rule(entry)
        status, _ = await provider.fetch(entry["store_id"])
        still_found += status == "found"
        fetch_errors += status == "error"
        if status == "not_found":
            deleted_fetched += rule.entry_class in _PROVIDER_TARGETS
            already_gone_fetched += rule.entry_class == "already_gone"
    listed = await provider.list()
    listed_ids = {store.id for store in listed}
    all_moved = await move_store_ids(rt.sessionmaker)
    local_workspaces = await workspace_ids(rt.sessionmaker)
    own_stores, own_memories = await memory_table_counts(rt.sessionmaker, selected)
    erasures, retirements = await pending_work(rt.sessionmaker)
    moved = (
        all_moved
        if selected is None
        else {
            entry["store_id"]
            for entry in data["entries"]
            if _state_rule(entry).entry_class == "deletable_move"
        }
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
        _binding(entry): _state_rule(entry).entry_class
        for entry in data["entries"]
        if entry["kind"] != "unbound"
        and _state_rule(entry).action == "person"
        and _state_rule(entry).entry_class in _PERSON_CLASSES
    }
    remaining_by_class = Counter(deliberately_kept.get(_binding(row), "unexpected") for row in rows)
    unexpected_rows = remaining_by_class["unexpected"]
    selfhosted_incomplete = sum(
        not _state_rule(entry, own=True).finished
        and _review_in_scope(data, entry, _state_rule(entry, own=True))
        for entry in data["selfhosted_entries"]
    )
    incomplete = (
        sum(
            not _state_rule(entry).finished and _review_in_scope(data, entry, _state_rule(entry))
            for entry in targets
        )
        + selfhosted_incomplete
    )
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
