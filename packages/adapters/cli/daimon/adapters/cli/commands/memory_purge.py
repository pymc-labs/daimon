"""Inventory-led operator deletion of managed agent memory stores.

The inventory is an owner-only checkpoint, not a source of ownership by itself:
apply fetches every candidate again and verifies disappearance before clearing a
binding. No store found only through provider listing is deleted without a move
record. No not-found binding is cleared without positive same-key listing proof.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
import uuid
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any

import typer
from anthropic import APIError, NotFoundError
from anthropic.types.beta import BetaManagedAgentsMemoryStore
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.agent_chat_requester import IDLE_STATUS
from daimon.core.config import load_settings
from daimon.core.errors import DaimonError
from daimon.core.features.deployment import deployment_value
from daimon.core.features.registry import FEATURES
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_TENANT
from daimon.core.session_ports_compat import retrieve_session_record, session_scope
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores.agent_memory_stores import clear_memory_store_if_matches
from daimon.core.stores.memory_purge import (
    busy_conversations,
    memory_table_counts,
    move_store_id_exists,
    move_store_ids,
    pending_work,
    pointer_rows,
)
from daimon.core.workspace_move_copy import Workspace
from pydantic import ValidationError
from rich.console import Console

MAX_INVENTORY_AGE = timedelta(hours=24)
_MIN_REQUEST_INTERVAL = 0.2


class PurgeRefused(DaimonError):
    """An operator precondition or proof failed; no further deletion is safe."""


def classify_row(workspace: str, fetched_workspace: str | None, *, found: bool) -> str:
    if not found:
        return "not_found"
    return "deletable_row" if workspace == fetched_workspace else "for_person_metadata"


def _key_fingerprint(rt: CliRuntime) -> str:
    key = rt.settings.anthropic.api_key
    if key is None:
        raise PurgeRefused("A managed-agents provider key is required.")
    # The provider does not expose a workspace identity through this resource API.
    # The digest binds apply and verify to the exact key and endpoint used by inventory.
    endpoint = str(rt.settings.anthropic.base_url)
    return hashlib.sha256(f"{endpoint}\0{key.get_secret_value()}".encode()).hexdigest()


def _selected(workspace_id: uuid.UUID | None, all_workspaces: bool) -> str | None:
    if (workspace_id is None) == (not all_workspaces):
        raise PurgeRefused("Choose --workspace-id or --all-workspaces, but not both.")
    return str(workspace_id) if workspace_id is not None else None


def _save(path: Path, data: dict[str, Any], *, new: bool = False) -> None:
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


def _load(path: Path) -> dict[str, Any]:
    if path.stat().st_mode & 0o077:
        raise PurgeRefused("The inventory file is accessible by other users.")
    with path.open(encoding="utf-8") as source:
        data: dict[str, Any] = json.load(source)
    if data.get("version") != 1:
        raise PurgeRefused("The inventory file has an unsupported version.")
    return data


class _Provider:
    def __init__(self, rt: CliRuntime) -> None:
        self.workspace = Workspace.of(rt.anthropic)
        self.next_at = 0.0

    async def _pace(self) -> None:
        remaining = self.next_at - time.monotonic()
        if remaining > 0:
            import asyncio

            await asyncio.sleep(remaining)
        self.next_at = time.monotonic() + _MIN_REQUEST_INTERVAL

    async def list(self) -> list[Any]:
        await self._pace()
        return await self.workspace.memory_stores(include_archived=True)

    async def fetch(self, store_id: str) -> tuple[str, Any | None]:
        await self._pace()
        try:
            return "found", await self.workspace.memory_store(store_id)
        except NotFoundError:
            return "not_found", None
        except APIError:
            return "error", None

    async def delete(self, store_id: str) -> None:
        await self._pace()
        await self.workspace.delete_memory_store(store_id)


def _metadata_workspace(store: BetaManagedAgentsMemoryStore) -> str | None:
    value = (store.metadata or {}).get(MA_METADATA_KEY_TENANT)
    return value if isinstance(value, str) else None


async def inventory(
    rt: CliRuntime, path: Path, *, workspace_id: uuid.UUID | None, all_workspaces: bool
) -> dict[str, Any]:
    selected = _selected(workspace_id, all_workspaces)
    if path.exists():
        raise PurgeRefused("The inventory file already exists; choose a new path.")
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
        "key_fingerprint": _key_fingerprint(rt),
        "provider_workspace": None,
        "selected_workspace": selected,
        "listed_ids": sorted(listed_ids),
        "entries": [*rows, *sorted(other, key=lambda item: item["store_id"])],
    }
    _save(path, data, new=True)
    return data


def _counts(data: dict[str, Any]) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str], Counter[str]] = defaultdict(Counter)
    for entry in data["entries"]:
        group = groups[(entry["tenant_id"] or "unknown", entry["kind"])]
        if entry["kind"] != "unbound":
            group["rows"] += 1
        group[entry["class"]] += 1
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
)

_ROW_BINDING = ("kind", "tenant_id", "agent_id", "account_id", "platform", "channel_id", "store_id")


def _binding(row: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(row[key] for key in _ROW_BINDING)


def print_counts(console: Console, data: dict[str, Any], *, as_json: bool) -> None:
    rows = _counts(data)
    if as_json:
        console.print_json(data=rows)
        return
    columns = ("workspace_id", "kind", *_COUNT_COLUMNS)
    console.print("  ".join(columns))
    for row in rows:
        console.print("  ".join(str(row.get(column, 0)) for column in columns))


def _check_file(rt: CliRuntime, data: dict[str, Any], selected: str | None) -> None:
    if data["selected_workspace"] != selected:
        raise PurgeRefused("The workspace selection differs from the inventory file.")
    if data["key_fingerprint"] != _key_fingerprint(rt):
        raise PurgeRefused("The provider key or endpoint differs from the inventory run.")


async def _apply_refusals(rt: CliRuntime) -> None:
    if any(
        (value := deployment_value(rt.settings, FEATURES[key])) is None
        or value.value != "off"
        or not value.locked
        for key in ("memory_shared", "memory_channel", "memory_personal")
    ):
        raise PurgeRefused("All three memory switches must be off and locked for this deployment.")
    erasures, retirements = await pending_work(rt.sessionmaker)
    if erasures or retirements:
        raise PurgeRefused(
            f"Memory deletion is blocked by {erasures} erasure jobs and "
            f"{retirements} workspace retirements."
        )
    conversations = await busy_conversations(rt.sessionmaker)
    blocked = Counter[str]()
    seen: set[tuple[str, str]] = set()
    for conversation in conversations:
        kind = conversation.kind
        sid = conversation.session_id
        if (kind, sid) in seen:
            continue
        seen.add((kind, sid))
        if conversation.local_snapshot_required:
            if conversation.effective_config is None:
                blocked["active_unreadable"] += 1
                continue
            else:
                try:
                    snapshot = SessionSnapshot.model_validate(conversation.effective_config)
                except ValidationError:
                    blocked["active_unreadable"] += 1
                    continue
                if snapshot.memory_store_id or snapshot.personal_memory_store_id:
                    blocked["active_with_store"] += 1
                    continue
        try:
            record = await retrieve_session_record(
                rt.anthropic,
                sid,
                scope=session_scope(
                    tenant_id=conversation.tenant_id,
                    account_id=conversation.account_id,
                    call_site="memory_purge:preflight",
                ),
            )
            if kind == "agent_chat" and record.status in (IDLE_STATUS, "terminated"):
                continue
            resources = record.resources
            has_store = any(
                getattr(resource, "type", None) == "memory_store" for resource in resources
            )
        except NotFoundError:
            if kind == "agent_chat":
                # Its own provider session is gone, so it cannot resume.
                continue
            blocked[f"{kind}_unreadable"] += 1
            continue
        except (APIError, AttributeError, ValueError, TypeError):
            blocked[f"{kind}_unreadable"] += 1
            continue
        if has_store or kind == "agent_chat":
            blocked[f"{kind}_with_store"] += 1
    if blocked:
        raise PurgeRefused(
            "Memory deletion is blocked by conversations: "
            + ", ".join(
                f"{reason}={blocked[reason]}"
                for reason in (
                    "active_with_store",
                    "active_unreadable",
                    "waiting_with_store",
                    "waiting_unreadable",
                    "agent_chat_with_store",
                    "agent_chat_unreadable",
                )
            )
        )


async def apply(
    rt: CliRuntime, path: Path, *, workspace_id: uuid.UUID | None, all_workspaces: bool
) -> dict[str, Any]:
    selected = _selected(workspace_id, all_workspaces)
    data = _load(path)
    _check_file(rt, data, selected)
    if datetime.now(UTC) - datetime.fromisoformat(data["created_at"]) > MAX_INVENTORY_AGE:
        raise PurgeRefused("The inventory is older than 24 hours; make a new inventory.")
    await _apply_refusals(rt)
    provider = _Provider(rt)
    failures = 0
    for entry in data["entries"]:
        if entry["class"] not in ("deletable_row", "deletable_move", "already_gone"):
            continue
        if entry["state"] == "done":
            continue
        store_id = entry["store_id"]
        current_rows = await pointer_rows(rt.sessionmaker, None)
        current_names = [row for row in current_rows if row["store_id"] == store_id]
        if entry["state"] == "verified_gone" and not current_names:
            status, _ = await provider.fetch(store_id)
            replacement = entry["kind"] != "unbound" and any(
                all(row[key] == entry[key] for key in _ROW_BINDING[:-1]) for row in current_rows
            )
            entry["state"] = (
                "error" if status != "not_found" else "row_changed" if replacement else "done"
            )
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
            entry["state"] = "row_changed"
            failures += 1
            _save(path, data)
            continue
        status, found = await provider.fetch(store_id)
        if entry["class"] == "already_gone":
            if status != "not_found":
                entry["state"] = "changed" if status == "found" else "error"
                failures += 1
            else:
                entry["state"] = "verified_gone"
        elif entry["state"] == "verified_gone":
            # A prior run verified deletion and saved the checkpoint. Recheck
            # before touching the database, including after an interruption.
            if status != "not_found":
                entry["state"] = "changed" if status == "found" else "error"
                failures += 1
        elif status == "not_found":
            # A delete may have landed just before an interrupted process or
            # an ambiguous response. This same key fetched it at inventory.
            entry["state"] = "verified_gone"
        elif status != "found" or found is None:
            entry["state"] = "error"
            failures += 1
        elif _metadata_workspace(found) != entry["provider_workspace"] or (
            entry["class"] == "deletable_row" and _metadata_workspace(found) != entry["tenant_id"]
        ):
            entry["state"] = "changed"
            failures += 1
        else:
            if entry["class"] == "deletable_move":
                still_moved = await move_store_id_exists(rt.sessionmaker, store_id)
                if not still_moved:
                    entry["state"] = "changed"
                    failures += 1
                    _save(path, data)
                    continue
            try:
                await provider.delete(store_id)
            except APIError:
                # Ambiguous mutation: fetch again on the next run. Never clear
                # its pointer based on an error, even when the request may have landed.
                entry["state"] = "error"
                failures += 1
                _save(path, data)
                continue
            status, _ = await provider.fetch(store_id)
            if status != "not_found":
                entry["state"] = "error"
                failures += 1
            else:
                entry["state"] = "verified_gone"
        _save(path, data)
        if entry["state"] == "verified_gone":
            if entry["class"] == "deletable_move":
                entry["state"] = "done"
            else:
                async with rt.sessionmaker.begin() as session:
                    cleared = await clear_memory_store_if_matches(
                        session,
                        kind=entry["kind"],
                        tenant_id=uuid.UUID(entry["tenant_id"]),
                        agent_id=uuid.UUID(entry["agent_id"]),
                        memory_store_id=store_id,
                        account_id=uuid.UUID(entry["account_id"]) if entry["account_id"] else None,
                        platform=entry["platform"],
                        channel_id=entry["channel_id"],
                    )
                entry["state"] = "done" if cleared else "row_changed"
                failures += not cleared
            _save(path, data)
    incomplete = sum(
        entry["state"] != "done"
        for entry in data["entries"]
        if entry["class"] in ("deletable_row", "deletable_move", "already_gone")
    )
    if failures or incomplete:
        raise PurgeRefused(
            f"{incomplete} inventory entries remain incomplete and were left for review."
        )
    return data


async def verify(
    rt: CliRuntime, path: Path, *, workspace_id: uuid.UUID | None, all_workspaces: bool
) -> dict[str, int]:
    selected = _selected(workspace_id, all_workspaces)
    data = _load(path)
    _check_file(rt, data, selected)
    provider = _Provider(rt)
    target_classes = ("deletable_row", "deletable_move", "already_gone")
    targets = [entry for entry in data["entries"] if entry["class"] in target_classes]
    still_found = 0
    fetch_errors = 0
    for entry in data["entries"]:
        status, _ = await provider.fetch(entry["store_id"])
        still_found += status == "found"
        fetch_errors += status == "error"
    listed_ids = {store.id for store in await provider.list()}
    moved = await move_store_ids(rt.sessionmaker)
    own_stores, own_memories = await memory_table_counts(rt.sessionmaker)
    erasures, retirements = await pending_work(rt.sessionmaker)
    if selected is not None:
        moved = {
            entry["store_id"] for entry in data["entries"] if entry["class"] == "deletable_move"
        }
    inventory_ids = {entry["store_id"] for entry in data["entries"]}
    rows = await pointer_rows(rt.sessionmaker, None)
    allowed = {
        _binding(entry)
        for entry in data["entries"]
        if entry["kind"] != "unbound" and entry["class"].startswith("for_person")
    }
    unexpected_rows = sum(_binding(row) not in allowed for row in rows)
    incomplete = sum(entry["state"] != "done" for entry in targets)
    result = {
        "inventory_fetched": len(data["entries"]),
        "deleted_fetched": sum(entry["state"] == "done" for entry in targets),
        "inventory_still_found": still_found,
        "inventory_fetch_errors": fetch_errors,
        "listed_ids_remaining": len(listed_ids & (inventory_ids | moved)),
        "incomplete": incomplete,
        "rows_left": len(rows),
        "unexpected_rows": unexpected_rows,
        "selfhosted_stores": own_stores or 0,
        "selfhosted_memories": own_memories or 0,
        "erasure_jobs": erasures or 0,
        "workspace_retirements": retirements or 0,
    }
    if (
        still_found
        or fetch_errors
        or result["listed_ids_remaining"]
        or unexpected_rows
        or own_stores
        or own_memories
        or erasures
        or retirements
        or incomplete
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
                print_counts(console, data, as_json=as_json)

        run_cli(run(), console=console)

    @memory_app.command("purge-verify")
    def verify_command(  # pyright: ignore[reportUnusedFunction]
        file: Annotated[Path, typer.Option(help="Owner-only inventory file")],
        workspace_id: Annotated[uuid.UUID | None, typer.Option(help="Workspace UUID")] = None,
        all_workspaces: Annotated[bool, typer.Option(help="Select every workspace")] = False,
        as_json: Annotated[bool, typer.Option("--json")] = False,
    ) -> None:
        """Read every deleted id and list stores again to prove deletion."""
        console = Console(highlight=False)

        async def run() -> None:
            async with build_runtime(load_settings()) as rt:
                result = await verify(
                    rt, file, workspace_id=workspace_id, all_workspaces=all_workspaces
                )
                if as_json:
                    console.print_json(data=result)
                else:
                    console.print(result)

        run_cli(run(), console=console)
