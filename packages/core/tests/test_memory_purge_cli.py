"""Operator memory deletion requires fetched ownership and durable proof."""

from __future__ import annotations

import ast
import copy
import inspect
import json
import os
import re
import stat
import tempfile
import time
import uuid
from collections.abc import Coroutine
from datetime import UTC, datetime
from decimal import Decimal
from itertools import product
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
import typer
from daimon.adapters.cli.commands.memory_purge import (
    _DELETE_SENT,
    PurgeRefused,
    _load,
    _save,
    apply,
    classify_row,
    inventory,
    print_counts,
    verify,
)
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core._models import (
    AgentChannelMemoryStore,
    AgentMemoryStore,
    AgentPersonalMemoryStore,
    ErasureWork,
    SelfHostedMemory,
    SelfHostedMemoryStore,
    SessionSettleState,
    TenantRetirement,
    ThreadSession,
    Workflow,
    WorkflowAttempt,
    WorkflowLane,
    WorkflowRun,
    WorkflowStep,
    WorkspaceMoveMap,
)
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.stores.selfhosted_memory import content_sha256
from daimon.core.stores.tenants import set_provision_status
from daimon.testing.factories import make_tenant
from mux.testing.drivers.anthropic.ma import (
    FakeMemoryStoreState,
    FakeProviderInterrupted,
    build_fake_anthropic,
    build_no_retry_anthropic,
    make_fake_memory_store_handler,
)
from pydantic import SecretStr
from rich.console import Console
from sqlalchemy import delete, event, insert, select
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker


def test_row_classification_requires_fetched_workspace() -> None:
    assert classify_row("workspace-a", "workspace-a", found=True) == "deletable_row"
    assert classify_row("workspace-a", "workspace-b", found=True) == "for_person_metadata"
    assert classify_row("workspace-a", None, found=True) == "for_person_metadata"


def test_inventory_filesystem_calls_stay_inside_file_helpers() -> None:
    import daimon.adapters.cli.commands.memory_purge as purge

    helper_names = {"_file_exists", "_read_inventory", "_write_inventory"}
    disk_methods = {
        "exists",
        "stat",
        "open",
        "mkdir",
        "chmod",
        "unlink",
        "replace",
        "read_text",
        "write_text",
        "read_bytes",
        "write_bytes",
        "rmdir",
        "touch",
        "rename",
        "lstat",
        "is_file",
        "is_dir",
    }
    tree = ast.parse(inspect.getsource(purge))
    offenders: list[str] = []
    for node in ast.walk(tree):
        if (
            not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            or node.name in helper_names
        ):
            continue
        for call in (part for part in ast.walk(node) if isinstance(part, ast.Call)):
            func = call.func
            if isinstance(func, ast.Name) and func.id == "open":
                offenders.append(f"{node.name}:{call.lineno}")
            if not isinstance(func, ast.Attribute):
                continue
            if func.attr in disk_methods or (
                isinstance(func.value, ast.Name) and func.value.id in {"os", "tempfile"}
            ):
                offenders.append(f"{node.name}:{call.lineno}")
    assert offenders == []


def test_every_read_inventory_field_has_a_validator() -> None:
    import daimon.adapters.cli.commands.memory_purge as purge

    tree = ast.parse(inspect.getsource(purge))
    for level, variable in (("data", "data"), ("entry", "entry")):
        read: set[str] = set()
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Subscript)
                and isinstance(node.value, ast.Name)
                and node.value.id == variable
                and isinstance(node.slice, ast.Constant)
                and isinstance(node.slice.value, str)
            ):
                read.add(node.slice.value)
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == variable
                and node.func.attr == "get"
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and isinstance(node.args[0].value, str)
            ):
                read.add(node.args[0].value)
        validated = set(purge._INVENTORY_FIELDS[level])
        if level == "entry":
            validated |= set(purge._INVENTORY_FIELDS["selfhosted_entry"])
        assert read <= validated, sorted(read - validated)


def test_saved_states_and_delete_doors_have_one_definition() -> None:
    import daimon.adapters.cli.commands.memory_purge as purge

    tree = ast.parse(inspect.getsource(purge))
    functions = {
        node.name: node
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    assert "_entry_progress" not in functions and "_apply_action" not in functions
    apply_node = functions["_apply_run"]
    assert not any(
        isinstance(node, ast.ExceptHandler)
        and isinstance(node.type, ast.Name)
        and node.type.id == "PurgeRefused"
        for node in ast.walk(apply_node)
    )
    for function_name in ("delete", "_clear_pointer_now", "_delete_own_entry_now"):
        node = functions[function_name]
        assert any(
            isinstance(call, ast.Call)
            and isinstance(call.func, ast.Name)
            and call.func.id == "_may_mutate_now"
            for call in ast.walk(node)
        ), function_name
    assert all(
        rule.column and rule.action in {"new", "retry", "finish", "none", "person"}
        for rule in purge._STATE_TABLE.values()
    )
    assert set(purge._STATE_TABLE) == purge._REACHABLE_STATES
    assert ("selfhosted", "changed", True) not in purge._STATE_TABLE
    assert ("deletable_row", "delete_sent_unknown", True) in purge._STATE_TABLE


def test_saved_entry_fields_are_read_only_by_the_transition_owner() -> None:
    import daimon.adapters.cli.commands.memory_purge as purge

    protected = {"state", "class", "checked_provider_delete", "checked_own_delete"}
    owners = {"_entry_key", "_transition", "_restore_entry"}

    def illegal_reads(source: str) -> list[tuple[str, str]]:
        tree = ast.parse(source)
        found: list[tuple[str, str]] = []
        for function in (
            node
            for node in ast.walk(tree)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        ):
            if function.name in owners:
                continue
            for node in ast.walk(function):
                if (
                    isinstance(node, ast.Subscript)
                    and isinstance(node.ctx, ast.Load)
                    and isinstance(node.value, ast.Name)
                    and node.value.id == "entry"
                    and isinstance(node.slice, ast.Constant)
                    and node.slice.value in protected
                ):
                    found.append((function.name, node.slice.value))
        return found

    assert illegal_reads(inspect.getsource(purge)) == []
    assert illegal_reads('def bypass(entry):\n    return entry["checked_provider_delete"]\n') == [
        ("bypass", "checked_provider_delete")
    ]


def test_every_printed_instruction_has_a_follow_through_test() -> None:
    import daimon.adapters.cli.commands.memory_purge as purge

    follow_through = {
        "scope": "test_inventory_and_apply_one_workspace",
        "resume": "test_checkpoint_save_error_after_provider_delete_reports_the_lost_mark",
        "new_inventory": "test_unloadable_file_instruction_leads_to_for_person_list",
        "retry": "test_generated_operator_outcomes_match_provider_truth",
        "review": "test_changed_store_metadata_is_skipped",
        "new_path": "test_inventory_and_apply_one_workspace",
        "fresh": "test_each_delete_rechecks_preconditions_between_entries",
    }
    assert set(follow_through) == set(purge._OPERATOR_INSTRUCTIONS)
    assert all(callable(globals()[name]) for name in follow_through.values())
    tree = ast.parse(inspect.getsource(purge))
    instruction_text = set(purge._OPERATOR_INSTRUCTIONS.values())
    directives = {
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and re.search(
            r"Choose --|Fix file storage|make a new inventory|Resolve the reported|"
            r"Review the entries|choose a new path|start a fresh inventory",
            node.value,
        )
    }
    assert directives == instruction_text
    imperative = re.compile(
        r"(?i)(?:^|[.!?;]\s+)(?:choose|fix|make|resolve|review|start|run|"
        r"restore|use|check|confirm|inspect|contact|try|select)\b"
    )
    for call in (node for node in ast.walk(tree) if isinstance(node, ast.Call)):
        if not isinstance(call.func, ast.Name) or call.func.id != "PurgeRefused":
            continue
        for argument in call.args:
            for literal in ast.walk(argument):
                if isinstance(literal, ast.Constant) and isinstance(literal.value, str):
                    assert not imperative.search(literal.value), (
                        call.lineno,
                        literal.value,
                    )


def test_every_inventory_field_rejects_bad_shapes(tmp_path: Path) -> None:
    from daimon.adapters.cli.commands.memory_purge import _INVENTORY_FIELDS, _check_file

    workspace = str(uuid.uuid4())
    agent = str(uuid.uuid4())
    base_entry = {
        "kind": "agent",
        "tenant_id": workspace,
        "agent_id": agent,
        "account_id": None,
        "platform": None,
        "channel_id": None,
        "store_id": "memstore-planted-agent",
        "provider_workspace": workspace,
        "fetch": "found",
        "class": "deletable_row",
        "state": "pending",
        "checked_provider_delete": False,
    }
    personal = dict(
        base_entry,
        kind="personal",
        store_id="memstore-planted-personal",
        account_id=str(uuid.uuid4()),
    )
    room = dict(
        base_entry,
        kind="room",
        store_id="memstore-planted-room",
        platform="discord",
        channel_id="channel",
    )
    valid: dict[str, Any] = {
        "version": 1,
        "created_at": datetime.now(UTC).isoformat(),
        "key_fingerprint": "fingerprint",
        "provider_workspace": None,
        "selected_workspace": workspace,
        "local_workspace_ids": [workspace],
        "listed_ids": [base_entry["store_id"]],
        "appeared_after_inventory_ids": [],
        "entries": [base_entry, personal, room],
        "selfhosted_entries": [
            {
                "tenant_id": workspace,
                "store_id": str(uuid.uuid4()),
                "file_ids": [str(uuid.uuid4())],
                "state": "pending",
                "checked_own_delete": False,
            }
        ],
        "known_in_use": {"active_threads": 0},
    }
    path = tmp_path / "PLANTED-PRIVATE-PATH.json"
    path.write_text(json.dumps(valid))
    path.chmod(0o600)
    assert _load(path) == valid
    cases = 0
    for level, rules in _INVENTORY_FIELDS.items():
        for key in rules:
            entry_index = (
                1 if key == "account_id" else 2 if key in ("platform", "channel_id") else 0
            )
            for mutation in ("drop", "null", "wrong_type", "wrong_element"):
                candidate = copy.deepcopy(valid)
                target = (
                    candidate
                    if level == "data"
                    else candidate["entries"][entry_index]
                    if level == "entry"
                    else candidate["selfhosted_entries"][0]
                )
                current = target[key]
                if mutation == "drop":
                    del target[key]
                elif mutation == "null":
                    if current is None:
                        continue  # Null is the valid value for this nullable field.
                    target[key] = None
                elif mutation == "wrong_type":
                    target[key] = [] if not isinstance(current, list) else "wrong"
                else:
                    if isinstance(current, list):
                        target[key] = [
                            "not-a-uuid" if key in ("file_ids", "local_workspace_ids") else None
                        ]
                    elif isinstance(current, dict):
                        target[key] = {"active_threads": "wrong"}
                    else:
                        continue
                path.write_text(json.dumps(candidate))
                try:
                    loaded = _load(path)
                    if level == "data" and key == "selected_workspace" and mutation == "null":
                        _check_file(cast(CliRuntime, object()), loaded, workspace)
                except PurgeRefused as refusal:
                    assert "PLANTED" not in str(refusal)
                    assert str(path) not in str(refusal)
                    cases += 1
                else:
                    pytest.fail(f"accepted invalid inventory field: {level}.{key} {mutation}")
    assert cases >= 70
    outside = str(uuid.uuid4())
    semantic_cases: list[dict[str, Any]] = []
    bound = copy.deepcopy(valid)
    bound["entries"][0]["tenant_id"] = outside
    bound["entries"][0]["provider_workspace"] = outside
    semantic_cases.append(bound)
    move = copy.deepcopy(valid)
    move["entries"] = [
        dict(
            base_entry,
            kind="unbound",
            tenant_id=outside,
            provider_workspace=outside,
            agent_id=None,
            store_id="memstore-planted-move",
            **{"class": "deletable_move"},
        )
    ]
    semantic_cases.append(move)
    for entry_class in ("deletable_row", "deletable_move"):
        for field in ("tenant_id", "provider_workspace"):
            conflicting = copy.deepcopy(valid)
            target = conflicting["entries"][0]
            target["class"] = entry_class
            if entry_class == "deletable_move":
                target["kind"] = "unbound"
                target["agent_id"] = None
            target[field] = outside
            semantic_cases.append(conflicting)
    own = copy.deepcopy(valid)
    own["selfhosted_entries"][0]["tenant_id"] = outside
    semantic_cases.append(own)
    missing_local = copy.deepcopy(valid)
    missing_local["selected_workspace"] = None
    missing_local["local_workspace_ids"] = [outside]
    semantic_cases.append(missing_local)
    selected_missing = copy.deepcopy(valid)
    selected_missing["local_workspace_ids"] = [outside]
    semantic_cases.append(selected_missing)
    for candidate in semantic_cases:
        path.write_text(json.dumps(candidate))
        with pytest.raises(
            PurgeRefused, match="outside the selected workspace|conflicting store ownership"
        ):
            _load(path)
    illegal = copy.deepcopy(valid)
    illegal["entries"][0]["checked_provider_delete"] = True
    path.write_text(json.dumps(illegal))
    with pytest.raises(PurgeRefused, match="invalid saved entry"):
        _load(path)


def test_every_apply_state_declares_if_it_may_delete_at_the_provider() -> None:
    from daimon.adapters.cli.commands.memory_purge import _STATE_TABLE

    assert len(_STATE_TABLE) >= 30
    assert all(
        rule.may_delete == (rule.action in ("new", "retry")) for rule in _STATE_TABLE.values()
    )
    assert all(
        rule.column and (rule.finished or rule.instruction) for rule in _STATE_TABLE.values()
    )


def test_nonlocal_own_review_is_grouped_as_unknown() -> None:
    from daimon.adapters.cli.commands.memory_purge import _PROGRESS_COLUMNS

    local, nonlocal_id = str(uuid.uuid4()), str(uuid.uuid4())
    data: dict[str, Any] = {
        "selected_workspace": None,
        "local_workspace_ids": [local],
        "entries": [],
        "selfhosted_entries": [
            {
                "tenant_id": nonlocal_id,
                "store_id": str(uuid.uuid4()),
                "file_ids": [],
                "state": "changed",
                "checked_own_delete": False,
            }
        ],
        "known_in_use": {},
    }
    console = Console(record=True)
    print_counts(console, data, as_json=True)
    output = console.export_text()
    assert nonlocal_id not in output
    assert json.loads(output)["selfhosted"] == [
        {
            "workspace_id": "unknown",
            "stores": 1,
            "files": 0,
            **{key: int(key in ("review", "out_of_scope_review")) for key in _PROGRESS_COLUMNS},
        }
    ]


async def test_valid_shaped_out_of_scope_inventory_refuses_before_mutation(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    rt, provider_state, tenant, _, ids = await _plant(db_session, db_session_factory)
    own = SelfHostedMemoryStore(tenant_id=tenant, agent_id=uuid.uuid4(), scope="shared")
    db_session.add(own)
    await db_session.commit()
    path = tmp_path / "scope.json"
    base = await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    outside = str(uuid.uuid4())
    for kind in (
        "bound",
        "move",
        "bound_workspace",
        "bound_owner",
        "move_workspace",
        "move_owner",
        "own",
        "local_list",
        "selected_list",
    ):
        candidate = copy.deepcopy(base)
        if kind == "bound":
            target = next(item for item in candidate["entries"] if item["store_id"] == ids["agent"])
            target["tenant_id"] = target["provider_workspace"] = outside
        elif kind == "move":
            target = next(item for item in candidate["entries"] if item["store_id"] == ids["moved"])
            target["tenant_id"] = target["provider_workspace"] = outside
        elif kind in ("bound_workspace", "bound_owner", "move_workspace", "move_owner"):
            target_id = ids["moved"] if kind.startswith("move") else ids["agent"]
            target = next(item for item in candidate["entries"] if item["store_id"] == target_id)
            target["tenant_id" if kind.endswith("workspace") else "provider_workspace"] = outside
        elif kind == "own":
            candidate["selfhosted_entries"][0]["tenant_id"] = outside
        elif kind == "local_list":
            candidate["selected_workspace"] = None
            candidate["local_workspace_ids"] = []
        else:
            candidate["local_workspace_ids"] = []
        _save(path, candidate)
        before_calls = list(provider_state.delete_calls)
        with pytest.raises(
            PurgeRefused, match="outside the selected workspace|conflicting store ownership"
        ):
            await apply(
                rt,
                path,
                workspace_id=None if kind == "local_list" else tenant,
                all_workspaces=kind == "local_list",
            )
        assert provider_state.delete_calls == before_calls
        assert ids["agent"] in provider_state.stores
        async with rt.sessionmaker() as session:
            assert await session.get(SelfHostedMemoryStore, own.id) is not None


def test_missing_inventory_file_is_an_operator_refusal(tmp_path: Path) -> None:
    with pytest.raises(PurgeRefused, match="inventory file was not found"):
        _load(tmp_path / "missing.json")
    unsupported = tmp_path / "unsupported.json"
    unsupported.write_text('{"version":2}')
    unsupported.chmod(0o600)
    with pytest.raises(PurgeRefused, match="unsupported version"):
        _load(unsupported)


def test_checkpoint_save_distinguishes_failures_before_and_after_replace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "PLANTED-PATH.json"
    _save(path, {"marker": "old"}, new=True)
    old_bytes = path.read_bytes()
    original_replace = os.replace
    original_open = os.open

    with monkeypatch.context() as patch:

        def fail_replace(_source: str, _target: str) -> None:
            raise OSError("PLANTED-PATH")

        patch.setattr(os, "replace", fail_replace)
        with pytest.raises(PurgeRefused, match="previous file is intact") as before:
            _save(path, {"marker": "new"})
        assert "PLANTED-PATH" not in str(before.value)
        assert path.read_bytes() == old_bytes

    with monkeypatch.context() as patch:

        def fail_directory_open(
            target: str | os.PathLike[str], flags: int, *args: Any, **kwargs: Any
        ) -> int:
            if target == path.parent:
                raise OSError("PLANTED-PATH")
            return original_open(target, flags, *args, **kwargs)

        patch.setattr(os, "open", fail_directory_open)
        with pytest.raises(PurgeRefused, match="saved, but durability was not confirmed") as after:
            _save(path, {"marker": "new"})
        assert "PLANTED-PATH" not in str(after.value)
        assert json.loads(path.read_text()) == {"marker": "new"}

    assert original_replace is os.replace and original_open is os.open
    incomplete = tmp_path / "old-inventory.json"
    incomplete.write_text('{"version":1}')
    incomplete.chmod(0o600)
    with pytest.raises(PurgeRefused, match="make a new inventory"):
        _load(incomplete)
    incomplete.write_text('{"version":1,"selfhosted_entries":[{"files":1}]}')
    with pytest.raises(PurgeRefused, match="make a new inventory"):
        _load(incomplete)
    incomplete.write_text(
        '{"version":1,"selfhosted_entries":[{"tenant_id":"bad","store_id":"bad","file_ids":["bad"]}]}'
    )
    with pytest.raises(PurgeRefused, match="make a new inventory"):
        _load(incomplete)


def test_inventory_file_errors_have_fixed_cli_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    marker = "PLANTED-PRIVATE-PATH"
    path = tmp_path / marker

    def output_for(operation: Coroutine[Any, Any, None]) -> str:
        console = Console(record=True, width=300)
        with pytest.raises(typer.Exit) as failure:
            run_cli(operation, console=console)
        assert failure.value.exit_code == 1
        output = console.export_text()
        assert marker not in output
        assert str(path) not in output
        return output

    async def read_file() -> None:
        _load(path)

    path.mkdir(mode=0o700)
    assert "could not be read" in output_for(read_file())
    path.rmdir()
    path.write_text("{not JSON")
    path.chmod(0o600)
    assert "not valid JSON" in output_for(read_file())
    path.write_text("[]")
    assert "not valid JSON" in output_for(read_file())
    path.write_text('{"version":1,"selfhosted_entries":[]}')
    assert "incomplete" in output_for(read_file())
    path.write_text(
        json.dumps(
            {
                "version": 1,
                "selfhosted_entries": [],
                "entries": [],
                "created_at": datetime.now(UTC).isoformat(),
                "key_fingerprint": "test",
            }
        )
    )
    assert "incomplete" in output_for(read_file())
    path.write_text("{}")
    original_open = Path.open

    def denied_open(self: Path, *args: Any, **kwargs: Any) -> Any:
        if self == path:
            raise PermissionError(marker)
        return original_open(self, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "open", denied_open)
        assert "could not be read" in output_for(read_file())

    async def save_file(*, deletion_happened: bool) -> None:
        token = _DELETE_SENT.set(deletion_happened)
        try:
            _save(path, {"version": 1})
        finally:
            _DELETE_SENT.reset(token)

    path.chmod(0o644)
    assert "A delete may have happened" in output_for(save_file(deletion_happened=True))
    path.chmod(0o600)

    def unwritable_directory(**_kwargs: object) -> tuple[int, str]:
        raise PermissionError(marker)

    with monkeypatch.context() as patch:
        patch.setattr(tempfile, "mkstemp", unwritable_directory)
        assert "checkpoint was not saved; previous file is intact" in output_for(
            save_file(deletion_happened=False)
        )

    original_mkdir = Path.mkdir

    def denied_directory(self: Path, *args: Any, **kwargs: Any) -> None:
        if self == path.parent:
            raise OSError(marker)
        original_mkdir(self, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "mkdir", denied_directory)
        assert "checkpoint was not saved" in output_for(save_file(deletion_happened=False))

    def disk_sync_error(*_args: object, **_kwargs: object) -> None:
        raise OSError(marker)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", disk_sync_error)
        assert "checkpoint was not saved" in output_for(save_file(deletion_happened=False))

    def disk_error(*_args: object, **_kwargs: object) -> None:
        raise OSError(marker)

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", disk_error)
        assert "checkpoint was not saved" in output_for(save_file(deletion_happened=False))
        after = output_for(save_file(deletion_happened=True))
        assert "A delete may have happened" in after
        assert "checkpoint was not saved" in after
        assert "same inventory file" in after


@pytest.mark.parametrize(
    ("command", "disk_call"),
    [
        ("inventory", "exists"),
        ("dry_run", "stat"),
        ("dry_run", "open"),
        ("apply", "stat"),
        ("apply", "open"),
        ("verify", "stat"),
        ("verify", "open"),
    ],
)
def test_command_file_read_failures_are_path_free(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    command: str,
    disk_call: str,
) -> None:
    marker = "PLANTED-PRIVATE-PATH"
    path = tmp_path / marker
    path.write_text("{}")
    path.chmod(0o600)
    original = getattr(Path, disk_call)

    def fail_for_inventory(self: Path, *args: Any, **kwargs: Any) -> Any:
        if self == path:
            raise OSError(marker)
        return original(self, *args, **kwargs)

    async def dry_run() -> None:
        _load(path)

    with monkeypatch.context() as patch:
        patch.setattr(Path, disk_call, fail_for_inventory)
        runtime = cast(CliRuntime, object())
        operation = (
            inventory(runtime, path, workspace_id=None, all_workspaces=True)
            if command == "inventory"
            else apply(runtime, path, workspace_id=None, all_workspaces=True)
            if command == "apply"
            else verify(runtime, path, workspace_id=None, all_workspaces=True)
            if command == "verify"
            else dry_run()
        )
        console = Console(record=True, width=300)
        with pytest.raises(typer.Exit) as failure:
            run_cli(operation, console=console)
        assert failure.value.exit_code == 1
        output = console.export_text()
        assert "inventory file" in output
        assert marker not in output and str(path) not in output
        assert "Traceback" not in output


async def test_checkpoint_save_error_after_provider_delete_reports_the_lost_mark(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="save-after-delete")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    store = await rt.anthropic.beta.memory_stores.create(
        name="save-mark", metadata={"daimon_tenant": str(tenant.id)}
    )
    db_session.add(
        AgentMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=store.id)
    )
    await db_session.commit()
    path = tmp_path / "PLANTED-SAVE-PATH.json"
    await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)

    original_replace = os.replace
    saves = 0
    before_failed_save = b""

    def disk_error(source: str, target: str) -> None:
        nonlocal saves, before_failed_save
        saves += 1
        if saves == 2:
            before_failed_save = path.read_bytes()
            raise OSError("PLANTED-SAVE-PATH")
        original_replace(source, target)

    monkeypatch.setattr(os, "replace", disk_error)
    with pytest.raises(PurgeRefused, match="A delete may have happened") as failure:
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert "PLANTED-SAVE-PATH" not in str(failure.value)
    assert "checkpoint was not saved" in str(failure.value)
    assert store.id not in state.stores
    assert path.read_bytes() == before_failed_save
    assert json.loads(path.read_text())["entries"][0]["checked_provider_delete"] is False
    assert json.loads(path.read_text())["entries"][0]["state"] == "delete_sent_unknown"
    monkeypatch.setattr(os, "replace", original_replace)
    await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert (await verify(rt, path, workspace_id=tenant.id, all_workspaces=False))["rows_left"] == 0


async def test_unloadable_file_instruction_leads_to_for_person_list(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await make_tenant(db_session, workspace_id="unloadable-recovery")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    store = await rt.anthropic.beta.memory_stores.create(
        name="PLANTED-PRIVATE-NAME", metadata={"daimon_tenant": str(tenant.id)}
    )
    db_session.add(
        AgentMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=store.id)
    )
    await db_session.commit()
    path = tmp_path / "unloadable.json"
    await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    state.stores.pop(store.id)
    path.write_text("{not JSON")
    with pytest.raises(PurgeRefused, match="make a new inventory") as failure:
        _load(path)
    assert "rows whose stores are already gone will be listed for a person" in str(failure.value)
    fresh = tmp_path / "fresh.json"
    data = await inventory(rt, fresh, workspace_id=tenant.id, all_workspaces=False)
    console = Console(record=True)
    print_counts(console, data, as_json=True)
    row = next(
        row
        for row in json.loads(console.export_text())["stores"]
        if row["workspace_id"] == str(tenant.id)
    )
    assert row["for_person_not_found"] == row["review"] == 1
    assert store.id not in str(failure.value)


async def test_every_apply_checkpoint_after_a_delete_reports_lost_mark(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    marker = "PLANTED-PRIVATE-PATH"

    async def planted_run(
        index: int,
    ) -> tuple[CliRuntime, FakeMemoryStoreState, Path, uuid.UUID, uuid.UUID]:
        tenant = await make_tenant(db_session, workspace_id=f"checkpoint-{index}")
        provider_state = FakeMemoryStoreState()
        rt = _runtime(db_session_factory, provider_state)
        pointer = await rt.anthropic.beta.memory_stores.create(
            name=marker, metadata={"daimon_tenant": str(tenant.id)}
        )
        moved = await rt.anthropic.beta.memory_stores.create(
            name=marker, metadata={"daimon_tenant": str(tenant.id)}
        )
        first_id = uuid.uuid4()
        own = SelfHostedMemoryStore(
            id=first_id, tenant_id=tenant.id, agent_id=uuid.uuid4(), scope="shared"
        )
        later = SelfHostedMemoryStore(
            id=uuid.UUID(int=(first_id.int + 1) % (1 << 128)),
            tenant_id=tenant.id,
            agent_id=uuid.uuid4(),
            scope="shared",
        )
        db_session.add_all(
            [
                AgentMemoryStore(
                    tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=pointer.id
                ),
                WorkspaceMoveMap(kind="memory_store", old_id=f"old-{index}", new_id=moved.id),
                own,
                later,
            ]
        )
        await db_session.flush()
        content = marker
        db_session.add(
            SelfHostedMemory(
                store_id=own.id,
                tenant_id=tenant.id,
                path=f"/{marker}",
                content=content,
                content_sha256=content_sha256(content),
            )
        )
        await db_session.commit()
        path = tmp_path / f"{marker}-{index}.json"
        await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
        return rt, provider_state, path, tenant.id, later.id

    original_replace = os.replace
    reached = 0

    def count_replace(source: str, target: str) -> None:
        nonlocal reached
        reached += 1
        original_replace(source, target)

    rt, _, path, tenant, _ = await planted_run(0)
    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", count_replace)
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert reached >= 7  # checked delete, confirming fetch, pointer, move, and own checkpoints
    durations: list[float] = []
    for ordinal in range(1, reached - 1):
        rt, provider_state, path, tenant, later_id = await planted_run(ordinal)
        saves = 0
        calls_at_failure: list[str] = []

        def fail_one(
            source: str,
            target: str,
            *,
            fail_at: int = ordinal,
            observed_provider: FakeMemoryStoreState = provider_state,
        ) -> None:
            nonlocal saves, calls_at_failure
            saves += 1
            if saves == fail_at:
                calls_at_failure = list(observed_provider.delete_calls)
                raise OSError(marker)
            original_replace(source, target)

        started = time.monotonic()
        with monkeypatch.context() as patch:
            patch.setattr(os, "replace", fail_one)
            with pytest.raises(PurgeRefused) as failure:
                await apply(rt, path, workspace_id=tenant, all_workspaces=False)
        durations.append(time.monotonic() - started)
        output = str(failure.value)
        if ordinal == 1:
            assert "checkpoint was not saved" in output
            assert "A delete may have happened" not in output
        else:
            assert "A delete may have happened" in output
            assert "checkpoint was not saved" in output
            assert "same inventory file" in output
        assert marker not in output and str(path) not in output
        assert saves == ordinal
        assert provider_state.delete_calls == calls_at_failure
        async with rt.sessionmaker() as session:
            assert await session.get(SelfHostedMemoryStore, later_id) is not None
    assert all(duration < 1 for duration in durations), durations


@pytest.fixture(autouse=True)
def _no_provider_pacing(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]
    monkeypatch.setattr("daimon.adapters.cli.commands.memory_purge._MIN_REQUEST_INTERVAL", 0)


def _runtime(
    db_session_factory: async_sessionmaker[AsyncSession],
    state: FakeMemoryStoreState,
    *,
    key: str = "test-key",
) -> CliRuntime:
    settings = SimpleNamespace(
        anthropic=SimpleNamespace(api_key=SecretStr(key), base_url="https://api.test"),
        features={
            "memory_shared": "off:locked",
            "memory_channel": "off:locked",
            "memory_personal": "off:locked",
        },
    )
    return cast(
        CliRuntime,
        SimpleNamespace(
            sessionmaker=db_session_factory,
            anthropic=build_fake_anthropic(make_fake_memory_store_handler(state)),
            settings=settings,
        ),
    )


async def _apply_with_review(
    rt: CliRuntime,
    path: Path,
    *,
    workspace_id: uuid.UUID | None,
    all_workspaces: bool,
    on_summary: Any = None,
) -> dict[str, Any]:
    with pytest.raises(PurgeRefused, match="need a person") as failure:
        await apply(
            rt,
            path,
            workspace_id=workspace_id,
            all_workspaces=all_workspaces,
            on_summary=on_summary,
        )
    assert "Review the entries left for a person" in str(failure.value)
    return _load(path)


async def _rerun_leaves_review_untouched(
    rt: CliRuntime,
    path: Path,
    tenant: uuid.UUID,
    state: FakeMemoryStoreState,
    connection: object,
) -> None:
    writes: list[str] = []
    deletes_before = list(state.delete_calls)

    def record_write(_conn: object, _cursor: object, statement: str, *args: object) -> None:
        if statement.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE")):
            writes.append(statement)

    event.listen(connection, "before_cursor_execute", record_write)
    try:
        with pytest.raises(PurgeRefused, match="remain incomplete"):
            await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    finally:
        event.remove(connection, "before_cursor_execute", record_write)
    assert state.delete_calls == deletes_before
    assert writes == []


async def _plant(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> tuple[CliRuntime, FakeMemoryStoreState, uuid.UUID, uuid.UUID, dict[str, str]]:
    tenant = await make_tenant(db_session, workspace_id="purge-one")
    other = await make_tenant(db_session, workspace_id="purge-two")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    client = rt.anthropic
    agent_id = uuid.uuid4()
    account_id = uuid.uuid4()
    agent = await client.beta.memory_stores.create(
        name="PLANTED-NAME",
        description="PLANTED-CONTENT",
        metadata={"daimon_tenant": str(tenant.id)},
    )
    await client.beta.memory_stores.memories.create(
        agent.id, path="/PLANTED-PATH.md", content="PLANTED-MEMORY-CONTENT"
    )
    room = await client.beta.memory_stores.create(
        name="room", metadata={"daimon_tenant": str(tenant.id)}
    )
    personal = await client.beta.memory_stores.create(
        name="personal", metadata={"daimon_tenant": str(tenant.id)}
    )
    await client.beta.memory_stores.archive(personal.id)
    moved = await client.beta.memory_stores.create(
        name="orphan", metadata={"daimon_tenant": str(tenant.id)}
    )
    provider_only = await client.beta.memory_stores.create(
        name="PLANTED-OTHER", metadata={"daimon_tenant": str(tenant.id)}
    )
    unknown_only = await client.beta.memory_stores.create(
        name="PLANTED-UNKNOWN", metadata={"daimon_tenant": str(uuid.uuid4())}
    )
    wrong = await client.beta.memory_stores.create(
        name="wrong", metadata={"daimon_tenant": str(other.id)}
    )
    other_store = await client.beta.memory_stores.create(
        name="other workspace", metadata={"daimon_tenant": str(other.id)}
    )
    db_session.add_all(
        [
            AgentMemoryStore(tenant_id=tenant.id, agent_id=agent_id, memory_store_id=agent.id),
            AgentChannelMemoryStore(
                tenant_id=tenant.id,
                agent_id=agent_id,
                platform="discord",
                channel_id="channel_test",
                memory_store_id=room.id,
            ),
            AgentPersonalMemoryStore(
                tenant_id=tenant.id,
                agent_id=agent_id,
                account_id=account_id,
                memory_store_id=personal.id,
                archived_at=datetime.now(UTC),
            ),
            AgentMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=wrong.id),
            AgentMemoryStore(tenant_id=other.id, agent_id=agent_id, memory_store_id=other_store.id),
            AgentMemoryStore(
                tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id="memstore_missing"
            ),
            WorkspaceMoveMap(kind="memory_store", old_id="memstore_old", new_id=moved.id),
        ]
    )
    await db_session.commit()
    return (
        rt,
        state,
        tenant.id,
        other.id,
        {
            "agent": agent.id,
            "room": room.id,
            "personal": personal.id,
            "moved": moved.id,
            "provider_only": provider_only.id,
            "unknown_only": unknown_only.id,
            "wrong": wrong.id,
            "other_store": other_store.id,
        },
    )


async def test_all_workspace_counts_keep_pointerless_local_workspace(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    local = await make_tenant(db_session, workspace_id="pointerless-local")
    outside = uuid.uuid4()
    rt = _runtime(db_session_factory, FakeMemoryStoreState())
    moved = await rt.anthropic.beta.memory_stores.create(
        name="PLANTED-LOCAL-NAME", metadata={"daimon_tenant": str(local.id)}
    )
    unknown = await rt.anthropic.beta.memory_stores.create(
        name="PLANTED-UNKNOWN-NAME", metadata={"daimon_tenant": str(outside)}
    )
    db_session.add(WorkspaceMoveMap(kind="memory_store", old_id="old", new_id=moved.id))
    await db_session.commit()
    data = await inventory(rt, tmp_path / "counts.json", workspace_id=None, all_workspaces=True)
    assert str(local.id) in data["local_workspace_ids"]
    for as_json in (False, True):
        console = Console(record=True, width=300)
        print_counts(console, data, as_json=as_json)
        output = console.export_text()
        assert moved.id not in output and unknown.id not in output
        assert "PLANTED" not in output
        if as_json:
            rows = json.loads(output)["stores"]
            by_workspace = {row["workspace_id"]: row for row in rows if row["kind"] == "unbound"}
            assert by_workspace[str(local.id)]["deletable_move"] == 1
            assert by_workspace["unknown"]["for_person_unbound"] == 1
            assert str(outside) not in output
        else:
            lines = output.splitlines()
            assert any(line.startswith(str(local.id) + "  unbound") for line in lines)
            assert any(line.startswith("unknown  unbound") for line in lines)
            assert str(outside) not in output


async def test_generated_operator_outcomes_match_provider_truth(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.adapters.cli.commands.memory_purge import _TARGET_CLASSES

    outcomes = ("deleted", "in_use", "not_found", "error_deleted", "error_kept")
    matrix = list(product(sorted(_TARGET_CLASSES), outcomes, (False, True)))
    assert len(matrix) == 30
    original_replace = os.replace
    timings: list[float] = []
    for index, (entry_class, outcome, save_fails) in enumerate(matrix):
        tenant = await make_tenant(db_session, workspace_id=f"outcome-matrix-{index}")
        state = FakeMemoryStoreState()
        rt = _runtime(db_session_factory, state)
        target = await rt.anthropic.beta.memory_stores.create(
            name="PLANTED-PRIVATE-NAME", metadata={"daimon_tenant": str(tenant.id)}
        )
        if entry_class == "deletable_move":
            db_session.add(
                WorkspaceMoveMap(
                    kind="memory_store", old_id=f"matrix-old-{index}", new_id=target.id
                )
            )
        else:
            db_session.add(
                AgentMemoryStore(
                    tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=target.id
                )
            )
        if entry_class == "already_gone":
            # A second visible row gives the original inventory same-key listing proof.
            missing_id = f"memstore-matrix-missing-{index}"
            db_session.add(
                AgentMemoryStore(
                    tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=missing_id
                )
            )
        await db_session.commit()
        path = tmp_path / f"matrix-{index}.json"
        data = await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
        if entry_class == "already_gone":
            entry = next(item for item in data["entries"] if item["class"] == "already_gone")
            data["entries"] = [entry]
            async with rt.sessionmaker.begin() as session:
                await session.execute(
                    delete(AgentMemoryStore).where(AgentMemoryStore.memory_store_id == target.id)
                )
            original_store = state.stores.pop(target.id)
            if outcome != "not_found":
                state.stores[missing_id] = dict(original_store, id=missing_id)
            target_id = missing_id
            _save(path, data)
        else:
            target_id = target.id
            if outcome == "not_found":
                state.stores.pop(target_id)
            elif outcome == "in_use":
                state.delete_in_use.add(target_id)
            elif outcome == "error_deleted":
                state.delete_ambiguous_deleted.add(target_id)
            elif outcome == "error_kept":
                state.delete_ambiguous_kept.add(target_id)
        existed_before = target_id in state.stores
        save_number = 1 if outcome == "not_found" or entry_class == "already_gone" else 2
        saves = 0

        def fail_next_save(
            source: str, dest: str, *, fail_at: int = save_number, should_fail: bool = save_fails
        ) -> None:
            nonlocal saves
            saves += 1
            if should_fail and saves == fail_at:
                raise OSError("PLANTED-PRIVATE-PATH")
            original_replace(source, dest)

        console = Console(record=True, width=300)
        started = time.monotonic()
        with monkeypatch.context() as patch:
            patch.setattr(os, "replace", fail_next_save)
            try:
                await apply(
                    rt,
                    path,
                    workspace_id=tenant.id,
                    all_workspaces=False,
                    on_summary=lambda saved, target=console: print_counts(
                        target, saved, as_json=True
                    ),
                )
                refusal = ""
            except PurgeRefused as exc:
                refusal = str(exc)
        timings.append(time.monotonic() - started)
        printed = console.export_text()
        assert target_id not in printed + refusal
        assert "PLANTED" not in printed + refusal
        summary = json.loads(printed)
        target_row = next(row for row in summary["stores"] if row["workspace_id"] == str(tenant.id))
        command_deleted = int(existed_before and target_id not in state.stores)
        assert (
            target_row["deleted_confirmed"] + target_row["delete_sent_unknown"] >= command_deleted
        )
        assert target_row["deleted_confirmed"] <= command_deleted
        sent = bool(state.delete_calls) or (
            entry_class != "deletable_move"
            and outcome == "not_found"
            and not await _matrix_pointer_exists(rt, tenant.id, target_id)
        )
        if save_fails and saves >= save_number:
            assert ("A delete may have happened" in refusal) == sent
            assert path.exists() and _load(path)["entries"]
        if entry_class == "already_gone" and outcome != "not_found":
            if save_fails:
                with pytest.raises(PurgeRefused, match="remain incomplete"):
                    await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
                review_console = Console(record=True)
                print_counts(review_console, _load(path), as_json=True)
                target_row = next(
                    row
                    for row in json.loads(review_console.export_text())["stores"]
                    if row["workspace_id"] == str(tenant.id)
                )
            assert target_row["review"] == 1
            async with rt.sessionmaker.begin() as session:
                await session.execute(
                    delete(AgentMemoryStore).where(AgentMemoryStore.memory_store_id == target_id)
                )
            continue
        state.delete_in_use.discard(target_id)
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
        proof = await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)
        assert proof["rows_left"] == proof["inventory_still_found"] == 0
    assert all(duration < 1 for duration in timings), timings


async def test_every_saved_state_is_exercised_against_provider_and_database_truth(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Generated from the saved-state table, including kept and own-memory rows."""
    from daimon.adapters.cli.commands.memory_purge import _STATE_TABLE

    timing: list[float] = []
    cases = 0
    original_replace = os.replace
    outside_tenant = await make_tenant(db_session, workspace_id="saved-state-outside")
    outside_own = SelfHostedMemoryStore(
        tenant_id=outside_tenant.id, agent_id=uuid.uuid4(), scope="shared"
    )
    db_session.add(outside_own)
    await db_session.commit()
    for (entry_class, saved_state, checked), rule in _STATE_TABLE.items():
        if entry_class == "selfhosted":
            outcomes = (
                ("deleted", "not_found", "changed", "precondition", "save_before", "save_after")
                if rule.action in ("new", "retry")
                else ("idle",)
            )
        elif rule.action in ("new", "retry"):
            outcomes = (
                "deleted",
                "in_use",
                "not_found",
                "error_deleted",
                "error_kept",
                "fetch_error",
                "row_changed",
                "save_before",
                "save_after",
            )
        elif rule.action == "finish":
            outcomes = ("not_found", "found", "fetch_error", "row_changed", "save_after")
        else:
            outcomes = ("idle",)
        for outcome, blocked in product(outcomes, (False, True)):
            cases += 1
            started = time.monotonic()
            tenant = await make_tenant(db_session, workspace_id=f"saved-state-{cases}")
            provider_state = FakeMemoryStoreState()
            rt = _runtime(db_session_factory, provider_state)
            outside_store = await rt.anthropic.beta.memory_stores.create(
                name="PLANTED-OUTSIDE-NAME",
                metadata={"daimon_tenant": str(outside_tenant.id)},
            )
            is_own = entry_class == "selfhosted"
            is_unbound = entry_class in (
                "deletable_move",
                "for_person_unbound",
                "for_person_move_outside_selection",
            )
            store_id: str
            own_id: uuid.UUID | None = None
            if is_own:
                own = SelfHostedMemoryStore(
                    tenant_id=tenant.id, agent_id=uuid.uuid4(), scope="shared"
                )
                db_session.add(own)
                await db_session.flush()
                own_id = own.id
                store_id = str(own.id)
            else:
                store = await rt.anthropic.beta.memory_stores.create(
                    name="PLANTED-PRIVATE-NAME", metadata={"daimon_tenant": str(tenant.id)}
                )
                store_id = store.id
                if entry_class == "deletable_move":
                    db_session.add(
                        WorkspaceMoveMap(
                            kind="memory_store", old_id=f"saved-old-{cases}", new_id=store_id
                        )
                    )
                elif not is_unbound:
                    db_session.add(
                        AgentMemoryStore(
                            tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=store_id
                        )
                    )
            await db_session.commit()
            path = tmp_path / f"saved-state-{cases}.json"
            data = await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
            entries = data["selfhosted_entries"] if is_own else data["entries"]
            entry = next(item for item in entries if item["store_id"] == store_id)
            entry["state"] = saved_state
            if is_own:
                entry["checked_own_delete"] = checked
                data["entries"] = []
            else:
                entry["class"] = entry_class
                entry["checked_provider_delete"] = checked
                data["entries"] = [entry]
                data["selfhosted_entries"] = []
            _save(path, data)

            if outcome in ("not_found",) or (outcome == "idle" and rule.action == "none"):
                if is_own:
                    async with rt.sessionmaker.begin() as session:
                        await session.execute(
                            delete(SelfHostedMemoryStore).where(SelfHostedMemoryStore.id == own_id)
                        )
                else:
                    provider_state.stores.pop(store_id, None)
                    if rule.finished and not is_unbound:
                        async with rt.sessionmaker.begin() as session:
                            await session.execute(
                                delete(AgentMemoryStore).where(
                                    AgentMemoryStore.memory_store_id == store_id
                                )
                            )
            elif outcome == "in_use":
                provider_state.delete_in_use.add(store_id)
            elif outcome == "error_deleted":
                provider_state.delete_ambiguous_deleted.add(store_id)
            elif outcome == "error_kept":
                provider_state.delete_ambiguous_kept.add(store_id)
            elif outcome == "fetch_error":
                provider_state.fetch_failures.add(store_id)
            if blocked:
                rt.settings.features["memory_shared"] = "on"
            elif outcome == "row_changed":
                if is_own:
                    async with rt.sessionmaker.begin() as session:
                        session.add(
                            SelfHostedMemory(
                                store_id=own_id,
                                tenant_id=tenant.id,
                                path="/PLANTED-PATH",
                                content="PLANTED-CONTENT",
                                content_sha256=content_sha256("PLANTED-CONTENT"),
                            )
                        )
                elif entry_class == "deletable_move":
                    async with rt.sessionmaker.begin() as session:
                        await session.execute(
                            delete(WorkspaceMoveMap).where(WorkspaceMoveMap.new_id == store_id)
                        )
                elif not is_unbound:
                    async with rt.sessionmaker.begin() as session:
                        row = (
                            await session.scalars(
                                select(AgentMemoryStore).where(
                                    AgentMemoryStore.memory_store_id == store_id
                                )
                            )
                        ).one()
                        row.memory_store_id = f"memstore-replaced-{cases}"

            saves = 0
            fail_at = 1 if outcome == "save_before" else 2 if outcome == "save_after" else 0

            def fail_save(source: str, dest: str, *, failure_number: int = fail_at) -> None:
                nonlocal saves
                saves += 1
                if failure_number and saves == failure_number:
                    raise OSError("PLANTED-PATH")
                original_replace(source, dest)

            console = Console(record=True, width=300)
            with monkeypatch.context() as patch:
                patch.setattr(os, "replace", fail_save)
                try:
                    await apply(
                        rt,
                        path,
                        workspace_id=tenant.id,
                        all_workspaces=False,
                        on_summary=lambda saved, target=console: print_counts(
                            target, saved, as_json=True
                        ),
                    )
                    refusal = ""
                except PurgeRefused as exc:
                    refusal = str(exc)
            printed = console.export_text()
            assert store_id not in refusal + printed
            assert "PLANTED-PATH" not in refusal + printed
            assert printed, (entry_class, saved_state, checked, outcome, refusal)
            report = json.loads(printed)
            section = "selfhosted" if is_own else "stores"
            row = next(item for item in report[section] if item["workspace_id"] == str(tenant.id))
            saved_entry = (_load(path)["selfhosted_entries"] if is_own else _load(path)["entries"])[
                0
            ]
            saved_rule = _STATE_TABLE[
                (
                    entry_class,
                    saved_entry["state"],
                    saved_entry["checked_own_delete"]
                    if is_own
                    else saved_entry["checked_provider_delete"],
                )
            ]
            assert row[saved_rule.column] == 1, (entry_class, saved_state, outcome)
            assert row["deleted_by_command"] == saved_rule.known_deleted
            assert row["unknown_delete"] == saved_rule.unknown_delete
            if is_own:
                actually_gone = await _own_store_missing(rt, own_id)
            else:
                actually_gone = store_id not in provider_state.stores
            if not is_own and rule.action in ("new", "retry", "finish"):
                # The fake is the independent truth: a live fetched store
                # cannot still count as a confirmed delete or inherit its exemption.
                if not actually_gone and outcome not in ("save_before", "save_after"):
                    assert row["deleted_by_command"] == 0, (
                        entry_class,
                        saved_state,
                        outcome,
                        blocked,
                    )
                if outcome == "in_use" and not blocked and rule.action in ("new", "retry"):
                    assert row["deleted_by_command"] == row["unknown_delete"] == 0
                if (
                    outcome in ("error_deleted", "error_kept")
                    and not blocked
                    and rule.action in ("new", "retry")
                ):
                    assert row["deleted_by_command"] == 0
                    assert row["unknown_delete"] == 1
            if actually_gone and outcome not in ("not_found", "idle"):
                assert row["deleted_by_command"] + row["unknown_delete"] >= 1, (
                    entry_class,
                    saved_state,
                    outcome,
                )
            if not actually_gone:
                assert row["deleted_by_command"] <= int(checked)
            if refusal and "remain incomplete" in refusal:
                assert not saved_rule.finished
                assert saved_rule.instruction is not None
            if not refusal:
                assert actually_gone
                if is_own:
                    assert await _own_store_missing(rt, own_id)
                elif not is_unbound:
                    assert not await _matrix_pointer_exists(rt, tenant.id, store_id)
            assert outside_store.id in provider_state.stores
            async with rt.sessionmaker() as session:
                assert await session.get(SelfHostedMemoryStore, outside_own.id) is not None
            if saved_rule.action in ("new", "retry", "finish"):
                provider_state.delete_in_use.discard(store_id)
                provider_state.fetch_failures.discard(store_id)
                provider_state.delete_ambiguous_deleted.discard(store_id)
                provider_state.delete_ambiguous_kept.discard(store_id)
                rt.settings.features["memory_shared"] = "off:locked"
                await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
                proof = await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)
                assert proof["incomplete"] == proof["rows_left"] == 0
            elif saved_rule.action == "person":
                assert row["review"] == 1
                with pytest.raises(PurgeRefused, match="Verification failed"):
                    await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)
            elif saved_rule.action == "none":
                proof = await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)
                assert proof["incomplete"] == proof["rows_left"] == 0
            timing.append(time.monotonic() - started)
            async with rt.sessionmaker.begin() as session:
                await session.execute(
                    delete(AgentMemoryStore).where(AgentMemoryStore.tenant_id == tenant.id)
                )
                await session.execute(
                    delete(SelfHostedMemory).where(SelfHostedMemory.tenant_id == tenant.id)
                )
                await session.execute(
                    delete(SelfHostedMemoryStore).where(
                        SelfHostedMemoryStore.tenant_id == tenant.id
                    )
                )
    assert cases >= len(_STATE_TABLE)
    assert all(duration < 1 for duration in timing), sorted(timing, reverse=True)[:5]
    print(f"generated state matrix: {cases} cases, slowest {max(timing):.3f}s")


async def _own_store_missing(rt: CliRuntime, store_id: uuid.UUID | None) -> bool:
    async with rt.sessionmaker() as session:
        return await session.get(SelfHostedMemoryStore, store_id) is None


async def _matrix_pointer_exists(rt: CliRuntime, tenant: uuid.UUID, store_id: str) -> bool:
    async with rt.sessionmaker() as session:
        return (
            await session.scalar(
                select(AgentMemoryStore.memory_store_id).where(
                    AgentMemoryStore.tenant_id == tenant,
                    AgentMemoryStore.memory_store_id == store_id,
                )
            )
            is not None
        )


async def test_inventory_and_apply_one_workspace(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, other, ids = await _plant(db_session, db_session_factory)
    path = tmp_path / "inventory.json"
    data = await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    with pytest.raises(PurgeRefused, match="already exists"):
        await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    alternate = await inventory(
        rt, tmp_path / "alternate.json", workspace_id=tenant, all_workspaces=False
    )
    assert any(entry["class"].startswith("for_person") for entry in alternate["entries"])
    assert {entry["class"] for entry in data["entries"]} == {
        "deletable_row",
        "deletable_move",
        "already_gone",
        "for_person_unbound",
        "for_person_metadata",
    }
    assert len(data["entries"]) == 8
    assert len(state.stores) == 8
    serialized = path.read_text()
    for marker in (
        "PLANTED-NAME",
        "PLANTED-CONTENT",
        "PLANTED-OTHER",
        "PLANTED-UNKNOWN",
        "PLANTED-PATH",
        "PLANTED-MEMORY-CONTENT",
    ):
        assert marker not in serialized
    assert set(json.loads(serialized)) == {
        "version",
        "created_at",
        "key_fingerprint",
        "provider_workspace",
        "selected_workspace",
        "local_workspace_ids",
        "listed_ids",
        "appeared_after_inventory_ids",
        "entries",
        "selfhosted_entries",
        "known_in_use",
    }
    assert data["provider_workspace"] is None
    assert set(next(entry for entry in data["entries"] if entry["store_id"] == ids["room"])) == {
        "kind",
        "tenant_id",
        "agent_id",
        "account_id",
        "platform",
        "channel_id",
        "store_id",
        "state",
        "fetch",
        "provider_workspace",
        "class",
        "checked_provider_delete",
    }
    console = Console(record=True, width=300)
    print_counts(console, data, as_json=False)
    text_output = console.export_text()
    assert "deletable_row" in text_output
    assert "PLANTED" not in text_output
    assert all(entry["store_id"] not in text_output for entry in data["entries"])
    assert all(store_id not in text_output for store_id in ids.values())
    assert str(tenant) in text_output
    assert str(other) not in text_output
    assert state.stores[ids["unknown_only"]]["metadata"]["daimon_tenant"] not in text_output
    json_console = Console(record=True, width=300)
    print_counts(json_console, data, as_json=True)
    json_output = json_console.export_text()
    assert "PLANTED" not in json_output
    assert all(entry["store_id"] not in json_output for entry in data["entries"])
    assert all(store_id not in json_output for store_id in ids.values())
    parsed = json.loads(json_output)
    assert parsed["in_use"]["label"] == "known kinds only"
    assert {row["workspace_id"] for row in parsed["stores"]} == {str(tenant), "unknown", "TOTAL"}
    table = {(row["workspace_id"], row["kind"]): row for row in parsed["stores"]}
    assert table[(str(tenant), "agent")]["rows"] == 3
    assert table[(str(tenant), "agent")]["already_gone"] == 1
    assert table[(str(tenant), "agent")]["for_person_metadata"] == 1
    assert table[(str(tenant), "room")]["deletable_row"] == 1
    assert table[(str(tenant), "personal")]["deletable_row"] == 1
    assert table[(str(tenant), "unbound")]["deletable_move"] == 1
    assert table[(str(tenant), "unbound")]["for_person_unbound"] == 1
    assert table[("TOTAL", "TOTAL")]["rows"] == 5
    async with rt.sessionmaker() as session:
        assert len((await session.scalars(select(AgentMemoryStore))).all()) == 4
        assert len((await session.scalars(select(AgentChannelMemoryStore))).all()) == 1
        assert len((await session.scalars(select(AgentPersonalMemoryStore))).all()) == 1
    assert len(state.stores) == 8
    apply_console = Console(record=True, width=300)
    await _apply_with_review(
        rt,
        path,
        workspace_id=tenant,
        all_workspaces=False,
        on_summary=lambda saved: print_counts(apply_console, saved, as_json=True),
    )
    applied_counts = json.loads(apply_console.export_text())
    total = next(row for row in applied_counts["stores"] if row["workspace_id"] == "TOTAL")
    assert total["deleted_confirmed"] == 4
    assert total["already_gone_resolved"] == 1
    assert total["not_started"] == 0
    assert total["review"] == 3
    assert total["out_of_scope_review"] == 1
    reread_console = Console(record=True, width=300)
    print_counts(reread_console, _load(path), as_json=True)
    assert json.loads(reread_console.export_text()) == applied_counts
    assert set(state.stores) == {
        ids["provider_only"],
        ids["unknown_only"],
        ids["wrong"],
        ids["other_store"],
    }
    async with rt.sessionmaker() as session:
        rows = (await session.scalars(select(AgentMemoryStore))).all()
        assert len(rows) == 2 and {row.tenant_id for row in rows} == {tenant, other}

    with pytest.raises(PurgeRefused, match='"inventory_still_found": 3'):
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)


@pytest.mark.parametrize("key", [None, "", ANTHROPIC_UNCONFIGURED_PLACEHOLDER])
async def test_inventory_without_key_makes_no_provider_call(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    key: str | None,
) -> None:
    rt = _runtime(db_session_factory, FakeMemoryStoreState())
    rt.settings.anthropic.api_key = SecretStr(key) if key is not None else None

    def reject_call(_request: httpx.Request) -> httpx.Response:
        raise AssertionError("inventory called the provider without a key")

    rt.anthropic = build_fake_anthropic(reject_call)
    with pytest.raises(PurgeRefused, match="provider key is required"):
        await inventory(rt, tmp_path / "missing-key.json", workspace_id=None, all_workspaces=True)


async def test_untrusted_provider_workspace_text_is_not_saved_or_printed(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, _, _, ids = await _plant(db_session, db_session_factory)
    marker = "[/bold]provider-workspace"
    state.stores[ids["provider_only"]]["metadata"]["daimon_tenant"] = marker
    path = tmp_path / "markup.json"
    data = await inventory(rt, path, workspace_id=None, all_workspaces=True)
    console = Console(record=True, width=300)
    print_counts(console, data, as_json=False)
    assert marker not in console.export_text()
    assert marker not in path.read_text()
    json_console = Console(record=True, width=300)
    print_counts(json_console, data, as_json=True)
    assert marker not in json_console.export_text()


async def test_apply_all_keeps_provider_only_stores_even_with_known_workspace_metadata(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    path = tmp_path / "all.json"
    data = await inventory(rt, path, workspace_id=None, all_workspaces=True)
    by_id = {entry["store_id"]: entry for entry in data["entries"]}
    assert by_id[ids["provider_only"]]["provider_workspace"] == str(tenant)
    assert by_id[ids["provider_only"]]["class"] == "for_person_unbound"
    assert by_id[ids["unknown_only"]]["class"] == "for_person_unbound"
    assert by_id[ids["moved"]]["class"] == "deletable_move"
    await _apply_with_review(rt, path, workspace_id=None, all_workspaces=True)
    assert set(state.stores) == {ids["provider_only"], ids["unknown_only"], ids["wrong"]}
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    with pytest.raises(PurgeRefused, match='"inventory_still_found": 3'):
        await verify(rt, path, workspace_id=None, all_workspaces=True)
    assert by_id[ids["provider_only"]]["state"] == "pending"
    assert ids["provider_only"] in state.stores


async def test_archived_workspace_store_is_inventoried_deleted_and_verified(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await make_tenant(db_session, workspace_id="archived-memory")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    store = await rt.anthropic.beta.memory_stores.create(
        name="archived", metadata={"daimon_tenant": str(tenant.id)}
    )
    db_session.add(
        AgentMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=store.id)
    )
    await db_session.commit()
    await set_provision_status(db_session_factory, tenant_id=tenant.id, archive=True)
    async with rt.sessionmaker.begin() as session:
        session.add(
            ThreadSession(
                tenant_id=tenant.id,
                platform="discord",
                thread_id="archived-active",
                ma_session_id="session_unreadable",
                public_thread=False,
                status="live",
                active_turn_started_at=datetime.now(UTC),
            )
        )
    path = tmp_path / "archived.json"
    data = await inventory(rt, path, workspace_id=None, all_workspaces=True)
    assert len(data["entries"]) == 1
    assert data["entries"][0]["class"] == "deletable_row"
    assert data["known_in_use"]["active_threads"] == 1
    await apply(rt, path, workspace_id=None, all_workspaces=True)
    assert store.id not in state.stores
    proof = await verify(rt, path, workspace_id=None, all_workspaces=True)
    assert proof["inventory_fetched"] == 1
    assert proof["inventory_still_found"] == proof["listed_ids_remaining"] == 0
    assert proof["rows_left"] == proof["incomplete"] == 0


@pytest.mark.parametrize("status", ["running", "waiting"])
async def test_known_conversation_kinds_are_counts_only(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    status: str,
) -> None:
    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    workflow_id, run_id, step_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    async with rt.sessionmaker.begin() as session:
        session.add(
            ThreadSession(
                tenant_id=tenant,
                platform="discord",
                thread_id="active-count",
                ma_session_id="session_active",
                public_thread=False,
                status="live",
                active_turn_started_at=datetime.now(UTC),
            )
        )
        session.add(SessionSettleState(managed_session_id="session_agent_chat", agent_chat_sends=1))
        session.add(
            Workflow(id=workflow_id, tenant_id=tenant, name="count", draft_spec={}, state={})
        )
        await session.flush()
        session.add(
            WorkflowRun(
                id=run_id,
                tenant_id=tenant,
                workflow_id=workflow_id,
                version=1,
                number=1,
                status=status,
                triggered_by={},
                trigger_kind="manual",
                trigger_key="count",
                inputs={},
                budget_usd=Decimal("1"),
                cost_usd=Decimal("0"),
            )
        )
        await session.flush()
        session.add(
            WorkflowLane(
                tenant_id=tenant,
                run_id=run_id,
                lane_key="main",
                agent_id="agent_test",
                session_id="session_lane",
            )
        )
        session.add(
            WorkflowStep(
                id=step_id,
                tenant_id=tenant,
                run_id=run_id,
                node_id="count",
                status="running",
                cost_usd=Decimal("0"),
            )
        )
        await session.flush()
        session.add(
            WorkflowAttempt(
                tenant_id=tenant,
                step_id=step_id,
                number=1,
                session_id="session_attempt",
                cost_usd=Decimal("0"),
            )
        )
    path = tmp_path / "known.json"
    data = await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    assert data["known_in_use"] == {
        "active_threads": 1,
        "workflow_lanes": 1,
        "workflow_attempts": 1,
        "agent_chats": 1,
    }
    await _apply_with_review(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["agent"] not in state.stores


async def test_verify_rejects_move_record_store_left_in_separate_listing(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    rt, state, _, _, ids = await _plant(db_session, db_session_factory)
    async with rt.sessionmaker.begin() as session:
        session.add(
            WorkspaceMoveMap(
                kind="memory_store", old_id="memstore_later_old", new_id="memstore_later"
            )
        )
    path = tmp_path / "listed-left.json"
    await inventory(rt, path, workspace_id=None, all_workspaces=True)
    await _apply_with_review(rt, path, workspace_id=None, all_workspaces=True)
    with pytest.raises(PurgeRefused, match='"listed_ids_remaining": 3'):
        await verify(rt, path, workspace_id=None, all_workspaces=True)
    state.stores["memstore_later"] = dict(state.stores[ids["provider_only"]], id="memstore_later")
    with pytest.raises(PurgeRefused, match='"listed_ids_remaining": 4'):
        await verify(rt, path, workspace_id=None, all_workspaces=True)


async def test_move_record_without_workspace_metadata_stays_for_a_person(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, _, _, ids = await _plant(db_session, db_session_factory)
    state.stores[ids["moved"]]["metadata"] = {}
    path = tmp_path / "move-without-metadata.json"
    data = await inventory(rt, path, workspace_id=None, all_workspaces=True)
    moved = next(entry for entry in data["entries"] if entry["store_id"] == ids["moved"])
    assert moved["class"] == "for_person_move_outside_selection"
    await _apply_with_review(rt, path, workspace_id=None, all_workspaces=True)
    assert ids["moved"] in state.stores


async def test_selected_workspace_defers_move_record_store_tagged_for_another_workspace(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, other, _ = await _plant(db_session, db_session_factory)
    store = await rt.anthropic.beta.memory_stores.create(
        name="moved elsewhere", metadata={"daimon_tenant": str(other)}
    )
    async with rt.sessionmaker.begin() as session:
        session.add(
            WorkspaceMoveMap(kind="memory_store", old_id="memstore_elsewhere", new_id=store.id)
        )
    path = tmp_path / "move-outside-selection.json"
    data = await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    entry = next(entry for entry in data["entries"] if entry["store_id"] == store.id)
    assert entry["class"] == "for_person_move_outside_selection"
    await _apply_with_review(rt, path, workspace_id=tenant, all_workspaces=False)
    assert store.id in state.stores
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    with pytest.raises(PurgeRefused, match="Verification failed") as failure:
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    assert '"inventory_still_found": 4' in str(failure.value)


async def test_move_store_owner_is_rechecked_after_pacing_before_delete(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, other, ids = await _plant(db_session, db_session_factory)
    path = tmp_path / "move-owner.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    handler = make_fake_memory_store_handler(state)
    fetches = 0

    def move_owner_on_last_fetch(request: httpx.Request) -> httpx.Response:
        nonlocal fetches
        if request.method == "GET" and request.url.path == f"/v1/memory_stores/{ids['moved']}":
            fetches += 1
            if fetches == 2:
                state.stores[ids["moved"]]["metadata"]["daimon_tenant"] = str(other)
        return handler(request)

    rt.anthropic = build_no_retry_anthropic(move_owner_on_last_fetch)
    with pytest.raises(PurgeRefused, match="owner differs from the selected workspace"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert fetches == 2
    assert ids["moved"] not in state.delete_calls
    assert ids["moved"] in state.stores


async def test_wrong_key_never_clears_not_found_rows(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    state.stores.clear()
    path = tmp_path / "wrong-key.json"
    data = await inventory(rt, path, workspace_id=None, all_workspaces=True)
    assert all(
        entry["class"] == "for_person_not_found"
        for entry in data["entries"]
        if entry["kind"] != "unbound"
    )
    await _apply_with_review(rt, path, workspace_id=None, all_workspaces=True)
    async with rt.sessionmaker() as session:
        assert len((await session.scalars(select(AgentMemoryStore))).all()) == 4
    assert ids["agent"] not in state.stores
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    with pytest.raises(PurgeRefused, match='"rows_left": 6') as failure:
        await verify(rt, path, workspace_id=None, all_workspaces=True)
    assert '"for_person_not_found": 6' in str(failure.value)


async def test_repointed_row_is_kept(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    path = tmp_path / "repoint.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    async with rt.sessionmaker.begin() as session:
        row = (
            await session.scalars(
                select(AgentMemoryStore).where(
                    AgentMemoryStore.tenant_id == tenant,
                    AgentMemoryStore.memory_store_id == ids["agent"],
                )
            )
        ).one()
        row.memory_store_id = "memstore_new"
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    with pytest.raises(PurgeRefused, match="remain incomplete"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["agent"] in state.stores
    assert (
        next(e for e in json.loads(path.read_text())["entries"] if e["store_id"] == ids["agent"])[
            "state"
        ]
        == "row_changed"
    )
    async with rt.sessionmaker.begin() as session:
        row = (
            await session.scalars(
                select(AgentMemoryStore).where(
                    AgentMemoryStore.tenant_id == tenant,
                    AgentMemoryStore.memory_store_id == "memstore_new",
                )
            )
        ).one()
        row.memory_store_id = ids["agent"]
    await _rerun_leaves_review_untouched(rt, path, tenant, state, db_session.bind.sync_connection)
    assert ids["agent"] in state.stores
    async with rt.sessionmaker() as session:
        row = (
            await session.scalars(
                select(AgentMemoryStore).where(
                    AgentMemoryStore.tenant_id == tenant,
                    AgentMemoryStore.memory_store_id == ids["agent"],
                )
            )
        ).one()
        assert row.memory_store_id == ids["agent"]
    with pytest.raises(PurgeRefused, match='"incomplete": 1') as failure:
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    assert '"unexpected_rows": 2' in str(failure.value)


async def test_provider_failure_resumes_from_file(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    path = tmp_path / "resume.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    state.delete_failures.add(ids["room"])
    with pytest.raises(PurgeRefused, match="remain incomplete"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    checkpoint = json.loads(path.read_text())
    checkpoint_states = {entry["store_id"]: entry["state"] for entry in checkpoint["entries"]}
    assert checkpoint_states[ids["room"]] == "delete_sent_unknown"
    assert {
        store_id for store_id, entry_state in checkpoint_states.items() if entry_state == "done"
    } == {ids["agent"], ids["personal"], ids["moved"], "memstore_missing"}
    assert set(state.stores) == {
        ids["room"],
        ids["provider_only"],
        ids["unknown_only"],
        ids["wrong"],
        ids["other_store"],
    }
    async with rt.sessionmaker() as session:
        assert {
            row.memory_store_id
            for row in (await session.scalars(select(AgentChannelMemoryStore))).all()
        } == {ids["room"]}
    await _apply_with_review(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["room"] not in state.stores
    with pytest.raises(PurgeRefused, match='"inventory_still_found": 3'):
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)


async def test_provider_in_use_refusal_leaves_only_that_store_for_retry(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    path = tmp_path / "in-use.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    state.delete_in_use.add(ids["room"])
    with pytest.raises(PurgeRefused, match="3 inventory entries remain incomplete \\(1 in use\\)"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    saved = json.loads(path.read_text())
    assert {e["store_id"] for e in saved["entries"] if e["state"] == "in_use"} == {ids["room"]}
    assert ids["agent"] not in state.stores
    async with rt.sessionmaker() as session:
        assert (
            await session.scalars(select(AgentChannelMemoryStore))
        ).one().memory_store_id == ids["room"]
    with pytest.raises(PurgeRefused, match='"in_use_stores": 1'):
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    state.delete_in_use.clear()
    await _apply_with_review(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["room"] not in state.stores


@pytest.mark.parametrize(
    "blocker", ["switch_on", "switch_unlocked", "erasure", "retirement", "age"]
)
async def test_in_use_retry_requires_delete_preconditions_while_verified_gone_finishes(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    blocker: str,
) -> None:
    from datetime import timedelta

    tenant = await make_tenant(db_session, workspace_id=f"retry-{blocker}")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    stores = [
        await rt.anthropic.beta.memory_stores.create(
            name=f"retry-{index}", metadata={"daimon_tenant": str(tenant.id)}
        )
        for index in range(2)
    ]
    db_session.add_all(
        AgentMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=store.id)
        for store in stores
    )
    own_store = SelfHostedMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), scope="shared")
    db_session.add(own_store)
    await db_session.flush()
    db_session.add(
        SelfHostedMemory(
            store_id=own_store.id,
            tenant_id=tenant.id,
            path="/still-here.md",
            content="still here",
            content_sha256=content_sha256("still here"),
        )
    )
    await db_session.commit()
    path = tmp_path / "retry.json"
    await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    saved = json.loads(path.read_text())
    by_id = {entry["store_id"]: entry for entry in saved["entries"]}
    by_id[stores[0].id]["state"] = "in_use"
    by_id[stores[1].id]["state"] = "verified_gone"
    by_id[stores[1].id]["checked_provider_delete"] = True
    await rt.anthropic.beta.memory_stores.delete(stores[1].id)
    if blocker in ("switch_on", "switch_unlocked"):
        rt.settings.features["memory_shared"] = "on" if blocker == "switch_on" else "off"
        expected = "off and locked"
    elif blocker == "age":
        saved["created_at"] = (datetime.now(UTC) - timedelta(hours=25)).isoformat()
        expected = "older than 24 hours"
    else:
        async with rt.sessionmaker.begin() as session:
            if blocker == "erasure":
                session.add(
                    ErasureWork(
                        request_id=uuid.uuid4(),
                        account_id=uuid.uuid4(),
                        workspace="test",
                        server="test",
                        issuer="test",
                        origin="test",
                        op="erase",
                    )
                )
                expected = "1 erasure jobs"
            else:
                session.add(TenantRetirement(tenant_id=tenant.id, pending={}))
                expected = "1 workspace retirements"
    path.write_text(json.dumps(saved))
    deletes_before = list(state.delete_calls)
    with pytest.raises(PurgeRefused, match=expected):
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert state.delete_calls == deletes_before
    assert stores[0].id in state.stores
    assert stores[1].id not in state.stores
    assert {
        entry["store_id"]: entry["state"] for entry in json.loads(path.read_text())["entries"]
    } == {
        stores[0].id: "in_use",
        stores[1].id: "done",
    }
    async with rt.sessionmaker() as session:
        rows = (await session.scalars(select(AgentMemoryStore))).all()
        assert [row.memory_store_id for row in rows] == [stores[0].id]
        assert await session.get(SelfHostedMemoryStore, own_store.id) is not None
        assert (await session.scalars(select(SelfHostedMemory))).one().store_id == own_store.id
    assert json.loads(path.read_text())["selfhosted_entries"][0]["state"] == "pending"


@pytest.mark.parametrize(
    "blocker", ["age", "switch_on", "switch_unlocked", "erasure", "retirement"]
)
async def test_every_saved_action_and_class_uses_the_delete_gate(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    blocker: str,
) -> None:
    """The matrix comes from the action table, including states with no action."""
    from datetime import timedelta

    from daimon.adapters.cli.commands.memory_purge import _STATE_TABLE, _TARGET_CLASSES

    rt, provider_state, tenant, _, ids = await _plant(db_session, db_session_factory)
    own = SelfHostedMemoryStore(tenant_id=tenant, agent_id=uuid.uuid4(), scope="shared")
    db_session.add(own)
    await db_session.flush()
    db_session.add(
        SelfHostedMemory(
            store_id=own.id,
            tenant_id=tenant,
            path="/GATE-PATH",
            content="GATE-CONTENT",
            content_sha256=content_sha256("GATE-CONTENT"),
        )
    )
    await db_session.commit()
    path = tmp_path / "gate-matrix.json"
    source = await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    samples = {
        name: next(entry for entry in source["entries"] if entry["store_id"] == ids[store])
        for name, store in (
            ("deletable_row", "agent"),
            ("deletable_move", "moved"),
        )
    }
    samples["already_gone"] = next(
        entry for entry in source["entries"] if entry["class"] == "already_gone"
    )
    assert set(samples) == _TARGET_CLASSES
    original_stores = {key: dict(value) for key, value in provider_state.stores.items()}
    if blocker == "age":
        source["created_at"] = (datetime.now(UTC) - timedelta(hours=25)).isoformat()
    elif blocker in ("switch_on", "switch_unlocked"):
        rt.settings.features["memory_shared"] = "on" if blocker == "switch_on" else "off"
    else:
        async with rt.sessionmaker.begin() as session:
            if blocker == "erasure":
                session.add(
                    ErasureWork(
                        request_id=uuid.uuid4(),
                        account_id=uuid.uuid4(),
                        workspace="test",
                        server="test",
                        issuer="test",
                        origin="test",
                        op="erase",
                    )
                )
            else:
                session.add(TenantRetirement(tenant_id=tenant, pending={}))
    connection = cast(AsyncConnection, db_session.bind).sync_connection
    assert connection is not None
    sql_deletes: list[str] = []

    def observe(_conn: object, _cursor: object, statement: str, *args: object) -> None:
        if statement.lstrip().upper().startswith("DELETE"):
            sql_deletes.append(statement)

    event.listen(connection, "before_cursor_execute", observe)
    try:
        table_cases = [
            (entry_class, state, checked, rule)
            for (entry_class, state, checked), rule in _STATE_TABLE.items()
            if entry_class in samples
        ]
        assert table_cases
        for entry_class, saved_state, checked, rule in table_cases:
            sample = samples[entry_class]
            for provider_absent in (False, True):
                if entry_class == "already_gone" and not provider_absent:
                    continue
                if saved_state == "verified_gone" and not provider_absent:
                    continue  # A reappeared store changes the entry, without a delete.
                if checked and provider_absent and rule.action in ("retry", "finish"):
                    continue  # The command's checked delete earned the finish exemption.
                entry = dict(
                    sample,
                    **{
                        "class": entry_class,
                        "state": saved_state,
                        "checked_provider_delete": checked,
                    },
                )
                provider_state.stores.update(original_stores)
                if provider_absent:
                    provider_state.stores.pop(entry["store_id"], None)
                source["entries"] = [entry]
                path.write_text(json.dumps(source))
                before_provider = len(provider_state.delete_calls)
                sql_deletes.clear()
                for _ in range(2):
                    try:
                        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
                    except PurgeRefused as refusal:
                        message = str(refusal)
                        assert entry["store_id"] not in message
                        assert "GATE-PATH" not in message and "GATE-CONTENT" not in message
                        assert str(path) not in message
                    loaded = _load(path)
                    assert len(loaded["entries"]) == 1
                    if checked and not provider_absent and rule.action in ("retry", "finish"):
                        assert not loaded["entries"][0]["checked_provider_delete"]
                    assert provider_state.delete_calls[before_provider:] == []
                    assert not sql_deletes, (
                        entry_class,
                        saved_state,
                        checked,
                        blocker,
                        provider_absent,
                        sql_deletes,
                    )
    finally:
        event.remove(connection, "before_cursor_execute", observe)


@pytest.mark.parametrize("surface", ["provider_pacing", "own_store_lock"])
async def test_delete_check_follows_its_controlled_wait(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    surface: str,
) -> None:
    from datetime import timedelta

    import daimon.adapters.cli.commands.memory_purge as purge

    tenant = await make_tenant(db_session, workspace_id=f"late-{surface}")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    if surface == "provider_pacing":
        store = await rt.anthropic.beta.memory_stores.create(
            name="late", metadata={"daimon_tenant": str(tenant.id)}
        )
        db_session.add(
            AgentMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=store.id)
        )
    else:
        own = SelfHostedMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), scope="shared")
        db_session.add(own)
    await db_session.commit()
    path = tmp_path / "late.json"
    saved = await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    started = datetime.now(UTC)
    saved["created_at"] = (started - timedelta(hours=24) + timedelta(seconds=1)).isoformat()
    path.write_text(json.dumps(saved))
    clock = {"now": started}

    class MovingDatetime(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:
            return clock["now"]

    monkeypatch.setattr(purge, "datetime", MovingDatetime)
    connection = cast(AsyncConnection, db_session.bind).sync_connection
    assert connection is not None
    sql_deletes: list[str] = []

    def observe(_conn: object, _cursor: object, statement: str, *args: object) -> None:
        if statement.lstrip().upper().startswith("DELETE"):
            sql_deletes.append(statement)

    def finish_lock_wait(_conn: object, _cursor: object, statement: str, *args: object) -> None:
        if surface == "own_store_lock" and "FOR UPDATE" in statement.upper():
            clock["now"] = started + timedelta(seconds=2)

    event.listen(connection, "before_cursor_execute", observe)
    if surface == "own_store_lock":
        event.listen(connection, "after_cursor_execute", finish_lock_wait)
    if surface == "provider_pacing":
        original_pace = purge._Provider._pace
        calls = 0

        async def pace_then_advance(provider: purge._Provider) -> None:
            nonlocal calls
            await original_pace(provider)
            calls += 1
            if calls == 2:
                clock["now"] = started + timedelta(seconds=2)

        monkeypatch.setattr(purge._Provider, "_pace", pace_then_advance)
    try:
        with pytest.raises(PurgeRefused, match="older than 24 hours"):
            await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    finally:
        event.remove(connection, "before_cursor_execute", observe)
        if surface == "own_store_lock":
            event.remove(connection, "after_cursor_execute", finish_lock_wait)
    assert not sql_deletes
    assert not state.delete_calls
    entry = json.loads(path.read_text())[
        "entries" if surface == "provider_pacing" else "selfhosted_entries"
    ][0]
    assert entry["state"] == "pending"


async def test_provider_delete_request_has_no_automatic_retry(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    path = tmp_path / "one-attempt.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    # The stand-in's in-use response is HTTP 409, which the SDK retries by
    # default. A zero timing constant keeps a broken version fast too.
    monkeypatch.setattr("anthropic._base_client.INITIAL_RETRY_DELAY", 0)
    state.delete_in_use.add(ids["agent"])
    with pytest.raises(PurgeRefused, match="incomplete"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert state.delete_calls.count(ids["agent"]) == 1


async def test_selfhosted_memory_counts_deletes_files_first_and_verifies_by_workspace(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await make_tenant(db_session, workspace_id="own-memory")
    other = await make_tenant(db_session, workspace_id="other-own-memory")
    own = [
        SelfHostedMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), scope="shared"),
        SelfHostedMemoryStore(
            tenant_id=tenant.id,
            agent_id=uuid.uuid4(),
            scope="personal:test",
            account_id=uuid.uuid4(),
            archived_at=datetime.now(UTC),
        ),
    ]
    another = SelfHostedMemoryStore(tenant_id=other.id, agent_id=uuid.uuid4(), scope="shared")
    db_session.add_all([*own, another])
    await db_session.flush()
    for index, store in enumerate([*own, another]):
        content = f"PLANTED-SELFHOSTED-CONTENT-{index}"
        db_session.add(
            SelfHostedMemory(
                store_id=store.id,
                tenant_id=store.tenant_id,
                path=f"/PLANTED-SELFHOSTED-PATH-{index}.md",
                content=content,
                content_sha256=content_sha256(content),
            )
        )
    await db_session.commit()
    rt = _runtime(db_session_factory, FakeMemoryStoreState())
    path = tmp_path / "selfhosted.json"
    data = await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert {entry["store_id"] for entry in data["selfhosted_entries"]} == {
        str(store.id) for store in own
    }
    console = Console(record=True)
    print_counts(console, data, as_json=True)
    output = console.export_text()
    human_console = Console(record=True)
    print_counts(human_console, data, as_json=False)
    human_output = human_console.export_text()
    for store in [*own, another]:
        assert str(store.id) not in output
        assert str(store.id) not in human_output
    assert f"selfhosted_memory  {tenant.id}  2  2" in human_output
    assert [
        (row["workspace_id"], row["stores"], row["files"], row["not_started"])
        for row in json.loads(output)["selfhosted"]
    ] == [(str(tenant.id), 2, 2, 2)]
    all_path = tmp_path / "selfhosted-all.json"
    all_data = await inventory(rt, all_path, workspace_id=None, all_workspaces=True)
    all_console = Console(record=True)
    print_counts(all_console, all_data, as_json=True)
    all_output = all_console.export_text()
    assert all(str(store.id) not in all_output for store in [*own, another])
    assert [
        (row["workspace_id"], row["stores"], row["files"], row["not_started"])
        for row in json.loads(all_output)["selfhosted"]
    ] == sorted(
        [
            (str(tenant.id), 2, 2, 2),
            (str(other.id), 1, 1, 1),
        ],
        key=lambda row: row[0],
    )
    for marker in ("PLANTED-SELFHOSTED-PATH", "PLANTED-SELFHOSTED-CONTENT"):
        assert marker not in output
        assert marker not in human_output
        assert marker not in path.read_text()
        assert marker not in all_path.read_text()
    for entry in data["selfhosted_entries"]:
        for file_id in entry["file_ids"]:
            assert file_id not in output
            assert file_id not in human_output
    assert all(
        file_id not in all_output
        for entry in all_data["selfhosted_entries"]
        for file_id in entry["file_ids"]
    )
    with pytest.raises(PurgeRefused, match='"selfhosted_memories": 2'):
        await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)

    rt.settings.features["memory_shared"] = "off"
    with pytest.raises(PurgeRefused, match="off and locked"):
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert all(entry["state"] == "pending" for entry in data["selfhosted_entries"])
    rt.settings.features["memory_shared"] = "off:locked"

    deletes: list[str] = []

    def record_delete(_conn: object, _cursor: object, statement: str, *args: object) -> None:
        if statement.lstrip().upper().startswith("DELETE FROM SELFHOSTED_"):
            deletes.append(statement)

    connection = cast(AsyncConnection, db_session.bind).sync_connection
    assert connection is not None
    event.listen(connection, "before_cursor_execute", record_delete)
    try:
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    finally:
        event.remove(connection, "before_cursor_execute", record_delete)
    assert ["selfhosted_memories" in statement for statement in deletes] == [True, False] * 2
    assert all(
        entry["state"] == "done" for entry in json.loads(path.read_text())["selfhosted_entries"]
    )
    proof = await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert proof["selfhosted_stores"] == proof["selfhosted_memories"] == 0
    async with rt.sessionmaker() as session:
        assert [row.id for row in (await session.scalars(select(SelfHostedMemoryStore))).all()] == [
            another.id
        ]
        assert len((await session.scalars(select(SelfHostedMemory))).all()) == 1

    late = SelfHostedMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), scope="shared")
    db_session.add(late)
    await db_session.flush()
    db_session.add(
        SelfHostedMemory(
            store_id=late.id,
            tenant_id=tenant.id,
            path="/late.md",
            content="late",
            content_sha256=content_sha256("late"),
        )
    )
    await db_session.commit()
    with pytest.raises(PurgeRefused, match='"selfhosted_memories": 1'):
        await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)
    async with rt.sessionmaker.begin() as session:
        await session.execute(delete(SelfHostedMemory).where(SelfHostedMemory.store_id == late.id))
    with pytest.raises(PurgeRefused, match='"selfhosted_stores": 1'):
        await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)
    async with rt.sessionmaker.begin() as session:
        await session.execute(
            delete(SelfHostedMemoryStore).where(SelfHostedMemoryStore.id == late.id)
        )
    proof = await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert proof["selfhosted_stores"] == proof["selfhosted_memories"] == 0


@pytest.mark.parametrize("replacement", [False, True])
async def test_selfhosted_file_id_change_is_inert_on_rerun(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    replacement: bool,
) -> None:
    tenant = await make_tenant(db_session, workspace_id=f"file-change-{replacement}")
    store = SelfHostedMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), scope="shared")
    db_session.add(store)
    await db_session.flush()
    original = SelfHostedMemory(
        tenant_id=tenant.id,
        store_id=store.id,
        path="/old.md",
        content="old",
        content_sha256=content_sha256("old"),
    )
    db_session.add(original)
    await db_session.commit()
    rt = _runtime(db_session_factory, FakeMemoryStoreState())
    path = tmp_path / "file-change.json"
    data = await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert data["selfhosted_entries"][0]["file_ids"] == [str(original.id)]
    if replacement:
        await db_session.execute(delete(SelfHostedMemory).where(SelfHostedMemory.id == original.id))
    added = SelfHostedMemory(
        tenant_id=tenant.id,
        store_id=store.id,
        path="/added.md",
        content="added",
        content_sha256=content_sha256("added"),
    )
    db_session.add(added)
    await db_session.commit()
    expected_ids = {added.id} if replacement else {original.id, added.id}
    deletes: list[str] = []

    def record_delete(_conn: object, _cursor: object, statement: str, *args: object) -> None:
        if statement.lstrip().upper().startswith("DELETE FROM SELFHOSTED_"):
            deletes.append(statement)

    connection = cast(AsyncConnection, db_session.bind).sync_connection
    assert connection is not None
    event.listen(connection, "before_cursor_execute", record_delete)
    try:
        for _ in range(2):
            with pytest.raises(PurgeRefused, match="remain incomplete"):
                await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
            assert json.loads(path.read_text())["selfhosted_entries"][0]["state"] == "changed"
    finally:
        event.remove(connection, "before_cursor_execute", record_delete)
    assert deletes == []
    async with rt.sessionmaker() as session:
        assert await session.get(SelfHostedMemoryStore, store.id) is not None
        assert set((await session.scalars(select(SelfHostedMemory.id))).all()) == expected_ids


@pytest.mark.parametrize("surface", ["provider", "selfhosted"])
@pytest.mark.parametrize("blocker", ["age", "pending_work", "switch_unlocked"])
async def test_each_delete_rechecks_preconditions_between_entries(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    surface: str,
    blocker: str,
) -> None:
    from datetime import timedelta

    tenant = await make_tenant(db_session, workspace_id=f"boundary-{surface}-{blocker}")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    if surface == "provider":
        for index in range(2):
            store = await rt.anthropic.beta.memory_stores.create(
                name=f"boundary-{index}", metadata={"daimon_tenant": str(tenant.id)}
            )
            db_session.add(
                AgentMemoryStore(
                    tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=store.id
                )
            )
    else:
        db_session.add_all(
            SelfHostedMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), scope="shared")
            for _ in range(2)
        )
    await db_session.commit()
    path = tmp_path / "between.json"
    saved = await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    entries = saved["entries"] if surface == "provider" else saved["selfhosted_entries"]
    assert len(entries) == 2
    reason = {
        "age": "older than 24 hours",
        "pending_work": "1 erasure jobs",
        "switch_unlocked": "off and locked",
    }[blocker]
    connection = cast(AsyncConnection, db_session.bind).sync_connection
    assert connection is not None
    if blocker == "age":
        started = datetime.now(UTC)
        saved["created_at"] = (started - timedelta(hours=24) + timedelta(seconds=1)).isoformat()

        class MovingDatetime(datetime):
            ticks = iter((started, started, started + timedelta(seconds=2)))

            @classmethod
            def now(cls, tz: object = None) -> datetime:
                return next(cls.ticks)

        monkeypatch.setattr("daimon.adapters.cli.commands.memory_purge.datetime", MovingDatetime)
    else:
        target = (
            "delete from agent_memory_store"
            if surface == "provider"
            else "delete from selfhosted_memory_stores"
        )
        fired = False

        def after_first_delete(
            conn: object, _cursor: object, statement: str, *args: object
        ) -> None:
            nonlocal fired
            if fired or target not in statement.lower():
                return
            fired = True
            if blocker == "switch_unlocked":
                rt.settings.features["memory_shared"] = "off"
            else:
                conn.execute(
                    insert(ErasureWork).values(
                        request_id=uuid.uuid4(),
                        account_id=uuid.uuid4(),
                        workspace="test",
                        server="test",
                        issuer="test",
                        origin="test",
                        op="erase",
                    )
                )

        event.listen(connection, "after_cursor_execute", after_first_delete)
    path.write_text(json.dumps(saved))
    try:
        with pytest.raises(PurgeRefused, match=reason) as failure:
            await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    finally:
        if blocker != "age":
            event.remove(connection, "after_cursor_execute", after_first_delete)
    assert "Deletion refused:" in str(failure.value)
    persisted = json.loads(path.read_text())
    entries = persisted["entries"] if surface == "provider" else persisted["selfhosted_entries"]
    assert [entry["state"] for entry in entries] == ["done", "pending"]
    if surface == "provider":
        assert state.delete_calls == [entries[0]["store_id"]]
        assert entries[1]["store_id"] in state.stores
    else:
        async with rt.sessionmaker() as session:
            remaining = set((await session.scalars(select(SelfHostedMemoryStore.id))).all())
        assert remaining == {uuid.UUID(entries[1]["store_id"])}
    if blocker == "age":
        monkeypatch.setattr("daimon.adapters.cli.commands.memory_purge.datetime", datetime)
        path = tmp_path / "fresh.json"
        await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    elif blocker == "pending_work":
        async with rt.sessionmaker.begin() as session:
            await session.execute(delete(ErasureWork))
    else:
        rt.settings.features["memory_shared"] = "off:locked"
    await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    proof = await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert proof["incomplete"] == proof["rows_left"] == proof["selfhosted_stores"] == 0


async def test_changed_store_metadata_is_skipped(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    rt, state, tenant, other, ids = await _plant(db_session, db_session_factory)
    path = tmp_path / "changed.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    state.stores[ids["agent"]]["metadata"]["daimon_tenant"] = str(other)
    with pytest.raises(PurgeRefused, match="remain incomplete"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["agent"] in state.stores
    assert (
        next(e for e in json.loads(path.read_text())["entries"] if e["store_id"] == ids["agent"])[
            "state"
        ]
        == "changed"
    )
    review_console = Console(record=True)
    print_counts(review_console, _load(path), as_json=True)
    assert (
        next(
            row
            for row in json.loads(review_console.export_text())["stores"]
            if row["workspace_id"] == "TOTAL"
        )["review"]
        >= 1
    )
    state.stores[ids["agent"]]["metadata"]["daimon_tenant"] = str(tenant)
    await _rerun_leaves_review_untouched(rt, path, tenant, state, db_session.bind.sync_connection)
    async with rt.sessionmaker() as session:
        assert (
            await session.scalars(
                select(AgentMemoryStore).where(
                    AgentMemoryStore.tenant_id == tenant,
                    AgentMemoryStore.memory_store_id == ids["agent"],
                )
            )
        ).one()
    with pytest.raises(PurgeRefused, match='"incomplete": 1') as failure:
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    assert '"inventory_still_found": 4' in str(failure.value)


async def test_verify_detects_reappeared_store(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    path = tmp_path / "verify.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    old = dict(state.stores[ids["agent"]])
    await _apply_with_review(rt, path, workspace_id=tenant, all_workspaces=False)
    with pytest.raises(PurgeRefused, match="Verification failed") as before:
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    before_report = json.loads(str(before.value).removeprefix("Verification failed: "))
    assert before_report["deleted_fetched"] == 4
    assert before_report["already_gone_fetched"] == 1
    state.stores[ids["agent"]] = old
    with pytest.raises(PurgeRefused, match="Verification failed") as failure:
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    report = json.loads(str(failure.value).removeprefix("Verification failed: "))
    assert report["deleted_fetched"] == 3
    assert report["already_gone_fetched"] == 1


@pytest.mark.parametrize("all_workspaces", [False, True])
async def test_verify_reports_store_created_after_inventory_for_local_workspace(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    all_workspaces: bool,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="new-after-inventory")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    original = await rt.anthropic.beta.memory_stores.create(
        name="original", metadata={"daimon_tenant": str(tenant.id)}
    )
    db_session.add(
        AgentMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=original.id)
    )
    await db_session.commit()
    path = tmp_path / "new-store.json"
    selected = None if all_workspaces else tenant.id
    await inventory(rt, path, workspace_id=selected, all_workspaces=all_workspaces)
    await apply(rt, path, workspace_id=selected, all_workspaces=all_workspaces)
    assert (await verify(rt, path, workspace_id=selected, all_workspaces=all_workspaces))[
        "appeared_after_inventory"
    ] == 0
    new = await rt.anthropic.beta.memory_stores.create(
        name="new", metadata={"daimon_tenant": str(tenant.id)}
    )
    with pytest.raises(PurgeRefused, match="Verification failed") as failure:
        await verify(rt, path, workspace_id=selected, all_workspaces=all_workspaces)
    report = json.loads(
        str(failure.value).removeprefix("Verification failed: ").split(" Newly appeared", 1)[0]
    )
    assert report["appeared_after_inventory"] == 1
    assert new.id not in str(failure.value)
    assert "new" not in str(failure.value)
    assert str(path) not in str(failure.value)
    assert "appeared_after_inventory_ids" not in report
    assert "owner-only inventory file's appeared_after_inventory_ids field" in str(failure.value)
    assert json.loads(path.read_text())["appeared_after_inventory_ids"] == [new.id]
    assert new.id in state.stores


@pytest.mark.parametrize("all_workspaces", [False, True])
async def test_verify_counts_new_store_without_owner_evidence(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    all_workspaces: bool,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="unowned-after-inventory")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    path = tmp_path / "unowned.json"
    selected = None if all_workspaces else tenant.id
    await inventory(rt, path, workspace_id=selected, all_workspaces=all_workspaces)
    await rt.anthropic.beta.memory_stores.create(name="no metadata")
    if all_workspaces:
        with pytest.raises(PurgeRefused, match='"no_owner_evidence": 1'):
            await verify(rt, path, workspace_id=selected, all_workspaces=all_workspaces)
    else:
        report = await verify(rt, path, workspace_id=selected, all_workspaces=all_workspaces)
        assert report["no_owner_evidence"] == 1
        assert report["appeared_after_inventory"] == 0


async def test_verify_reports_new_move_record_store_without_metadata(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    await make_tenant(db_session, workspace_id="new-move-store")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    path = tmp_path / "new-move.json"
    await inventory(rt, path, workspace_id=None, all_workspaces=True)
    new = await rt.anthropic.beta.memory_stores.create(name="new move")
    async with rt.sessionmaker.begin() as session:
        session.add(WorkspaceMoveMap(kind="memory_store", old_id="memstore_prior", new_id=new.id))
    with pytest.raises(PurgeRefused, match="Verification failed") as failure:
        await verify(rt, path, workspace_id=None, all_workspaces=True)
    report = json.loads(
        str(failure.value).removeprefix("Verification failed: ").split(" Newly appeared", 1)[0]
    )
    assert report["appeared_after_inventory"] == 1
    assert "owner-only inventory file's appeared_after_inventory_ids field" in str(failure.value)
    assert new.id not in str(failure.value)
    assert json.loads(path.read_text())["appeared_after_inventory_ids"] == [new.id]
    assert report["no_owner_evidence"] == 0


async def test_verify_rechecks_already_gone_and_full_pointer_bindings(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    path = tmp_path / "gone-reappeared.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    await _apply_with_review(rt, path, workspace_id=tenant, all_workspaces=False)
    state.stores["memstore_missing"] = dict(state.stores[ids["wrong"]], id="memstore_missing")
    async with rt.sessionmaker.begin() as session:
        session.add(
            AgentMemoryStore(tenant_id=tenant, agent_id=uuid.uuid4(), memory_store_id=ids["wrong"])
        )
    with pytest.raises(PurgeRefused, match="Verification failed") as failure:
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    assert '"unexpected_rows": 2' in str(failure.value)
    assert '"inventory_still_found": 4' in str(failure.value)
    assert '"listed_ids_remaining": 4' in str(failure.value)


async def test_provider_listing_reads_archived_and_all_pages() -> None:
    from daimon.core.workspace_move_copy import Workspace

    state = FakeMemoryStoreState()
    seen: list[httpx.Request] = []
    handler = make_fake_memory_store_handler(state)

    def recorded(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return handler(request)

    client = build_fake_anthropic(recorded)
    first = await client.beta.memory_stores.create(name="first", description="test")
    for number in range(101):
        store = dict(state.stores[first.id])
        store["id"] = f"memstore_extra_{number}"
        store["archived_at"] = store["created_at"]
        state.stores[store["id"]] = store
    listed = await Workspace.of(client).memory_stores(include_archived=True)
    assert len(listed) == 102
    list_calls = [
        request
        for request in seen
        if request.url.path == "/v1/memory_stores" and request.method == "GET"
    ]
    assert len(list_calls) == 2
    assert all(request.url.params.get("include_archived") == "true" for request in list_calls)
    assert list_calls[1].url.params.get("page") == "100"


async def test_world_readable_inventory_is_refused_before_apply_or_verify(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, _, _ = await _plant(db_session, db_session_factory)
    path = tmp_path / "readable.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    path.chmod(0o644)
    with pytest.raises(PurgeRefused, match="accessible by other users"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    with pytest.raises(PurgeRefused, match="accessible by other users"):
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    assert len(state.stores) == 8


@pytest.mark.parametrize("switch_value", ["on", "off"])
async def test_apply_refuses_wrong_key_age_and_unlocked_switch(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    switch_value: str,
) -> None:
    from datetime import UTC, datetime, timedelta

    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    rt, state, tenant, _, _ = await _plant(db_session, db_session_factory)
    path = tmp_path / "guards.json"
    with pytest.raises(PurgeRefused, match="Choose"):
        await inventory(rt, path, workspace_id=None, all_workspaces=False)
    with pytest.raises(PurgeRefused, match="Choose"):
        await inventory(rt, path, workspace_id=tenant, all_workspaces=True)
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    with pytest.raises(PurgeRefused, match="Choose"):
        await apply(rt, path, workspace_id=None, all_workspaces=False)
    with pytest.raises(PurgeRefused, match="Choose"):
        await verify(rt, path, workspace_id=None, all_workspaces=False)
    with pytest.raises(PurgeRefused, match="key or endpoint"):
        await apply(
            _runtime(db_session_factory, state, key="another-key"),
            path,
            workspace_id=tenant,
            all_workspaces=False,
        )
    saved = json.loads(path.read_text())
    saved["created_at"] = (datetime.now(UTC) - timedelta(hours=25)).isoformat()
    path.write_text(json.dumps(saved))
    with pytest.raises(PurgeRefused, match="older than 24 hours"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    saved["created_at"] = datetime.now(UTC).isoformat()
    path.write_text(json.dumps(saved))
    rt.settings.features["memory_shared"] = switch_value
    with pytest.raises(PurgeRefused, match="off and locked"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert len(state.stores) == 8


@pytest.mark.parametrize("spelling", ["disabled", " OFF:LOCKED "])
async def test_apply_accepts_locked_off_switch_spellings(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    spelling: str,
) -> None:
    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    rt.settings.features["memory_shared"] = spelling
    path = tmp_path / "spelling.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    await _apply_with_review(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["agent"] not in state.stores


async def test_acknowledged_erasure_history_does_not_block_apply(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    async with rt.sessionmaker.begin() as session:
        session.add(
            ErasureWork(
                request_id=uuid.uuid4(),
                account_id=None,
                workspace="old",
                server="test",
                issuer="test",
                origin="test",
                op="erase",
                acknowledged_by="operator",
                acknowledged_at=datetime.now(UTC),
            )
        )
    path = tmp_path / "acknowledged.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    await _apply_with_review(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["agent"] not in state.stores


@pytest.mark.parametrize("boundary", ["after_delete", "before_commit", "after_commit"])
@pytest.mark.parametrize("replacement", [False, True])
async def test_restart_after_each_delete_boundary_preserves_replacement(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    boundary: str,
    replacement: bool,
) -> None:
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    tenant = await make_tenant(db_session, workspace_id=f"restart-{boundary}")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    agent_id = uuid.uuid4()
    store = await rt.anthropic.beta.memory_stores.create(
        name="restart", metadata={"daimon_tenant": str(tenant.id)}
    )
    db_session.add(
        AgentMemoryStore(tenant_id=tenant.id, agent_id=agent_id, memory_store_id=store.id)
    )
    await db_session.commit()
    path = tmp_path / "restart.json"
    await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    connection = db_session.bind.sync_connection

    def interrupt_delete(conn: object, cursor: object, statement: str, *args: object) -> None:
        if statement.lstrip().startswith("DELETE FROM agent_memory_store"):
            raise RuntimeError("interrupted before pointer commit")

    original_replace = os.replace

    def interrupt_checkpoint(source: str, destination: str | os.PathLike[str]) -> None:
        if Path(destination) == path:
            data = json.loads(Path(source).read_text())
            if data["entries"][0]["state"] == "done":
                raise RuntimeError("interrupted after pointer commit")
        original_replace(source, destination)

    if boundary == "after_delete":
        state.delete_interruptions.add(store.id)
    elif boundary == "before_commit":
        event.listen(connection, "before_cursor_execute", interrupt_delete)
    else:
        monkeypatch.setattr(os, "replace", interrupt_checkpoint)
    try:
        with pytest.raises(
            FakeProviderInterrupted if boundary == "after_delete" else RuntimeError,
            match="interrupted",
        ):
            await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    finally:
        if boundary == "before_commit":
            event.remove(connection, "before_cursor_execute", interrupt_delete)
        if boundary == "after_commit":
            monkeypatch.setattr(os, "replace", original_replace)
    assert store.id not in state.stores
    assert state.delete_calls.count(store.id) == 1
    saved = json.loads(path.read_text())
    assert saved["entries"][0]["state"] == (
        "delete_sent_unknown" if boundary == "after_delete" else "verified_gone"
    )
    if replacement:
        async with rt.sessionmaker.begin() as session:
            row = await session.get(AgentMemoryStore, (tenant.id, agent_id))
            if row is None:
                session.add(
                    AgentMemoryStore(
                        tenant_id=tenant.id,
                        agent_id=agent_id,
                        memory_store_id="memstore_replacement",
                    )
                )
            else:
                row.memory_store_id = "memstore_replacement"
        with pytest.raises(PurgeRefused, match="remain incomplete"):
            await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
        summary = Console(record=True)
        print_counts(summary, _load(path), as_json=True)
        row_counts = next(
            row
            for row in json.loads(summary.export_text())["stores"]
            if row["workspace_id"] == str(tenant.id)
        )
        assert row_counts["review"] == 1
        assert row_counts["deleted_by_command"] == (boundary != "after_delete")
        assert row_counts["unknown_delete"] == (boundary == "after_delete")
    else:
        # Model a transient response after the SDK's own retry budget is spent.
        rt.anthropic = build_no_retry_anthropic(make_fake_memory_store_handler(state))
        state.fetch_failures.add(store.id)
        with pytest.raises(PurgeRefused, match="remain incomplete"):
            await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
        assert json.loads(path.read_text())["entries"][0]["state"] == (
            "delete_sent_unknown" if boundary == "after_delete" else "verified_gone"
        )
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert state.delete_calls.count(store.id) == 1
    async with rt.sessionmaker() as session:
        row = await session.get(AgentMemoryStore, (tenant.id, agent_id))
        if replacement:
            assert row is not None and row.memory_store_id == "memstore_replacement"
        else:
            assert row is None
    if replacement:
        with pytest.raises(PurgeRefused, match='"incomplete": 1') as failure:
            await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)
        assert '"unexpected_rows": 1' in str(failure.value)
        assert '"inventory_still_found": 0' in str(failure.value)
        assert '"listed_ids_remaining": 0' in str(failure.value)
    else:
        proof = await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)
        assert proof["incomplete"] == proof["unexpected_rows"] == 0


async def test_unknown_post_delete_fetch_keeps_the_pending_checkpoint(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await make_tenant(db_session, workspace_id="post-delete-read")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    store = await rt.anthropic.beta.memory_stores.create(
        name="post-delete", metadata={"daimon_tenant": str(tenant.id)}
    )
    db_session.add(
        AgentMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=store.id)
    )
    await db_session.commit()
    path = tmp_path / "post-delete.json"
    await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    handler = make_fake_memory_store_handler(state)
    reads = 0

    def fail_second_fetch(request: httpx.Request) -> httpx.Response:
        nonlocal reads
        if request.method == "GET" and request.url.path == f"/v1/memory_stores/{store.id}":
            reads += 1
            if reads == 3:
                return httpx.Response(
                    503,
                    json={"type": "error", "error": {"type": "api_error", "message": "transient"}},
                )
        return handler(request)

    rt.anthropic = build_no_retry_anthropic(fail_second_fetch)
    failure_console = Console(record=True, width=300)
    with pytest.raises(PurgeRefused, match="remain incomplete"):
        await apply(
            rt,
            path,
            workspace_id=tenant.id,
            all_workspaces=False,
            on_summary=lambda saved: print_counts(failure_console, saved, as_json=True),
        )
    failure_rows = json.loads(failure_console.export_text())["stores"]
    assert (
        next(row for row in failure_rows if row["workspace_id"] == "TOTAL")["delete_sent_unknown"]
        == 1
    )
    assert json.loads(path.read_text())["entries"][0]["state"] == "delete_sent_unknown"
    assert store.id not in state.stores
    assert state.delete_calls.count(store.id) == 1
    await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert state.delete_calls.count(store.id) == 1
    assert json.loads(path.read_text())["entries"][0]["state"] == "done"
    proof = await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert proof["incomplete"] == proof["rows_left"] == 0


@pytest.mark.parametrize("retry_answer", ["in_use", "unclear_kept"])
async def test_present_store_retracts_checked_delete_fact_across_runs(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    retry_answer: str,
) -> None:
    tenant = await make_tenant(db_session, workspace_id=f"retract-{retry_answer}")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    store = await rt.anthropic.beta.memory_stores.create(
        name="PLANTED-PRIVATE-NAME", metadata={"daimon_tenant": str(tenant.id)}
    )
    original = copy.deepcopy(state.stores[store.id])
    db_session.add(
        AgentMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=store.id)
    )
    await db_session.commit()
    path = tmp_path / "retract.json"
    await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    handler = make_fake_memory_store_handler(state)
    fetches = 0

    def fail_confirmation(request: httpx.Request) -> httpx.Response:
        nonlocal fetches
        if request.method == "GET" and request.url.path == f"/v1/memory_stores/{store.id}":
            fetches += 1
            if fetches == 3:
                return httpx.Response(
                    503,
                    json={"type": "error", "error": {"type": "api_error", "message": "transient"}},
                )
        return handler(request)

    rt.anthropic = build_no_retry_anthropic(fail_confirmation)
    with pytest.raises(PurgeRefused, match="remain incomplete"):
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    first = _load(path)["entries"][0]
    assert first["checked_provider_delete"] is True
    assert store.id not in state.stores

    # A store with the same id reappears. Its live presence contradicts the
    # earlier checked-delete fact, even if the next DELETE is refused or unclear.
    state.stores[store.id] = original
    rt.anthropic = build_no_retry_anthropic(handler)
    if retry_answer == "in_use":
        state.delete_in_use.add(store.id)
    else:
        state.delete_ambiguous_kept.add(store.id)
    console = Console(record=True)
    with pytest.raises(PurgeRefused, match="remain incomplete"):
        await apply(
            rt,
            path,
            workspace_id=tenant.id,
            all_workspaces=False,
            on_summary=lambda saved: print_counts(console, saved, as_json=True),
        )
    second = _load(path)["entries"][0]
    assert second["checked_provider_delete"] is False
    row = next(
        item
        for item in json.loads(console.export_text())["stores"]
        if item["workspace_id"] == str(tenant.id)
    )
    assert row["deleted_by_command"] == 0
    assert row["unknown_delete"] == int(retry_answer == "unclear_kept")
    assert store.id in state.stores
    calls = len(state.delete_calls)
    rt.settings.features["memory_shared"] = "on"
    with pytest.raises(PurgeRefused, match="off and locked"):
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert len(state.delete_calls) == calls
    async with rt.sessionmaker() as session:
        assert (await session.scalars(select(AgentMemoryStore))).one().memory_store_id == store.id


async def test_unchecked_verified_gone_is_rejected_as_unreachable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    from datetime import timedelta

    tenant = await make_tenant(db_session, workspace_id="unchecked-gone")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    store = await rt.anthropic.beta.memory_stores.create(
        name="unchecked", metadata={"daimon_tenant": str(tenant.id)}
    )
    db_session.add(
        AgentMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=store.id)
    )
    await db_session.commit()
    path = tmp_path / "unchecked.json"
    saved = await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    saved["entries"][0]["state"] = "verified_gone"
    saved["created_at"] = (datetime.now(UTC) - timedelta(hours=25)).isoformat()
    _save(path, saved)
    state.stores.pop(store.id)
    before = path.read_bytes()
    with pytest.raises(PurgeRefused, match="invalid saved entry"):
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert path.read_bytes() == before
    async with rt.sessionmaker() as session:
        assert (await session.scalars(select(AgentMemoryStore))).one().memory_store_id == store.id


async def test_old_inventory_finishes_verified_gone_but_refuses_a_new_deletion(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    from datetime import timedelta

    tenant = await make_tenant(db_session, workspace_id="old-checkpoint")
    rt_state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, rt_state)
    for _ in range(2):
        store = await rt.anthropic.beta.memory_stores.create(
            name="checkpoint", metadata={"daimon_tenant": str(tenant.id)}
        )
        db_session.add(
            AgentMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=store.id)
        )
    await db_session.commit()
    path = tmp_path / "old-checkpoint.json"
    data = await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    first, second = (entry["store_id"] for entry in data["entries"])
    connection = db_session.bind.sync_connection

    def interrupt_clear(_conn: object, _cursor: object, statement: str, *args: object) -> None:
        if statement.lstrip().startswith("DELETE FROM agent_memory_store"):
            raise RuntimeError("interrupted before pointer commit")

    event.listen(connection, "before_cursor_execute", interrupt_clear)
    try:
        with pytest.raises(RuntimeError, match="interrupted"):
            await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    finally:
        event.remove(connection, "before_cursor_execute", interrupt_clear)
    saved = json.loads(path.read_text())
    assert [entry["state"] for entry in saved["entries"]] == ["verified_gone", "pending"]
    assert saved["entries"][0]["checked_provider_delete"] is True
    assert saved["entries"][1]["checked_provider_delete"] is False
    saved["created_at"] = (datetime.now(UTC) - timedelta(hours=25)).isoformat()
    path.write_text(json.dumps(saved))
    with pytest.raises(PurgeRefused, match="older than 24 hours"):
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert [entry["state"] for entry in json.loads(path.read_text())["entries"]] == [
        "done",
        "pending",
    ]
    assert rt_state.delete_calls.count(first) == 1
    assert second not in rt_state.delete_calls
    async with rt.sessionmaker() as session:
        rows = (await session.scalars(select(AgentMemoryStore))).all()
        assert [row.memory_store_id for row in rows] == [second]


async def test_conditional_clear_miss_is_an_apply_failure(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    tenant = await make_tenant(db_session, workspace_id="clear-race")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    agent_id = uuid.uuid4()
    store = await rt.anthropic.beta.memory_stores.create(
        name="race", metadata={"daimon_tenant": str(tenant.id)}
    )
    db_session.add(
        AgentMemoryStore(tenant_id=tenant.id, agent_id=agent_id, memory_store_id=store.id)
    )
    await db_session.commit()
    path = tmp_path / "clear-race.json"
    await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    connection = db_session.bind.sync_connection

    def repoint_on_delete(conn: object, cursor: object, statement: str, *args: object) -> None:
        if statement.lstrip().startswith("DELETE FROM agent_memory_store"):
            cursor.execute(
                f"UPDATE agent_memory_store SET memory_store_id = 'memstore_replacement' "
                f"WHERE tenant_id = '{tenant.id}' AND agent_id = '{agent_id}'"
            )

    event.listen(connection, "before_cursor_execute", repoint_on_delete)
    try:
        with pytest.raises(PurgeRefused, match="1 inventory entries remain incomplete"):
            await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    finally:
        event.remove(connection, "before_cursor_execute", repoint_on_delete)
    assert store.id not in state.stores
    async with rt.sessionmaker() as session:
        row = await session.get(AgentMemoryStore, (tenant.id, agent_id))
        assert row is not None and row.memory_store_id == "memstore_replacement"
    assert json.loads(path.read_text())["entries"][0]["state"] == "row_changed"


async def test_apply_refuses_pending_work(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:

    from daimon.adapters.cli.commands.memory_purge import PurgeRefused
    from daimon.core._models import ErasureWork, TenantRetirement

    rt, state, tenant, _, _ = await _plant(db_session, db_session_factory)
    path = tmp_path / "work.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    async with rt.sessionmaker.begin() as session:
        session.add(
            ErasureWork(
                request_id=uuid.uuid4(),
                account_id=uuid.uuid4(),
                workspace="test",
                server="test",
                issuer="test",
                origin="test",
                op="erase",
            )
        )
        session.add(TenantRetirement(tenant_id=tenant, pending={}))
    with pytest.raises(PurgeRefused, match="1 erasure jobs and 1 workspace retirements"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert len(state.stores) == 8


async def test_other_workspace_pointer_prevents_unbound_deletion(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    rt, state, tenant, other, ids = await _plant(db_session, db_session_factory)
    async with rt.sessionmaker.begin() as session:
        row = (
            await session.scalars(
                select(AgentMemoryStore).where(
                    AgentMemoryStore.tenant_id == other,
                )
            )
        ).one()
        row.memory_store_id = ids["moved"]
    path = tmp_path / "other-pointer.json"
    data = await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["moved"] not in {
        entry["store_id"] for entry in data["entries"] if entry["class"] == "deletable_move"
    }
    await _apply_with_review(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["moved"] in state.stores


async def test_inventory_lists_unbound_stores_outside_selection(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    rt, state, tenant, other, _ = await _plant(db_session, db_session_factory)
    store = await rt.anthropic.beta.memory_stores.create(
        name="other workspace", metadata={"daimon_tenant": str(other)}
    )
    path = tmp_path / "outside.json"
    data = await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    found = next(entry for entry in data["entries"] if entry["store_id"] == store.id)
    assert found["class"] == "for_person_unbound"
    await _apply_with_review(rt, path, workspace_id=tenant, all_workspaces=False)
    assert store.id in state.stores
