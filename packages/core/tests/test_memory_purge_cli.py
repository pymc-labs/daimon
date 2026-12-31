"""The saved file narrows live ownership; it never grants ownership or a clear."""

from __future__ import annotations

import copy
import json
import time
import uuid
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from daimon.adapters.cli.commands.memory_purge import (
    PurgeRefused,
    apply,
    clear_missing,
    dry_run,
    inventory,
    print_counts,
    verify,
)
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core._models import (
    AgentMemoryStore,
    ErasureWork,
    SelfHostedMemory,
    SelfHostedMemoryStore,
    TenantRetirement,
    WorkspaceMoveMap,
)
from daimon.testing.factories import make_tenant
from mux.testing.drivers.anthropic.ma import (
    FakeMemoryStoreState,
    build_fake_anthropic,
    make_fake_memory_store_handler,
)
from pydantic import SecretStr
from rich.console import Console
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine


@pytest.fixture(autouse=True)
def _no_pacing(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]
    monkeypatch.setattr("daimon.adapters.cli.commands.memory_purge._MIN_REQUEST_INTERVAL", 0)


def _runtime(
    sessions: async_sessionmaker[AsyncSession],
    state: FakeMemoryStoreState,
    handler: Callable[[httpx.Request], httpx.Response] | None = None,
    features: dict[str, str] | None = None,
) -> CliRuntime:
    return cast(
        CliRuntime,
        SimpleNamespace(
            sessionmaker=sessions,
            anthropic=build_fake_anthropic(handler or make_fake_memory_store_handler(state)),
            settings=SimpleNamespace(
                anthropic=SimpleNamespace(
                    api_key=SecretStr("test-key"), base_url="https://api.test"
                ),
                features=features
                or {
                    "memory_shared": "off:locked",
                    "memory_channel": "off:locked",
                    "memory_personal": "off:locked",
                },
            ),
        ),
    )


async def _plant(
    session: AsyncSession, sessions: async_sessionmaker[AsyncSession]
) -> tuple[CliRuntime, FakeMemoryStoreState, uuid.UUID, str]:
    tenant = await make_tenant(session, workspace_id=f"purge-{uuid.uuid4()}")
    state = FakeMemoryStoreState()
    rt = _runtime(sessions, state)
    store = await rt.anthropic.beta.memory_stores.create(
        name="PLANTED-NAME",
        description="PLANTED-CONTENT",
        metadata={"daimon_tenant": str(tenant.id)},
    )
    session.add(
        AgentMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), memory_store_id=store.id)
    )
    await session.commit()
    return rt, state, tenant.id, store.id


async def _pointer_exists(sessions: async_sessionmaker[AsyncSession], store_id: str) -> bool:
    async with sessions() as session:
        return (
            await session.scalar(
                select(AgentMemoryStore.memory_store_id).where(
                    AgentMemoryStore.memory_store_id == store_id
                )
            )
            is not None
        )


def _text(report: dict[str, Any]) -> str:
    console = Console(record=True, width=160)
    print_counts(console, report, as_json=False)
    return console.export_text()


@pytest.mark.asyncio
async def test_live_inventory_apply_and_verify_including_archived(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    await rt.anthropic.beta.memory_stores.archive(store_id)
    path = tmp_path / "approved.json"
    report = await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    assert report["stores"][0]["deletable_by_row"] == 1
    assert path.stat().st_mode & 0o077 == 0
    assert store_id not in _text(report)
    assert "PLANTED-NAME" not in _text(report)
    assert all(
        marker not in json.dumps(report)
        for marker in (store_id, "PLANTED-NAME", "PLANTED-CONTENT", "PLANTED-PATH")
    )
    assert (await dry_run(rt, path, workspace_id=tenant, all_workspaces=False))["stores"]
    original = copy.deepcopy(state.stores[store_id])
    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert store_id not in state.stores
    assert not await _pointer_exists(db_session_factory, store_id)
    result = await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    assert result["rows_left"] == 0
    state.stores[store_id] = original
    with pytest.raises(PurgeRefused, match="Verification failed"):
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)


@pytest.mark.asyncio
async def test_all_workspace_run_derives_both_workspaces_from_database(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, first, first_store = await _plant(db_session, db_session_factory)
    second = await make_tenant(db_session, workspace_id=f"all-{uuid.uuid4()}")
    second_store = await rt.anthropic.beta.memory_stores.create(
        name="SECOND", metadata={"daimon_tenant": str(second.id)}
    )
    db_session.add(
        AgentMemoryStore(
            tenant_id=second.id, agent_id=uuid.uuid4(), memory_store_id=second_store.id
        )
    )
    await db_session.commit()
    path = tmp_path / "approved-all.json"
    report = await inventory(rt, path, workspace_id=None, all_workspaces=True)
    assert {row["workspace_id"] for row in report["stores"]} == {str(first), str(second.id)}
    await apply(rt, path, workspace_id=None, all_workspaces=True)
    assert set(state.delete_calls) == {first_store, second_store.id}
    assert not await _pointer_exists(db_session_factory, first_store)
    assert not await _pointer_exists(db_session_factory, second_store.id)
    await verify(rt, path, workspace_id=None, all_workspaces=True)


@pytest.mark.asyncio
async def test_provider_only_metadata_never_grants_deletion_and_outside_scope_is_kept(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    other = await make_tenant(db_session, workspace_id=f"other-{uuid.uuid4()}")
    outside = await rt.anthropic.beta.memory_stores.create(
        name="OUTSIDE", metadata={"daimon_tenant": str(other.id)}
    )
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    assert store_id not in state.stores
    assert outside.id in state.stores
    local_only = await rt.anthropic.beta.memory_stores.create(
        name="LOCAL-UNBOUND", metadata={"daimon_tenant": str(tenant)}
    )
    report = await dry_run(rt, path, workspace_id=tenant, all_workspaces=False)
    assert report["review_stores"] == 1
    assert local_only.id not in _text(report)
    assert local_only.id not in json.dumps(report)
    with pytest.raises(PurgeRefused, match="Verification failed"):
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    assert local_only.id in state.stores


@pytest.mark.asyncio
async def test_missing_row_is_printed_and_only_person_can_clear_it(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    state.stores.pop(store_id)
    report = await dry_run(rt, path, workspace_id=tenant, all_workspaces=False)
    assert report["missing_row_ids"] == [store_id]
    assert store_id in _text(report)
    with pytest.raises(PurgeRefused, match="Work remains"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert await _pointer_exists(db_session_factory, store_id)
    await clear_missing(rt, path, store_id, workspace_id=tenant, all_workspaces=False)
    assert not await _pointer_exists(db_session_factory, store_id)
    await verify(rt, path, workspace_id=tenant, all_workspaces=False)


@pytest.mark.asyncio
async def test_person_cannot_clear_found_or_repointed_row(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    with pytest.raises(PurgeRefused, match="found"):
        await clear_missing(rt, path, store_id, workspace_id=tenant, all_workspaces=False)
    state.stores.pop(store_id)
    async with db_session_factory.begin() as session:
        row = await session.scalar(
            select(AgentMemoryStore).where(AgentMemoryStore.memory_store_id == store_id)
        )
        assert row is not None
        row.memory_store_id = "replacement-marker"
    with pytest.raises(PurgeRefused, match="absent or changed"):
        await clear_missing(rt, path, store_id, workspace_id=tenant, all_workspaces=False)
    assert await _pointer_exists(db_session_factory, "replacement-marker")


@pytest.mark.asyncio
async def test_each_file_field_edit_cannot_expand_deletion(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    edits: tuple[Callable[[dict[str, Any]], object], ...] = (
        lambda value: value["approved_stores"].append(
            {"store_id": "added", "workspace_id": value["selected_workspace"]}
        ),
        lambda value: value["approved_stores"][0].update(workspace_id=str(uuid.uuid4())),
        lambda value: value["row_ids"][0].update(store_id="missing"),
        lambda value: value.update(selected_workspace=None),
        lambda value: value["own_counts"][0].update(stores=99),
        lambda value: value["approved_stores"].clear(),
        lambda value: value["notes"].append({"event": "provider_deleted", "store_id": "added"}),
    )
    started = time.monotonic()
    for edit in edits:
        rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
        path = tmp_path / f"approved-{store_id}.json"
        await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
        data = json.loads(path.read_text())
        edited = copy.deepcopy(data)
        edit(edited)
        path.write_text(json.dumps(edited))
        if edited["notes"] != data["notes"]:
            await apply(rt, path, workspace_id=tenant, all_workspaces=False)
            assert state.delete_calls == [store_id]
        else:
            with pytest.raises(PurgeRefused):
                await apply(rt, path, workspace_id=tenant, all_workspaces=False)
            assert not state.delete_calls
            assert await _pointer_exists(db_session_factory, store_id)
    assert time.monotonic() - started < 15


@pytest.mark.asyncio
async def test_derived_row_and_store_not_in_file_fail_without_deletion(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    extra = await rt.anthropic.beta.memory_stores.create(
        name="EXTRA", metadata={"daimon_tenant": str(tenant)}
    )
    db_session.add(
        AgentMemoryStore(tenant_id=tenant, agent_id=uuid.uuid4(), memory_store_id=extra.id)
    )
    await db_session.commit()
    with pytest.raises(PurgeRefused, match="take a new inventory"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert state.delete_calls == []
    assert await _pointer_exists(db_session_factory, store_id)
    assert await _pointer_exists(db_session_factory, extra.id)


@pytest.mark.asyncio
async def test_new_move_target_is_counted_and_not_deleted(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    extra = await rt.anthropic.beta.memory_stores.create(
        name="MOVED", metadata={"daimon_tenant": str(tenant)}
    )
    db_session.add(WorkspaceMoveMap(kind="memory_store", old_id="old", new_id=extra.id))
    await db_session.commit()
    report = await dry_run(rt, path, workspace_id=tenant, all_workspaces=False)
    assert report["derived_not_approved"]["stores"] == 1
    with pytest.raises(PurgeRefused, match="take a new inventory"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert state.delete_calls == []
    assert store_id in state.stores and extra.id in state.stores


@pytest.mark.asyncio
async def test_extra_own_row_is_counted_and_not_deleted(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    own_id = uuid.uuid4()
    db_session.add(
        SelfHostedMemoryStore(id=own_id, tenant_id=tenant, agent_id=uuid.uuid4(), scope="shared")
    )
    await db_session.commit()
    report = await dry_run(rt, path, workspace_id=tenant, all_workspaces=False)
    assert report["derived_not_approved"]["own_workspaces"] == 1
    with pytest.raises(PurgeRefused, match="take a new inventory"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert state.delete_calls == []
    async with db_session_factory() as session:
        assert await session.get(SelfHostedMemoryStore, own_id) is not None
    assert store_id in state.stores


@pytest.mark.asyncio
async def test_move_record_deletes_unbound_store_but_metadata_alone_does_not(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await make_tenant(db_session, workspace_id=f"move-{uuid.uuid4()}")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    moved = await rt.anthropic.beta.memory_stores.create(
        name="MOVED", metadata={"daimon_tenant": str(tenant.id)}
    )
    metadata_only = await rt.anthropic.beta.memory_stores.create(
        name="NOT-OURS", metadata={"daimon_tenant": str(tenant.id)}
    )
    db_session.add(WorkspaceMoveMap(kind="memory_store", old_id="old", new_id=moved.id))
    await db_session.commit()
    path = tmp_path / "approved.json"
    report = await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert report["stores"][0]["deletable_by_move"] == 1
    assert report["review_stores"] == 1
    with pytest.raises(PurgeRefused, match="Work remains"):
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert moved.id not in state.stores
    assert metadata_only.id in state.stores
    assert state.delete_calls == [moved.id]


@pytest.mark.asyncio
async def test_own_file_added_after_inventory_blocks_own_delete(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await make_tenant(db_session, workspace_id=f"own-{uuid.uuid4()}")
    rt = _runtime(db_session_factory, FakeMemoryStoreState())
    own = SelfHostedMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), scope="shared")
    db_session.add(own)
    await db_session.flush()
    first = SelfHostedMemory(
        tenant_id=tenant.id,
        store_id=own.id,
        path="/first",
        content="PLANTED-CONTENT",
        content_sha256="0" * 64,
    )
    db_session.add(first)
    await db_session.commit()
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    second = SelfHostedMemory(
        tenant_id=tenant.id,
        store_id=own.id,
        path="/second",
        content="PLANTED-CONTENT",
        content_sha256="0" * 64,
    )
    db_session.add(second)
    await db_session.commit()
    with pytest.raises(PurgeRefused, match="take a new inventory"):
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    async with db_session_factory() as session:
        assert await session.get(SelfHostedMemoryStore, own.id) is not None
        assert await session.get(SelfHostedMemory, first.id) is not None
        assert await session.get(SelfHostedMemory, second.id) is not None


@pytest.mark.asyncio
async def test_own_delete_checks_locked_off_switch_inside_store_transaction(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await make_tenant(db_session, workspace_id=f"own-gate-{uuid.uuid4()}")
    rt = _runtime(db_session_factory, FakeMemoryStoreState())
    own = SelfHostedMemoryStore(tenant_id=tenant.id, agent_id=uuid.uuid4(), scope="shared")
    db_session.add(own)
    await db_session.commit()
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    rt.settings.features["memory_shared"] = "off"
    with pytest.raises(PurgeRefused, match="off and locked"):
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    async with db_session_factory() as session:
        assert await session.get(SelfHostedMemoryStore, own.id) is not None
    rt.settings.features["memory_shared"] = "off:locked"
    await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)


@pytest.mark.asyncio
async def test_file_from_another_database_refuses_before_provider_call(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    bind = db_session_factory.kw["bind"]
    engine = create_async_engine(bind.engine.url.set(database="different_database"))
    try:
        other = _runtime(async_sessionmaker(engine), state)
        with pytest.raises(PurgeRefused, match="differs from the inventory"):
            await apply(other, path, workspace_id=tenant, all_workspaces=False)
        assert state.delete_calls == []
        assert await _pointer_exists(db_session_factory, store_id)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_file_permissions_refuse_before_provider_delete(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    path.chmod(0o644)
    with pytest.raises(PurgeRefused, match="accessible by other users"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert state.delete_calls == []
    assert await _pointer_exists(db_session_factory, store_id)


@pytest.mark.asyncio
async def test_provider_outcomes_use_live_truth_on_second_run(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    outcomes = (
        "accepted",
        "not_found_after_send",
        "in_use",
        "unclear_kept",
        "error_kept",
    )
    started = time.monotonic()
    for outcome in outcomes:
        rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
        path = tmp_path / f"approved-{store_id}.json"
        await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
        if outcome == "not_found_after_send":
            state.delete_ambiguous_deleted.add(store_id)
        elif outcome == "in_use":
            state.delete_in_use.add(store_id)
        elif outcome == "unclear_kept":
            state.delete_ambiguous_kept.add(store_id)
        elif outcome == "error_kept":
            state.delete_failures.add(store_id)
        if outcome in {"accepted", "not_found_after_send"}:
            report = await apply(rt, path, workspace_id=tenant, all_workspaces=False)
            assert report["run_activity"]["provider_confirmed"] == 1
            assert store_id not in state.stores
            assert not await _pointer_exists(db_session_factory, store_id)
        else:
            reports: list[dict[str, Any]] = []
            with pytest.raises(PurgeRefused):
                await apply(
                    rt, path, workspace_id=tenant, all_workspaces=False, on_summary=reports.append
                )
            assert len(reports) == 1
            assert reports[0]["run_activity"]["provider_sent"] == 1
            assert reports[0]["run_activity"]["provider_in_use"] == (outcome == "in_use")
            assert store_id in state.stores
            assert await _pointer_exists(db_session_factory, store_id)
            state.delete_in_use.discard(store_id)
            await apply(rt, path, workspace_id=tenant, all_workspaces=False)
            assert store_id not in state.stores
            assert not await _pointer_exists(db_session_factory, store_id)
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    assert time.monotonic() - started < 15


@pytest.mark.asyncio
async def test_interruption_after_send_never_auto_clears_on_rerun(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    from mux.testing.drivers.anthropic.ma import FakeProviderInterrupted

    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    state.delete_interruptions.add(store_id)
    with pytest.raises(FakeProviderInterrupted):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert store_id not in state.stores
    assert await _pointer_exists(db_session_factory, store_id)
    assert (await dry_run(rt, path, workspace_id=tenant, all_workspaces=False))[
        "missing_row_ids"
    ] == [store_id]
    with pytest.raises(PurgeRefused, match="Work remains"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert await _pointer_exists(db_session_factory, store_id)
    assert state.delete_calls == [store_id]
    await clear_missing(rt, path, store_id, workspace_id=tenant, all_workspaces=False)
    await verify(rt, path, workspace_id=tenant, all_workspaces=False)


@pytest.mark.asyncio
async def test_interruption_after_row_clear_resumes_without_a_clear(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import os

    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    original = os.replace
    saves = 0

    def fail_first(source: str | os.PathLike[str], dest: str | os.PathLike[str]) -> None:
        nonlocal saves
        saves += 1
        if saves == 1:
            raise OSError("storage failed")
        original(source, dest)

    with monkeypatch.context() as patcher:
        patcher.setattr(os, "replace", fail_first)
        with pytest.raises(PurgeRefused, match="1 pointer rows cleared"):
            await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert saves == 1
    assert store_id not in state.stores
    assert not await _pointer_exists(db_session_factory, store_id)
    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert state.delete_calls == [store_id]
    await verify(rt, path, workspace_id=tenant, all_workspaces=False)


@pytest.mark.asyncio
async def test_generated_reachable_outcome_and_interruption_sequences(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every cell reaches its named boundary before recovery is asserted."""
    import os

    outcomes = ("accepted", "not_found_after_send", "in_use", "unclear_kept", "error_kept")
    phases = ("before_send", "after_send_before_clear", "after_clear")
    cases = [
        (phase, outcome)
        for phase in phases
        for outcome in outcomes
        if phase != "after_clear" or outcome in {"accepted", "not_found_after_send"}
    ]
    assert len(cases) == 12
    case_times: list[float] = []
    for phase, outcome in cases:
        case_start = time.monotonic()
        rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
        path = tmp_path / f"matrix-{store_id}.json"
        await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
        if outcome == "not_found_after_send":
            state.delete_ambiguous_deleted.add(store_id)
        elif outcome == "in_use":
            state.delete_in_use.add(store_id)
        elif outcome == "unclear_kept":
            state.delete_ambiguous_kept.add(store_id)
        elif outcome == "error_kept":
            state.delete_failures.add(store_id)

        if phase == "before_send":
            rt.settings.features["memory_shared"] = "off"
            with pytest.raises(PurgeRefused, match="off and locked"):
                await apply(rt, path, workspace_id=tenant, all_workspaces=False)
            rt.settings.features["memory_shared"] = "off:locked"
            assert state.delete_calls == []
            assert store_id in state.stores
            assert await _pointer_exists(db_session_factory, store_id)
        else:
            if phase == "after_send_before_clear":
                base = make_fake_memory_store_handler(state)
                switches = rt.settings.features

                def lock_after_send(
                    request: httpx.Request,
                    handler: Callable[[httpx.Request], httpx.Response] = base,
                    expected: str = store_id,
                    features: dict[str, str] = switches,
                ) -> httpx.Response:
                    response = handler(request)
                    if request.method == "DELETE" and request.url.path.endswith(expected):
                        features["memory_shared"] = "off"
                    return response

                interrupted_rt = _runtime(db_session_factory, state, lock_after_send, switches)
                with pytest.raises(PurgeRefused):
                    await apply(interrupted_rt, path, workspace_id=tenant, all_workspaces=False)
                rt = _runtime(db_session_factory, state)
            else:
                original = os.replace
                saves = 0

                def fail_at_boundary(
                    source: str | os.PathLike[str],
                    dest: str | os.PathLike[str],
                    replace: Callable[
                        [str | os.PathLike[str], str | os.PathLike[str]], None
                    ] = original,
                ) -> None:
                    nonlocal saves
                    saves += 1
                    if saves == 1:
                        raise OSError("synthetic checkpoint stop")
                    replace(source, dest)

                with monkeypatch.context() as patcher:
                    patcher.setattr(os, "replace", fail_at_boundary)
                    with pytest.raises(PurgeRefused):
                        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
                assert saves == 1
            assert state.delete_calls == [store_id], (phase, outcome)
            assert await _pointer_exists(db_session_factory, store_id) == (phase != "after_clear")
            assert (store_id in state.stores) == (
                outcome in {"in_use", "unclear_kept", "error_kept"}
            )
            missing = (await dry_run(rt, path, workspace_id=tenant, all_workspaces=False))[
                "missing_row_ids"
            ]
            assert missing == (
                [store_id]
                if phase == "after_send_before_clear" and store_id not in state.stores
                else []
            )

        if await _pointer_exists(db_session_factory, store_id) and store_id not in state.stores:
            with pytest.raises(PurgeRefused, match="Work remains"):
                await apply(rt, path, workspace_id=tenant, all_workspaces=False)
            assert await _pointer_exists(db_session_factory, store_id)
            await clear_missing(rt, path, store_id, workspace_id=tenant, all_workspaces=False)
        else:
            if outcome in {"in_use", "unclear_kept", "error_kept"} and phase == "before_send":
                with pytest.raises(PurgeRefused):
                    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
            state.delete_in_use.discard(store_id)
            await apply(rt, path, workspace_id=tenant, all_workspaces=False)
        assert store_id not in state.stores
        assert not await _pointer_exists(db_session_factory, store_id)
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)
        case_times.append(time.monotonic() - case_start)
    assert max(case_times) < 1.0, max(case_times)


@pytest.mark.asyncio
async def test_mismatched_fetched_id_cannot_delete(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    base = make_fake_memory_store_handler(state)

    def swapped(request: httpx.Request) -> httpx.Response:
        response = base(request)
        if request.method == "GET" and request.url.path == f"/v1/memory_stores/{store_id}":
            payload = response.json()
            payload["id"] = "another-store"
            return httpx.Response(200, json=payload)
        return response

    rt = _runtime(db_session_factory, state, swapped)
    with pytest.raises(PurgeRefused, match="different store id"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert state.delete_calls == []


@pytest.mark.asyncio
async def test_failed_final_listing_reports_sent_delete(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    base = make_fake_memory_store_handler(state)
    lists = 0

    def fail_late(request: httpx.Request) -> httpx.Response:
        nonlocal lists
        if request.method == "GET" and request.url.path == "/v1/memory_stores":
            lists += 1
            if lists == 2:
                return httpx.Response(400, json={"type": "error", "error": {"type": "api_error"}})
        return base(request)

    rt = _runtime(db_session_factory, state, fail_late)
    with pytest.raises(
        PurgeRefused, match="1 provider requests sent, 1 provider deletes confirmed"
    ):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert store_id not in state.stores
    assert not await _pointer_exists(db_session_factory, store_id)


@pytest.mark.asyncio
async def test_own_rows_are_counted_deleted_files_first_and_verified(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, _, tenant, provider_id = await _plant(db_session, db_session_factory)
    own_id = uuid.uuid4()
    file_id = uuid.uuid4()
    db_session.add(
        SelfHostedMemoryStore(id=own_id, tenant_id=tenant, agent_id=uuid.uuid4(), scope="shared")
    )
    await db_session.flush()
    db_session.add(
        SelfHostedMemory(
            id=file_id,
            tenant_id=tenant,
            store_id=own_id,
            path="/PLANTED-PATH",
            content="PLANTED-CONTENT",
            content_sha256="0" * 64,
        )
    )
    await db_session.commit()
    path = tmp_path / "approved.json"
    report = await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    assert report["selfhosted"][0]["stores"] == 1
    assert report["selfhosted"][0]["files"] == 1
    assert str(own_id) not in _text(report)
    assert str(file_id) not in _text(report)
    bind = db_session_factory.kw["bind"]
    statements: list[str] = []

    def record_delete(
        _connection: object,
        _cursor: object,
        statement: str,
        _parameters: object,
        _context: object,
        _many: object,
    ) -> None:
        if statement.lstrip().upper().startswith("DELETE FROM SELFHOSTED_"):
            statements.append(statement)

    event.listen(bind.sync_connection, "before_cursor_execute", record_delete)
    try:
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    finally:
        event.remove(bind.sync_connection, "before_cursor_execute", record_delete)
    assert len(statements) == 2
    assert "selfhosted_memories" in statements[0]
    assert "selfhosted_memory_stores" in statements[1]
    async with db_session_factory() as session:
        assert await session.get(SelfHostedMemoryStore, own_id) is None
        assert await session.get(SelfHostedMemory, file_id) is None
    assert provider_id not in (await verify(rt, path, workspace_id=tenant, all_workspaces=False))


@pytest.mark.asyncio
@pytest.mark.parametrize("blocked", ["switch", "age", "erasure", "retirement"])
async def test_every_provider_delete_checks_current_preconditions(
    blocked: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.adapters.cli.commands import memory_purge as purge

    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    if blocked == "switch":
        rt.settings.features["memory_shared"] = "off"
    elif blocked == "age":
        monkeypatch.setattr(purge, "MAX_INVENTORY_AGE", timedelta(seconds=-1))
    elif blocked == "erasure":
        db_session.add(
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
        await db_session.commit()
    else:
        db_session.add(TenantRetirement(tenant_id=tenant, pending={}))
        await db_session.commit()
    with pytest.raises(PurgeRefused, match="Deletion refused"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert state.delete_calls == []
    assert store_id in state.stores
    assert await _pointer_exists(db_session_factory, store_id)


def test_file_format_has_only_approval_and_notes() -> None:
    from daimon.adapters.cli.commands import memory_purge as purge

    source = Path(purge.__file__).read_text()
    for removed in (
        "_STATE_TABLE",
        "_TRANSITIONS",
        "checked_provider_delete",
        "checked_own_delete",
        "_entry_progress",
    ):
        assert removed not in source
    assert "max_retries=0" in source
