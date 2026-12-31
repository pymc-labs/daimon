"""The saved file narrows live ownership; it never grants ownership or a clear."""

from __future__ import annotations

import copy
import json
import uuid
from collections.abc import Callable
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from anthropic import AsyncAnthropic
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
    AgentChannelMemoryStore,
    AgentMemoryStore,
    AgentPersonalMemoryStore,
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
    not_found_response,
)
from pydantic import SecretStr
from rich.console import Console
from sqlalchemy import delete, event, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine


@pytest.fixture(autouse=True)
def _no_pacing(monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest) -> None:  # pyright: ignore[reportUnusedFunction]
    name = cast(str, request.node.name)  # pyright: ignore[reportUnknownMemberType]
    if name.split("[")[0] not in {
        "test_memory_evidence_paces_each_http_attempt",
        "test_purge_pacing_obeys_only_bounded_retry_hints",
        "test_mutation_wait_finishes_before_opening_ownership_session",
    }:
        monkeypatch.setattr("daimon.adapters.cli.commands.memory_purge._MIN_REQUEST_INTERVAL", 0)


def _runtime(
    sessions: async_sessionmaker[AsyncSession],
    state: FakeMemoryStoreState,
    handler: Callable[[httpx.Request], httpx.Response] | None = None,
    features: dict[str, str] | None = None,
    *,
    client: AsyncAnthropic | None = None,
) -> CliRuntime:
    return cast(
        CliRuntime,
        SimpleNamespace(
            sessionmaker=sessions,
            anthropic=client
            or build_fake_anthropic(handler or make_fake_memory_store_handler(state)),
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


def _add_pointer(session: AsyncSession, kind: str, tenant: uuid.UUID, store_id: str) -> None:
    agent = uuid.uuid4()
    if kind == "agent":
        row = AgentMemoryStore(tenant_id=tenant, agent_id=agent, memory_store_id=store_id)
    elif kind in {"personal", "personal_archived"}:
        row = AgentPersonalMemoryStore(
            tenant_id=tenant,
            agent_id=agent,
            account_id=uuid.uuid4(),
            memory_store_id=store_id,
            archived_at=datetime.now(UTC) if kind == "personal_archived" else None,
        )
    else:
        row = AgentChannelMemoryStore(
            tenant_id=tenant,
            agent_id=agent,
            platform="discord",
            channel_id=f"channel-{uuid.uuid4()}",
            memory_store_id=store_id,
        )
    session.add(row)


async def _kind_pointer_exists(
    sessions: async_sessionmaker[AsyncSession], kind: str, store_id: str
) -> bool:
    model = {
        "agent": AgentMemoryStore,
        "personal": AgentPersonalMemoryStore,
        "personal_archived": AgentPersonalMemoryStore,
        "room": AgentChannelMemoryStore,
    }[kind]
    async with sessions() as session:
        return (
            await session.scalar(
                select(model.memory_store_id).where(model.memory_store_id == store_id)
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
    saved = json.loads(path.read_text())
    assert set(saved) == {
        "version",
        "created_at",
        "endpoint",
        "key_fingerprint",
        "database_fingerprint",
        "selected_workspace",
        "approved_stores",
        "row_ids",
        "own_counts",
        "observations",
        "notes",
        "approval_seal",
    }
    assert saved["version"] == 3
    assert saved["selected_workspace"] == str(tenant)
    assert saved["approved_stores"] == [{"store_id": store_id, "workspace_id": str(tenant)}]
    assert saved["row_ids"] == [{"store_id": store_id, "workspace_id": str(tenant)}]
    assert saved["own_counts"] == [{"workspace_id": str(tenant), "stores": 0, "files": 0}]
    assert saved["observations"] == [
        {
            "store_id": store_id,
            "workspace_id": str(tenant),
            "kind": "agent",
            "reason": "fetched workspace matches row",
        }
    ]
    assert saved["notes"] == []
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
@pytest.mark.parametrize("kind", ["agent", "personal", "personal_archived", "room"])
async def test_every_pointer_kind_runs_through_review_apply_clear_and_verify(
    kind: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await make_tenant(db_session, workspace_id=f"kind-{uuid.uuid4()}")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    found = await rt.anthropic.beta.memory_stores.create(
        name="PLANTED-NAME", metadata={"daimon_tenant": str(tenant.id)}
    )
    if kind == "personal_archived":
        await rt.anthropic.beta.memory_stores.archive(found.id)
    missing = f"memstore_missing_{uuid.uuid4().hex}"
    _add_pointer(db_session, kind, tenant.id, found.id)
    _add_pointer(db_session, kind, tenant.id, missing)
    await db_session.commit()
    path = tmp_path / "approved.json"
    report = await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    shown_kind = "personal" if kind == "personal_archived" else kind
    assert report["stores"][0]["kind"] == shown_kind
    assert report["missing_row_ids"] == [missing]
    observation = json.loads(path.read_text())["observations"]
    assert {item["store_id"] for item in observation} == {found.id, missing}
    assert {item["kind"] for item in observation} == {shown_kind}
    dry = await dry_run(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert missing in _text(dry)
    assert missing in json.dumps(dry)
    with pytest.raises(PurgeRefused, match="Work remains"):
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert found.id not in state.stores
    assert not await _kind_pointer_exists(db_session_factory, kind, found.id)
    assert await _kind_pointer_exists(db_session_factory, kind, missing)
    await clear_missing(rt, path, missing, workspace_id=tenant.id, all_workspaces=False)
    assert not await _kind_pointer_exists(db_session_factory, kind, missing)
    await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)


@pytest.mark.asyncio
async def test_generated_fetch_wait_rechecks_every_ownership_source(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    cases = [
        (kind, change)
        for kind in ("agent", "personal", "personal_archived", "room")
        for change in (
            "row_removed",
            "row_repointed",
            "metadata_changed",
            "metadata_changed_after_classification",
        )
    ] + [
        ("move", change)
        for change in (
            "move_removed",
            "row_added",
            "metadata_changed",
            "metadata_changed_after_classification",
        )
    ]
    assert len(cases) == 20

    async def run_case(kind: str, change: str) -> None:
        tenant = await make_tenant(db_session, workspace_id=f"race-{uuid.uuid4()}")
        other = await make_tenant(db_session, workspace_id=f"race-other-{uuid.uuid4()}")
        state = FakeMemoryStoreState()
        base = make_fake_memory_store_handler(state)
        store_id = ""
        fetches = 0
        reached = False

        async def change_during_fetch(request: httpx.Request) -> httpx.Response:
            nonlocal fetches, reached
            if request.method == "GET" and request.url.path == f"/v1/memory_stores/{store_id}":
                fetches += 1
                expected_fetch = 2 if change == "metadata_changed" else 3
                if fetches == expected_fetch:
                    reached = True
                    if change == "metadata_changed":
                        state.stores[store_id]["metadata"]["daimon_tenant"] = str(other.id)
                    elif change == "metadata_changed_after_classification":
                        state.stores[store_id]["metadata"]["evidence_marker"] = "changed"
                    else:
                        async with db_session_factory.begin() as session:
                            if kind == "move":
                                if change == "move_removed":
                                    await session.execute(
                                        delete(WorkspaceMoveMap).where(
                                            WorkspaceMoveMap.new_id == store_id
                                        )
                                    )
                                else:
                                    _add_pointer(session, "agent", other.id, store_id)
                            else:
                                model = {
                                    "agent": AgentMemoryStore,
                                    "personal": AgentPersonalMemoryStore,
                                    "personal_archived": AgentPersonalMemoryStore,
                                    "room": AgentChannelMemoryStore,
                                }[kind]
                                row = await session.scalar(
                                    select(model).where(model.memory_store_id == store_id)
                                )
                                assert row is not None
                                if change == "row_removed":
                                    await session.delete(row)
                                else:
                                    row.memory_store_id = f"replacement-{uuid.uuid4().hex}"
            return base(request)

        rt = _runtime(
            db_session_factory,
            state,
            cast(Callable[[httpx.Request], httpx.Response], change_during_fetch),
        )
        store = await rt.anthropic.beta.memory_stores.create(
            name="RACE", metadata={"daimon_tenant": str(tenant.id)}
        )
        store_id = store.id
        if kind == "personal_archived":
            await rt.anthropic.beta.memory_stores.archive(store_id)
        if kind == "move":
            db_session.add(
                WorkspaceMoveMap(
                    kind="memory_store", old_id=f"old-{uuid.uuid4().hex}", new_id=store_id
                )
            )
        else:
            _add_pointer(db_session, kind, tenant.id, store_id)
        await db_session.commit()
        path = tmp_path / f"race-{store_id}.json"
        await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
        with suppress(PurgeRefused):
            await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
        assert reached, (kind, change, fetches)
        assert fetches >= (2 if change == "metadata_changed" else 3)
        assert state.delete_calls == [], (kind, change)
        assert store_id in state.stores

    for kind, change in cases:
        await run_case(kind, change)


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
    assert local_only.id in _text(report)
    assert local_only.id in json.dumps(report)
    assert any(
        item["store_id"] == local_only.id for item in json.loads(path.read_text())["observations"]
    )
    with pytest.raises(PurgeRefused, match="Verification failed"):
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    assert local_only.id in state.stores


@pytest.mark.asyncio
async def test_person_items_appear_in_all_four_reports_and_file(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await make_tenant(db_session, workspace_id=f"review-{uuid.uuid4()}")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    store = await rt.anthropic.beta.memory_stores.create(
        name="PLANTED-NAME", metadata={"daimon_tenant": str(tenant.id)}
    )
    path = tmp_path / "approved.json"
    shown: list[dict[str, Any]] = []
    shown.append(await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False))
    shown.append(await dry_run(rt, path, workspace_id=tenant.id, all_workspaces=False))
    with pytest.raises(PurgeRefused, match="Work remains"):
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False, on_summary=shown.append)
    with pytest.raises(PurgeRefused, match="Verification failed"):
        await verify(
            rt, path, workspace_id=tenant.id, all_workspaces=False, on_summary=shown.append
        )
    assert len(shown) == 4
    for report in shown:
        assert report["for_person"] == [
            {
                "store_id": store.id,
                "workspace_id": str(tenant.id),
                "kind": "unbound",
                "reason": "no pointer or move record",
            }
        ]
        assert store.id in _text(report)
        assert store.id in json.dumps(report)
        assert "PLANTED-NAME" not in json.dumps(report)
    assert json.loads(path.read_text())["observations"] == shown[-1]["for_person"]
    assert state.delete_calls == []
    assert store.id in state.stores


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
    with pytest.raises(PurgeRefused, match="found|listed"):
        await clear_missing(rt, path, store_id, workspace_id=tenant, all_workspaces=False)
    base = make_fake_memory_store_handler(state)

    def listed_but_missing(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"/v1/memory_stores/{store_id}":
            return httpx.Response(404, json={"type": "error", "error": {"type": "not_found_error"}})
        return base(request)

    conflicting = _runtime(db_session_factory, state, listed_but_missing)
    report = await dry_run(conflicting, path, workspace_id=tenant, all_workspaces=False)
    with pytest.raises(PurgeRefused, match="listed"):
        await clear_missing(conflicting, path, store_id, workspace_id=tenant, all_workspaces=False)
    assert report["missing_row_ids"] == []
    assert report["for_person"][0]["reason"] == "listed store returned not found"
    assert await _pointer_exists(db_session_factory, store_id)
    lists = 0
    fetches = 0

    def appears_in_final_listing(request: httpx.Request) -> httpx.Response:
        nonlocal lists, fetches
        if request.method == "GET" and request.url.path == "/v1/memory_stores":
            lists += 1
            if lists == 1:
                return httpx.Response(200, json={"data": [], "next_page": None})
        if request.method == "GET" and request.url.path == f"/v1/memory_stores/{store_id}":
            fetches += 1
        return listed_but_missing(request)

    conflicting = _runtime(db_session_factory, state, appears_in_final_listing)
    with pytest.raises(PurgeRefused, match="still listed"):
        await clear_missing(conflicting, path, store_id, workspace_id=tenant, all_workspaces=False)
    assert (fetches, lists) == (2, 2)
    assert await _pointer_exists(db_session_factory, store_id)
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


@pytest.mark.asyncio
async def test_validly_resealed_approval_still_cannot_add_provider_work(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    from daimon.adapters.cli.commands.memory_purge import (
        _seal,  # pyright: ignore[reportPrivateUsage]
    )

    for edit in ("extra_store", "extra_row", "raised_own_count"):
        rt, state, tenant, approved_id = await _plant(db_session, db_session_factory)
        own_id: uuid.UUID | None = None
        if edit == "raised_own_count":
            own_id = uuid.uuid4()
            db_session.add(
                SelfHostedMemoryStore(
                    id=own_id, tenant_id=tenant, agent_id=uuid.uuid4(), scope="shared"
                )
            )
            await db_session.commit()
        extra = await rt.anthropic.beta.memory_stores.create(
            name="UNBOUND", metadata={"daimon_tenant": str(tenant)}
        )
        path = tmp_path / f"resealed-{edit}.json"
        await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
        data = json.loads(path.read_text())
        if edit == "extra_store":
            data["approved_stores"].append({"store_id": extra.id, "workspace_id": str(tenant)})
        elif edit == "extra_row":
            data["row_ids"].append({"store_id": extra.id, "workspace_id": str(tenant)})
        else:
            data["own_counts"][0]["stores"] += 9
            data["own_counts"][0]["files"] += 9
        data["approval_seal"] = _seal(rt, data)
        path.write_text(json.dumps(data))
        with pytest.raises(PurgeRefused, match="Work remains"):
            await apply(rt, path, workspace_id=tenant, all_workspaces=False)
        assert state.delete_calls == [approved_id]
        assert extra.id in state.stores
        if own_id is not None:
            async with db_session_factory() as session:
                assert await session.get(SelfHostedMemoryStore, own_id) is None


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
@pytest.mark.parametrize("conflicting", [False, True])
async def test_repeated_listing_id_is_fetched_once_or_refused(
    conflicting: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await make_tenant(db_session, workspace_id=f"duplicate-{uuid.uuid4()}")
    state = FakeMemoryStoreState()
    base = make_fake_memory_store_handler(state)

    def repeated(request: httpx.Request) -> httpx.Response:
        response = base(request)
        if request.method == "GET" and request.url.path == "/v1/memory_stores":
            payload = response.json()
            if payload["data"]:
                duplicate = copy.deepcopy(payload["data"][0])
                if conflicting:
                    duplicate["metadata"]["daimon_tenant"] = str(uuid.uuid4())
                payload["data"].append(duplicate)
                return httpx.Response(200, json=payload)
        return response

    rt = _runtime(db_session_factory, state, repeated)
    store = await rt.anthropic.beta.memory_stores.create(
        name="MOVED", metadata={"daimon_tenant": str(tenant.id)}
    )
    db_session.add(
        WorkspaceMoveMap(kind="memory_store", old_id=f"old-{uuid.uuid4().hex}", new_id=store.id)
    )
    await db_session.commit()
    path = tmp_path / "approved.json"
    if conflicting:
        with pytest.raises(PurgeRefused, match=r"^The provider listing failed\."):
            await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
        assert state.delete_calls == []
        assert store.id in state.stores
        async with db_session_factory() as session:
            assert (
                await session.scalar(
                    select(WorkspaceMoveMap.new_id).where(WorkspaceMoveMap.new_id == store.id)
                )
                == store.id
            )
    else:
        report = await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
        assert report["stores"][0]["deletable_by_move"] == 1
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
        assert state.delete_calls == [store.id]
        await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)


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
            with pytest.raises(PurgeRefused) as failure:
                await apply(
                    rt, path, workspace_id=tenant, all_workspaces=False, on_summary=reports.append
                )
            assert "Remaining: 1 targets, 0 own memory stores, 0 missing rows" in str(failure.value)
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

    def fail_second(source: str | os.PathLike[str], dest: str | os.PathLike[str]) -> None:
        nonlocal saves
        saves += 1
        if saves == 2:
            raise OSError("storage failed")
        original(source, dest)

    with monkeypatch.context() as patcher:
        patcher.setattr(os, "replace", fail_second)
        with pytest.raises(PurgeRefused, match="1 pointer rows cleared"):
            await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert saves == 2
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
    for phase, outcome in cases:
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
                    if saves == 2:
                        raise OSError("synthetic checkpoint stop")
                    replace(source, dest)

                with monkeypatch.context() as patcher:
                    patcher.setattr(os, "replace", fail_at_boundary)
                    with pytest.raises(PurgeRefused):
                        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
                assert saves == 2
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
async def test_mismatched_fetch_after_first_delete_reports_prior_work_and_remaining(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, first_id = await _plant(db_session, db_session_factory)
    second = await rt.anthropic.beta.memory_stores.create(
        name="SECOND", metadata={"daimon_tenant": str(tenant)}
    )
    _add_pointer(db_session, "agent", tenant, second.id)
    await db_session.commit()
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    earlier, later = sorted((first_id, second.id))
    base = make_fake_memory_store_handler(state)
    later_fetches = 0

    def swapped_after_first(request: httpx.Request) -> httpx.Response:
        nonlocal later_fetches
        response = base(request)
        if request.method == "GET" and request.url.path == f"/v1/memory_stores/{later}":
            later_fetches += 1
            if later_fetches == 2:
                payload = response.json()
                payload["id"] = "different-id"
                return httpx.Response(200, json=payload)
        return response

    rt = _runtime(db_session_factory, state, swapped_after_first)
    with pytest.raises(PurgeRefused) as failure:
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    message = str(failure.value)
    assert "1 provider requests sent, 1 provider deletes confirmed" in message
    assert "Remaining: 1 targets, 0 own memory stores, 0 missing rows" in message
    assert "no delete was sent" not in message
    assert later_fetches >= 2
    assert state.delete_calls == [earlier]
    assert earlier not in state.stores and later in state.stores


@pytest.mark.asyncio
@pytest.mark.parametrize("recovery_fails", [False, True])
async def test_failed_final_listing_reports_sent_delete(
    recovery_fails: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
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
            if lists == 2 or (recovery_fails and lists == 3):
                return httpx.Response(400, json={"type": "error", "error": {"type": "api_error"}})
        return base(request)

    rt = _runtime(db_session_factory, state, fail_late)
    reports: list[dict[str, Any]] = []
    with pytest.raises(
        PurgeRefused, match="1 provider requests sent, 1 provider deletes confirmed"
    ) as failure:
        await apply(rt, path, workspace_id=tenant, all_workspaces=False, on_summary=reports.append)
    assert lists == 3
    assert reports[0]["run_activity"]["provider_confirmed"] == 1
    if recovery_fails:
        assert reports[0]["remaining"] == {
            "targets": None,
            "own_memory": None,
            "missing_rows": None,
            "review_stores": None,
        }
        assert "workspace_id  kind" not in _text(reports[0])
        assert "Items for a person: 0" not in _text(reports[0])
        assert "Remaining: targets unknown, own memory unknown" in _text(reports[0])
    else:
        assert "Remaining: 0 targets, 0 own memory stores, 0 missing rows" in str(failure.value)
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


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "confirmation",
    [
        {"id": "memstore_B", "type": "memory_store_deleted"},
        {"type": "memory_store_deleted"},
        {"id": "requested", "type": "memory_store"},
    ],
)
async def test_unconfirmed_delete_keeps_live_pointer_for_review(
    confirmation: dict[str, str],
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    base = make_fake_memory_store_handler(state)
    requests: list[str] = []

    def unexpected_confirmation(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/v1/memory_stores/{store_id}":
            if request.method == "DELETE":
                requests.append(request.method)
                payload = dict(confirmation)
                if payload.get("id") == "requested":
                    payload["id"] = store_id
                return httpx.Response(200, json=payload)
            if requests and request.method == "GET":
                requests.append(request.method)
        return base(request)

    rt = _runtime(db_session_factory, state, unexpected_confirmation)
    reports: list[dict[str, Any]] = []
    with pytest.raises(PurgeRefused, match="Work remains"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False, on_summary=reports.append)
    assert requests == ["DELETE", "GET", "GET"]
    assert store_id in state.stores
    assert await _pointer_exists(db_session_factory, store_id)
    assert reports[0]["run_activity"]["provider_confirmed"] == 0
    assert reports[0]["for_person"][0]["reason"] == "provider delete did not remove the store"
    assert (
        json.loads(path.read_text())["observations"][0]["reason"]
        == "provider delete did not remove the store"
    )


@pytest.mark.asyncio
async def test_move_delete_is_sent_before_ownership_session_cleanup(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await make_tenant(db_session, workspace_id="purge-close-boundary")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    store = await rt.anthropic.beta.memory_stores.create(
        name="MOVE", metadata={"daimon_tenant": str(tenant.id)}
    )
    db_session.add(WorkspaceMoveMap(kind="memory_store", old_id="old-close", new_id=store.id))
    await db_session.commit()
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    steps: list[str] = []
    proof_read = False
    proof_includes_pending = False
    bind = db_session_factory.kw["bind"]
    base = make_fake_memory_store_handler(state)

    def proof_finished(
        _connection: object,
        _cursor: object,
        statement: str,
        _parameters: object,
        _context: object,
        _many: object,
    ) -> None:
        nonlocal proof_read, proof_includes_pending
        if "workspace_move_map" in statement and "count(" in statement:
            proof_read = True
            proof_includes_pending = (
                "erasure_work" in statement and "tenant_retirements" in statement
            )
            steps.append("proof")

    class CloseBoundarySession(AsyncSession):
        async def close(self) -> None:
            nonlocal proof_read
            await super().close()
            if proof_read:
                proof_read = False
                async with db_session_factory.begin() as writer:
                    await writer.execute(
                        delete(WorkspaceMoveMap).where(WorkspaceMoveMap.new_id == store.id)
                    )
                steps.append("move removed at session close")

    def record_send(request: httpx.Request) -> httpx.Response:
        if request.method == "DELETE":
            steps.append("delete")
        return base(request)

    sessions = async_sessionmaker(bind, class_=CloseBoundarySession, expire_on_commit=False)
    rt = _runtime(cast(async_sessionmaker[AsyncSession], sessions), state, record_send)
    event.listen(bind.sync_connection, "after_cursor_execute", proof_finished)
    try:
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    finally:
        event.remove(bind.sync_connection, "after_cursor_execute", proof_finished)
    assert steps == ["proof", "delete", "move removed at session close"]
    assert proof_includes_pending is True


@pytest.mark.asyncio
async def test_foreign_workspace_file_blocks_selfhosted_store_delete(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    workspace = await make_tenant(db_session, workspace_id="purge-own")
    other = await make_tenant(db_session, workspace_id="purge-foreign")
    own_id, file_id = uuid.uuid4(), uuid.uuid4()
    db_session.add(
        SelfHostedMemoryStore(
            id=own_id,
            tenant_id=workspace.id,
            agent_id=uuid.uuid4(),
            scope="shared",
        )
    )
    await db_session.flush()
    db_session.add(
        SelfHostedMemory(
            id=file_id,
            tenant_id=other.id,
            store_id=own_id,
            path="/PLANTED-PATH",
            content="PLANTED-CONTENT",
            content_sha256="0" * 64,
        )
    )
    await db_session.commit()
    rt = _runtime(db_session_factory, FakeMemoryStoreState())
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=workspace.id, all_workspaces=False)
    reports: list[dict[str, Any]] = []
    with pytest.raises(PurgeRefused, match="another workspace"):
        await apply(
            rt, path, workspace_id=workspace.id, all_workspaces=False, on_summary=reports.append
        )
    assert reports[0]["run_activity"]["own_deleted"] == 0
    assert reports[0]["for_person"][0]["reason"] == "store has files from another workspace"
    assert reports[0]["for_person"][0]["store_id"] == str(own_id)
    assert json.loads(path.read_text())["observations"][0]["kind"] == "selfhosted"
    assert "PLANTED-PATH" not in _text(reports[0])
    async with db_session_factory() as session:
        assert await session.get(SelfHostedMemoryStore, own_id) is not None
        assert await session.get(SelfHostedMemory, file_id) is not None


@pytest.mark.asyncio
async def test_all_workspaces_lists_provider_only_unknown_workspace_for_review(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt = _runtime(db_session_factory, FakeMemoryStoreState())
    workspace = "68749e37-430a-4af6-b211-c3a5cc1919d0"
    store = await rt.anthropic.beta.memory_stores.create(
        name="PLANTED-NAME",
        metadata={"daimon_tenant": workspace},
    )
    report = await inventory(rt, tmp_path / "approved.json", workspace_id=None, all_workspaces=True)
    assert report["review_stores"] == 1
    assert report["for_person"] == [
        {
            "store_id": store.id,
            "workspace_id": workspace,
            "kind": "unbound",
            "reason": "no pointer or move record",
        }
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("reply", "expected_sent", "expected_failed", "expected_uncertain"),
    [("unsent", 0, 1, 0), ("rejected", 1, 1, 0), ("ambiguous", 1, 1, 0), ("no_listing", 1, 0, 1)],
)
async def test_live_listing_keeps_pointer_when_delete_and_fetch_do_not_prove_absence(
    reply: str,
    expected_sent: int,
    expected_failed: int,
    expected_uncertain: int,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    base = make_fake_memory_store_handler(state)
    attempts: list[str] = []
    contradiction: list[int] = []
    listing_failures: list[int] = []

    def disputed(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/v1/memory_stores/{store_id}":
            if request.method == "DELETE":
                attempts.append("DELETE")
                if reply == "unsent":
                    raise httpx.ConnectError("synthetic: connection refused", request=request)
                return httpx.Response(400 if reply == "rejected" else 503, json={"type": "error"})
            if request.method == "GET" and attempts:
                contradiction.append(404)
                return not_found_response("x")
        if (
            reply == "no_listing"
            and attempts
            and not listing_failures
            and request.method == "GET"
            and request.url.path == "/v1/memory_stores"
        ):
            listing_failures.append(400)
            return httpx.Response(400, json={"type": "error"})
        return base(request)

    reports: list[dict[str, Any]] = []
    rt = _runtime(db_session_factory, state, disputed)
    with pytest.raises(PurgeRefused):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False, on_summary=reports.append)
    assert attempts == ["DELETE"]
    assert contradiction
    assert await _pointer_exists(db_session_factory, store_id)
    assert store_id in state.stores
    assert reports[0]["run_activity"]["provider_confirmed"] == 0
    assert reports[0]["run_activity"]["provider_failed"] == expected_failed
    assert reports[0]["run_activity"]["provider_uncertain"] == expected_uncertain
    if reply == "no_listing":
        assert listing_failures == [400]
        assert reports[0]["for_person"][0]["reason"] == "provider delete outcome unclear"
    assert reports[0]["run_activity"]["provider_sent"] == expected_sent


@pytest.mark.asyncio
async def test_verify_rejects_manually_cleared_id_only_on_second_listing(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    original = state.stores.pop(store_id)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    await clear_missing(rt, path, store_id, workspace_id=tenant, all_workspaces=False)
    assert json.loads(path.read_text())["approved_stores"] == []
    assert not await _pointer_exists(db_session_factory, store_id)
    base = make_fake_memory_store_handler(state)
    listed: list[str] = []

    def reappears(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/memory_stores":
            if listed:
                listed.append("present")
                return httpx.Response(200, json={"data": [original], "next_page": None})
            listed.append("absent")
        return base(request)

    rt = _runtime(db_session_factory, state, reappears)
    with pytest.raises(PurgeRefused, match='"listed_approved": 1'):
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    assert listed == ["absent", "present"]


@pytest.mark.asyncio
async def test_verify_reviews_unbound_store_only_on_second_listing(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert not state.stores
    assert not await _pointer_exists(db_session_factory, store_id)

    created = await rt.anthropic.beta.memory_stores.create(
        name="LATE", metadata={"daimon_tenant": str(tenant)}
    )
    late = state.stores.pop(created.id)
    base = make_fake_memory_store_handler(state)
    listings: list[str] = []

    def appears_on_second_listing(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/memory_stores":
            if listings:
                state.stores[created.id] = late
                listings.append("present")
            else:
                listings.append("absent")
        return base(request)

    rt = _runtime(db_session_factory, state, appears_on_second_listing)
    with pytest.raises(PurgeRefused, match="^Verification failed: ") as failure:
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    assert listings == ["absent", "present"]
    result = json.loads(str(failure.value).removeprefix("Verification failed: "))
    assert result["review_stores"] == 1
    assert json.loads(path.read_text())["observations"] == [
        {
            "store_id": created.id,
            "workspace_id": str(tenant),
            "kind": "unbound",
            "reason": "no pointer or move record",
        }
    ]


@pytest.mark.asyncio
async def test_manual_clear_reports_committed_row_on_checkpoint_failure(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import os

    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    state.stores.pop(store_id)

    def fail_replace(_src: object, _dest: object) -> None:
        raise OSError("synthetic checkpoint failure")

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", fail_replace)
        with pytest.raises(PurgeRefused, match="1 pointer rows cleared"):
            await clear_missing(rt, path, store_id, workspace_id=tenant, all_workspaces=False)
    assert not await _pointer_exists(db_session_factory, store_id)
    assert json.loads(path.read_text())["notes"] == []


@pytest.mark.asyncio
async def test_selected_unbound_listing_conflict_stays_visible(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await make_tenant(db_session, workspace_id="listed-not-found")
    state = FakeMemoryStoreState()
    rt = _runtime(db_session_factory, state)
    store = await rt.anthropic.beta.memory_stores.create(
        name="UNBOUND", metadata={"daimon_tenant": str(tenant.id)}
    )
    base = make_fake_memory_store_handler(state)

    def missing(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.endswith("/" + store.id):
            return not_found_response("x")
        return base(request)

    rt = _runtime(db_session_factory, state, missing)
    path = tmp_path / "approved.json"
    report = await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    assert report["for_person"] == [
        {
            "store_id": store.id,
            "workspace_id": str(tenant.id),
            "kind": "unbound",
            "reason": "listed store not found on fetch",
        }
    ]
    with pytest.raises(PurgeRefused):
        await verify(rt, path, workspace_id=tenant.id, all_workspaces=False)


@pytest.mark.asyncio
async def test_inventory_reads_second_page_with_archived_store(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    archived = state.stores.pop(store_id)
    for index in range(100):
        key = f"memstore_other_{index}"
        state.stores[key] = {**archived, "id": key, "metadata": {}}
    state.stores[store_id] = archived
    await rt.anthropic.beta.memory_stores.archive(store_id)
    base = make_fake_memory_store_handler(state)
    pages: list[tuple[str | None, str | None, str | None]] = []

    def capture(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/memory_stores":
            pages.append(
                tuple(request.url.params.get(key) for key in ("page", "limit", "include_archived"))
            )
        return base(request)

    rt = _runtime(db_session_factory, state, capture)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    assert pages == [(None, "100", "true"), ("100", "100", "true")]
    assert json.loads(path.read_text())["approved_stores"] == [
        {"store_id": store_id, "workspace_id": str(tenant)}
    ]
    assert state.delete_calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["fetch", "delete"])
async def test_provider_failure_keeps_one_store_and_continues_after_retry_after(
    stage: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    import asyncio

    from daimon.testing.hang_limit import hang_limit
    from daimon.testing.stopped_clock import stopped_clock

    rt, state, tenant, first = await _plant(db_session, db_session_factory)
    second = await rt.anthropic.beta.memory_stores.create(
        name="SECOND", metadata={"daimon_tenant": str(tenant)}
    )
    _add_pointer(db_session, "agent", tenant, second.id)
    await db_session.commit()
    failed, independent = sorted((first, second.id))
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    base = make_fake_memory_store_handler(state)
    hit = asyncio.Event()
    followed = asyncio.Event()

    def rate_limited(request: httpx.Request) -> httpx.Response:
        if hit.is_set():
            followed.set()
        method = "GET" if stage == "fetch" else "DELETE"
        if (
            not hit.is_set()
            and request.method == method
            and request.url.path.endswith("/" + failed)
        ):
            hit.set()
            return httpx.Response(
                429,
                headers={"Retry-After": "0.05", "x-should-retry": "false"},
                json={"type": "error"},
            )
        return base(request)

    rt = _runtime(db_session_factory, state, rate_limited)
    with stopped_clock("time.monotonic") as clock:
        task = asyncio.create_task(apply(rt, path, workspace_id=tenant, all_workspaces=False))
        try:
            async with hang_limit("provider rate limit response"):
                await hit.wait()
            await clock.advance(0.01)
            assert followed.is_set() is False
            await clock.advance(0.05)
            with pytest.raises(PurgeRefused):
                await clock.finish(task)
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            elif not task.cancelled():
                task.exception()
    assert followed.is_set() is True
    assert state.delete_calls == [independent]
    assert await _pointer_exists(db_session_factory, failed)
    assert not await _pointer_exists(db_session_factory, independent)


@pytest.mark.asyncio
async def test_verify_json_command_writes_one_document_on_success_and_failure(
    db_schema: str,
    db_clean: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    from daimon.adapters.cli.main import app
    from daimon.testing.db import preflight_test_database
    from sqlalchemy.engine import make_url
    from typer.testing import CliRunner

    del db_clean
    url = make_url(preflight_test_database(db_schema).url).update_query_dict(
        {"dsn": f"postgresql:///?search_path={db_schema},public"}
    )
    monkeypatch.setenv("DAIMON_DATABASE__URL", url.render_as_string(hide_password=False))
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-ant-offline-test")
    monkeypatch.setenv("DAIMON_ANTHROPIC__BASE_URL", "https://provider.test")
    fail_list = False

    async def transport(
        _transport: httpx.AsyncHTTPTransport, request: httpx.Request
    ) -> httpx.Response:
        assert (request.method, request.url.host, request.url.path) == (
            "GET",
            "provider.test",
            "/v1/memory_stores",
        )
        if fail_list:
            return httpx.Response(400, json={"type": "error"})
        return httpx.Response(200, json={"data": [], "next_page": None})

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", transport)
    options = ["--all-workspaces", "--file", str(tmp_path / "approved.json"), "--json"]
    created = await asyncio.to_thread(
        CliRunner().invoke, app, ["memory", "purge-inventory", *options]
    )
    assert created.exit_code == 0, (created.output, created.exception)
    result = await asyncio.to_thread(CliRunner().invoke, app, ["memory", "purge-verify", *options])
    assert result.exit_code == 0, (result.output, result.exception)
    assert json.loads(result.stdout)["verification"]["rows_left"] == 0
    fail_list = True
    failed = await asyncio.to_thread(CliRunner().invoke, app, ["memory", "purge-verify", *options])
    assert failed.exit_code == 1
    assert "The provider listing failed." in json.loads(failed.stdout)["error"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("scenario", "expected_note", "expected_pages"),
    [
        ("empty_then_live", "delete_not_deleted", [None, "2", None, "2"]),
        ("empty_object", "delete_uncertain", [None, None, None]),
        ("null_data", "delete_uncertain", [None, None, None]),
        ("bad_page_two", "delete_uncertain", [None, "2", None, "2", None, "2"]),
        ("text_fetch", "delete_not_deleted", [None, None]),
        ("text_fetch_null_listing", "delete_uncertain", [None, None, None]),
    ],
)
async def test_bad_evidence_after_delete_keeps_the_pointer(
    scenario: str,
    expected_note: str,
    expected_pages: list[str | None],
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    base = make_fake_memory_store_handler(state)
    attempts: list[str] = []
    fetches: list[str] = []
    pages: list[str | None] = []

    def disputed(request: httpx.Request) -> httpx.Response:
        if request.method == "DELETE":
            attempts.append(request.url.path)
            return httpx.Response(503, json={"type": "error"})
        if not attempts:
            return base(request)
        if request.url.path.endswith("/" + store_id):
            fetches.append(request.method)
            if scenario.startswith("text_fetch"):
                return httpx.Response(200, text="gateway trouble")
            return not_found_response("x")
        if request.url.path == "/v1/memory_stores":
            cursor = request.url.params.get("page")
            pages.append(cursor)
            if scenario == "empty_then_live":
                return httpx.Response(
                    200,
                    json={"data": [], "next_page": "2"}
                    if cursor is None
                    else {"data": [state.stores[store_id]]},
                )
            if scenario == "empty_object":
                return httpx.Response(200, json={})
            if scenario == "null_data":
                return httpx.Response(200, json={"data": None})
            if scenario == "bad_page_two":
                return httpx.Response(
                    200,
                    json={"data": [state.stores[store_id]], "next_page": "2"}
                    if cursor is None
                    else {"error": "x"},
                )
            if scenario == "text_fetch_null_listing":
                return httpx.Response(
                    200, content=b"null", headers={"Content-Type": "application/json"}
                )
        return base(request)

    reports: list[dict[str, Any]] = []
    rt = _runtime(db_session_factory, state, disputed)
    with pytest.raises(PurgeRefused):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False, on_summary=reports.append)
    assert attempts == [f"/v1/memory_stores/{store_id}"]
    assert fetches
    assert pages == expected_pages
    assert await _pointer_exists(db_session_factory, store_id)
    assert store_id in state.stores
    assert [(n["event"], n["store_id"]) for n in json.loads(path.read_text())["notes"]] == [
        (expected_note, store_id)
    ]
    assert len(reports) == 1
    assert reports[0]["run_activity"]["provider_attempted"] == 1
    assert reports[0]["run_activity"]["provider_sent"] == 1
    assert reports[0]["run_activity"]["provider_confirmed"] == 0
    if scenario.startswith("text_fetch"):
        text = _text(reports[0])
        assert '"provider_attempted": 1' in text
        assert '"provider_sent": 1' in text


@pytest.mark.asyncio
async def test_redirected_absence_evidence_never_clears_purge_pointer(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    base = make_fake_memory_store_handler(state)
    requests: list[tuple[str, str]] = []
    sent = False

    def redirect(request: httpx.Request) -> httpx.Response:
        nonlocal sent
        requests.append((request.method, request.url.path))
        if request.url.path == "/away/missing":
            return not_found_response("x")
        if request.url.path == "/away/empty":
            return httpx.Response(200, json={"data": []})
        if request.method == "DELETE":
            sent = True
        if sent:
            location = "/away/empty" if request.url.path == "/v1/memory_stores" else "/away/missing"
            return httpx.Response(307, headers={"Location": location})
        return base(request)

    async with (
        build_fake_anthropic(redirect) as native,
        httpx.AsyncClient(transport=httpx.MockTransport(redirect), follow_redirects=True) as http,
    ):
        rt = _runtime(db_session_factory, state, client=native.with_options(http_client=http))
        with pytest.raises(PurgeRefused):
            await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ("DELETE", f"/v1/memory_stores/{store_id}") in requests
    assert [request for request in requests if request[1].startswith("/away/")] == []
    assert await _pointer_exists(db_session_factory, store_id)
    assert [(n["event"], n["store_id"]) for n in json.loads(path.read_text())["notes"]] == [
        ("delete_uncertain", store_id)
    ]


@pytest.mark.asyncio
async def test_absence_after_unconfirmed_request_clears_without_counting_a_send(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    base = make_fake_memory_store_handler(state)
    sends: list[str] = []

    def timeout_after_removal(request: httpx.Request) -> httpx.Response:
        if request.method == "DELETE":
            sends.append(request.url.path)
            assert base(request).status_code == 200
            raise httpx.ReadTimeout("synthetic response timeout", request=request)
        return base(request)

    rt = _runtime(db_session_factory, state, timeout_after_removal)
    result = await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert sends == [f"/v1/memory_stores/{store_id}"]
    assert not await _pointer_exists(db_session_factory, store_id)
    assert result["run_activity"]["provider_attempted"] == 1
    assert result["run_activity"]["provider_sent"] == 0
    assert result["run_activity"]["provider_confirmed"] == 0
    assert result["run_activity"]["provider_absent_unconfirmed"] == 1
    assert (
        json.loads(path.read_text())["notes"][0]["event"] == "not_found_after_unconfirmed_request"
    )


@pytest.mark.asyncio
async def test_verify_refuses_malformed_second_page(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    stored = state.stores.pop(store_id)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    await clear_missing(rt, path, store_id, workspace_id=tenant, all_workspaces=False)
    base = make_fake_memory_store_handler(state)
    pages: list[str | None] = []

    def malformed(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/memory_stores":
            cursor = request.url.params.get("page")
            pages.append(cursor)
            if cursor == "bad":
                return httpx.Response(200, json={"error": "x"})
            # An unrelated store keeps page one nonempty.
            other: dict[str, Any] = {**stored, "id": "memstore_other", "metadata": {}}
            return httpx.Response(200, json={"data": [other], "next_page": "bad"})
        return base(request)

    rt = _runtime(db_session_factory, state, malformed)
    with pytest.raises(PurgeRefused, match="^The provider listing failed"):
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    assert pages == [None, "bad"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("bad_on_first", "expected"),
    [
        (True, "^The provider listing failed"),
        (False, "^The store's absence could not be checked. No row was cleared.$"),
    ],
)
async def test_manual_clear_rejects_malformed_listing(
    bad_on_first: bool,
    expected: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    state.stores.pop(store_id)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    base = make_fake_memory_store_handler(state)
    pages: list[str] = []

    def malformed(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/memory_stores":
            pages.append("listing")
            if bad_on_first or len(pages) > 1:
                return httpx.Response(200, json={})
        return base(request)

    rt = _runtime(db_session_factory, state, malformed)
    with pytest.raises(PurgeRefused, match=expected):
        await clear_missing(rt, path, store_id, workspace_id=tenant, all_workspaces=False)
    assert len(pages) == (1 if bad_on_first else 2)
    assert await _pointer_exists(db_session_factory, store_id)


@pytest.mark.asyncio
@pytest.mark.parametrize("rate_limited", [False, True])
async def test_memory_evidence_paces_each_http_attempt(
    rate_limited: bool,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.adapters.cli.commands.memory_purge import (  # pyright: ignore[reportPrivateUsage]
        _Paced,  # pyright: ignore[reportPrivateUsage]
        _Provider,  # pyright: ignore[reportPrivateUsage]
    )

    now = 0.0
    sleeps: list[float] = []
    requests: list[str] = []

    def clock() -> float:
        return now

    async def sleep(seconds: float) -> None:
        nonlocal now
        sleeps.append(seconds)
        now += seconds

    store = {"type": "memory_store", "id": "memstore_1"}

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request.method)
        if request.method == "DELETE":
            return httpx.Response(200, json={**store, "type": "memory_store_deleted"})
        if request.url.path.endswith("/memstore_1"):
            if rate_limited:
                return httpx.Response(429, headers={"Retry-After": "7"}, json={"type": "error"})
            return httpx.Response(200, json=store)
        cursor = request.url.params.get("page")
        return httpx.Response(
            200,
            json={
                "data": [],
                "next_page": {None: "2", "2": "3", "3": None}[cursor],
            },
        )

    rt = _runtime(db_session_factory, FakeMemoryStoreState(), handler)
    provider = _Provider(rt, paced=_Paced(clock=clock, sleep=sleep))
    if rate_limited:
        assert await provider.fetch("memstore_1") == ("error", None)
        assert (await provider.delete("memstore_1")).confirmed is True
        assert requests == ["GET", "DELETE"]
        assert sleeps == [pytest.approx(7.0)]  # pyright: ignore[reportUnknownMemberType]
    else:
        assert await provider.list() == []
        assert (await provider.fetch("memstore_1"))[0] == "found"
        assert (await provider.delete("memstore_1")).confirmed is True
        assert requests == ["GET", "GET", "GET", "GET", "DELETE"]
        assert sleeps == [pytest.approx(0.2)] * 4  # pyright: ignore[reportUnknownMemberType]


@pytest.mark.asyncio
async def test_mutation_wait_finishes_before_opening_ownership_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.adapters.cli.commands.memory_purge import (  # pyright: ignore[reportPrivateUsage]
        _delete_live_target,  # pyright: ignore[reportPrivateUsage]
        _Paced,  # pyright: ignore[reportPrivateUsage]
        _Provider,  # pyright: ignore[reportPrivateUsage]
    )

    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    base = make_fake_memory_store_handler(state)
    events: list[str] = []
    fetched = False
    now = 0.0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal fetched
        fetched = True
        return base(request)

    async def sleep(seconds: float) -> None:
        nonlocal now
        if fetched:
            events.append("sleep")
        now += seconds

    class ObservedSession(AsyncSession):
        async def __aenter__(self) -> AsyncSession:
            events.append("session")
            return await super().__aenter__()

    sessions = async_sessionmaker(
        db_session_factory.kw["bind"], class_=ObservedSession, expire_on_commit=False
    )
    rt = _runtime(cast(async_sessionmaker[AsyncSession], sessions), state, handler)
    paced = _Paced(clock=lambda: now, sleep=sleep)
    paced.next_at = 0.2
    target = {
        "store_id": store_id,
        "workspace_id": str(tenant),
        "row": None,
        "metadata": {"daimon_tenant": str(tenant)},
    }
    # The moved store must have no pointer for the final ownership check.
    await db_session.execute(
        delete(AgentMemoryStore).where(AgentMemoryStore.memory_store_id == store_id)
    )
    db_session.add(WorkspaceMoveMap(kind="memory_store", old_id="pace-source", new_id=store_id))
    await db_session.commit()
    assert (
        await _delete_live_target(
            rt,
            _Provider(rt, paced=paced),
            {"created_at": datetime.now(UTC).isoformat()},
            str(tenant),
            target,
        )
    ).confirmed is True
    assert events == ["sleep", "session"]


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", ["error-envelope", "accepted", "repeated-delete-id"])
async def test_purge_does_not_clear_pointer_on_unproven_evidence(
    scenario: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    base = make_fake_memory_store_handler(state)
    requests: list[str] = []

    def unproven(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/memory_stores" and scenario == "error-envelope":
            requests.append("list")
            return httpx.Response(
                200, json={"type": "error", "error": {"message": "unavailable"}, "data": []}
            )
        if request.method == "DELETE":
            requests.append("delete")
            assert request.url.path == f"/v1/memory_stores/{store_id}"
            if scenario == "repeated-delete-id":
                return httpx.Response(
                    200,
                    content=(
                        '{"id":"memstore_other","id":"'
                        + store_id
                        + '","type":"memory_store_deleted"}'
                    ).encode(),
                    headers={"Content-Type": "application/json"},
                )
            return httpx.Response(202, json={"id": store_id, "type": "memory_store_deleted"})
        if requests and request.url.path == f"/v1/memory_stores/{store_id}":
            requests.append("fetch")
        return base(request)

    rt = _runtime(db_session_factory, state, unproven)
    reports: list[dict[str, Any]] = []
    if scenario == "error-envelope":
        with pytest.raises(PurgeRefused, match="The provider listing failed"):
            await apply(
                rt, path, workspace_id=tenant, all_workspaces=False, on_summary=reports.append
            )
        assert requests == ["list"]
    else:
        with pytest.raises(PurgeRefused, match="Work remains"):
            await apply(
                rt, path, workspace_id=tenant, all_workspaces=False, on_summary=reports.append
            )
        assert requests == ["delete", "fetch", "fetch"]
        assert reports[0]["run_activity"]["provider_failed"] == 1
        assert reports[0]["run_activity"]["provider_confirmed"] == 0
        assert reports[0]["for_person"][0]["reason"] == "provider delete did not remove the store"
    assert await _pointer_exists(db_session_factory, store_id)
    assert store_id in state.stores


@pytest.mark.asyncio
async def test_verify_counts_misplaced_selfhosted_file_in_either_workspace(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    owner = await make_tenant(db_session, workspace_id="purge-store-owner")
    other = await make_tenant(db_session, workspace_id="purge-file-owner")
    store_id, file_id = uuid.uuid4(), uuid.uuid4()
    db_session.add(
        SelfHostedMemoryStore(
            id=store_id, tenant_id=owner.id, agent_id=uuid.uuid4(), scope="shared"
        )
    )
    await db_session.flush()
    db_session.add(
        SelfHostedMemory(
            id=file_id,
            tenant_id=other.id,
            store_id=store_id,
            path="/PLANTED-PATH",
            content="PLANTED-CONTENT",
            content_sha256="0" * 64,
        )
    )
    await db_session.commit()
    rt = _runtime(db_session_factory, FakeMemoryStoreState())
    for selected, key, expected in (
        (other.id, "file-owner", {"own_stores": 0, "own_files": 0, "misplaced_files": 1}),
        (owner.id, "store-owner", {"own_stores": 1, "own_files": 1, "misplaced_files": 1}),
    ):
        path = tmp_path / f"{key}.json"
        report = await inventory(rt, path, workspace_id=selected, all_workspaces=False)
        if selected == other.id:
            assert report["for_person"] == [
                {
                    "store_id": str(store_id),
                    "workspace_id": str(other.id),
                    "kind": "selfhosted",
                    "reason": "another workspace's store holds this workspace's files",
                }
            ]
            assert json.loads(path.read_text())["own_counts"] == [
                {"workspace_id": str(other.id), "stores": 0, "files": 0}
            ]
            with pytest.raises(PurgeRefused, match=r"Work remains\."):
                await apply(rt, path, workspace_id=selected, all_workspaces=False)
            assert all(
                note["event"] != "apply_finished" for note in json.loads(path.read_text())["notes"]
            )
            async with db_session_factory() as session:
                assert await session.get(SelfHostedMemoryStore, store_id) is not None
                assert await session.get(SelfHostedMemory, file_id) is not None
        with pytest.raises(PurgeRefused, match="^Verification failed: ") as failure:
            await verify(rt, path, workspace_id=selected, all_workspaces=False)
        result = json.loads(str(failure.value).removeprefix("Verification failed: "))
        assert {field: result[field] for field in expected} == expected


@pytest.mark.asyncio
async def test_apply_removes_own_store_and_leaves_misplaced_file_for_review(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    other = await make_tenant(db_session, workspace_id="purge-other-store")
    selected = await make_tenant(db_session, workspace_id="purge-selected-store")
    other_store, own_store = uuid.uuid4(), uuid.uuid4()
    misplaced_file, own_file = uuid.uuid4(), uuid.uuid4()
    for store_id, workspace_id in ((other_store, other.id), (own_store, selected.id)):
        db_session.add(
            SelfHostedMemoryStore(
                id=store_id, tenant_id=workspace_id, agent_id=uuid.uuid4(), scope="shared"
            )
        )
    await db_session.flush()
    for file_id, store_id in ((misplaced_file, other_store), (own_file, own_store)):
        db_session.add(
            SelfHostedMemory(
                id=file_id,
                tenant_id=selected.id,
                store_id=store_id,
                path="/PLANTED-PATH",
                content="PLANTED-CONTENT",
                content_sha256="0" * 64,
            )
        )
    await db_session.commit()

    rt = _runtime(db_session_factory, FakeMemoryStoreState())
    path = tmp_path / "approved.json"
    report = await inventory(rt, path, workspace_id=selected.id, all_workspaces=False)
    assert json.loads(path.read_text())["own_counts"] == [
        {"workspace_id": str(selected.id), "stores": 1, "files": 1}
    ]
    assert report["for_person"] == [
        {
            "store_id": str(other_store),
            "workspace_id": str(selected.id),
            "kind": "selfhosted",
            "reason": "another workspace's store holds this workspace's files",
        }
    ]

    with pytest.raises(PurgeRefused, match=r"Work remains\."):
        await apply(rt, path, workspace_id=selected.id, all_workspaces=False)
    assert all(note["event"] != "apply_finished" for note in json.loads(path.read_text())["notes"])
    async with db_session_factory() as session:
        assert await session.get(SelfHostedMemoryStore, own_store) is None
        assert await session.get(SelfHostedMemory, own_file) is None
        assert await session.get(SelfHostedMemoryStore, other_store) is not None
        assert await session.get(SelfHostedMemory, misplaced_file) is not None

    with pytest.raises(PurgeRefused, match="^Verification failed: ") as failure:
        await verify(rt, path, workspace_id=selected.id, all_workspaces=False)
    result = json.loads(str(failure.value).removeprefix("Verification failed: "))
    assert result["own_stores"] == 0
    assert result["own_files"] == 0
    assert result["misplaced_files"] == 1
    assert result["review_stores"] == 1


@pytest.mark.asyncio
async def test_purge_pacing_ignores_overflowing_server_date(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.adapters.cli.commands.memory_purge import (  # pyright: ignore[reportPrivateUsage]
        _Provider,  # pyright: ignore[reportPrivateUsage]
    )
    from mux.drivers.anthropic import MemoryStoreDeleteAttempt
    from mux.state.mutation_retry import MutationFailure

    requests: list[tuple[str, str]] = []

    def delete_refused(request: httpx.Request) -> httpx.Response:
        requests.append((request.method, request.url.path))
        return httpx.Response(
            409,
            headers={"Date": "Wed, 01 Jan 3000000000 08:00:00 GMT"},
            json={"type": "error", "error": {"type": "conflict_error"}},
        )

    rt = _runtime(db_session_factory, FakeMemoryStoreState(), delete_refused)
    assert await _Provider(rt).delete("memstore_1") == MemoryStoreDeleteAttempt(
        confirmed=False,
        transmission_confirmed=True,
        failure=MutationFailure("rejected", retryable=False, reason="http_409"),
        retry_after_s=None,
        in_use=False,
    )
    assert requests == [("DELETE", "/v1/memory_stores/memstore_1")]


@pytest.mark.asyncio
async def test_verify_reports_disputed_store_in_either_selected_workspace(
    db_schema: str,
    db_session: AsyncSession,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    from daimon.adapters.cli.main import app
    from daimon.testing.db import preflight_test_database
    from sqlalchemy.engine import make_url
    from typer.testing import CliRunner

    first = await make_tenant(db_session, workspace_id="purge-listed-owner")
    second = await make_tenant(db_session, workspace_id="purge-fetched-owner")
    await db_session.commit()
    url = make_url(preflight_test_database(db_schema).url).update_query_dict(
        {"dsn": f"postgresql:///?search_path={db_schema},public"}
    )
    monkeypatch.setenv("DAIMON_DATABASE__URL", url.render_as_string(hide_password=False))
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-ant-offline-test")
    monkeypatch.setenv("DAIMON_ANTHROPIC__BASE_URL", "https://provider.test")
    state = FakeMemoryStoreState()
    base = make_fake_memory_store_handler(state)
    async with build_fake_anthropic(base) as native:
        store = await native.beta.memory_stores.create(
            name="DISPUTED", metadata={"daimon_tenant": str(first.id)}
        )

    async def transport(
        _transport: httpx.AsyncHTTPTransport, request: httpx.Request
    ) -> httpx.Response:
        assert request.method == "GET"
        if request.url.path == f"/v1/memory_stores/{store.id}":
            return httpx.Response(
                200, json={**state.stores[store.id], "metadata": {"daimon_tenant": str(second.id)}}
            )
        assert request.url.path == "/v1/memory_stores"
        return base(request)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", transport)
    for workspace in (first.id, second.id):
        path = tmp_path / f"{workspace}.json"
        options = ["--workspace-id", str(workspace), "--file", str(path), "--json"]
        created = await asyncio.to_thread(
            CliRunner().invoke, app, ["memory", "purge-inventory", *options]
        )
        assert created.exit_code == 0, (created.output, created.exception)
        failed = await asyncio.to_thread(
            CliRunner().invoke, app, ["memory", "purge-verify", *options]
        )
        assert failed.exit_code == 1, (failed.output, failed.exception)
        result = json.loads(failed.stdout)
        assert (
            json.loads(result["error"].removeprefix("Verification failed: "))["review_stores"] == 1
        )
        assert result["summary"]["for_person"] == [
            {
                "store_id": store.id,
                "workspace_id": str(workspace),
                "kind": "unbound",
                "reason": "listing metadata changed",
            }
        ]


@pytest.mark.asyncio
async def test_apply_counts_refused_delete_in_its_review_group(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, store_id = await _plant(db_session, db_session_factory)
    path = tmp_path / "approved.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    state.delete_in_use.add(store_id)
    reports: list[dict[str, Any]] = []

    with pytest.raises(PurgeRefused, match=r"^Work remains\."):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False, on_summary=reports.append)
    (report,) = reports
    assert report["review_stores"] == 1
    (group,) = report["stores"]
    assert group["workspace_id"] == str(tenant)
    assert group["kind"] == "agent"
    assert group["for_person"] == 1
    assert await _pointer_exists(db_session_factory, store_id)


@pytest.mark.asyncio
async def test_apply_counts_missing_pointer_rows_separately_from_store_ids(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await make_tenant(db_session, workspace_id="purge-two-missing-pointers")
    store_id = "memstore_absent"
    _add_pointer(db_session, "agent", tenant.id, store_id)
    _add_pointer(db_session, "agent", tenant.id, store_id)
    await db_session.commit()
    rt = _runtime(db_session_factory, FakeMemoryStoreState())
    path = tmp_path / "approved.json"

    report = await inventory(rt, path, workspace_id=tenant.id, all_workspaces=False)
    (group,) = report["stores"]
    assert group["not_found_rows"] == 2
    assert report["missing_row_ids"] == ["memstore_absent"]
    with pytest.raises(PurgeRefused, match=r"\b2 missing rows\b"):
        await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("header", "expected"),
    [
        ("2", [0.2, 2.0]),
        ("60", [0.2, 60.0]),
        ("61", [0.2, 0.2]),
        ("1e100", [0.2, 0.2]),
    ],
)
async def test_purge_pacing_obeys_only_bounded_retry_hints(
    header: str, expected: list[float]
) -> None:
    from daimon.adapters.cli.commands.memory_purge import (  # pyright: ignore[reportPrivateUsage]
        _Paced,  # pyright: ignore[reportPrivateUsage]
    )

    now = 0.0
    sleeps: list[float] = []
    requests: list[str] = []

    def clock() -> float:
        return now

    async def sleep(seconds: float) -> None:
        nonlocal now
        sleeps.append(seconds)
        now += seconds

    def reply(request: httpx.Request) -> httpx.Response:
        requests.append(request.method)
        return httpx.Response(
            200,
            json={"id": "memstore_1", "type": "memory_store"},
            headers={"Retry-After": header},
        )

    paced = _Paced(clock=clock, sleep=sleep)
    paced.next_at = 0.2
    async with build_fake_anthropic(reply) as client:
        stores = client.with_middleware(paced).beta.memory_stores.with_raw_response
        await stores.retrieve("memstore_1")
        await stores.retrieve("memstore_1")

    assert requests == ["GET", "GET"]
    assert sleeps == expected


def test_purge_review_preserves_last_proof_that_a_store_is_absent() -> None:
    from collections import Counter

    from daimon.adapters.cli.commands.memory_purge import (  # pyright: ignore[reportPrivateUsage]
        _record_review,  # pyright: ignore[reportPrivateUsage]
    )

    workspace = "00000000-0000-0000-0000-000000000001"
    group: Counter[str] = Counter({"not_found_rows": 1})
    absent = {
        "store_id": "memstore_s",
        "workspace_id": workspace,
        "kind": "agent",
        "reason": "store not found",
    }
    snapshot: dict[str, Any] = {
        "local": {workspace},
        "counts": {(workspace, "agent"): group},
        "missing_row_ids": ["memstore_s"],
        "review_store_ids": [],
        "for_person": [absent],
        "observations": [absent],
    }

    _record_review(snapshot, {**absent, "reason": "provider fetch failed"})
    assert snapshot["review_store_ids"] == []
    assert snapshot["for_person"] == [absent]
    assert snapshot["observations"] == [absent]
    assert group == {"not_found_rows": 1}

    _record_review(
        snapshot, {**absent, "store_id": "memstore_t", "reason": "provider fetch failed"}
    )
    assert snapshot["review_store_ids"] == ["memstore_t"]
    assert group["for_person"] == 1
