"""Operator memory deletion requires fetched ownership and durable proof."""

from __future__ import annotations

import json
import os
import stat
import uuid
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest
from anthropic.types.beta import BetaManagedAgentsSession
from daimon.adapters.cli.commands.memory_purge import (
    apply,
    classify_row,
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
    SessionSettleState,
    ThreadSession,
    WorkspaceMoveMap,
)
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores.tenants import set_provision_status
from daimon.testing.factories import make_tenant
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    FakeMemoryStoreState,
    FakeProviderInterrupted,
    build_fake_anthropic,
    combine_handlers,
    make_fake_ma_handler,
    make_fake_memory_store_handler,
)
from pydantic import SecretStr
from rich.console import Console
from sqlalchemy import delete, event, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _snapshot(store_id: str | None = None) -> dict[str, object]:
    return SessionSnapshot(
        ma_agent_id="agent_test",
        model_id="claude-sonnet-5",
        system_sha256=None,
        skills_sha256="skills",
        environment_id="env_test",
        repo_url=None,
        repo_branch=None,
        memory_store_id=store_id,
        vault_id=None,
        tools_sha256="tools",
        mcp_servers_sha256="mcp",
        env_sha256="env",
        agent_version=1,
        agent_name="test",
    ).model_dump(mode="json")


def test_row_classification_requires_fetched_workspace() -> None:
    assert classify_row("workspace-a", "workspace-a", found=True) == "deletable_row"
    assert classify_row("workspace-a", "workspace-b", found=True) == "for_person_metadata"
    assert classify_row("workspace-a", None, found=True) == "for_person_metadata"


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


async def _with_conversation(
    rt: CliRuntime, state: FakeMemoryStoreState, store_id: str
) -> tuple[CliRuntime, FakeSessionsState, BetaManagedAgentsSession]:
    sessions = FakeSessionsState(ma=FakeMAState())
    client = build_fake_anthropic(
        combine_handlers(
            make_fake_memory_store_handler(state),
            make_fake_sessions_handler(sessions),
            make_fake_ma_handler(sessions.ma),
        )
    )
    with_sessions = cast(
        CliRuntime,
        SimpleNamespace(
            sessionmaker=rt.sessionmaker,
            anthropic=client,
            settings=rt.settings,
        ),
    )
    agent = await client.beta.agents.create(name="test", model="claude-sonnet-5")
    conversation = await client.beta.sessions.create(
        agent=agent.id,
        environment_id="env_test",
        resources=[{"type": "memory_store", "memory_store_id": store_id}],
    )
    return with_sessions, sessions, conversation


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


async def test_inventory_and_apply_one_workspace(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, other, ids = await _plant(db_session, db_session_factory)
    path = tmp_path / "inventory.json"
    data = await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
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
        "listed_ids",
        "entries",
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
    }
    console = Console(record=True, width=300)
    print_counts(console, data, as_json=False)
    assert "deletable_row" in console.export_text()
    assert "PLANTED" not in console.export_text()
    json_console = Console(record=True, width=300)
    print_counts(json_console, data, as_json=True)
    json_output = json_console.export_text()
    assert "PLANTED" not in json_output
    table = {(row["workspace_id"], row["kind"]): row for row in json.loads(json_output)}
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
    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert set(state.stores) == {
        ids["provider_only"],
        ids["unknown_only"],
        ids["wrong"],
        ids["other_store"],
    }
    async with rt.sessionmaker() as session:
        rows = (await session.scalars(select(AgentMemoryStore))).all()
        assert len(rows) == 2 and {row.tenant_id for row in rows} == {tenant, other}
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    with pytest.raises(PurgeRefused, match='"inventory_still_found": 3'):
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)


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
    await apply(rt, path, workspace_id=None, all_workspaces=True)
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
    path = tmp_path / "archived.json"
    data = await inventory(rt, path, workspace_id=None, all_workspaces=True)
    assert len(data["entries"]) == 1
    assert data["entries"][0]["class"] == "deletable_row"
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
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    with pytest.raises(PurgeRefused, match="active_unreadable=1"):
        await apply(rt, path, workspace_id=None, all_workspaces=True)
    async with rt.sessionmaker.begin() as session:
        await session.execute(delete(ThreadSession).where(ThreadSession.tenant_id == tenant.id))
    await apply(rt, path, workspace_id=None, all_workspaces=True)
    assert store.id not in state.stores
    proof = await verify(rt, path, workspace_id=None, all_workspaces=True)
    assert proof["inventory_fetched"] == 1
    assert proof["inventory_still_found"] == proof["listed_ids_remaining"] == 0
    assert proof["rows_left"] == proof["incomplete"] == 0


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
    await apply(rt, path, workspace_id=None, all_workspaces=True)
    with pytest.raises(PurgeRefused, match='"listed_ids_remaining": 3'):
        await verify(rt, path, workspace_id=None, all_workspaces=True)
    state.stores["memstore_later"] = dict(state.stores[ids["provider_only"]], id="memstore_later")
    with pytest.raises(PurgeRefused, match='"listed_ids_remaining": 4'):
        await verify(rt, path, workspace_id=None, all_workspaces=True)


async def test_move_record_is_ownership_proof_without_workspace_metadata(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, _, _, ids = await _plant(db_session, db_session_factory)
    state.stores[ids["moved"]]["metadata"] = {}
    path = tmp_path / "move-without-metadata.json"
    data = await inventory(rt, path, workspace_id=None, all_workspaces=True)
    moved = next(entry for entry in data["entries"] if entry["store_id"] == ids["moved"])
    assert moved["class"] == "deletable_move"
    await apply(rt, path, workspace_id=None, all_workspaces=True)
    assert ids["moved"] not in state.stores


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
    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert store.id in state.stores
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    with pytest.raises(PurgeRefused, match="Verification failed") as failure:
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)
    assert '"inventory_still_found": 4' in str(failure.value)


async def test_wrong_key_never_clears_not_found_rows(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    state.stores.clear()
    path = tmp_path / "wrong-key.json"
    data = await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    assert all(
        entry["class"] == "for_person_not_found"
        for entry in data["entries"]
        if entry["kind"] != "unbound"
    )
    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    async with rt.sessionmaker() as session:
        assert len((await session.scalars(select(AgentMemoryStore))).all()) == 4
    assert ids["agent"] not in state.stores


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

    with pytest.raises(PurgeRefused, match="left for review"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["agent"] in state.stores
    async with rt.sessionmaker() as session:
        row = (
            await session.scalars(
                select(AgentMemoryStore).where(
                    AgentMemoryStore.tenant_id == tenant,
                    AgentMemoryStore.memory_store_id == "memstore_new",
                )
            )
        ).one()
        assert row.memory_store_id == "memstore_new"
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
    with pytest.raises(PurgeRefused, match="left for review"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    checkpoint = json.loads(path.read_text())
    checkpoint_states = {entry["store_id"]: entry["state"] for entry in checkpoint["entries"]}
    assert checkpoint_states[ids["room"]] == "error"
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
    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["room"] not in state.stores
    with pytest.raises(PurgeRefused, match='"inventory_still_found": 3'):
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)


async def test_changed_store_metadata_is_skipped(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    rt, state, tenant, other, ids = await _plant(db_session, db_session_factory)
    path = tmp_path / "changed.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    state.stores[ids["agent"]]["metadata"]["daimon_tenant"] = str(other)
    with pytest.raises(PurgeRefused, match="left for review"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["agent"] in state.stores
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
    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    state.stores[ids["agent"]] = old
    with pytest.raises(PurgeRefused, match="Verification failed"):
        await verify(rt, path, workspace_id=tenant, all_workspaces=False)


async def test_verify_rechecks_already_gone_and_full_pointer_bindings(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    path = tmp_path / "gone-reappeared.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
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
    import httpx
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


async def test_apply_refuses_wrong_key_age_and_unlocked_switch(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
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
    rt.settings.features["memory_shared"] = "on"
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
    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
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
    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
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
        "pending" if boundary == "after_delete" else "verified_gone"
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
        with pytest.raises(PurgeRefused, match="left for review"):
            await apply(rt, path, workspace_id=tenant.id, all_workspaces=False)
    else:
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


async def test_apply_refuses_pending_work_and_unreadable_active_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    from datetime import UTC, datetime

    from daimon.adapters.cli.commands.memory_purge import PurgeRefused
    from daimon.core._models import ErasureWork, TenantRetirement, ThreadSession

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
    async with rt.sessionmaker.begin() as session:
        await session.execute(delete(ErasureWork))
        await session.execute(delete(TenantRetirement))
        session.add(
            ThreadSession(
                tenant_id=tenant,
                platform="discord",
                thread_id="active-test",
                ma_session_id="session_missing",
                public_thread=False,
                status="live",
                active_turn_started_at=datetime.now(UTC),
            )
        )
    with pytest.raises(PurgeRefused, match="active_unreadable=1"):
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
    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["moved"] in state.stores


@pytest.mark.parametrize("run_status,kind", [("waiting", "waiting"), ("running", "active")])
async def test_apply_refuses_live_workflow_with_store_or_unreadable_conversation(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    run_status: str,
    kind: str,
) -> None:
    from decimal import Decimal

    from daimon.adapters.cli.commands.memory_purge import PurgeRefused
    from daimon.core._models import (
        Workflow,
        WorkflowAttempt,
        WorkflowLane,
        WorkflowRun,
        WorkflowStep,
    )

    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    rt, _sessions, conversation = await _with_conversation(rt, state, ids["agent"])
    path = tmp_path / "waiting.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    workflow_id = uuid.uuid4()
    run_id = uuid.uuid4()
    async with rt.sessionmaker.begin() as session:
        session.add(
            Workflow(
                id=workflow_id,
                tenant_id=tenant,
                name="test",
                draft_spec={},
                state={},
            )
        )
        await session.flush()
        session.add(
            WorkflowRun(
                id=run_id,
                tenant_id=tenant,
                workflow_id=workflow_id,
                version=1,
                number=1,
                status=run_status,
                triggered_by={},
                trigger_kind="manual",
                trigger_key="test",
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
                session_id="session_unreadable",
            )
        )
        session.add(
            WorkflowLane(
                tenant_id=tenant,
                run_id=run_id,
                lane_key="store",
                agent_id="agent_test",
                session_id=conversation.id,
            )
        )
        step_id = uuid.uuid4()
        session.add(
            WorkflowStep(
                id=step_id,
                tenant_id=tenant,
                run_id=run_id,
                node_id="attempt",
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
                session_id="session_attempt_unreadable",
                cost_usd=Decimal("0"),
            )
        )
    with pytest.raises(PurgeRefused, match=f"{kind}_with_store=1, {kind}_unreadable=2"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert len(state.stores) == 8


@pytest.mark.parametrize("status", ["running", "rescheduling", "future_state"])
@pytest.mark.parametrize("tracking", ["grant", "send"])
async def test_apply_refuses_unmapped_active_agent_chat(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    status: str,
    tracking: str,
) -> None:
    from daimon.adapters.cli.commands.memory_purge import PurgeRefused

    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    rt, sessions, conversation = await _with_conversation(rt, state, ids["agent"])
    sessions.sessions[conversation.id] = conversation.model_copy(update={"status": status})
    async with rt.sessionmaker.begin() as session:
        session.add(
            SessionSettleState(
                managed_session_id=conversation.id,
                agent_chat_grant="chat-grant" if tracking == "grant" else None,
                agent_chat_sends=1 if tracking == "send" else None,
            )
        )
    path = tmp_path / "agent-chat.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    with pytest.raises(PurgeRefused, match="agent_chat_with_store=1"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["agent"] in state.stores


async def test_gone_agent_chat_session_does_not_block_apply(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    rt, _sessions, _conversation = await _with_conversation(rt, state, ids["agent"])
    async with rt.sessionmaker.begin() as session:
        session.add(SessionSettleState(managed_session_id="session_gone", agent_chat_sends=1))
    path = tmp_path / "gone-agent-chat.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["agent"] not in state.stores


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
    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert store.id in state.stores


async def test_active_conversation_with_store_blocks_but_store_free_one_does_not(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    from datetime import UTC, datetime

    from daimon.adapters.cli.commands.memory_purge import PurgeRefused
    from daimon.core._models import ThreadSession

    rt, state, tenant, _, ids = await _plant(db_session, db_session_factory)
    rt, sessions, conversation = await _with_conversation(rt, state, ids["agent"])
    async with rt.sessionmaker.begin() as session:
        session.add(
            ThreadSession(
                tenant_id=tenant,
                platform="discord",
                thread_id="active-with-store",
                ma_session_id=conversation.id,
                public_thread=False,
                status="live",
                active_turn_started_at=datetime.now(UTC),
                effective_config=_snapshot(ids["agent"]),
            )
        )
    path = tmp_path / "active.json"
    await inventory(rt, path, workspace_id=tenant, all_workspaces=False)
    with pytest.raises(PurgeRefused, match="active_with_store=1"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["agent"] in state.stores
    sessions.sessions[conversation.id] = conversation.model_copy(update={"resources": []})
    with pytest.raises(PurgeRefused, match="active_with_store=1"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    async with rt.sessionmaker.begin() as session:
        row = (
            await session.scalars(
                select(ThreadSession).where(ThreadSession.ma_session_id == conversation.id)
            )
        ).one()
        row.effective_config = {"invalid": True}
    with pytest.raises(PurgeRefused, match="active_unreadable=1"):
        await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    async with rt.sessionmaker.begin() as session:
        row = (
            await session.scalars(
                select(ThreadSession).where(ThreadSession.ma_session_id == conversation.id)
            )
        ).one()
        row.effective_config = _snapshot()
    await apply(rt, path, workspace_id=tenant, all_workspaces=False)
    assert ids["agent"] not in state.stores
