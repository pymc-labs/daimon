"""Behavior tests for lazy memory-store provisioning (agent memory feature)."""

from __future__ import annotations

import ast
import re
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import anthropic
import httpx
import pytest
from daimon.core._models import SelfHostedMemoryStore as StoredMemoryRow
from daimon.core.features.deployment import env_features
from daimon.core.memory_resource import (
    CHANNEL_MEMORY_INSTRUCTIONS,
    MEMORY_INSTRUCTIONS,
    PERSONAL_MEMORY_INSTRUCTIONS,
    READ_ONLY_CHANNEL_MEMORY_INSTRUCTIONS,
    READ_ONLY_MEMORY_INSTRUCTIONS,
    READ_ONLY_PERSONAL_MEMORY_INSTRUCTIONS,
    SHARED_ONLY_MEMORY_INSTRUCTIONS,
    archive_memory_store_for_agent,
    delete_personal_memory_stores_for_account,
    ensure_channel_memory_store_and_mount,
    ensure_memory_store_and_mount,
    ensure_personal_memory_store_and_mount,
)
from daimon.core.memory_store import selfhosted_store
from daimon.core.mux_backend import resource_scope
from daimon.core.stores import selfhosted_memory
from daimon.core.stores.agent_memory_stores import (
    get_memory_store_id,
    get_personal_memory_store_id,
    insert_memory_store,
    insert_personal_memory_store,
    list_channel_memory_stores_for_agent,
)
from daimon.testing.factories import make_tenant
from daimon.testing.settings_mock import bare_settings
from mux.testing.drivers.anthropic.ma import (
    FakeMemoryStoreState,
    build_fake_anthropic,
    make_fake_memory_store_handler,
)
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


@pytest.mark.parametrize(
    ("read_only", "private_shared", "personal_mounted", "expected_access", "expected_text"),
    [
        (False, False, False, "read_write", SHARED_ONLY_MEMORY_INSTRUCTIONS),
        (True, False, False, "read_only", READ_ONLY_MEMORY_INSTRUCTIONS),
        (False, True, True, "read_only", "private-with-personal"),
        (False, True, False, "read_only", READ_ONLY_MEMORY_INSTRUCTIONS),
        (True, True, True, "read_only", READ_ONLY_MEMORY_INSTRUCTIONS),
    ],
    ids=["room", "sealed", "private", "private-without-personal", "all-read-only"],
)
async def test_cold_path_creates_store_and_binding(
    read_only: bool,
    private_shared: bool,
    personal_mounted: bool,
    expected_access: str,
    expected_text: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()  # visible to the factory's separate sessions
    agent_id = uuid.uuid4()
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))

    mount = await ensure_memory_store_and_mount(
        client,
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=agent_id,
        agent_name="daimon",
        read_only=read_only,
        shared_memory_read_only=private_shared,
        personal_mounted=personal_mounted,
    )

    assert mount["type"] == "memory_store"
    assert mount["access"] == expected_access
    if expected_text == "private-with-personal":
        assert "shared memory is read-only in private chats" in mount["instructions"]
        assert "personal memory when it is writable" in mount["instructions"]
        assert "from a room" in mount["instructions"]
    else:
        assert mount["instructions"] == expected_text
    assert mount["memory_store_id"] in state.stores
    created = state.stores[mount["memory_store_id"]]
    assert created["metadata"]["daimon_tenant"] == str(tenant.id)
    assert created["metadata"]["daimon_agent"] == str(agent_id)
    bound = await get_memory_store_id(db_session, tenant_id=tenant.id, agent_id=agent_id)
    assert bound == mount["memory_store_id"]


@pytest.mark.parametrize("locked", [False, True], ids=["unlocked", "deployment-locked-off"])
async def test_warm_path_makes_no_api_calls(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
    locked: bool,
) -> None:
    tenant = await make_tenant(db_session)
    agent_id = uuid.uuid4()
    await insert_memory_store(
        db_session, tenant_id=tenant.id, agent_id=agent_id, memory_store_id="memstore_X"
    )
    await db_session.commit()
    if locked:
        monkeypatch.setenv("DAIMON_FEATURES__MEMORY_SHARED", "off:locked")
        env_features.cache_clear()
        request.addfinalizer(env_features.cache_clear)

    def refuse(request):  # any API call is a test failure
        raise AssertionError(f"warm path must not call the API: {request.url}")

    client = build_fake_anthropic(refuse)
    mount = await ensure_memory_store_and_mount(
        client,
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=agent_id,
        agent_name="daimon",
    )
    assert mount is not None and mount["memory_store_id"] == "memstore_X"


@pytest.mark.parametrize("source", ["environment", "settings"])
async def test_cold_path_locked_off_returns_no_store_without_a_provider_call(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
    source: str,
) -> None:
    from daimon.core.memory_resource import _ensure_store  # pyright: ignore[reportPrivateUsage]

    tenant = await make_tenant(db_session)
    await db_session.commit()
    agent_id = uuid.uuid4()
    settings = bare_settings() if source == "settings" else None
    if settings is not None:
        settings.features["memory_shared"] = "off:locked"
    else:
        monkeypatch.setenv("DAIMON_FEATURES__MEMORY_SHARED", "off:locked")
    env_features.cache_clear()
    request.addfinalizer(env_features.cache_clear)
    state = FakeMemoryStoreState()
    handler = make_fake_memory_store_handler(state)
    creates: list[str] = []

    def record(request: httpx.Request) -> httpx.Response:
        if (request.method, request.url.path) == ("POST", "/v1/memory_stores"):
            creates.append(request.url.path)
        return handler(request)

    client = build_fake_anthropic(record)

    async def read(session: AsyncSession) -> str | None:
        return await get_memory_store_id(session, tenant_id=tenant.id, agent_id=agent_id)

    async def insert(session: AsyncSession, store_id: str) -> str:
        return await insert_memory_store(
            session, tenant_id=tenant.id, agent_id=agent_id, memory_store_id=store_id
        )

    found = await _ensure_store(
        client,
        db_session_factory,
        scope=resource_scope(tenant_id=str(tenant.id)),
        read_binding=read,
        insert_binding=insert,
        kind="shared",
        settings=settings,
        name="daimon",
        description="shared",
        metadata={},
    )
    assert found is None
    assert creates == []
    assert state.stores == {}
    assert await get_memory_store_id(db_session, tenant_id=tenant.id, agent_id=agent_id) is None


@pytest.mark.parametrize("kind", ["shared", "personal", "channel"])
@pytest.mark.parametrize("source", ["environment", "settings"])
async def test_selfhosted_cold_path_locked_off_returns_none_and_warm_path_still_reads(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
    kind: str,
    source: str,
) -> None:
    from daimon.core.stores.selfhosted_memory import SHARED_SCOPE, channel_scope, personal_scope

    tenant = await make_tenant(db_session)
    await db_session.commit()
    agent_id = uuid.uuid4()
    account_id = uuid.uuid4()
    scope = {
        "shared": SHARED_SCOPE,
        "personal": personal_scope(account_id),
        "channel": channel_scope("discord", "c1"),
    }[kind]
    warm = await selfhosted_store(
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=agent_id,
        scope=scope,
        account_id=account_id if kind == "personal" else None,
        create=True,
    )
    assert warm is not None
    settings = bare_settings() if source == "settings" else None
    if settings is not None:
        settings.features[f"memory_{kind}"] = "off:locked"
    else:
        monkeypatch.setenv(f"DAIMON_FEATURES__MEMORY_{kind.upper()}", "off:locked")
    env_features.cache_clear()
    request.addfinalizer(env_features.cache_clear)
    assert (
        await selfhosted_store(
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=uuid.uuid4(),
            scope=scope,
            account_id=account_id if kind == "personal" else None,
            create=True,
            settings=settings,
        )
        is None
    )
    found = await selfhosted_store(
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=agent_id,
        scope=scope,
        create=True,
        settings=settings,
    )
    assert found is not None and found.id == warm.id
    if settings is not None:
        settings.features[f"memory_{kind}"] = "off"
    else:
        monkeypatch.setenv(f"DAIMON_FEATURES__MEMORY_{kind.upper()}", "off")
    env_features.cache_clear()
    assert (
        await selfhosted_store(
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=uuid.uuid4(),
            scope=scope,
            account_id=account_id if kind == "personal" else None,
            create=True,
            settings=settings,
        )
        is not None
    ), "an unlocked deployment value keeps the existing creation behavior"


@pytest.mark.parametrize("locked", [True, False], ids=["locked", "unlocked"])
async def test_selfhosted_store_retired_between_lookup_and_creation(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
    locked: bool,
) -> None:
    normal = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with normal.begin() as session:
        tenant = await make_tenant(session)
    agent_id = uuid.uuid4()
    original = await selfhosted_store(
        normal,
        tenant_id=tenant.id,
        agent_id=agent_id,
        scope=selfhosted_memory.SHARED_SCOPE,
        create=True,
    )
    assert original is not None
    if locked:
        monkeypatch.setenv("DAIMON_FEATURES__MEMORY_SHARED", "off:locked")
        env_features.cache_clear()
        request.addfinalizer(env_features.cache_clear)
    retired = False

    class RetiringSession(AsyncSession):
        async def scalar(self, statement: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal retired
            found = await super().scalar(statement, *args, **kwargs)
            if found == uuid.UUID(original.id) and not retired:
                retired = True
                async with normal.begin() as writer:
                    await writer.execute(
                        update(StoredMemoryRow)
                        .where(StoredMemoryRow.id == found)
                        .values(archived_at=datetime.now(UTC))
                    )
            return found

    racing = async_sessionmaker(
        db_committing_engine, class_=RetiringSession, expire_on_commit=False
    )
    result = await selfhosted_store(
        racing,
        tenant_id=tenant.id,
        agent_id=agent_id,
        scope=selfhosted_memory.SHARED_SCOPE,
        create=True,
    )
    assert retired
    async with normal() as session:
        live = await selfhosted_memory.get_store_id(
            session,
            tenant_id=tenant.id,
            agent_id=agent_id,
            scope=selfhosted_memory.SHARED_SCOPE,
        )
    if locked:
        assert result is None and live is None, "no replacement row under the lock"
    else:
        assert result is not None and live == uuid.UUID(result.id)
        assert result.id != original.id, "the unlocked path creates a replacement"


def _selfhosted_store_creators(source: str, *, path: str) -> list[str]:
    nodes = list(ast.walk(ast.parse(source)))
    aliases = {"selfhosted_store"}
    for node in nodes:
        if isinstance(node, ast.ImportFrom):
            aliases.update(
                item.asname or item.name for item in node.names if item.name == "selfhosted_store"
            )
    direct_calls = {node.func: node for node in nodes if isinstance(node, ast.Call)}
    calls: list[str] = []
    for node in nodes:
        if not (
            isinstance(node, ast.Name)
            and node.id in aliases
            or isinstance(node, ast.Attribute)
            and node.attr == "selfhosted_store"
        ):
            continue
        # A callable that escapes a direct call can bind or forward create elsewhere.
        name = ast.unparse(node)
        call = direct_calls.get(node)
        if call is None:
            raise AssertionError(f"{path}:{node.lineno}: unclassified reference to {name}")
        if any(
            keyword.arg is None
            or (keyword.arg == "create" and ast.unparse(keyword.value) != "False")
            for keyword in call.keywords
        ):
            calls.append(name)
    return calls


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        (
            "from daimon.core.memory_store import selfhosted_store as open_store\n"
            "open_store(db, create=True)",
            ["open_store"],
        ),
        (
            "def helper(db, **options):\n"
            "    return memory_store.selfhosted_store(db, **options)\n"
            "helper(db, create=True)",
            ["memory_store.selfhosted_store"],
        ),
        (
            "async def another_caller():\n    await selfhosted_store(db, create=enabled)",
            ["selfhosted_store"],
        ),
        ("selfhosted_store(db, create=False)\nselfhosted_store(db)", []),
    ],
)
def test_selfhosted_creation_scan_detects_other_callers(source: str, expected: list[str]) -> None:
    assert _selfhosted_store_creators(source, path="tests/fixture.py") == expected


@pytest.mark.parametrize(
    "source",
    [
        "open_store = selfhosted_store\nopen_store(db, create=True)",
        "partial(selfhosted_store, create=True)",
    ],
    ids=["assignment-alias", "partial"],
)
def test_selfhosted_creation_scan_rejects_an_indirect_reference(source: str) -> None:
    with pytest.raises(AssertionError) as error:
        _selfhosted_store_creators(source, path="packages/core/daimon/core/new_caller.py")
    assert str(error.value) == (
        "packages/core/daimon/core/new_caller.py:1: unclassified reference to selfhosted_store"
    )


def test_store_layer_creator_has_one_caller() -> None:
    root = Path(__file__).resolve().parents[3]
    mentions: list[tuple[str, str]] = []
    creators: list[tuple[str, str]] = []
    for tree in (root / "packages", root / "apps"):
        for path in tree.rglob("*.py"):
            relative = path.relative_to(root)
            parts = relative.parts
            if "tests" in parts or "testing" in parts:
                continue
            source = path.read_text()
            if "selfhosted_store" in source:
                creators.extend(
                    (relative.as_posix(), name)
                    for name in _selfhosted_store_creators(source, path=relative.as_posix())
                )
            for line in source.splitlines():
                if re.search(r"\bensure_store\b", line):
                    mentions.append((str(path.relative_to(root)), line.strip()))
    assert sorted(mentions) == sorted(
        [
            ("packages/core/daimon/core/stores/selfhosted_memory.py", "async def ensure_store("),
            (
                "packages/core/daimon/core/memory_store.py",
                "store_id = await selfhosted_memory.ensure_store(",
            ),
        ]
    ), mentions
    assert creators == [("packages/core/daimon/core/host_memory.py", "selfhosted_store")], creators


async def test_lost_race_deletes_orphan_store(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Verifies the loser-cleanup wiring in ensure_memory_store_and_mount's
    warm path: with a rival binding already present, ensure() takes the warm
    path (one DB read, zero API calls), returns the rival's id, and creates
    no new store. (The true cold-path lost-race — read-then-insert loses to a
    concurrent winner between the two — is exercised at the store-layer unit
    tests for insert_memory_store; interleaving it here would require
    monkeypatching internals, which is out of scope for this test.)"""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    agent_id = uuid.uuid4()
    state = FakeMemoryStoreState()

    # Pre-plant the rival binding so ensure()'s insert loses. To force the
    # cold path despite the existing row, monkeypatching the read is fiddly;
    # instead call the store layer directly to verify loser-cleanup wiring:
    async with db_session_factory() as s, s.begin():
        winner = await insert_memory_store(
            s, tenant_id=tenant.id, agent_id=agent_id, memory_store_id="memstore_RIVAL"
        )
    assert winner == "memstore_RIVAL"

    client = build_fake_anthropic(make_fake_memory_store_handler(state))
    mount = await ensure_memory_store_and_mount(
        client,
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=agent_id,
        agent_name="daimon",
    )
    # Warm path now — rival wins, no new store created.
    assert mount["memory_store_id"] == "memstore_RIVAL"
    assert state.stores == {}


async def test_insert_failure_deletes_created_store(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A DB failure after memory_stores.create must not leak the store:
    the cold path deletes it before re-raising, so repeated session attempts
    during an outage don't accumulate unreferenced active stores."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    agent_id = uuid.uuid4()
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))

    calls = 0

    def failing_factory():
        nonlocal calls
        calls += 1
        if calls == 2:  # first call is the binding read; second is the insert txn
            raise RuntimeError("db down")
        return db_session_factory()

    with pytest.raises(RuntimeError, match="db down"):
        await ensure_memory_store_and_mount(
            client,
            failing_factory,
            tenant_id=tenant.id,
            agent_id=agent_id,
            agent_name="daimon",
        )
    assert state.stores == {}, "orphan store must be deleted when the insert fails"


async def test_cold_path_lost_race_deletes_orphan(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """True cold-path lost race: the binding read finds nothing, a rival lands
    its binding before our insert transaction runs, so insert_memory_store
    returns the rival's id and the just-created store is deleted."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    agent_id = uuid.uuid4()
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))

    calls = 0

    @asynccontextmanager
    async def _rival_then_session() -> AsyncIterator[AsyncSession]:
        async with db_session_factory() as s, s.begin():
            await insert_memory_store(
                s,
                tenant_id=tenant.id,
                agent_id=agent_id,
                memory_store_id="memstore_RIVAL",
            )
        async with db_session_factory() as s:
            yield s

    def racing_factory():
        nonlocal calls
        calls += 1
        if calls == 2:  # the insert txn — rival wins just before it
            return _rival_then_session()
        return db_session_factory()

    mount = await ensure_memory_store_and_mount(
        client,
        racing_factory,
        tenant_id=tenant.id,
        agent_id=agent_id,
        agent_name="daimon",
    )
    assert mount["memory_store_id"] == "memstore_RIVAL"
    assert state.stores == {}, "loser's store must be deleted after a lost race"


async def test_archive_helper_archives_and_clears(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    agent_id = uuid.uuid4()
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))

    mount = await ensure_memory_store_and_mount(
        client,
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=agent_id,
        agent_name="daimon",
    )
    store_id = mount["memory_store_id"]

    await archive_memory_store_for_agent(
        client, db_session_factory, tenant_id=tenant.id, agent_id=agent_id
    )
    assert state.stores[store_id]["archived_at"] is not None
    async with db_session_factory() as s:
        assert await get_memory_store_id(s, tenant_id=tenant.id, agent_id=agent_id) is None

    # idempotent: second archive on a now-unbound agent is a no-op
    await archive_memory_store_for_agent(
        client, db_session_factory, tenant_id=tenant.id, agent_id=agent_id
    )


async def test_shared_instructions_point_personal_facts_at_the_personal_store(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """With a personal store beside it, the shared store says where personal facts
    go; without one, it forbids recording them at all."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    agent_id = uuid.uuid4()
    client = build_fake_anthropic(make_fake_memory_store_handler(FakeMemoryStoreState()))

    beside = await ensure_memory_store_and_mount(
        client,
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=agent_id,
        agent_name="daimon",
        personal_mounted=True,
    )
    alone = await ensure_memory_store_and_mount(
        client, db_session_factory, tenant_id=tenant.id, agent_id=agent_id, agent_name="daimon"
    )

    assert beside["instructions"] == MEMORY_INSTRUCTIONS
    assert "personal memory" in MEMORY_INSTRUCTIONS
    assert alone["instructions"] == SHARED_ONLY_MEMORY_INSTRUCTIONS
    assert "No personal memory is mounted" in SHARED_ONLY_MEMORY_INSTRUCTIONS
    assert beside["memory_store_id"] == alone["memory_store_id"], "one shared store per agent"
    for text in (
        MEMORY_INSTRUCTIONS,
        SHARED_ONLY_MEMORY_INSTRUCTIONS,
        PERSONAL_MEMORY_INSTRUCTIONS,
        READ_ONLY_PERSONAL_MEMORY_INSTRUCTIONS,
    ):
        assert len(text) <= 4096, "MA caps per-attachment instructions at 4096 characters"


@pytest.mark.parametrize("read_only", [False, True])
async def test_personal_store_is_one_per_person_and_agent(
    read_only: bool, db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    agent_id = uuid.uuid4()
    alice, bob = uuid.uuid4(), uuid.uuid4()
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))

    async def mount(account_id: uuid.UUID, agent: uuid.UUID = agent_id):
        return await ensure_personal_memory_store_and_mount(
            client,
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=agent,
            account_id=account_id,
            agent_name="daimon",
            read_only=read_only,
        )

    first = await mount(alice)
    again = await mount(alice)
    other_person = await mount(bob)
    other_agent = await mount(alice, uuid.uuid4())

    assert first["memory_store_id"] == again["memory_store_id"]
    assert (
        len(
            {
                first["memory_store_id"],
                other_person["memory_store_id"],
                other_agent["memory_store_id"],
            }
        )
        == 3
    )
    assert first["access"] == ("read_only" if read_only else "read_write")
    assert first["instructions"] == (
        READ_ONLY_PERSONAL_MEMORY_INSTRUCTIONS if read_only else PERSONAL_MEMORY_INSTRUCTIONS
    )
    created = state.stores[first["memory_store_id"]]
    assert created["name"] == f"personal {alice}", "mounts at /mnt/memory/personal-<account>/"
    assert created["metadata"] == {
        "daimon_tenant": str(tenant.id),
        "daimon_agent": str(agent_id),
        "daimon_account": str(alice),
    }
    async with db_session_factory() as s:
        assert (
            await get_personal_memory_store_id(
                s, tenant_id=tenant.id, agent_id=agent_id, account_id=alice
            )
            == first["memory_store_id"]
        )
        assert await get_memory_store_id(s, tenant_id=tenant.id, agent_id=agent_id) is None, (
            "a personal store never stands in for the shared one"
        )


async def test_archive_helper_archives_every_personal_store_of_the_agent(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    agent_id, kept_agent = uuid.uuid4(), uuid.uuid4()
    alice = uuid.uuid4()
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))
    personal = await ensure_personal_memory_store_and_mount(
        client,
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=agent_id,
        account_id=alice,
        agent_name="daimon",
    )
    kept = await ensure_personal_memory_store_and_mount(
        client,
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=kept_agent,
        account_id=alice,
        agent_name="other",
    )

    await archive_memory_store_for_agent(
        client, db_session_factory, tenant_id=tenant.id, agent_id=agent_id
    )

    assert state.stores[personal["memory_store_id"]]["archived_at"] is not None
    assert state.stores[kept["memory_store_id"]]["archived_at"] is None
    async with db_session_factory() as s:
        assert (
            await get_personal_memory_store_id(
                s, tenant_id=tenant.id, agent_id=agent_id, account_id=alice
            )
            is None
        )


async def test_account_erasure_deletes_only_that_persons_stores(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    agent_id = uuid.uuid4()
    alice, bob = uuid.uuid4(), uuid.uuid4()
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))
    shared = await ensure_memory_store_and_mount(
        client, db_session_factory, tenant_id=tenant.id, agent_id=agent_id, agent_name="daimon"
    )
    mounts = {}
    for account_id in (alice, bob):
        mounts[account_id] = await ensure_personal_memory_store_and_mount(
            client,
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=agent_id,
            account_id=account_id,
            agent_name="daimon",
        )

    assert await delete_personal_memory_stores_for_account(
        client, db_session_factory, account_id=alice
    )

    assert mounts[alice]["memory_store_id"] not in state.stores, "deleted, not archived"
    assert mounts[bob]["memory_store_id"] in state.stores
    assert shared["memory_store_id"] in state.stores
    async with db_session_factory() as s:
        assert (
            await get_personal_memory_store_id(
                s, tenant_id=tenant.id, agent_id=agent_id, account_id=alice
            )
            is None
        )


async def test_account_erasure_keeps_the_binding_of_a_store_it_could_not_delete(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    agent_id, alice = uuid.uuid4(), uuid.uuid4()
    await insert_personal_memory_store(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        account_id=alice,
        memory_store_id="memstore_STUCK",
    )
    await db_session.commit()

    def unavailable(request):
        return httpx.Response(503, json={"type": "error", "error": {"type": "overloaded_error"}})

    client = build_fake_anthropic(unavailable).with_options(max_retries=0)

    assert not await delete_personal_memory_stores_for_account(
        client, db_session_factory, account_id=alice
    )
    async with db_session_factory() as s:
        assert (
            await get_personal_memory_store_id(
                s, tenant_id=tenant.id, agent_id=agent_id, account_id=alice
            )
            == "memstore_STUCK"
        ), "the binding is the record of the store still to delete"


async def test_one_failed_personal_archive_does_not_leave_the_others_live(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    from daimon.core.stores.agent_memory_stores import list_personal_memory_stores_for_account

    tenant = await make_tenant(db_session)
    await db_session.commit()
    agent_id = uuid.uuid4()
    alice, bob = uuid.uuid4(), uuid.uuid4()
    state = FakeMemoryStoreState()
    handler = make_fake_memory_store_handler(state)
    stuck: set[str] = set()

    def flaky(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and any(
            request.url.path == f"/v1/memory_stores/{sid}/archive" for sid in stuck
        ):
            return httpx.Response(400, json={"type": "error", "error": {"type": "api_error"}})
        return handler(request)

    client = build_fake_anthropic(flaky)
    shared = await ensure_memory_store_and_mount(
        client, db_session_factory, tenant_id=tenant.id, agent_id=agent_id, agent_name="daimon"
    )
    mounts = {}
    for account_id in (alice, bob):
        mounts[account_id] = await ensure_personal_memory_store_and_mount(
            client,
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=agent_id,
            account_id=account_id,
            agent_name="daimon",
        )
    stuck.add(mounts[alice]["memory_store_id"])

    with pytest.raises(anthropic.APIError):
        await archive_memory_store_for_agent(
            client, db_session_factory, tenant_id=tenant.id, agent_id=agent_id
        )

    assert state.stores[mounts[bob]["memory_store_id"]]["archived_at"] is not None
    assert state.stores[shared["memory_store_id"]]["archived_at"] is not None
    async with db_session_factory() as s:
        assert await get_memory_store_id(s, tenant_id=tenant.id, agent_id=agent_id) is None
        for account_id in (alice, bob):
            inventory = await list_personal_memory_stores_for_account(s, account_id=account_id)
            assert [store for _, _, store in inventory] == [
                mounts[account_id]["memory_store_id"]
            ], "every personal store stays in the erasure inventory"


@pytest.mark.parametrize("change", (None, "clear", "rebind"))
async def test_exact_warm_memory_refuses_changed_binding_without_provisioning(
    db_preflight, db_committing_engine, change
):
    from daimon.testing.db import require_owned_sessionmaker
    from mux.errors import ScopeViolation
    from mux.testing.drivers.anthropic.ma_transport import ScriptedTransport

    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    require_owned_sessionmaker(sm)
    async with sm.begin() as db:
        tenant = await make_tenant(db)
    agent_id = uuid.uuid4()
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))
    original = await ensure_memory_store_and_mount(
        client, sm, tenant_id=tenant.id, agent_id=agent_id, agent_name="root", read_only=True
    )
    expected = original["memory_store_id"]
    if change is not None:
        await archive_memory_store_for_agent(client, sm, tenant_id=tenant.id, agent_id=agent_id)
    if change == "rebind":
        replacement = await ensure_memory_store_and_mount(
            client, sm, tenant_id=tenant.id, agent_id=agent_id, agent_name="root"
        )
        assert replacement["memory_store_id"] != expected
    async with sm() as db:
        before = await get_memory_store_id(db, tenant_id=tenant.id, agent_id=agent_id)
    stores_before = dict(state.stores)
    transport = ScriptedTransport()
    async with transport.client() as constrained:
        if change is None:
            assert (
                await ensure_memory_store_and_mount(
                    constrained,
                    sm,
                    tenant_id=tenant.id,
                    agent_id=agent_id,
                    agent_name="root",
                    read_only=True,
                    expected_memory_store_id=expected,
                )
                == original
            )
        else:
            with pytest.raises(ScopeViolation) as refusal:
                await ensure_memory_store_and_mount(
                    constrained,
                    sm,
                    tenant_id=tenant.id,
                    agent_id=agent_id,
                    agent_name="root",
                    expected_memory_store_id=expected,
                )
            assert expected not in str(refusal.value)
            if before is not None:
                assert before not in str(refusal.value)
    assert not transport.requests and not transport.violations
    assert state.stores == stores_before
    async with sm() as db:
        assert await get_memory_store_id(db, tenant_id=tenant.id, agent_id=agent_id) == before
    await client.close()


async def test_channel_store_is_provisioned_once_per_channel_and_tells_the_agent_it_is_shared(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    agent_id = uuid.uuid4()
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))

    async def mount(channel_id: str, *, platform: str = "slack", read_only: bool = False):
        return await ensure_channel_memory_store_and_mount(
            client,
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=agent_id,
            platform=platform,
            channel_id=channel_id,
            agent_name="daimon",
            read_only=read_only,
        )

    first = await mount("C-SYN-1")
    again = await mount("C-SYN-1")
    other = await mount("C-SYN-2")
    teams = await mount("C-SYN-1", platform="teams")
    read_only = await mount("C-SYN-1", read_only=True)

    assert again["memory_store_id"] == first["memory_store_id"], "a warm channel reuses its store"
    assert len({first["memory_store_id"], other["memory_store_id"], teams["memory_store_id"]}) == 3
    assert len(state.stores) == 3, "only the cold mounts created a store"
    assert first["access"] == "read_write" and first["instructions"] == CHANNEL_MEMORY_INSTRUCTIONS
    assert "including people from another organisation" in CHANNEL_MEMORY_INSTRUCTIONS
    assert "would not say in this channel" in CHANNEL_MEMORY_INSTRUCTIONS
    assert read_only["access"] == "read_only"
    assert read_only["instructions"] == READ_ONLY_CHANNEL_MEMORY_INSTRUCTIONS
    metadata = state.stores[first["memory_store_id"]]["metadata"]
    assert metadata["daimon_tenant"] == str(tenant.id)
    assert metadata["daimon_agent"] == str(agent_id)
    assert metadata["daimon_platform"] == "slack" and metadata["daimon_channel"] == "C-SYN-1"
    async with db_session_factory() as s:
        assert await get_memory_store_id(s, tenant_id=tenant.id, agent_id=agent_id) is None, (
            "a channel store never stands in for the agent-wide one"
        )


async def test_archiving_an_agent_archives_its_channel_stores_and_no_other_agents(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    agent_id, other_agent = uuid.uuid4(), uuid.uuid4()
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))
    mounts = {}
    for agent, channel in ((agent_id, "C-SYN-1"), (agent_id, "C-SYN-2"), (other_agent, "C-SYN-1")):
        mounts[(agent, channel)] = await ensure_channel_memory_store_and_mount(
            client,
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=agent,
            platform="slack",
            channel_id=channel,
            agent_name="daimon",
        )

    await archive_memory_store_for_agent(
        client, db_session_factory, tenant_id=tenant.id, agent_id=agent_id
    )

    for key, mount in mounts.items():
        archived = state.stores[mount["memory_store_id"]]["archived_at"] is not None
        assert archived is (key[0] == agent_id)
    async with db_session_factory() as s:
        assert (
            await list_channel_memory_stores_for_agent(s, tenant_id=tenant.id, agent_id=agent_id)
            == []
        )
        assert (
            len(
                await list_channel_memory_stores_for_agent(
                    s, tenant_id=tenant.id, agent_id=other_agent
                )
            )
            == 1
        )
