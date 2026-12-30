"""Host memory tools over the agent's existing memory stores (`daimon.core.host_memory`)."""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from anthropic import AsyncAnthropic
from daimon.core import memory_store
from daimon.core._models import ErasedAccount
from daimon.core.anthropic_guard import (
    ANTHROPIC_UNCONFIGURED_PLACEHOLDER,
    anthropic_disabled,
    without_anthropic,
)
from daimon.core.features.deployment import env_features
from daimon.core.host_memory import (
    HostMemory,
    HostMemoryError,
    HostMemoryPlace,
    StoreKind,
    check_path,
    choose_store,
    replace_once,
)
from daimon.core.memory_store import SelfHostedMemoryStore, selfhosted_store
from daimon.core.stores import selfhosted_memory
from daimon.core.stores.agent_memory_stores import (
    get_channel_memory_store_id,
    get_memory_store_id,
    get_personal_memory_store_id,
)
from daimon.core.stores.selfhosted_memory import SHARED_SCOPE, channel_scope, personal_scope
from daimon.core.turn_hold import TurnHold
from daimon.testing.factories import make_tenant
from daimon.testing.settings_mock import bare_settings
from mux.errors import ScopeViolation
from mux.testing.drivers.anthropic.ma import (
    FakeMemoryStoreState,
    build_fake_anthropic,
    make_fake_memory_store_handler,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_ALL_ON = {"shared_on": True, "personal_on": True, "channel_on": True}


def _place(
    tenant_id: uuid.UUID,
    *,
    hold: TurnHold | None = None,
    shared_thread: bool = False,
    read_only: bool = False,
    daimon_memory: bool = False,
    account_id: uuid.UUID | None = None,
) -> HostMemoryPlace:
    return HostMemoryPlace(
        tenant_id=tenant_id,
        agent_id=uuid.uuid4(),
        agent_name="daimon",
        account_id=account_id or uuid.uuid4(),
        hold=hold,
        shared_thread=shared_thread,
        read_only=read_only,
        daimon_memory=daimon_memory,
    )


def _hold() -> TurnHold:
    return TurnHold(platform="discord", channel_id="c1", client=False)


def test_choose_store_when_held_then_channel_store_only() -> None:
    place = _place(uuid.uuid4(), hold=_hold())
    assert choose_store(place, personal=False, **_ALL_ON) == "channel", "held turn: channel store"
    with pytest.raises(HostMemoryError):
        choose_store(place, personal=True, **_ALL_ON)
    with pytest.raises(HostMemoryError):
        choose_store(place, personal=False, shared_on=True, personal_on=True, channel_on=False)


def test_choose_store_when_shared_thread_then_no_personal_store() -> None:
    place = _place(uuid.uuid4(), shared_thread=True)
    assert choose_store(place, personal=False, **_ALL_ON) == "shared", "shared thread: shared"
    with pytest.raises(HostMemoryError):
        choose_store(place, personal=True, **_ALL_ON)


def test_choose_store_when_features_off_then_refused() -> None:
    place = _place(uuid.uuid4())
    assert choose_store(place, personal=True, **_ALL_ON) == "personal", "personal when asked"
    with pytest.raises(HostMemoryError):
        choose_store(place, personal=True, shared_on=True, personal_on=False, channel_on=True)
    with pytest.raises(HostMemoryError):
        choose_store(place, personal=False, shared_on=False, personal_on=True, channel_on=True)


@pytest.mark.parametrize("path", ["notes.md", "/a//b", "/a/../b", "/./a", "/a/.."])
def test_check_path_when_not_canonical_then_refused(path: str) -> None:
    with pytest.raises(HostMemoryError):
        check_path(path)


def test_replace_once_when_zero_or_many_then_refused() -> None:
    assert replace_once("a b", "a", "c") == "c b", "one occurrence is replaced"
    for content in ("b", "a a"):
        with pytest.raises(HostMemoryError):
            replace_once(content, "a", "c")


async def test_host_memory_when_shared_then_full_cycle_in_bound_store(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))
    place = _place(tenant.id)
    memory = HostMemory(client, db_session_factory, place, "shared")

    assert await memory.create("/notes/a.md", "hello world") == "Saved /notes/a.md."
    with pytest.raises(HostMemoryError):
        await memory.create("/notes/a.md", "again")
    await memory.str_replace("/notes/a.md", "world", "there")
    assert await memory.view("/notes/a.md") == "hello there", "replaced content reads back"
    assert await memory.view("/notes") == "/notes/a.md", "a directory lists its paths"
    store_id = await get_memory_store_id(db_session, tenant_id=tenant.id, agent_id=place.agent_id)
    assert store_id is not None and len(state.memories[store_id]) == 1, "the agent's shared store"
    await memory.delete("/notes/a.md")
    assert state.memories[store_id] == [], "deleted from the shared store"


async def test_host_memory_when_read_only_then_writes_refused(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    client = build_fake_anthropic(make_fake_memory_store_handler(FakeMemoryStoreState()))
    memory = HostMemory(client, db_session_factory, _place(tenant.id, read_only=True), "shared")
    with pytest.raises(HostMemoryError, match="read-only"):
        await memory.create("/a.md", "x")
    assert await memory.view("/") == "No memories under /", "reads still work"


async def test_host_memory_when_personal_or_held_then_own_store(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    client = build_fake_anthropic(make_fake_memory_store_handler(FakeMemoryStoreState()))
    personal = _place(tenant.id)
    await HostMemory(client, db_session_factory, personal, "personal").create("/p.md", "x")
    held = _place(tenant.id, hold=_hold())
    await HostMemory(client, db_session_factory, held, "channel").create("/c.md", "y")
    assert await get_personal_memory_store_id(
        db_session, tenant_id=tenant.id, agent_id=personal.agent_id, account_id=personal.account_id
    ), "personal store bound to the caller"
    assert await get_channel_memory_store_id(
        db_session, tenant_id=tenant.id, agent_id=held.agent_id, platform="discord", channel_id="c1"
    ), "channel store bound to the held channel"
    assert not await get_memory_store_id(db_session, tenant_id=tenant.id, agent_id=held.agent_id), (
        "a held turn never provisions the shared store"
    )


@pytest.mark.parametrize("kind", ["shared", "personal", "channel"])
async def test_host_memory_when_daimon_record_then_daimons_own_store_and_no_anthropic(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], kind: StoreKind
) -> None:
    """A Daimon record's memory tools run on Daimon's store with no Anthropic client."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    place = _place(tenant.id, hold=_hold() if kind == "channel" else None, daimon_memory=True)
    memory = HostMemory(None, db_session_factory, place, kind)

    assert await memory.create("/notes/a.md", "hello world") == "Saved /notes/a.md."
    with pytest.raises(HostMemoryError, match="already exists"):
        await memory.create("/notes/a.md", "again")
    await memory.str_replace("/notes/a.md", "world", "there")
    assert await memory.view("/notes/a.md") == "hello there", "replaced content reads back"
    assert await memory.view("/notes") == "/notes/a.md", "a directory lists its paths"
    scope = {
        "shared": SHARED_SCOPE,
        "personal": personal_scope(place.account_id),
        "channel": channel_scope("discord", "c1"),
    }[kind]
    store = await selfhosted_store(
        db_session_factory, tenant_id=tenant.id, agent_id=place.agent_id, scope=scope
    )
    assert store is not None, f"the {kind} store is the agent's own at {scope}"
    [record] = await store.records()
    assert await store.update(record, "elsewhere"), "a write from elsewhere lands"
    assert not await store.update(record, "stale"), "a write listed before it is refused"
    assert not await store.delete(record), "so is a delete"
    await memory.delete("/notes/a.md")
    assert await store.records() == [], "deleted from the agent's own store"


@pytest.mark.parametrize("kind", ["shared", "personal", "channel"])
@pytest.mark.parametrize("daimon_memory", [False, True], ids=["provider", "self-hosted"])
@pytest.mark.parametrize("source", ["environment", "settings"])
async def test_host_memory_locked_off_returns_plain_refusal_without_creating_a_store(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
    kind: StoreKind,
    daimon_memory: bool,
    source: str,
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    settings = bare_settings() if source == "settings" else None
    if settings is not None:
        settings.features[f"memory_{kind}"] = "off:locked"
    else:
        monkeypatch.setenv(f"DAIMON_FEATURES__MEMORY_{kind.upper()}", "off:locked")
    env_features.cache_clear()
    request.addfinalizer(env_features.cache_clear)
    place = _place(tenant.id, hold=_hold() if kind == "channel" else None,
                   daimon_memory=daimon_memory)  # fmt: skip

    def refuse(request):
        raise AssertionError(f"locked memory must not call the provider: {request.url}")

    memory = HostMemory(
        None if daimon_memory else build_fake_anthropic(refuse),
        db_session_factory,
        place,
        kind,
        settings=settings,
    )
    with pytest.raises(HostMemoryError, match="Memory is off here"):
        await memory.create("/note.md", "note")
    scope = {
        "shared": SHARED_SCOPE,
        "personal": personal_scope(place.account_id),
        "channel": channel_scope("discord", "c1"),
    }[kind]
    assert (
        await selfhosted_store(
            db_session_factory, tenant_id=tenant.id, agent_id=place.agent_id, scope=scope
        )
        is None
    )
    if kind == "shared":
        assert (
            await get_memory_store_id(db_session, tenant_id=tenant.id, agent_id=place.agent_id)
            is None
        )
    elif kind == "personal":
        assert (
            await get_personal_memory_store_id(
                db_session,
                tenant_id=tenant.id,
                agent_id=place.agent_id,
                account_id=place.account_id,
            )
            is None
        )
    else:
        assert (
            await get_channel_memory_store_id(
                db_session,
                tenant_id=tenant.id,
                agent_id=place.agent_id,
                platform="discord",
                channel_id="c1",
            )
            is None
        )


async def test_host_memory_when_claude_record_answers_self_hosted_then_its_anthropic_store(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One memory per agent: a self-hosted reply of a Claude-record agent writes its
    Anthropic store, a record it reaches with the key while model calls stay refused, and
    Daimon's store stays empty."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    state = FakeMemoryStoreState()
    client = build_fake_anthropic(make_fake_memory_store_handler(state))
    place = _place(tenant.id)
    guarded: list[bool] = []
    real_create = memory_store.create_memory

    async def create(*args: Any, **kwargs: Any) -> Any:
        guarded.append(anthropic_disabled())
        return await real_create(*args, **kwargs)

    monkeypatch.setattr(memory_store, "create_memory", create)
    with without_anthropic():
        await HostMemory(client, db_session_factory, place, "shared").create("/a.md", "x")
    assert guarded == [True], "the store is written with model calls still refused"
    store_id = await get_memory_store_id(db_session, tenant_id=tenant.id, agent_id=place.agent_id)
    assert store_id is not None and len(state.memories[store_id]) == 1, "its Anthropic store"
    assert (
        await selfhosted_store(
            db_session_factory, tenant_id=tenant.id, agent_id=place.agent_id, scope=SHARED_SCOPE
        )
        is None
    ), "no second store in Daimon's database"


async def test_host_memory_when_claude_record_and_no_anthropic_key_then_says_so(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    keyless = AsyncAnthropic(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER)
    memory = HostMemory(keyless, db_session_factory, _place(tenant.id), "shared")
    with pytest.raises(HostMemoryError, match="needs an Anthropic key"):
        await memory.view("/")


@pytest.mark.parametrize("path", ["/a\x00.md"])
def test_check_path_when_nul_then_refused(path: str) -> None:
    with pytest.raises(HostMemoryError):
        check_path(path)


async def test_host_memory_when_daimon_store_full_or_nul_then_refused(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    memory = HostMemory(None, db_session_factory, _place(tenant.id, daimon_memory=True), "shared")
    with pytest.raises(HostMemoryError, match="NUL"):
        await memory.create("/a.md", "a\x00b")
    monkeypatch.setattr(selfhosted_memory, "MAX_STORE_MEMORIES", 1)
    monkeypatch.setattr(selfhosted_memory, "MAX_STORE_BYTES", 10)
    await memory.create("/a.md", "12345")
    with pytest.raises(HostMemoryError, match="at most 1 files"):
        await memory.create("/b.md", "x")
    with pytest.raises(HostMemoryError, match="at most 10 bytes"):
        await memory.str_replace("/a.md", "5", "567890!")
    assert await memory.str_replace("/a.md", "5", "0") == "Updated /a.md.", "a write within caps"


async def test_host_memory_over_its_caps_takes_writes_that_do_not_grow_it_until_archived(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A store a convert carried over its caps keeps working; once a convert archives it,
    nothing more is written to it."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    place = _place(tenant.id, daimon_memory=True)
    memory = HostMemory(None, db_session_factory, place, "shared")
    await memory.create("/a.md", "12345")
    await memory.create("/b.md", "678")
    monkeypatch.setattr(selfhosted_memory, "MAX_STORE_MEMORIES", 1)
    monkeypatch.setattr(selfhosted_memory, "MAX_STORE_BYTES", 5)
    with pytest.raises(HostMemoryError, match="at most 1 files"):
        await memory.create("/c.md", "x")
    with pytest.raises(HostMemoryError, match="at most 5 bytes"):
        await memory.str_replace("/b.md", "8", "89")
    assert await memory.str_replace("/b.md", "8", "") == "Updated /b.md.", "it shrinks"
    assert await memory.delete("/b.md") == "Deleted /b.md."
    async with db_session_factory.begin() as session:
        store_id = await selfhosted_memory.get_store_id(
            session, tenant_id=tenant.id, agent_id=place.agent_id, scope=SHARED_SCOPE
        )
        assert store_id is not None
        await selfhosted_memory.archive_store(session, tenant_id=tenant.id, store_id=store_id)
    store = SelfHostedMemoryStore(db_session_factory, tenant.id, store_id)
    with pytest.raises(selfhosted_memory.MemoryWriteRefused, match="moved with its agent"):
        await store.create("/c.md", "x")
    with pytest.raises(selfhosted_memory.MemoryWriteRefused, match="moved with its agent"):
        await store.delete((await store.records())[0])


async def test_host_memory_when_personal_then_unreachable_from_other_people_and_channels(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """One person's Daimon store is out of reach of another person and of a held channel."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    alice = _place(tenant.id, daimon_memory=True)
    await HostMemory(None, db_session_factory, alice, "personal").create("/me.md", "alice")
    bob = HostMemoryPlace(**{**_fields(alice), "account_id": uuid.uuid4()})
    held = HostMemoryPlace(**{**_fields(alice), "hold": _hold()})
    for other, kind in ((bob, "personal"), (bob, "shared"), (held, "channel")):
        listed = await HostMemory(None, db_session_factory, other, kind).view("/")
        assert listed == "No memories under /", f"{kind} of another place sees nothing"
    with pytest.raises(HostMemoryError, match="No memory"):
        await HostMemory(None, db_session_factory, bob, "personal").delete("/me.md")
    assert await HostMemory(None, db_session_factory, alice, "personal").view("/me.md") == "alice"


def _fields(place: HostMemoryPlace) -> dict[str, object]:
    return {name: getattr(place, name) for name in HostMemoryPlace.__dataclass_fields__}


async def test_a_vanished_memory_reads_as_gone_not_empty(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    store = await selfhosted_store(
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=uuid.uuid4(),
        scope=SHARED_SCOPE,
        create=True,
    )
    assert store is not None
    await store.create("/a.md", "x")
    [record] = await store.records()
    assert await store.delete(record)
    assert await store.read(record) is None, "a deleted memory is gone, not empty"


async def test_a_personal_store_is_never_made_for_an_erased_person(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    account_id = uuid.uuid4()
    db_session.add(ErasedAccount(account_id=account_id))
    await db_session.commit()
    place = _place(tenant.id, daimon_memory=True, account_id=account_id)
    with pytest.raises(ScopeViolation, match="erased"):
        await HostMemory(None, db_session_factory, place, "personal").create("/a.md", "x")
    assert (
        await selfhosted_store(
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=place.agent_id,
            scope=personal_scope(account_id),
        )
        is None
    ), "no store outlives the erasure"
