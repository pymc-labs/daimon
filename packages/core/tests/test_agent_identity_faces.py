"""Turn identity reads must remain independent of face rendering."""

from __future__ import annotations

import asyncio
import uuid
from functools import partial
from typing import cast
from unittest.mock import MagicMock

import pytest
from daimon.core import agent_faces, agent_identity
from daimon.core.agent_identity import resolve_agent_identity
from daimon.core.stores.agent_avatars import AvatarLink, get_agent_avatar
from daimon.testing.factories import make_tenant
from daimon.testing.stopped_clock import stopped_clock
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

_resolve_agent_identity = partial(resolve_agent_identity, is_builtin=False, enabled=True)


@pytest.mark.asyncio
async def test_slow_face_render_does_not_block_turn_past_the_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant_id = uuid.uuid4()
    started = asyncio.Event()
    release = asyncio.Event()

    async def lookup(*_args: object, **_kwargs: object) -> None:
        return None

    async def generate(*_args: object, **_kwargs: object) -> None:
        started.set()
        await release.wait()

    monkeypatch.setattr(agent_identity, "get_agent_avatar", lookup)
    monkeypatch.setattr(agent_identity, "get_or_create_avatar", generate)
    monkeypatch.setattr(agent_identity, "_FIRST_FACE_WAIT_S", 0.01)
    factory = MagicMock()
    factory.kw = {"bind": None}
    with stopped_clock("time.monotonic") as clock:
        resolving = asyncio.create_task(
            _resolve_agent_identity(
                cast(AsyncSession, object()),
                tenant_id=tenant_id,
                agent_name="Analyst",
                public_base_url="https://example.test",
                background_sessionmaker=cast(async_sessionmaker[AsyncSession], factory),
                wait_for_face=True,
            )
        )
        try:
            await clock.settle()
            assert started.is_set() and not resolving.done()
            await clock.advance(0.01)
            assert resolving.done()
            identity = resolving.result()
            assert identity.avatar_url is None
            task = agent_identity._face_tasks[tenant_id, "analyst"]
            assert not task.done() and not release.is_set()
        finally:
            release.set()
            if not resolving.done():
                resolving.cancel()
            await asyncio.gather(resolving, return_exceptions=True)
            task = agent_identity._face_tasks.get((tenant_id, "analyst"))
            if task is not None:
                await task


@pytest.mark.asyncio
async def test_new_agent_first_answer_waits_for_its_face(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stored: list[AvatarLink] = []

    async def lookup(*_args: object, **_kwargs: object) -> AvatarLink | None:
        return stored[0] if stored else None

    async def generate(*_args: object, **_kwargs: object) -> None:
        await asyncio.sleep(0.05)
        stored.append(AvatarLink("face-token", "abcdef123456" + "0" * 52, "default", True))

    monkeypatch.setattr(agent_identity, "get_agent_avatar", lookup)
    monkeypatch.setattr(agent_identity, "get_or_create_avatar", generate)
    factory = MagicMock()
    factory.kw = {"bind": None}
    identity = await _resolve_agent_identity(
        cast(AsyncSession, object()),
        tenant_id=uuid.uuid4(),
        agent_name="Test-Agent",
        public_base_url="https://example.test",
        background_sessionmaker=cast(async_sessionmaker[AsyncSession], factory),
        wait_for_face=True,
    )
    assert identity.avatar_url == "https://example.test/avatars/face-token/abcdef123456.png"


@pytest.mark.asyncio
async def test_panels_do_not_wait_for_a_new_face(monkeypatch: pytest.MonkeyPatch) -> None:
    tenant_id = uuid.uuid4()
    started = asyncio.Event()
    release = asyncio.Event()

    async def lookup(*_args: object, **_kwargs: object) -> None:
        return None

    async def generate(*_args: object, **_kwargs: object) -> None:
        started.set()
        await release.wait()

    monkeypatch.setattr(agent_identity, "get_agent_avatar", lookup)
    monkeypatch.setattr(agent_identity, "get_or_create_avatar", generate)
    factory = MagicMock()
    factory.kw = {"bind": None}
    with stopped_clock("time.monotonic") as clock:
        resolving = asyncio.create_task(
            _resolve_agent_identity(
                cast(AsyncSession, object()),
                tenant_id=tenant_id,
                agent_name="Panel",
                public_base_url="https://example.test",
                background_sessionmaker=cast(async_sessionmaker[AsyncSession], factory),
            )
        )
        try:
            await clock.settle()
            assert resolving.done()
            identity = resolving.result()
            assert identity.avatar_url is None
            assert started.is_set()
            task = agent_identity._face_tasks[tenant_id, "panel"]
            assert not task.done() and not release.is_set()
        finally:
            release.set()
            if not resolving.done():
                resolving.cancel()
            await asyncio.gather(resolving, return_exceptions=True)
            task = agent_identity._face_tasks.get((tenant_id, "panel"))
            if task is not None:
                await task


@pytest.mark.asyncio
async def test_failed_face_render_skips_the_second_read(monkeypatch: pytest.MonkeyPatch) -> None:
    reads = 0

    async def lookup(*_args: object, **_kwargs: object) -> None:
        nonlocal reads
        reads += 1

    async def generate(*_args: object, **_kwargs: object) -> None:
        raise OSError("missing face layer")

    monkeypatch.setattr(agent_identity, "get_agent_avatar", lookup)
    monkeypatch.setattr(agent_identity, "get_or_create_avatar", generate)
    factory = MagicMock()
    factory.kw = {"bind": None}
    identity = await _resolve_agent_identity(
        cast(AsyncSession, object()),
        tenant_id=uuid.uuid4(),
        agent_name="Broken",
        public_base_url="https://example.test",
        background_sessionmaker=cast(async_sessionmaker[AsyncSession], factory),
        wait_for_face=True,
    )
    assert identity.avatar_url is None
    assert reads == 1


@pytest.mark.asyncio
async def test_broken_face_lookup_returns_name_without_picture(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def lookup(*_args: object, **_kwargs: object) -> None:
        raise ValueError("bad stored face")

    monkeypatch.setattr(agent_identity, "get_agent_avatar", lookup)
    identity = await _resolve_agent_identity(
        cast(AsyncSession, object()),
        tenant_id=uuid.uuid4(),
        agent_name="Analyst",
        public_base_url="https://example.test",
    )
    assert identity.name == "Analyst"
    assert identity.avatar_url is None
    assert not identity.builtin


async def test_switch_off_does_not_load_a_broken_face_catalogue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def broken_catalogue() -> None:
        raise ValueError("bad face manifest")

    monkeypatch.setattr(agent_faces, "_catalogue", broken_catalogue)
    identity = await _resolve_agent_identity(
        cast(AsyncSession, object()),
        tenant_id=uuid.uuid4(),
        agent_name="Research",
        public_base_url="https://example.test",
        enabled=False,
    )
    assert identity.builtin and identity.avatar_url is None


@pytest.mark.asyncio
async def test_existing_initials_url_is_used_while_face_is_queued(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant_id = uuid.uuid4()
    started = asyncio.Event()
    release = asyncio.Event()

    async def lookup(*_args: object, **_kwargs: object) -> AvatarLink:
        return AvatarLink("old-token", "123456789abc" + "0" * 52, "default", False)

    async def generate(*_args: object, **_kwargs: object) -> None:
        started.set()
        await release.wait()

    monkeypatch.setattr(agent_identity, "get_agent_avatar", lookup)
    monkeypatch.setattr(agent_identity, "get_or_create_avatar", generate)
    monkeypatch.setattr(agent_identity, "_FIRST_FACE_WAIT_S", 0.01)
    factory = MagicMock()
    factory.kw = {"bind": None}
    identity = await _resolve_agent_identity(
        cast(AsyncSession, object()),
        tenant_id=tenant_id,
        agent_name="Analyst",
        public_base_url="https://example.test",
        background_sessionmaker=cast(async_sessionmaker[AsyncSession], factory),
    )
    assert identity.avatar_url == "https://example.test/avatars/old-token/123456789abc.png"
    await asyncio.wait_for(started.wait(), timeout=1)
    release.set()
    await asyncio.gather(*agent_identity._face_tasks.values())


@pytest.mark.asyncio
async def test_face_generation_error_does_not_escape_background_task(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def lookup(*_args: object, **_kwargs: object) -> None:
        return None

    async def generate(*_args: object, **_kwargs: object) -> None:
        raise OSError("missing face layer")

    monkeypatch.setattr(agent_identity, "get_agent_avatar", lookup)
    monkeypatch.setattr(agent_identity, "get_or_create_avatar", generate)
    factory = MagicMock()
    factory.kw = {"bind": None}
    identity = await _resolve_agent_identity(
        cast(AsyncSession, object()),
        tenant_id=uuid.uuid4(),
        agent_name="Research",
        public_base_url="https://example.test",
        background_sessionmaker=cast(async_sessionmaker[AsyncSession], factory),
    )
    assert identity.name == "Research" and identity.avatar_url is None
    await asyncio.gather(*agent_identity._face_tasks.values())


@pytest.mark.asyncio
async def test_background_face_generation_uses_independent_database_sessions(
    db_engine: AsyncEngine, db_clean: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    del db_clean
    monkeypatch.setattr(agent_identity, "_FIRST_FACE_WAIT_S", 30.0)
    factory = async_sessionmaker(db_engine, expire_on_commit=False)
    async with factory.begin() as session:
        tenant = await make_tenant(session)
    async with factory.begin() as session:
        identity = await _resolve_agent_identity(
            session,
            tenant_id=tenant.id,
            agent_name="Background Research",
            public_base_url="https://example.test",
            background_sessionmaker=factory,
            wait_for_face=True,
        )
    async with factory() as session:
        avatar = await get_agent_avatar(
            session, tenant_id=tenant.id, agent_name="Background Research"
        )
    assert avatar is not None and avatar.has_face_assignment
    # The first answer carries the face rendered for it.
    assert identity.avatar_url == (
        f"https://example.test/avatars/{avatar.token}/{avatar.sha256[:12]}.png"
    )


@pytest.mark.asyncio
async def test_face_generation_backs_off_and_stops_after_three_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant_id = uuid.uuid4()
    key = tenant_id, "research"
    calls = 0

    async def lookup(*_args: object, **_kwargs: object) -> None:
        return None

    async def generate(*_args: object, **_kwargs: object) -> None:
        nonlocal calls
        calls += 1
        raise OSError("missing face layer")

    monkeypatch.setattr(agent_identity, "get_agent_avatar", lookup)
    monkeypatch.setattr(agent_identity, "get_or_create_avatar", generate)
    factory = MagicMock()
    factory.kw = {"bind": None}
    for expected in range(1, 4):
        await _resolve_agent_identity(
            cast(AsyncSession, object()),
            tenant_id=tenant_id,
            agent_name="Research",
            public_base_url=None,
            background_sessionmaker=cast(async_sessionmaker[AsyncSession], factory),
        )
        await agent_identity._face_tasks[key]
        await asyncio.sleep(0)
        assert calls == expected
        assert agent_identity._face_failures[key][0] == expected
        if expected < 3:
            await _resolve_agent_identity(
                cast(AsyncSession, object()),
                tenant_id=tenant_id,
                agent_name="Research",
                public_base_url=None,
                background_sessionmaker=cast(async_sessionmaker[AsyncSession], factory),
            )
            assert key not in agent_identity._face_tasks
            agent_identity._face_failures[key] = expected, 0.0
    await _resolve_agent_identity(
        cast(AsyncSession, object()),
        tenant_id=tenant_id,
        agent_name="Research",
        public_base_url=None,
        background_sessionmaker=cast(async_sessionmaker[AsyncSession], factory),
    )
    assert calls == 3
    agent_identity._face_failures.pop(key)
