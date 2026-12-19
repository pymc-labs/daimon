"""Carry an agent's memory to the stores its new record keeps, when it is converted.

One memory per agent (`memory_store.keeps_daimon_memory`). A convert first moves the
agent's rows to its new record (`stores.agent_rekey`), so its old stores are keyed by the
new agent. Between Claude, OpenAI and Gemini that is all: the Anthropic stores stay. Only a
move to or from self-hosted changes where the memory is kept, so `carry_memory` copies each
store, shared, personal and channel, into the same kind of store on the new side, reads
what it wrote back, and only then retires the old one: an Anthropic shared or channel store
is archived, a personal one deleted, and a Daimon store stamped archived (a person's is still
erased with them). A failure part-way retires nothing not yet copied, and a rerun finishes
it. The new record may write between runs: a path the new store already holds with the same
content is kept as is; with other content both are kept, the old one beside it.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass, field
from itertools import count
from pathlib import PurePosixPath

import anthropic as anthropic_errors
from anthropic import AsyncAnthropic
from anthropic.types.beta.beta_managed_agents_memory_store_resource_param import (
    BetaManagedAgentsMemoryStoreResourceParam,
)
from daimon.core.errors import UserFacingError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.memory_resource import (
    ensure_channel_memory_store_and_mount,
    ensure_memory_store_and_mount,
    ensure_personal_memory_store_and_mount,
)
from daimon.core.memory_store import (
    AnthropicMemoryStore,
    MemoryRecord,
    MemoryStore,
    SelfHostedMemoryStore,
    keeps_daimon_memory,
)
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import (
    archive_memory_store,
    delete_memory_store,
    retrieve_memory_store,
)
from daimon.core.stores import agent_memory_stores as bindings
from daimon.core.stores import mux_erasure, selfhosted_memory
from daimon.core.stores.selfhosted_memory import SHARED_SCOPE, channel_scope, personal_scope
from mux.errors import ScopeViolation
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

type _Clear = Callable[[AsyncSession], Awaitable[None]]


@dataclass
class CarriedMemory:
    """How many memory files came along, by kind of store."""

    shared: int = 0
    personal: int = 0
    people: int = 0
    channel: int = 0
    channels: int = 0
    beside: list[tuple[str, str]] = field(default_factory=list[tuple[str, str]])
    """`(path, where the old version was put)` for each path both sides held differently."""

    def add(self, scope: str, files: int) -> None:
        if scope == SHARED_SCOPE:
            self.shared += files
        elif scope.startswith("personal:"):
            self.personal, self.people = self.personal + files, self.people + 1
        else:
            self.channel, self.channels = self.channel + files, self.channels + 1


def _files(count: int) -> str:
    return f"{count} file" if count == 1 else f"{count} files"


def memory_receipt(carried: CarriedMemory) -> str:
    """The line telling the person what memory came along."""
    parts: list[str] = []
    if carried.shared:
        parts.append(f"shared memory ({_files(carried.shared)})")
    if carried.personal:
        people = "1 person" if carried.people == 1 else f"{carried.people} people"
        parts.append(f"personal memory of {people} ({_files(carried.personal)})")
    if carried.channel:
        channels = "1 channel" if carried.channels == 1 else f"{carried.channels} channels"
        parts.append(f"memory of {channels} ({_files(carried.channel)})")
    line = f"Memory copied: {', '.join(parts)}." if parts else "No memory to copy."
    return " ".join(
        [line]
        + [
            f"Both versions of {path} kept: the one from before the move is {old}."
            for path, old in carried.beside
        ]
    )


def _not_copied(scope: str) -> UserFacingError:
    return UserFacingError(
        f"The {scope} memory wasn't fully copied, so nothing of it was removed. "
        "Run the convert again to finish."
    )


def _beside(path: str, n: int) -> str:
    """Where the old version of `path` goes when the new store holds other content there."""
    at = PurePosixPath(path)
    mark = " (before the move)" if n == 1 else f" (before the move {n})"
    return str(at.with_name(f"{at.stem}{mark}{at.suffix}"))


async def _place(
    target: MemoryStore,
    held: dict[str, MemoryRecord],
    wrote: dict[str, str],
    path: str,
    content: str,
) -> str:
    """Write `content` at `path`, or beside it when the new record keeps other content
    there; the path that holds it. `held` is `target` as listed, `wrote` this run's copies."""
    for n in count():
        at = path if n == 0 else _beside(path, n)
        if at in wrote:
            if at not in held:
                continue  # copied in this pass for another path
            if wrote[at] == content or await target.update(held[at], content):
                wrote[at] = content
                return at
            del wrote[at]  # the new record changed this run's copy: its version stays
        elif at not in held:
            await target.create(at, content)
            wrote[at] = content
            return at
        if await target.read(held[at]) == content:
            return at
    raise AssertionError("unreachable")


async def _copy_store(
    source: MemoryStore, target: MemoryStore, scope: str, carried: CarriedMemory, nul: str = ""
) -> None:
    """Copy `source` into `target` until a fresh listing of `source` shows nothing new, then
    read back what this run wrote. `nul`, when set, replaces NUL, which Daimon can't store."""
    seen: dict[str, str] = {}
    files: set[str] = set()
    wrote: dict[str, str] = {}
    try:
        listed = await source.records()
    except anthropic_errors.NotFoundError:
        listed = []  # already gone: nothing to copy
    while changed := [r for r in listed if seen.get(r.path) != r.content_sha256]:
        held = {record.path: record for record in await target.records()}
        for record in changed:
            seen[record.path] = record.content_sha256
            content = await source.read(record)
            if content is None:
                continue
            files.add(record.path)
            at = await _place(
                target, held, wrote, record.path, content.replace("\x00", nul) if nul else content
            )
            if at != record.path and (record.path, at) not in carried.beside:
                carried.beside.append((record.path, at))
    kept = {record.path: record for record in await target.records()}
    for path, content in wrote.items():
        if path not in kept or await target.read(kept[path]) != content:
            raise _not_copied(scope)
    carried.add(scope, len(files))


async def carry_memory(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    old_ma_agent_id: str,
    ma_agent_id: str,
    agent_name: str,
) -> CarriedMemory | None:
    """Copy the memory of the agent converted from `old_ma_agent_id` to `ma_agent_id` to the
    stores the new record keeps; None when both keep it on the same side."""
    if keeps_daimon_memory(old_ma_agent_id) == keeps_daimon_memory(ma_agent_id):
        return None
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=ma_agent_id)
    if keeps_daimon_memory(ma_agent_id):
        return await _to_daimon(anthropic, sessionmaker, tenant_id=tenant_id, agent_id=agent_id)
    return await _to_anthropic(
        anthropic, sessionmaker, tenant_id=tenant_id, agent_id=agent_id, agent_name=agent_name
    )


async def _to_daimon(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
) -> CarriedMemory:
    keys = {"tenant_id": tenant_id, "agent_id": agent_id}
    async with sessionmaker() as session:
        shared = await bindings.get_memory_store_id(session, **keys)
        personal = await bindings.list_personal_memory_stores_for_agent(session, **keys)
        channels = await bindings.list_channel_memory_stores_for_agent(session, **keys)

    def clear_channel(platform: str, channel_id: str) -> _Clear:
        return lambda s: bindings.clear_channel_memory_store(
            s, platform=platform, channel_id=channel_id, **keys
        )

    async def clear_shared(session: AsyncSession) -> None:
        await bindings.clear_memory_store(session, **keys)

    def clear_personal(account_id: uuid.UUID) -> _Clear:
        return lambda s: bindings.clear_personal_memory_store(s, account_id=account_id, **keys)

    sources: list[tuple[str, uuid.UUID | None, str, _Clear]] = [
        (personal_scope(a), a, store, clear_personal(a)) for a, store in personal
    ]
    sources += [(channel_scope(p, c), None, store, clear_channel(p, c)) for p, c, store in channels]
    if shared is not None:
        sources.append((SHARED_SCOPE, None, shared, clear_shared))
    backend_scope = resource_scope(tenant_id=str(tenant_id))
    carried = CarriedMemory()
    for scope, account_id, store_id, clear in sources:
        try:
            async with sessionmaker() as session, session.begin():
                target = await selfhosted_memory.ensure_store(
                    session, scope=scope, account_id=account_id, **keys
                )
            await _copy_store(
                AnthropicMemoryStore(anthropic, store_id, backend_scope),
                SelfHostedMemoryStore(sessionmaker, tenant_id, target, account_id, capped=False),
                scope,
                carried,
                nul="\ufffd",
            )
        except ScopeViolation:
            continue  # the person was erased; their erasure deletes this store
        with suppress(anthropic_errors.NotFoundError):
            if account_id is not None:
                await delete_memory_store(anthropic, store_id, scope=backend_scope)
            elif (
                await retrieve_memory_store(anthropic, store_id, scope=backend_scope)
            ).archived_at is None:
                await archive_memory_store(anthropic, store_id, scope=backend_scope)
        async with sessionmaker() as session, session.begin():
            await clear(session)
    return carried


async def _to_anthropic(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    agent_name: str,
) -> CarriedMemory:
    async with sessionmaker() as session:
        stores = await selfhosted_memory.list_live_stores_for_agent(
            session, tenant_id=tenant_id, agent_id=agent_id
        )
    backend_scope = resource_scope(tenant_id=str(tenant_id))
    carried = CarriedMemory()
    for scope, account_id, store_id in stores:
        if account_id is not None:
            try:
                async with sessionmaker() as session, session.begin():
                    await mux_erasure.fence_writers(session, str(account_id))
            except ScopeViolation:
                continue  # the person was erased; their erasure deletes this store
        mount = await _anthropic_mount(
            anthropic,
            sessionmaker,
            tenant_id=tenant_id,
            agent_id=agent_id,
            agent_name=agent_name,
            scope=scope,
            account_id=account_id,
        )
        await _copy_store(
            SelfHostedMemoryStore(sessionmaker, tenant_id, store_id),
            AnthropicMemoryStore(anthropic, mount["memory_store_id"], backend_scope),
            scope,
            carried,
        )
        async with sessionmaker() as session, session.begin():
            await selfhosted_memory.archive_store(session, tenant_id=tenant_id, store_id=store_id)
    return carried


async def _anthropic_mount(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    agent_name: str,
    scope: str,
    account_id: uuid.UUID | None,
) -> BetaManagedAgentsMemoryStoreResourceParam:
    if scope == SHARED_SCOPE:
        return await ensure_memory_store_and_mount(
            anthropic, sessionmaker, tenant_id=tenant_id, agent_id=agent_id, agent_name=agent_name
        )
    if account_id is not None:
        return await ensure_personal_memory_store_and_mount(
            anthropic,
            sessionmaker,
            tenant_id=tenant_id,
            agent_id=agent_id,
            account_id=account_id,
            agent_name=agent_name,
        )
    _, platform, channel_id = scope.split(":", 2)
    return await ensure_channel_memory_store_and_mount(
        anthropic,
        sessionmaker,
        tenant_id=tenant_id,
        agent_id=agent_id,
        platform=platform,
        channel_id=channel_id,
        agent_name=agent_name,
    )
