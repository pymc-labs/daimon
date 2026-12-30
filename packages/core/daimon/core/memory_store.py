"""One memory store, whoever keeps it: the port behind the memory tools, commands and views.

One memory per agent (`keeps_daimon_memory`): an agent that lives on Claude, OpenAI or
Gemini keeps its memory in Managed Agents memory stores (`AnthropicMemoryStore`) for every
reply, a self-hosted one included. Only an agent that lives on self-hosted keeps it in
Daimon's database (`SelfHostedMemoryStore`) and never calls Anthropic. The same paths and
rules apply to both.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Final, Protocol

import anthropic as anthropic_errors
from anthropic import AsyncAnthropic
from daimon.core.config import Settings
from daimon.core.features.deployment import memory_creation_locked_off
from daimon.core.mux_compat import (
    create_memory,
    delete_memory,
    list_memory_entries,
    read_memory,
    update_memory,
)
from daimon.core.stores import mux_erasure, selfhosted_memory
from mux.contracts.ids import Scope
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

ANTHROPIC_MEMORY_UNAVAILABLE: Final = (
    "This agent's memory needs an Anthropic key, and this Daimon install has none."
)
# The record prefix of an agent that lives on self-hosted: the one that decides the store.
SELFHOSTED_AGENT_PREFIX: Final = "sh_agent_"

# 404: already gone. 409/412: changed since it was listed.
_STALE = (404, 409, 412)


def keeps_daimon_memory(ma_agent_id: str) -> bool:
    """Whether the agent's one memory is Daimon's own: it lives on self-hosted.

    An OpenAI or Gemini record (`dm_agent_`) keeps its memory on Anthropic. The model a
    reply runs on never changes it, so every path finds the same memory.
    """
    return ma_agent_id.startswith(SELFHOSTED_AGENT_PREFIX)


@dataclass(frozen=True, slots=True)
class MemoryRecord:
    """One memory as listed: what a forget confirmation is bound to."""

    id: str
    path: str
    content_sha256: str


class MemoryStore(Protocol):
    @property
    def id(self) -> str: ...

    async def records(self) -> list[MemoryRecord]:
        """Every memory in the store, sorted by path."""
        ...

    async def read(self, record: MemoryRecord) -> str | None:
        """The memory's content; None when it is gone."""
        ...

    async def create(self, path: str, content: str) -> bool:
        """Save a new memory; False when `path` is taken."""
        ...

    async def update(self, record: MemoryRecord, content: str) -> bool:
        """Replace while unchanged since listed; False when gone or changed."""
        ...

    async def delete(self, record: MemoryRecord) -> bool:
        """Delete while unchanged since listed; False when gone or changed."""
        ...


class AnthropicMemoryStore:
    """A Managed Agents memory store; `scope` None is the legacy host scope."""

    def __init__(self, client: AsyncAnthropic, store_id: str, scope: Scope | None = None) -> None:
        self._client = client
        self.id = store_id
        self._scope = scope or Scope.legacy_host_authorized(
            call_site="daimon.core.memory_store:AnthropicMemoryStore"
        )

    async def records(self) -> list[MemoryRecord]:
        page = list_memory_entries(self._client, self.id, path_prefix="/", scope=self._scope)
        records = [
            MemoryRecord(id=item.id, path=item.path, content_sha256=item.content_sha256)
            async for item in page
            if item.type == "memory"
        ]
        return sorted(records, key=lambda record: record.path)

    async def read(self, record: MemoryRecord) -> str | None:
        try:
            memory = await read_memory(self._client, self.id, record.id, scope=self._scope)
        except anthropic_errors.NotFoundError:
            return None
        return memory.content or ""

    async def create(self, path: str, content: str) -> bool:
        try:
            await create_memory(self._client, self.id, path, content, scope=self._scope)
        except anthropic_errors.ConflictError:
            return False  # the path was taken in the meantime
        return True

    async def update(self, record: MemoryRecord, content: str) -> bool:
        try:
            await update_memory(
                self._client,
                self.id,
                record.id,
                content,
                expected_content_sha256=record.content_sha256,
                scope=self._scope,
            )
        except anthropic_errors.APIStatusError as error:
            if error.status_code not in _STALE:
                raise
            return False
        return True

    async def delete(self, record: MemoryRecord) -> bool:
        try:
            await delete_memory(
                self._client,
                self.id,
                record.id,
                expected_content_sha256=record.content_sha256,
                scope=self._scope,
            )
        except anthropic_errors.APIStatusError as error:
            if error.status_code not in _STALE:
                raise
            return False
        return True


class SelfHostedMemoryStore:
    """A Daimon-owned memory store (`stores.selfhosted_memory`); never calls Anthropic.

    A write is refused once a convert archives the store, past the store's caps
    (`check_room`), and for a personal store (`account_id`) once its person is erased; it
    holds off an erasure until it commits.
    """

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        tenant_id: uuid.UUID,
        store_id: uuid.UUID,
        account_id: uuid.UUID | None = None,
        *,
        capped: bool = True,
    ) -> None:
        """`capped` False only for a convert's copy (`memory_carry`), which keeps it all."""
        self._session_factory = session_factory
        self._capped = capped
        self._tenant_id = tenant_id
        self._store_id = store_id
        self._account_id = account_id
        self.id = str(store_id)

    async def _room(self, session: AsyncSession, content: str, replacing: str | None) -> None:
        if self._account_id is not None:
            await mux_erasure.fence_writers(session, str(self._account_id))
        await selfhosted_memory.check_room(
            session,
            tenant_id=self._tenant_id,
            store_id=self._store_id,
            content=content,
            replacing=None if replacing is None else uuid.UUID(replacing),
            capped=self._capped,
        )

    async def records(self) -> list[MemoryRecord]:
        async with self._session_factory() as session:
            rows = await selfhosted_memory.list_memories(
                session, tenant_id=self._tenant_id, store_id=self._store_id
            )
        return [MemoryRecord(id=str(id_), path=path, content_sha256=sha) for id_, path, sha in rows]

    async def read(self, record: MemoryRecord) -> str | None:
        async with self._session_factory() as session:
            return await selfhosted_memory.read_memory(
                session,
                tenant_id=self._tenant_id,
                store_id=self._store_id,
                memory_id=uuid.UUID(record.id),
            )

    async def create(self, path: str, content: str) -> bool:
        async with self._session_factory() as session, session.begin():
            await self._room(session, content, None)
            return await selfhosted_memory.create_memory(
                session,
                tenant_id=self._tenant_id,
                store_id=self._store_id,
                path=path,
                content=content,
            )

    async def update(self, record: MemoryRecord, content: str) -> bool:
        async with self._session_factory() as session, session.begin():
            await self._room(session, content, record.id)
            return await selfhosted_memory.update_memory(
                session,
                tenant_id=self._tenant_id,
                store_id=self._store_id,
                memory_id=uuid.UUID(record.id),
                content=content,
                expected_sha256=record.content_sha256,
            )

    async def delete(self, record: MemoryRecord) -> bool:
        async with self._session_factory() as session, session.begin():
            await self._room(session, "", record.id)
            return await selfhosted_memory.delete_memory(
                session,
                tenant_id=self._tenant_id,
                store_id=self._store_id,
                memory_id=uuid.UUID(record.id),
                expected_sha256=record.content_sha256,
            )


async def selfhosted_store(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    scope: str,
    create: bool = False,
    account_id: uuid.UUID | None = None,
    capped: bool = True,
    settings: Settings | None = None,
) -> SelfHostedMemoryStore | None:
    """The agent's live Daimon store at `scope`; with `create`, made on first use.

    A missing store stays missing while creation is locked off. An existing row is read.
    `account_id` names a personal store's person: its writes are fenced against erasure.
    """
    async with session_factory() as session, session.begin():
        store_id = await selfhosted_memory.get_store_id(
            session, tenant_id=tenant_id, agent_id=agent_id, scope=scope
        )
        if create and store_id is not None:
            if account_id is not None:
                await mux_erasure.fence_writers(session, str(account_id))
            # A retire may have removed the live row while the account fence was taken.
            store_id = await selfhosted_memory.get_store_id(
                session, tenant_id=tenant_id, agent_id=agent_id, scope=scope
            )
        if create and store_id is None:
            kind = "shared" if scope == selfhosted_memory.SHARED_SCOPE else scope.split(":", 1)[0]
            if kind not in ("shared", "personal", "channel"):
                raise ValueError(f"unknown memory scope: {scope}")
            if memory_creation_locked_off(kind, settings):
                return None
            store_id = await selfhosted_memory.ensure_store(
                session, tenant_id=tenant_id, agent_id=agent_id, scope=scope, account_id=account_id
            )
    if store_id is None:
        return None
    return SelfHostedMemoryStore(session_factory, tenant_id, store_id, account_id, capped=capped)
