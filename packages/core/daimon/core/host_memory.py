"""Daimon-hosted memory tools over the agent's existing memory stores.

A backend without native memory stores (OpenAI, Gemini, a self-hosted model) reaches the
same shared, personal and channel stores a Claude session mounts, through the host.
The store follows the turn's credential (`choose_store`), never an argument
that could name another place or person. One memory per agent
(`memory_store.keeps_daimon_memory`): a Claude, OpenAI or Gemini agent reaches its
Anthropic stores on every model, a self-hosted one included, as records a self-hosted
operation reaches with a key (`anthropic_guard.require_anthropic_key`); an agent that lives on
self-hosted gets the same stores kept by Daimon and never calls Anthropic.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Final, Literal

import structlog
from anthropic import AsyncAnthropic
from daimon.core.anthropic_guard import anthropic_configured
from daimon.core.channel_audience import audience_mode
from daimon.core.config import Settings
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.memory_resource import (
    ensure_channel_memory_store_and_mount,
    ensure_memory_store_and_mount,
    ensure_personal_memory_store_and_mount,
)
from daimon.core.memory_store import (
    ANTHROPIC_MEMORY_UNAVAILABLE,
    AnthropicMemoryStore,
    MemoryRecord,
    MemoryStore,
    selfhosted_store,
)
from daimon.core.mux_backend import resource_scope
from daimon.core.stores.selfhosted_memory import (
    SHARED_SCOPE,
    MemoryWriteRefused,
    channel_scope,
    personal_scope,
)
from daimon.core.turn_hold import TurnHold
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

HOST_MEMORY_TOOLS: Final = ("memory_view", "memory_create", "memory_str_replace", "memory_delete")
HOST_MEMORY_TAG: Final = "host-memory"
MAX_MEMORY_BYTES: Final = 102_400
_MAX_PATH_BYTES: Final = 1024

log = structlog.get_logger(__name__)

StoreKind = Literal["shared", "personal", "channel"]


async def audience_memory_read_only(
    session: AsyncSession,
    place: FeaturePlace,
    *,
    agent: str | None,
    already_read_only: bool,
) -> bool:
    """Whether the server's audience mode makes shared memory read-only for a DM or
    private turn at `place`: true only when the mode is `on`.

    `shadow` enforces nothing: it logs `audience.shadow` (kind memory_read_only) when
    `on` would change the turn, that is when the turn is not read-only already. The
    one rule for the hosted tools and for admission's mounted memory. Raises when the
    mode cannot be read.
    """
    mode = await audience_mode(session, place)
    if mode == "shadow" and not already_read_only:
        log.info(
            "audience.shadow",
            kind="memory_read_only",
            tenant_id=str(place.tenant_id),
            channel_id=place.channel_id,
            agent=agent,
            reason="dm_or_private_turn",
        )
    return mode == "on"


class HostMemoryError(ValueError):
    """A memory request refused with a reason the agent can act on."""


@dataclass(frozen=True, slots=True)
class HostMemoryPlace:
    """Where a turn's memory lives, read from its credential and turn origin."""

    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    agent_name: str
    account_id: uuid.UUID
    hold: TurnHold | None
    shared_thread: bool
    read_only: bool
    # A routine fire whose result reaches more than its owner (`mounts_personal_memory`).
    routine_posts: bool = False
    # The agent lives on self-hosted: its memory is Daimon's own store, never Anthropic's.
    daimon_memory: bool = False


def choose_store(
    place: HostMemoryPlace,
    *,
    personal: bool,
    shared_on: bool,
    personal_on: bool,
    channel_on: bool,
) -> StoreKind:
    """The store a Claude session at this place would mount for this request."""
    if place.hold is not None:
        # A held turn sees only its channel's store, as on Claude.
        if personal:
            raise HostMemoryError("Personal memory is not used in this channel.")
        if not channel_on:
            raise HostMemoryError("Memory is off in this channel.")
        return "channel"
    if personal:
        if place.shared_thread:
            raise HostMemoryError("A shared conversation has no personal memory.")
        if place.routine_posts:
            raise HostMemoryError("A routine that posts for others has no personal memory.")
        if not personal_on:
            raise HostMemoryError("Personal memory is off here.")
        return "personal"
    if not shared_on:
        raise HostMemoryError("Memory is off here.")
    return "shared"


def check_path(path: str) -> str:
    """The memory store's own path rules, refused before any call."""
    segments = path.split("/")[1:]
    if (
        not path.startswith("/")
        or "\x00" in path
        or len(path.encode()) > _MAX_PATH_BYTES
        or any(segment in ("", ".", "..") for segment in segments[:-1])
        or segments[-1] in (".", "..")
    ):
        raise HostMemoryError(f"Invalid memory path: {path!r}")
    return path


def replace_once(content: str, old: str, new: str) -> str:
    """`content` with the one occurrence of `old` replaced; refuses zero or many."""
    count = content.count(old) if old else 0
    if count != 1:
        raise HostMemoryError(
            f"old_str must appear exactly once in the memory; it appears {count} times."
        )
    return content.replace(old, new, 1)


def check_content(content: str) -> str:
    if len(content.encode()) > MAX_MEMORY_BYTES:
        raise HostMemoryError(f"A memory holds at most {MAX_MEMORY_BYTES} bytes.")
    if "\x00" in content:
        raise HostMemoryError("A memory can't hold a NUL character.")
    return content


class HostMemory:
    """One turn's memory store, provisioned on first use like a session mount.

    A self-hosted agent's place (`HostMemoryPlace.daimon_memory`) keeps it in Daimon's store.
    Any other agent's is on Anthropic, reached even from a self-hosted turn, whose guard
    is lifted for these calls only.
    """

    def __init__(
        self,
        anthropic: AsyncAnthropic | None,
        session_factory: async_sessionmaker[AsyncSession],
        place: HostMemoryPlace,
        kind: StoreKind,
        *,
        read_only_message: str | None = None,
        settings: Settings | None = None,
    ) -> None:
        self._anthropic = anthropic
        self._session_factory = session_factory
        self._place = place
        self._kind = kind
        self._read_only_message = read_only_message
        self._settings = settings

    async def _store(self) -> MemoryStore:
        place = self._place
        if place.daimon_memory:
            if self._kind == "channel":
                assert place.hold is not None  # choose_store
                scope = channel_scope(place.hold.platform, place.hold.channel_id)
            else:
                scope = (
                    personal_scope(place.account_id) if self._kind == "personal" else SHARED_SCOPE
                )
            store = await selfhosted_store(
                self._session_factory,
                tenant_id=place.tenant_id,
                agent_id=place.agent_id,
                scope=scope,
                create=True,
                account_id=place.account_id if self._kind == "personal" else None,
                settings=self._settings,
            )
            if store is None:
                raise HostMemoryError("Memory is off here.")
            return store
        if self._anthropic is None or not anthropic_configured(self._anthropic):
            raise HostMemoryError(ANTHROPIC_MEMORY_UNAVAILABLE)
        common = (self._anthropic, self._session_factory)
        if self._kind == "channel":
            assert place.hold is not None  # choose_store
            mount = await ensure_channel_memory_store_and_mount(
                *common,
                tenant_id=place.tenant_id,
                agent_id=place.agent_id,
                platform=place.hold.platform,
                channel_id=place.hold.channel_id,
                agent_name=place.agent_name,
                read_only=place.read_only,
                settings=self._settings,
            )
        elif self._kind == "personal":
            mount = await ensure_personal_memory_store_and_mount(
                *common,
                tenant_id=place.tenant_id,
                agent_id=place.agent_id,
                account_id=place.account_id,
                agent_name=place.agent_name,
                read_only=place.read_only,
                settings=self._settings,
            )
        else:
            mount = await ensure_memory_store_and_mount(
                *common,
                tenant_id=place.tenant_id,
                agent_id=place.agent_id,
                agent_name=place.agent_name,
                read_only=place.read_only,
                settings=self._settings,
            )
        if mount is None:
            raise HostMemoryError("Memory is off here.")
        return AnthropicMemoryStore(
            self._anthropic,
            mount["memory_store_id"],
            resource_scope(tenant_id=str(place.tenant_id)),
        )

    def _writable(self) -> None:
        if self._place.read_only:
            raise HostMemoryError(self._read_only_message or "Memory is read-only here.")

    @staticmethod
    async def _record(store: MemoryStore, path: str) -> MemoryRecord:
        found = next((r for r in await store.records() if r.path == path), None)
        if found is None:
            raise HostMemoryError(f"No memory at {path}.")
        return found

    async def view(self, path: str) -> str:
        """A file's content, or the paths under a directory."""
        path, store = check_path(path), await self._store()
        records = await store.records()
        exact = next((r for r in records if r.path == path), None)
        if exact is not None:
            content = await store.read(exact)
            if content is None:
                raise HostMemoryError(f"No memory at {path}.")
            return content
        prefix = path if path.endswith("/") else f"{path}/"
        listed = [r.path for r in records if r.path.startswith(prefix)]
        return "\n".join(listed) if listed else f"No memories under {prefix}"

    async def create(self, path: str, content: str) -> str:
        self._writable()
        path, content, store = check_path(path), check_content(content), await self._store()
        try:
            if any(r.path == path for r in await store.records()) or not await store.create(
                path, content
            ):
                raise HostMemoryError(f"A memory already exists at {path}.")
        except MemoryWriteRefused as exc:
            raise HostMemoryError(str(exc)) from exc
        return f"Saved {path}."

    async def str_replace(self, path: str, old: str, new: str) -> str:
        self._writable()
        changed = f"The memory at {path} changed meanwhile; view it and retry."
        path, store = check_path(path), await self._store()
        record = await self._record(store, path)
        if (current := await store.read(record)) is None:
            raise HostMemoryError(changed)
        content = check_content(replace_once(current, old, new))
        try:
            if not await store.update(record, content):
                raise HostMemoryError(changed)
        except MemoryWriteRefused as exc:
            raise HostMemoryError(str(exc)) from exc
        return f"Updated {path}."

    async def delete(self, path: str) -> str:
        self._writable()
        path, store = check_path(path), await self._store()
        try:
            deleted = await store.delete(await self._record(store, path))
        except MemoryWriteRefused as exc:
            raise HostMemoryError(str(exc)) from exc
        if not deleted:
            raise HostMemoryError(f"The memory at {path} changed meanwhile; view it and retry.")
        return f"Deleted {path}."
