"""The worker's passes: which workspaces it copies, one pass per source under its lock.

A workspace is copied only while `spaces` or `history_search` is Report only or On for it
(`daimon.core.history_copy.copy_wanted`); with both Off nothing of it is read or written.
A switch that cannot be read counts as Off for that pass. Each pass first takes the
source's lock for the workspace (`history.lock_key`): when another worker holds it, this one
skips the workspace until its next pass. A pass reads at most a budget of pages from each
workspace and starts the next one where it stopped, so one large backfill never holds up the
others, and it stops between pages when told to.

With an embeddings client, meaning vectors are computed on a path of their own, beside the
copy passes (`meaning.embed_windows`): pass after pass, for each workspace whose history
search is Report only or On (`daimon.core.history_copy.embedding_wanted`, read once a pass),
under the source's meaning lock, bounded by a count and a time. Copy passes, of this
workspace and the others, go on while the provider is waited for.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

import structlog
from daimon.adapters.history_sync.discord_source import (
    ORIGIN,
    Budget,
    DiscordReader,
    Stopped,
    copy_server,
)
from daimon.adapters.history_sync.meaning import embed_windows
from daimon.adapters.history_sync.store import SCHEMA, Vectors, Writer
from daimon.core.history_copy import copy_wanted, embedding_wanted
from daimon.core.history_meaning import Embedder
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.tenants import list_tenants_by_platform
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)


def _now() -> datetime:
    return datetime.now(UTC)


class HistorySync:
    """Reads workspaces, switches and access policies through Daimon's own login
    (`sessions`); writes the store only through its own login (`writer_engine`)."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        writer_engine: AsyncEngine,
        discord: DiscordReader,
        *,
        stop: asyncio.Event,
        room_pages: int,
        workspace_pages: int,
        recheck: timedelta = timedelta(hours=24),
        recheck_pages: int = 5,
        sweep_pages: int = 1,
        embedder: Embedder | None = None,
        embed_batch: int = 100,
        embed_cap: int = 0,
        embed_seconds: float = 120.0,
        schema: str = SCHEMA,
        clock: Callable[[], datetime] = _now,
    ) -> None:
        self._sessions = sessions
        self._writer = writer_engine
        self._discord = discord
        self._stop = stop
        self._room_pages = room_pages
        self._workspace_pages = workspace_pages
        self._recheck = recheck
        self._recheck_pages = recheck_pages
        self._sweep_pages = sweep_pages
        self._embedder = embedder
        self._embed_batch = embed_batch
        self._embed_cap = embed_cap
        self._embed_seconds = embed_seconds
        self._schema = schema
        self._clock = clock
        # Per workspace, the unit its last pass did not reach, where the next one starts.
        self._resume: dict[uuid.UUID, str] = {}

    async def run(self, *, interval_s: float) -> None:
        """Copy passes, and beside them meaning passes, each `interval_s` apart, until told
        to stop."""
        async with asyncio.TaskGroup() as group:
            group.create_task(self._loop(self.pass_once, "history_sync.pass_failed", interval_s))
            if self._embedder is not None and self._embed_cap > 0:
                group.create_task(
                    self._loop(self.embed_once, "history_sync.embed_failed", interval_s)
                )

    async def _loop(
        self, step: Callable[[], Awaitable[None]], failed: str, interval_s: float
    ) -> None:
        while not self._stop.is_set():
            try:
                await step()
            except Exception as err:  # the workspaces could not be listed; try next pass
                log.exception(failed, err_type=type(err).__name__)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=interval_s)

    async def embed_once(self) -> None:
        """One meaning pass over every Discord workspace whose history search lets its
        windows go to the provider. One workspace's failure is logged and leaves the
        others' alone."""
        embedder = self._embedder
        if embedder is None:
            return
        for tenant in await list_tenants_by_platform(self._sessions, platform="discord"):
            if self._stop.is_set():
                return
            if tenant.archived_at is not None:
                continue
            try:
                async with self._sessions() as session:
                    if not await embedding_wanted(session, tenant.id, tenant.platform):
                        continue
                await self._embed(tenant, embedder)
            except Exception as err:
                log.exception(
                    "history_sync.embed_failed",
                    tenant_id=str(tenant.id),
                    source=ORIGIN,
                    err_type=type(err).__name__,
                )

    async def _embed(self, tenant: TenantRow, embedder: Embedder) -> None:
        async with Vectors.hold(self._writer, tenant.id, ORIGIN, schema=self._schema) as vectors:
            if vectors is None:
                log.info("history_sync.embed_busy", tenant_id=str(tenant.id), source=ORIGIN)
                return
            embedded = await embed_windows(
                vectors,
                embedder,
                batch=self._embed_batch,
                cap=self._embed_cap,
                seconds=self._embed_seconds,
                stop=self._stop,
            )
        log.info(
            "history_sync.embed_done",
            tenant_id=str(tenant.id),
            source=ORIGIN,
            embedded=embedded.windows,
            refused=embedded.refused,
            stopped=embedded.stopped,
        )

    async def pass_once(self) -> None:
        """One pass over every Discord workspace a copy is kept for, each within its budget.
        One workspace's failure is logged and leaves the others' passes alone."""
        for tenant in await list_tenants_by_platform(self._sessions, platform="discord"):
            if self._stop.is_set():
                return
            if tenant.archived_at is not None:
                continue
            try:
                excluded = await self._plan(tenant)
                if excluded is None:
                    continue
                await self._copy_discord(tenant, excluded)
            except Stopped:
                return
            except Exception as err:
                log.exception(
                    "history_sync.pass_failed",
                    tenant_id=str(tenant.id),
                    source=ORIGIN,
                    err_type=type(err).__name__,
                )

    async def _plan(self, tenant: TenantRow) -> tuple[str, ...] | None:
        """The rooms left out of the copy, or None when no copy is kept."""
        async with self._sessions() as session:
            if not await copy_wanted(session, tenant.id, tenant.platform):
                return None
            policy = await load_access_policy(session, tenant_id=tenant.id)
            return policy.excluded_room_ids

    async def _copy_discord(self, tenant: TenantRow, excluded: tuple[str, ...]) -> None:
        async with Writer.hold(self._writer, tenant.id, ORIGIN, schema=self._schema) as writer:
            if writer is None:
                log.info("history_sync.busy", tenant_id=str(tenant.id), source=ORIGIN)
                return
            result = await copy_server(
                writer,
                self._discord,
                tenant.external_id,
                excluded=excluded,
                clock=self._clock,
                budget=Budget(
                    self._room_pages,
                    self._workspace_pages,
                    recheck_pages=self._recheck_pages,
                    sweep_pages=self._sweep_pages,
                    recheck=self._recheck,
                ),
                stop=self._stop,
                resume=self._resume.pop(tenant.id, None),
            )
        if result.resume is not None:
            self._resume[tenant.id] = result.resume
        log.info(
            "history_sync.pass_done",
            tenant_id=str(tenant.id),
            source=ORIGIN,
            units=result.units,
            complete=result.complete,
            messages=result.messages,
            removed=result.removed,
            windows=result.windows,
            pages=result.pages,
            finished=result.resume is None and result.failed is None,
            failed=result.failed,
        )
