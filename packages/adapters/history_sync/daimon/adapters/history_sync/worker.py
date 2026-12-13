"""The worker's passes: which workspaces it copies, one pass per source under its lock.

A workspace is copied only while `spaces` or `history_search` is Report only or On for it
(`daimon.core.history_copy.copy_wanted`); with both Off nothing of it is read or written.
A switch that cannot be read counts as Off for that pass. Each pass first takes the
source's lock for the workspace (`history.lock_key`): when another worker holds it, this one
skips the workspace until its next pass. A pass reads at most a budget of pages from each
workspace and starts the next one where it stopped, so one large backfill never holds up the
others, and it stops between pages when told to.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import structlog
from daimon.adapters.history_sync.discord_source import (
    ORIGIN,
    Budget,
    DiscordReader,
    Stopped,
    copy_server,
)
from daimon.adapters.history_sync.store import SCHEMA, Writer
from daimon.core.history_copy import copy_wanted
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
        self._schema = schema
        self._clock = clock
        # Per workspace, the unit its last pass did not reach, where the next one starts.
        self._resume: dict[uuid.UUID, str] = {}

    async def run(self, *, interval_s: float) -> None:
        """Pass after pass until told to stop, `interval_s` apart."""
        while not self._stop.is_set():
            try:
                await self.pass_once()
            except Exception as err:  # the workspaces could not be listed; try next pass
                log.exception("history_sync.pass_failed", err_type=type(err).__name__)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=interval_s)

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
