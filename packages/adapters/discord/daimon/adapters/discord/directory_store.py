"""The directory of a server's copy, written from each set the bot publishes
(`daimon.core.directory.publish_discord_directory`).

`StoreDirectory` is the `DirectoryHook` the bot calls on the gateway's loop. A workspace
counts the changes the bot folds in place from the moment its directory first sees Server history
on (`counts`), and from then on always: so main's mark stays honest whatever the switch does
later, and a workspace that never had Server history on never starts. A set published before
counting started asks the bot for one more (`MainPublication.again`); one published with no
mark is refused.

Each counted set waits as its workspace's latest, and one task writes them in turn: map the
server's read, with its direct chats read on main's login, then write in one transaction of
the store, bounded together by `write_timeout_s` (a thread a timeout leaves behind runs to its
end and is dropped). A failed write keeps its set until it is written or a newer set takes its
place, and ends the task; the bot's next maintenance pass (`tick`) starts it again. Every
write attempt ends in one `discord.directory.publication` line. On shutdown `drain` writes
what waits, bounded by the same timeout. A restart loses what waits: main's next set
rebuilds it.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from typing import Final, Protocol

import structlog
from daimon.adapters.discord.audience_directory import MainPublication
from daimon.core.config import Settings
from daimon.core.data_store.failures import log_failure
from daimon.core.directory import (
    DirectMessage,
    Outcome,
    discord_directory,
    publish_discord_directory,
)
from daimon.core.ids import TenantId
from daimon.core.stores.direct_messages import list_discord_dms
from daimon.data.marks import copies_on
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

#: How long one publication's map and write may take together.
DIRECTORY_WRITE_TIMEOUT_S: Final = 30.0


class DirectoryWriter(Protocol):
    """Where the directory reads its switch and writes a set."""

    async def copies(self, tenant_id: TenantId) -> bool:
        """Whether Server history is on for the workspace."""
        ...

    async def write(self, publication: MainPublication) -> Outcome:
        """Map the set and write it whole, reading the switch before mapping and again in the
        write's transaction."""
        ...


class StoreWriter:
    """`DirectoryWriter` on the store's engine, with main's sessions for the direct chats."""

    def __init__(
        self,
        store: AsyncEngine,
        main: async_sessionmaker[AsyncSession],
        settings: Settings,
    ) -> None:
        self._store = store
        self._main = main
        self._settings = settings

    async def copies(self, tenant_id: TenantId) -> bool:
        async with self._store.begin() as conn:
            return await copies_on(conn, tenant_id, self._settings)

    async def write(self, publication: MainPublication) -> Outcome:
        if publication.mark is None:
            raise ValueError("a directory is written only under main's mark")
        tenant_id = publication.tenant_id
        # Off already: nothing is mapped or written. The read inside the write is the one the
        # outcome stands on; this one spares a set published while off its mapping and its
        # rolled-back write.
        if not await self.copies(tenant_id):
            return "off"
        async with self._main() as session:
            dms = await list_discord_dms(session, tenant_id=tenant_id)
        snapshot = publication.snapshot
        directory = await asyncio.to_thread(
            lambda: discord_directory(
                guild_id=snapshot.guild_id,
                role_permissions=snapshot.role_permissions,
                channels=snapshot.channels,
                members=snapshot.members,
                direct_messages=[DirectMessage(channel, user) for channel, user in dms],
                read_at=publication.started,
            )
        )

        async def copies(conn: AsyncConnection) -> bool:
            return await copies_on(conn, tenant_id, self._settings)

        async with self._store.begin() as conn:
            return await publish_discord_directory(
                conn,
                tenant_id,
                directory,
                main_mark=publication.mark,
                main_withdrawals=publication.withdrawals,
                copies=copies,
            )


class StoreDirectory:
    """The `DirectoryHook` that keeps a copy's directory, through `writer`."""

    def __init__(
        self,
        writer: DirectoryWriter,
        *,
        write_timeout_s: float = DIRECTORY_WRITE_TIMEOUT_S,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._writer = writer
        self._write_timeout_s = write_timeout_s
        self._clock = clock
        self._counting: set[TenantId] = set()
        self._pending: dict[TenantId, MainPublication] = {}
        self._task: asyncio.Task[None] | None = None
        self._asking: set[asyncio.Task[None]] = set()

    def counts(self, tenant_id: TenantId) -> bool:
        return tenant_id in self._counting

    def published(self, publication: MainPublication) -> None:
        if not publication.counted:
            task = asyncio.create_task(self._start_counting(publication))
            self._asking.add(task)
            task.add_done_callback(self._asking.discard)
            return
        if publication.mark is None:
            log.warning("discord.directory.no_mark", tenant_id=str(publication.tenant_id))
            return
        self._pending[publication.tenant_id] = publication
        self._start()

    def tick(self) -> None:
        self._start()

    async def drain(self) -> None:
        """Write what waits and wait for what runs, bounded by the write timeout; what is left
        then is cancelled. For shutdown, after the gateway has closed."""
        self._start()
        running = [*self._asking, *([self._task] if self._task is not None else [])]
        if not running:
            return
        try:
            async with asyncio.timeout(self._write_timeout_s):
                await asyncio.gather(*running, return_exceptions=True)
        except TimeoutError:
            for task in running:
                task.cancel()
            await asyncio.gather(*running, return_exceptions=True)

    def _start(self) -> None:
        if self._pending and (self._task is None or self._task.done()):
            self._task = asyncio.create_task(self._drain())

    async def _start_counting(self, publication: MainPublication) -> None:
        """Start counting for a workspace whose Server history is on, and ask for a set counted
        from here; off, the set is dropped and nothing starts."""
        tenant_id = publication.tenant_id
        try:
            async with asyncio.timeout(self._write_timeout_s):
                on = await self._writer.copies(tenant_id)
        except Exception as err:  # the next set asks again
            log_failure(
                log,
                "discord.directory.switch_unread",
                err,
                level="warning",
                tenant_id=str(tenant_id),
            )
            return
        if on and tenant_id not in self._counting:
            self._counting.add(tenant_id)
            publication.again()

    async def _drain(self) -> None:
        """Write the waiting sets one at a time; a failure keeps its set and ends the task."""
        while self._pending:
            tenant_id, publication = next(iter(self._pending.items()))
            del self._pending[tenant_id]
            if not await self._write(publication):
                self._pending.setdefault(tenant_id, publication)
                return

    async def _write(self, publication: MainPublication) -> bool:
        """One write attempt, ending in exactly one log line. Whether it did not fail."""
        started = self._clock()
        outcome: Outcome | None = None
        err_type: str | None = None
        try:
            async with asyncio.timeout(self._write_timeout_s):
                outcome = await self._writer.write(publication)
        except Exception as err:  # kept for the next pass, named by its class alone
            err_type = type(err).__name__
        except asyncio.CancelledError:
            err_type = "CancelledError"
            raise
        finally:
            log.info(
                "discord.directory.publication",
                tenant_id=str(publication.tenant_id),
                mark=publication.mark,
                withdrawals=publication.withdrawals,
                outcome=outcome or "failed",
                duration_s=round(self._clock() - started, 3),
                **({"err_type": err_type} if err_type else {}),
            )
        return outcome is not None
