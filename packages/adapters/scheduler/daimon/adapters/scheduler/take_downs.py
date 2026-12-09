"""The scheduler's notebook take-down step: send the open take-downs again, one bounded pass at
a time, and tell each chat its result.

The journal's rows are read and written only with the data store's login, under row security,
so the step starts only after that login passes the checks the MCP server runs at start
(`daimon.data.store.check_store`): main's login would see no claim, and a login above the row
rules would see every workspace's. Without the login, or with one the checks refuse, the step
does not run and the operator is told why once, at start: people asked for Undo were told
"I'll keep trying".
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime

import httpx
from daimon.core.config import Settings
from daimon.core.db import build_engine
from daimon.core.ids import TenantId
from daimon.core.notebooks.take_down import PASS, Bounds, Io, chat_teller, host_sender, redrive
from daimon.core.stores.tenants import list_all_tenant_ids
from daimon.data.store import DataLoginError, check_store, use_role_prefix
from pydantic import HttpUrl, SecretStr
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.stdlib import BoundLogger, get_logger

log: BoundLogger = get_logger(__name__)

_OFF = "scheduler.take_downs.off"


def _now() -> datetime:
    return datetime.now(UTC)


@dataclass
class TakeDowns:
    """The step's checked data login, the notebook host, and the workspace the next pass
    starts from: one step further round the list each pass, so a workspace past the request
    cap is reached within a few passes. Known limit: the position is in memory, so after a
    restart or a `--once` run the pass starts from the first workspace again. The scheduler
    is one long-running lock holder, so this is accepted; ordering workspaces by their
    claims' stored attempt times would need a read per workspace first, since the data
    login sees one workspace at a time."""

    data: AsyncEngine
    sm: async_sessionmaker[AsyncSession]
    host: HttpUrl
    secret: SecretStr
    http: httpx.AsyncClient = field(default_factory=httpx.AsyncClient)
    now: Callable[[], datetime] = _now
    turn: int = 0
    bounds: Bounds = PASS

    async def run_pass(self) -> None:
        deadline = asyncio.get_running_loop().time() + self.bounds.budget
        try:
            async with asyncio.timeout_at(deadline), self.sm() as session:
                tenants = [TenantId(t) for t in sorted(await list_all_tenant_ids(session))]
        except TimeoutError:
            return
        if not tenants:
            return
        start, self.turn = self.turn % len(tenants), self.turn + 1
        ordered = tenants[start:] + tenants[:start]
        io = Io(host_sender(self.host, self.secret, self.http), chat_teller(self.sm, now=self.now))
        done = await redrive(
            self.data, ordered, now=self.now, io=io, deadline=deadline, bounds=self.bounds
        )
        if done.sent or done.settled:
            log.info("scheduler.take_downs", sent=done.sent, settled=done.settled)

    async def close(self) -> None:
        await self.http.aclose()
        await self.data.dispose()


async def open_take_downs(
    settings: Settings, main: AsyncEngine, sm: async_sessionmaker[AsyncSession]
) -> TakeDowns | None:
    """The step, ready to run; None when it cannot run, logged once as an operator error."""
    host, secret = settings.notebook.host_url, settings.notebook.admin_secret
    if host is None or secret is None:
        unset = "DAIMON_NOTEBOOK__HOST_URL" if host is None else "DAIMON_NOTEBOOK__ADMIN_SECRET"
        log.error(
            _OFF, cause=f"{unset} is unset on the scheduler: notebook take-downs are not sent again"
        )
        return None
    url = settings.data_store.url
    if url is None:
        log.error(
            _OFF,
            cause="DAIMON_DATA_STORE__URL is unset: notebook take-downs asked for are not "
            "sent again until it is set on the scheduler",
        )
        return None
    use_role_prefix(settings.data_store.role_prefix)
    data = build_engine(url.get_secret_value(), pool_size=2, max_overflow=2)
    try:
        async with main.connect() as conn:
            await check_store(conn, data)
    except (DataLoginError, SQLAlchemyError, OSError) as refused:
        log.error(_OFF, cause=str(refused))
        await data.dispose()
        return None
    return TakeDowns(data, sm, host, secret)


async def close_take_downs(take_downs: TakeDowns | None) -> None:
    """Release the step's login and client, if it started."""
    if take_downs is not None:
        await take_downs.close()
