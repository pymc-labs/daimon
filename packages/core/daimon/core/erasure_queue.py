"""Process a snapshot of outstanding receiver erasure requests."""

from __future__ import annotations

from typing import TYPE_CHECKING

import structlog
from daimon.core.db_transient import database_failure_passes, sqlstate
from daimon.core.erasure_fanout import exchange_erasure
from daimon.core.stores import erasure_work
from sqlalchemy.exc import SQLAlchemyError

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from datetime import datetime

    from daimon.core.config import Settings
    from daimon.core.mcp_identity import IdentitySigner
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)


async def sweep_erasure(
    sessions: async_sessionmaker[AsyncSession],
    *,
    settings: Settings,
    signer: IdentitySigner | None,
    clock: Callable[[], datetime],
    stopping: Callable[[], bool],
    may_dispatch: Callable[[], Awaitable[bool]],
) -> bool:
    if stopping():
        return False
    try:
        async with sessions() as session:
            request_ids = await erasure_work.pending_ids(session)
    except Exception as error:
        if not (
            isinstance(error, SQLAlchemyError)
            or database_failure_passes(error, during_database_io=True)
            or sqlstate(error) is not None
        ):
            raise
        log.warning("scheduler.erasure_discovery_failed", reason="store_failed")
        return False

    complete = True
    for request_id in request_ids:
        if stopping():
            return False
        if not await exchange_erasure(
            sessions,
            settings=settings,
            signer=signer,
            request_id=request_id,
            clock=clock,
            may_dispatch=may_dispatch,
        ):
            complete = False
    return complete
