"""Process a snapshot of outstanding receiver erasure requests."""

from __future__ import annotations

from typing import TYPE_CHECKING

import structlog
from daimon.core.db_transient import database_failure_fields, is_database_io_failure
from daimon.core.erasure_fanout import exchange_erasure
from daimon.core.stores import erasure_work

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
        if not is_database_io_failure(error):
            raise
        log.warning(
            "scheduler.erasure_discovery_failed",
            reason="store_failed",
            **database_failure_fields(error),
        )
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
