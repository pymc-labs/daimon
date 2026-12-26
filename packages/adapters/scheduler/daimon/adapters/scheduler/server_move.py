"""Moves the outside servers in agents' definitions to connections (`connections.move_sweep`), once
an operator started it: looks every hour, and asks the provider only while something is left."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final

import structlog
from daimon.adapters.scheduler.boundary import scheduler_step
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.move_sweep import sweep
from daimon.core.stores.connection_moves import any_left

log = structlog.get_logger(__name__)

_AGAIN: Final = timedelta(hours=1)
_AFTER_TROUBLE: Final = timedelta(minutes=5)


@dataclass
class ServerMove:
    deps: CallDeps
    due: datetime


@scheduler_step
async def move_servers(state: ServerMove) -> None:
    now = state.deps.upstream.clock()
    if now < state.due:
        return
    state.due = now + _AGAIN
    try:
        async with state.deps.upstream.sessions() as session:
            left = await any_left(session, now=now)
        if left:
            await sweep(state.deps)
    except Exception:  # named boundary: nothing in the move may end the scheduler's other loops
        log.exception("connection.sweep_failed")
        state.due = now + _AFTER_TROUBLE
