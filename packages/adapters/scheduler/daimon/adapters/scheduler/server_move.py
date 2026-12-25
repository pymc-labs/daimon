"""Moves the outside servers in agents' definitions to connections (`connections.move_sweep`), every
hour from when an operator started it until none is left."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final

import structlog
from daimon.adapters.scheduler.boundary import scheduler_step
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.move_sweep import sweep

log = structlog.get_logger(__name__)

_AGAIN: Final = timedelta(hours=1)
_AFTER_TROUBLE: Final = timedelta(minutes=5)


@dataclass
class ServerMove:
    deps: CallDeps
    due: datetime | None
    """When to look next; None once nothing is left."""


@scheduler_step
async def move_servers(state: ServerMove) -> None:
    now = state.deps.upstream.clock()
    if state.due is None or now < state.due:
        return
    state.due = now + _AGAIN
    try:
        swept = await sweep(state.deps)
    except Exception:  # named boundary: nothing in the move may end the scheduler's other loops
        log.exception("connection.sweep_failed")
        state.due = now + _AFTER_TROUBLE
        return
    if swept is not None and not swept.left and not swept.held:
        state.due = None
