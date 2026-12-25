"""Moves the outside servers in agents' definitions to connections (`connections.move_sweep`) when
the scheduler starts, then every hour until none is left."""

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


@dataclass
class ServerMove:
    deps: CallDeps
    due: datetime | None
    """When to look next; None once nothing is left."""
    started: bool = False
    """A sweep ran to its end, so what `undo` puts back from then on stays."""


@scheduler_step
async def move_servers(state: ServerMove) -> None:
    now = state.deps.upstream.clock()
    if state.due is None or now < state.due:
        return
    state.due = now + _AGAIN
    try:
        done = await sweep(state.deps, again=not state.started)
    except Exception:  # named boundary: nothing in the move may end the scheduler's other loops
        log.exception("connections.sweep_failed")
        return
    state.started = state.started or done is not None
    if done:
        state.due = None
