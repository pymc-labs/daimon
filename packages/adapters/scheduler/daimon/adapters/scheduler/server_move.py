"""Moves the outside servers in agents' definitions to connections (`connections.move_sweep`) when
the scheduler starts, then every hour until none is left."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final

from daimon.adapters.scheduler.boundary import scheduler_step
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.move_sweep import sweep

_AGAIN: Final = timedelta(hours=1)


@dataclass
class ServerMove:
    deps: CallDeps
    due: datetime | None
    """When to look next; None once nothing is left."""
    started: bool = False


@scheduler_step
async def move_servers(state: ServerMove) -> None:
    now = state.deps.upstream.clock()
    if state.due is None or now < state.due:
        return
    first, state.started, state.due = not state.started, True, now + _AGAIN
    if await sweep(state.deps, again=first):
        state.due = None
