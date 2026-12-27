"""How long one signed-in request may take, counted from its arrival."""

from __future__ import annotations

import asyncio
from collections.abc import Coroutine
from dataclasses import dataclass
from time import monotonic
from typing import Any, Final

import structlog
from fastmcp.server.dependencies import get_http_request
from starlette.types import ASGIApp, Receive, Scope, Send

log = structlog.get_logger(__name__)

ARRIVED: Final = "daimon.arrived_at"
#: The event loop keeps only weak references to tasks.
_kept: set[asyncio.Task[Any]] = set()


class StampArrival:
    """Writes the arrival time on each request, before the sign-in check runs."""

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            scope[ARRIVED] = monotonic()
        await self._app(scope, receive, send)


@dataclass(frozen=True)
class Budget:
    wait_until: float
    answer_by: float

    def wait_left(self) -> float:
        return max(0.0, self.wait_until - monotonic())

    def left(self) -> float:
        return max(0.0, self.answer_by - monotonic())


def request_budget(total: float, finish: float) -> Budget:
    try:
        arrived = get_http_request().scope.get(ARRIVED)
    except RuntimeError:  # no HTTP request: an in-memory client
        arrived = None
    start = arrived if isinstance(arrived, float) else monotonic()
    return Budget(wait_until=start + total - finish, answer_by=start + total)


def keep[T](work: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
    """Run `work` in a task that outlives this request."""
    task = asyncio.create_task(work)
    _kept.add(task)
    task.add_done_callback(_kept.discard)
    return task


def _late(task: asyncio.Task[Any]) -> None:
    if not task.cancelled() and (error := task.exception()) is not None:
        log.warning("hub.late_work_failed", error=type(error).__name__)


async def in_time(task: asyncio.Task[Any], budget: Budget) -> bool:
    """Wait for the task without ever cancelling it; False when the time is up."""
    try:
        await asyncio.wait({task}, timeout=budget.left())
    except asyncio.CancelledError:  # nobody reads the result, even one that is ready now
        task.add_done_callback(_late)
        raise
    if not task.done():
        task.add_done_callback(_late)
    return task.done()


async def uncut[T](task: asyncio.Task[T]) -> T:
    """The task's result; a cancelled caller leaves it running."""
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        task.add_done_callback(_late)
        raise
