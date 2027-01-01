"""`RunningTurns` -- the process's registry of turns in progress.

`run_prepared_turn` registers the task it runs in for the whole call, so every
entry point that reaches it (a mention, a reply-to-continue button, a wizard
submit, a direct message) is counted without any bookkeeping of its own. Entry
points that accept work before they reach it (a wizard submit or a direct
message waiting for a turn slot, then preparing its session) also register for
the whole accepted operation, through its cleanup; entries nest per task.

A process that ends calls `begin_shutdown` before it cancels or waits for
anything: the drain first of all, and `close` where the runtime is closed, for
an end with no drain. Cleanup code asks `is_drain_cancel` to tell a cancel
after that from any other and to leave the provider session recoverable
(`docs/architecture.md`, shutdown drain).

One instance lives on `TurnDeps`, so it is shared by every turn the adapter
process runs. No I/O.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Iterable, Iterator
from typing import Final

#: `close` gives cancelled turns this long to unwind, as the drains do.
_CLOSE_S: Final = 5.0


class RunningTurns:
    """Tasks inside a turn or an accepted turn operation, keyed by task."""

    def __init__(self) -> None:
        self._entries: dict[asyncio.Task[object], int] = {}
        self._shutting_down = False

    @contextlib.contextmanager
    def track(self) -> Iterator[None]:
        """Count the current task as in progress until the block exits."""
        task = asyncio.current_task()
        if task is None:  # a loop callback, not a task: nothing to count
            yield
            return
        self._entries[task] = self._entries.get(task, 0) + 1
        try:
            yield
        finally:
            remaining = self._entries.get(task, 0) - 1
            if remaining > 0:
                self._entries[task] = remaining
            else:
                self._entries.pop(task, None)

    def tasks(self) -> set[asyncio.Task[object]]:
        """The tasks still in progress. A finished task is never reported."""
        return {task for task in self._entries if not task.done()}

    def count(self) -> int:
        return len(self.tasks())

    def begin_shutdown(self) -> None:
        """Mark the cancellations that follow as the ending process's. Irreversible."""
        self._shutting_down = True

    async def cancel_for_shutdown(
        self, extra: Iterable[asyncio.Task[object]] = (), *, timeout: float
    ) -> tuple[int, int]:
        """Mark a shutdown, cancel every turn and wait for them to unwind.

        Call it while the provider client is still open: a cancelled direct
        message interrupts its session from its cleanup. `extra` adds tasks the
        adapter tracks itself. The caller's own task is never cancelled.
        Returns how many tasks were cancelled and how many were still
        unwinding when `timeout` ran out.
        """
        self.begin_shutdown()
        current = asyncio.current_task()
        tasks = {t for t in (*self.tasks(), *extra) if t is not current and not t.done()}
        for task in tasks:
            task.cancel()
        pending: set[asyncio.Task[object]] = set()
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=timeout)
        return len(tasks), len(pending)

    async def close(self) -> None:
        """End every turn a drain did not, before the clients it uses are closed.

        For a process that ends without a drain, as on an error or a second Ctrl+C.
        A turn that is already unwinding is left to it.
        """
        self.begin_shutdown()
        current = asyncio.current_task()
        running = {t for t in self.tasks() if t is not current and not t.cancelling()}
        for task in running:
            task.cancel()
        if running:
            await asyncio.wait(running, timeout=_CLOSE_S)

    @property
    def shutting_down(self) -> bool:
        """Whether this process has begun to end."""
        return self._shutting_down

    def is_drain_cancel(self) -> bool:
        """Whether the current task is unwinding from a cancel of the ending process."""
        task = asyncio.current_task()
        return self._shutting_down and task is not None and task.cancelling() > 0
