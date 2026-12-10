"""One deadline per run, through every request, wait and statement.

A run works until its deadline and continues later from where it stopped. Before each unit it
checks the deadline: a unit past it is never started. A wait longer than what is left stops
the run to continue at the wait's end. Each transaction is bounded to what is left
(`statement_ms`); a statement that hits it ends the run, to continue now. A write whose cancel
costs more than its wait gets the first unit's floor however late it runs: giving the lease
back, which a cancel would leave held for `LEASE`, and Discord's limits.

The first unit of a run may finish past the deadline, or a day longer than a run would never be
written: it runs under its lease, renewed at every page. Its waits are bounded twice, one wait
by `max_wait` and all of them together by `max_waits`, past which the run continues at the
wait's end. Times the run hands back (`ContinueAt.at`) are on `wall`, the schedule's clock.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Final, Literal

from daimon.core.errors import DaimonError

#: Seconds a run works before it stops at the next unit.
RUN_BUDGET: Final = 600.0
#: The longest one wait of a run's first unit.
MAX_WAIT_IN_FIRST_UNIT: Final = 30.0
#: The longest all the waits of a run's first unit together.
MAX_WAITS_IN_FIRST_UNIT: Final = 60.0
#: The least a first unit's statement is given, however little of the run is left.
STATEMENT_FLOOR: Final = 5.0
#: The least any statement is given.
_STATEMENT_MIN_MS: Final = 100
#: The longest and shortest a request waits for its answer.
_HTTP_MAX: Final = 30.0
_HTTP_MIN: Final = 0.5

type ContinueWhy = Literal[
    "deadline", "budget", "429", "request_timeout", "statement", "held", "unavailable"
]
"""Why a run stopped to continue later."""


class ContinueAt(DaimonError):
    """Stop here and run again from `at`: the deadline, or a wait longer than what is left."""

    code: Literal["continue_at"] = "continue_at"

    def __init__(self, at: datetime, why: ContinueWhy) -> None:
        super().__init__(f"continue at {at.isoformat()} ({why})")
        self.at: datetime = at
        self.why: ContinueWhy = why


@dataclass
class Deadline:
    """A run's deadline: `seconds` from its making, by `clock`."""

    seconds: float
    wall: Callable[[], datetime]
    clock: Callable[[], float] = time.monotonic
    first_unit: bool = True
    statement_floor: float = STATEMENT_FLOOR
    max_wait: float = MAX_WAIT_IN_FIRST_UNIT
    max_waits: float = MAX_WAITS_IN_FIRST_UNIT
    waited: float = 0.0
    """The first unit's waits so far."""
    end: float = field(init=False)

    def __post_init__(self) -> None:
        self.end = self.clock() + self.seconds

    def left(self) -> float:
        return self.end - self.clock()

    def end_now(self) -> None:
        """Stop at the next boundary, as a deadline passed after the first unit does; a new
        request waits for its answer no longer than `_HTTP_MIN`."""
        self.first_unit = False
        self.end = self.clock()

    def unit_done(self) -> None:
        """A unit committed: the run is past its first unit."""
        self.first_unit = False

    def http_timeout(self) -> float:
        """How long a request waits for its answer: what is left, within bounds."""
        if self.first_unit:
            return _HTTP_MAX
        return max(_HTTP_MIN, min(_HTTP_MAX, self.left()))

    def at_boundary(self) -> None:
        """Between units: past the deadline after the first unit, continue now."""
        if not self.first_unit and self.left() <= 0:
            raise ContinueAt(self.wall(), "deadline")

    def allow_wait(self, seconds: float, why: ContinueWhy) -> None:
        """Before waiting `seconds`: a wait the run may not make continues at its end."""
        if self.first_unit:
            if seconds > self.max_wait or self.waited + seconds > self.max_waits:
                raise ContinueAt(self.wall() + timedelta(seconds=seconds), why)
            self.waited += seconds
        elif seconds > self.left():
            raise ContinueAt(self.wall() + timedelta(seconds=seconds), why)

    def statement_ms(self, *, floored: bool = False) -> int:
        """The statement timeout of the next transaction: what is left, at least the floor
        in the first unit, and at any point of the run when `floored`."""
        floor = self.first_unit or floored
        left = max(self.left(), self.statement_floor) if floor else self.left()
        return max(_STATEMENT_MIN_MS, int(left * 1000))
