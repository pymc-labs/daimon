from __future__ import annotations

import pytest
from daimon.testing.stopped_clock import StoppedClock


@pytest.mark.parametrize("started", [124.080163372, 60.942645163, 59.80427989])
async def test_two_steps_reach_the_deadline_that_is_their_sum(started: float) -> None:
    """In plain floating point, each of these starts plus 4.9 plus 0.1 is less than it plus 5."""
    assert started + 4.9 + 0.1 < started + 5
    clock = StoppedClock(started)
    deadline = clock.now() + 5
    await clock.advance(4.9)
    assert clock.now() < deadline
    await clock.advance(0.1)
    assert clock.now() >= deadline
