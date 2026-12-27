"""The shared hang guard must finish before CI's shortest per-test timeout."""

from __future__ import annotations

import asyncio
import re
from pathlib import Path

import pytest
from daimon.testing.hang_limit import HANG_LIMIT_S, hang_limit
from daimon.testing.stopped_clock import stopped_clock


def test_hang_limit_stays_below_ci_test_timeouts() -> None:
    ci = Path(__file__).resolve().parents[3] / ".github/workflows/ci.yml"
    timeouts = [int(value) for value in re.findall(r"--timeout=(\d+)", ci.read_text())]
    assert timeouts
    assert HANG_LIMIT_S == 60.0
    assert min(timeouts) > HANG_LIMIT_S


async def test_expired_hang_limit_names_the_wait() -> None:
    async def blocked() -> None:
        async with hang_limit("a stopped event"):
            await asyncio.Event().wait()

    with stopped_clock() as clock:
        task = asyncio.create_task(blocked())
        await clock.advance(HANG_LIMIT_S - 1)
        assert not task.done()
        await clock.advance(1)
        with pytest.raises(
            AssertionError, match="Timed out after 60 seconds waiting for a stopped event"
        ) as raised:
            await clock.finish(task)
        assert isinstance(raised.value.__cause__, TimeoutError)


async def test_inner_timeout_error_passes_through_hang_limit() -> None:
    async def blocked() -> None:
        async with hang_limit("an outer wait"):
            async with asyncio.timeout(1):
                await asyncio.Event().wait()

    with stopped_clock() as clock:
        task = asyncio.create_task(blocked())
        await clock.advance(1)
        with pytest.raises(TimeoutError):
            await clock.finish(task)
