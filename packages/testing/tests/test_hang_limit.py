"""The shared hang guard must finish before CI's shortest per-test timeout."""

from __future__ import annotations

import re
from pathlib import Path

from daimon.testing.hang_limit import HANG_LIMIT_S


def test_hang_limit_stays_below_ci_test_timeouts() -> None:
    ci = Path(__file__).resolve().parents[3] / ".github/workflows/ci.yml"
    timeouts = [int(value) for value in re.findall(r"--timeout=(\d+)", ci.read_text())]
    assert timeouts
    assert HANG_LIMIT_S == 60.0
    assert min(timeouts) > HANG_LIMIT_S
