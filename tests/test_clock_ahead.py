"""The scheduled clock shift starts before test modules load and keeps ticking."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest


def test_clock_ahead_plugin_moves_a_ticking_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("time_machine")
    from scripts.ci import clock_ahead

    before = datetime.now(UTC)
    monkeypatch.setenv("CLOCK_AHEAD_DAYS", "30")
    clock_ahead.pytest_load_initial_conftests(None, None, [])
    try:
        first = datetime.now(UTC)
        assert before + timedelta(days=30) <= first < before + timedelta(days=30, seconds=2)
        assert datetime.now(UTC) > first
    finally:
        clock_ahead.stop_clock()


def test_comparison_reports_only_new_failures(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.ci.clock_ahead import compare

    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    real = tmp_path / "real.xml"
    ahead = tmp_path / "ahead.xml"
    real.write_text(
        '<testsuite><testcase file="tests/a.py" name="old"><error /></testcase>'
        '<testcase file="tests/b.py" name="new" /></testsuite>'
    )
    ahead.write_text(
        '<testsuite><testcase file="tests/a.py" name="old"><failure /></testcase>'
        '<testcase file="tests/b.py" name="new"><failure /></testcase></testsuite>'
    )
    assert compare(real, ahead) == 1
    real.write_text(ahead.read_text())
    assert compare(real, ahead) == 0
