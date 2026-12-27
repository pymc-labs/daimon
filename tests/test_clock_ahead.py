"""The scheduled clock shift and its suite selection."""

import fnmatch
import os
import subprocess
import sys
import tomllib
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic
from xml.etree import ElementTree

import pytest
import yaml

from scripts.ci.clock_ahead import compare, legs

_ROOT = Path(__file__).resolve().parents[1]


def test_clock_ahead_plugin_moves_a_ticking_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("time_machine")
    from scripts.ci import clock_ahead

    before = datetime.now(UTC)
    monkeypatch.setenv("CLOCK_AHEAD_DAYS", "30")
    clock_ahead.pytest_load_initial_conftests(None, None, [])
    try:
        first = datetime.now(UTC)
        assert before + timedelta(days=30) <= first < before + timedelta(days=30, seconds=2)
        deadline = monotonic() + 0.01
        later = datetime.now(UTC)
        while later <= first and monotonic() < deadline:
            later = datetime.now(UTC)
        assert later > first
    finally:
        clock_ahead.stop_clock()


def test_clock_ahead_plugin_rejects_zero_days(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("time_machine")
    from scripts.ci import clock_ahead

    monkeypatch.setenv("CLOCK_AHEAD_DAYS", "0")
    with pytest.raises(ValueError, match="must be positive"):
        clock_ahead.pytest_load_initial_conftests(None, None, [])


def test_clock_ahead_defaults_when_no_dispatch_input(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("time_machine")
    from scripts.ci import clock_ahead

    before = datetime.now(UTC)
    monkeypatch.setenv("CLOCK_AHEAD_DAYS", "")
    clock_ahead.pytest_load_initial_conftests(None, None, [])
    try:
        assert before + timedelta(days=30) <= datetime.now(UTC)
    finally:
        clock_ahead.stop_clock()


def test_every_testpath_has_a_clock_leg() -> None:
    """The matrix must follow new test folders and files in pytest's default selection."""
    config = tomllib.loads((_ROOT / "pyproject.toml").read_text())
    paths = config["tool"]["pytest"]["ini_options"]["testpaths"]
    targets = {target for leg in legs() for target in str(leg["paths"]).split()}
    assert targets
    for path in paths:
        files = set((_ROOT / path).rglob("test_*.py")) | set((_ROOT / path).rglob("*_test.py"))
        assert files, f"no tests found under {path}"
        uncovered = [
            file.relative_to(_ROOT).as_posix()
            for file in files
            if not any(
                fnmatch.fnmatch(file.relative_to(_ROOT).as_posix(), target)
                or file.relative_to(_ROOT).as_posix().startswith(target.rstrip("/") + "/")
                for target in targets
            )
        ]
        assert not uncovered, f"no clock leg covers {path}: {sorted(uncovered)}"


def test_every_suite_has_all_of_its_shards() -> None:
    groups: dict[str, set[int]] = {}
    counts: dict[str, set[int]] = {}
    for leg in legs():
        suite = str(leg["suite"])
        groups.setdefault(suite, set()).add(int(leg["shard"]))
        counts.setdefault(suite, set()).add(int(leg["shards"]))
    for suite, sizes in counts.items():
        assert len(sizes) == 1, suite
        assert groups[suite] == set(range(next(iter(sizes)))), suite


def test_clock_workflow_is_read_only_and_checks_out_full_history() -> None:
    workflow = yaml.safe_load((_ROOT / ".github/workflows/clock-ahead.yml").read_text())
    assert workflow["permissions"] == {"contents": "read"}
    for job in workflow["jobs"].values():
        for step in job["steps"]:
            if str(step.get("uses", "")).startswith("actions/checkout@"):
                assert step["with"]["fetch-depth"] == 0


def test_comparison_uses_real_pytest_junit_reports(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "test_cases.py").write_text(
        "import os\n"
        "def test_old():\n    assert False\n"
        "def test_future():\n    assert os.environ['REPORT_MODE'] != 'ahead'\n"
    )
    (tmp_path / "test_broken.py").write_text('raise RuntimeError("collection error")\n')
    reports = []
    for mode in ("real", "ahead"):
        report = tmp_path / f"{mode}.xml"
        env = {**os.environ, "REPORT_MODE": mode, "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1"}
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "pytest",
                "-c",
                "/dev/null",
                "--rootdir",
                str(tmp_path),
                str(tmp_path),
                "--continue-on-collection-errors",
                f"--junitxml={report}",
                "-q",
            ],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 1, result.stdout + result.stderr
        cases = list(ElementTree.parse(report).getroot().iter("testcase"))
        assert all("file" not in case.attrib for case in cases)
        assert any(case.get("classname") == "" and case.find("error") is not None for case in cases)
        reports.append(report)
    summary = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    assert compare(reports[0], reports[1], "sample") == 1
    assert "test_cases::test_future" in summary.read_text()
    assert compare(reports[1], reports[1], "sample") == 0
