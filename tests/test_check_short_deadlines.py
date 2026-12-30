"""The deadline inventory finds patches and rejects baseline drift."""

import json
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

SCRIPT = Path(__file__).resolve().parents[1] / "scripts/check_short_deadlines.py"
SOURCE = "packages/core/daimon/core/clock.py"
TEST = "packages/core/tests/test_clock.py"


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    source = tmp_path / SOURCE
    source.parent.mkdir(parents=True)
    source.write_text("BASE = 10.0\nTIMEOUT = BASE + 1.0\n")
    reexport = tmp_path / "packages/core/daimon/core/__init__.py"
    reexport.write_text("from daimon.core.clock import TIMEOUT\n")
    return tmp_path


def run(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), "--root", str(repo), *args],
        text=True,
        capture_output=True,
    )


@pytest.mark.parametrize(
    "body",
    [
        'monkeypatch.setattr(clock, "TIMEOUT", 0.1)',
        'monkeypatch.setattr("daimon.core.clock.TIMEOUT", 0.1)',
        'setattr(clock, "TIMEOUT", 0.1)',
        'with patch("daimon.core.clock.TIMEOUT", 0.1):\n        await work()',
        'with patch.object(clock, "TIMEOUT", 0.1):\n        await work()',
        'with mock.patch("daimon.core.clock.TIMEOUT", 0.1):\n        await work()',
        'monkeypatch.setattr(core, "TIMEOUT", 0.1)',
    ],
)
def test_finds_patch_forms_and_computed_default(repo: Path, body: str) -> None:
    path = repo / TEST
    path.parent.mkdir(parents=True)
    path.write_text(
        "import unittest.mock as mock\nfrom unittest.mock import patch\n"
        "from daimon.core import clock\nfrom daimon import core\n"
        "async def test_work(monkeypatch):\n    " + body + "\n    assert done()\n"
    )
    # The re-export is through daimon.core, as production code can import it.
    (repo / "packages/core/daimon/core/__init__.py").write_text(
        "from daimon.core.clock import TIMEOUT\n"
    )
    result = run(repo, "--write-baseline")
    assert result.returncode == 0, result.stderr
    row = json.loads((repo / "scripts/short_deadlines.jsonl").read_text().splitlines()[0])
    assert row["constant"] == "daimon.core.clock.TIMEOUT"
    assert row["test_value"] == 0.1
    assert row["production_value"] == 11.0
    assert row["scoped"] == body.startswith("with ")


def test_new_unscoped_patch_and_stale_baseline_fail(repo: Path) -> None:
    path = repo / TEST
    path.parent.mkdir(parents=True)
    path.write_text("from daimon.core import clock\ndef test_work(monkeypatch):\n    pass\n")
    assert run(repo, "--write-baseline").returncode == 0
    path.write_text(
        "from daimon.core import clock\ndef test_work(monkeypatch):\n"
        '    monkeypatch.setattr(clock, "TIMEOUT", 0.1)\n    assert True\n'
    )
    added = run(repo)
    assert added.returncode == 1
    assert "new unscoped" in added.stdout
    assert run(repo, "--write-baseline").returncode == 0
    path.write_text("from daimon.core import clock\ndef test_work(monkeypatch):\n    pass\n")
    stale = run(repo)
    assert stale.returncode == 1
    assert "stale baseline" in stale.stdout


def test_context_patch_is_scoped_but_fixture_patch_is_not(repo: Path) -> None:
    path = repo / TEST
    path.parent.mkdir(parents=True)
    path.write_text(
        "from daimon.core import clock\n"
        "import pytest\n"
        "@pytest.fixture\n"
        "def short_clock(monkeypatch):\n"
        '    monkeypatch.setattr(clock, "TIMEOUT", 0.2)\n'
        "def test_work(monkeypatch):\n"
        "    with monkeypatch.context() as patch:\n"
        '        patch.setattr(clock, "TIMEOUT", 0.1)\n'
        "        assert True\n"
        "    assert True\n"
    )
    assert run(repo, "--write-baseline").returncode == 0
    rows = [
        json.loads(line)
        for line in (repo / "scripts/short_deadlines.jsonl").read_text().splitlines()
    ]
    assert [(row["test_value"], row["scoped"]) for row in rows] == [(0.2, False), (0.1, True)]


def test_patch_decorator_is_unscoped(repo: Path) -> None:
    path = repo / TEST
    path.parent.mkdir(parents=True)
    path.write_text(
        "from unittest.mock import patch\n"
        '@patch("daimon.core.clock.TIMEOUT", 0.1)\n'
        "def test_work():\n    assert True\n"
    )
    assert run(repo, "--write-baseline").returncode == 0
    row = json.loads((repo / "scripts/short_deadlines.jsonl").read_text().splitlines()[0])
    assert row["test"] == f"{TEST}::test_work"
    assert row["scoped"] is False


def test_new_scoped_patch_passes(repo: Path) -> None:
    path = repo / TEST
    path.parent.mkdir(parents=True)
    path.write_text("from daimon.core import clock\ndef test_work():\n    pass\n")
    assert run(repo, "--write-baseline").returncode == 0
    path.write_text(
        "from daimon.core import clock\nfrom unittest.mock import patch\n"
        "def test_work():\n"
        '    with patch("daimon.core.clock.TIMEOUT", 0.1):\n'
        "        assert True\n"
        "    assert True\n"
    )
    result = run(repo)
    assert result.returncode == 0, result.stdout


def test_unknown_values_are_inventoried(repo: Path) -> None:
    source = repo / SOURCE
    source.write_text("TIMEOUT = settings.timeout\n")
    path = repo / TEST
    path.parent.mkdir(parents=True)
    path.write_text(
        "from daimon.core import clock\nfrom unittest.mock import patch\n"
        "def test_work(monkeypatch):\n"
        '    monkeypatch.setattr(clock, "TIMEOUT", value_from_fixture())\n'
        '    with patch("daimon.core.clock.TIMEOUT"):\n        assert True\n'
    )
    assert run(repo, "--write-baseline").returncode == 0
    rows = [
        json.loads(line)
        for line in (repo / "scripts/short_deadlines.jsonl").read_text().splitlines()
    ]
    assert [row["test_value"] for row in rows] == ["value_from_fixture()", "<mock>"]
    assert all(row["production_value"] == "settings.timeout" for row in rows)


def test_lint_job_and_pre_push_run_the_ratchet() -> None:
    root = SCRIPT.parents[1]
    workflow = yaml.safe_load((root / ".github/workflows/ci.yml").read_text())
    steps = workflow["jobs"]["lint"]["steps"]
    assert any(step.get("run") == "python3 scripts/check_short_deadlines.py" for step in steps)
    hooks = yaml.safe_load((root / ".pre-commit-config.yaml").read_text())
    local = next(repo for repo in hooks["repos"] if repo["repo"] == "local")
    hook = next(hook for hook in local["hooks"] if hook["id"] == "short-deadlines")
    assert hook["entry"] == "python3 scripts/check_short_deadlines.py"
    assert hook["stages"] == ["pre-push"]
    assert hook["pass_filenames"] is False
