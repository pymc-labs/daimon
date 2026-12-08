"""scripts/type_ratchet.py: test type errors against the base, with no baseline file.

The checker runs on the base and on the head, each exported from git, with the head's
settings; a test file with more errors on the head fails, and so does a new test file with
any. Each tree's tests are checked against that tree's own packages.
"""

import importlib.util
import json
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("type_ratchet", _ROOT / "scripts/type_ratchet.py")
assert _spec and _spec.loader
t = importlib.util.module_from_spec(_spec)
sys.modules["type_ratchet"] = t
_spec.loader.exec_module(t)


def test_a_file_fails_only_when_the_head_has_more_errors_and_a_new_file_fails_on_any() -> None:
    base = {"tests/test_a.py": [1, 2, 3], "tests/test_b.py": [4, 5]}
    head = {
        "tests/test_a.py": [1, 2, 3],
        "tests/test_b.py": [4],
        "tests/test_c.py": [7],
        "tests/test_d.py": [],
    }
    new_files = {"tests/test_c.py", "tests/test_d.py"}
    assert t.findings(base, head, new_files) == [
        "test type errors, tests/test_c.py:7, a new test file has 1 error and may have none. "
        f"Fix: {t.FIX}"
    ]
    head = {**head, "tests/test_a.py": [1, 2, 3, 9]}
    assert t.findings(base, head, set())[0] == (
        f"test type errors, tests/test_a.py:1, 4 errors against 3 at the base. Fix: {t.FIX}"
    )
    assert not list(_ROOT.glob("*baseline*"))  # nothing committed for branches to conflict on


def test_the_tests_settings_copy_the_testpaths_and_the_checker_settings() -> None:
    settings = json.loads((_ROOT / t.CONFIG).read_text())
    project = tomllib.loads((_ROOT / "pyproject.toml").read_text())["tool"]
    checker = project[t.TYPE_CHECKER]
    assert settings["include"] == project["pytest"]["ini_options"]["testpaths"]
    assert settings["typeCheckingMode"] == "standard"
    for key in ("exclude", "pythonVersion", "stubPath", "reportMissingImports"):
        assert settings[key] == checker[key], key


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def _commit(repo: Path, files: dict[str, str]) -> str:
    for name, text in files.items():
        path = repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", "change")
    return _git(repo, "rev-parse", "HEAD")


def test_two_checker_runs_on_a_real_repo(tmp_path: Path) -> None:
    """Runs the checker twice on a small workspace (about 3 s: two node start-ups)."""
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    _git(repo, "config", "user.email", "ratchet@example.invalid")
    _git(repo, "config", "user.name", "ratchet")
    lib = "libs/clock/src/clockwork/__init__.py"
    base = _commit(
        repo,
        {
            "pyproject.toml": '[tool.uv.workspace]\nmembers = ["libs/*"]\n',
            t.CONFIG: '{"typeCheckingMode": "standard", "include": ["tests"]}\n',
            lib: "def ticks() -> int:\n    return 1\n",
            "tests/test_old.py": "x: int = 'a'\n",
            "tests/test_clock.py": "from clockwork import ticks\n\nn: int = ticks()\n",
        },
    )
    _commit(
        repo,
        {
            lib: "def ticks() -> str:\n    return '1'\n",  # the package changes under a test
            "tests/test_old.py": "x: int = 'a'\ny: int = 'b'\n",
            "tests/test_new.py": "z: str = 1\n",
        },
    )
    got = t.run(repo, base, "HEAD")
    assert [line.split(". Fix:")[0] for line in got] == [
        "test type errors, tests/test_clock.py:3, 1 error against 0 at the base",
        "test type errors, tests/test_new.py:1, a new test file has 1 error and may have none",
        "test type errors, tests/test_old.py:1, 2 errors against 1 at the base",
    ]
    only = t.run(repo, base, "HEAD", only=["tests/test_new.py", "docs/test_elsewhere.py"])
    assert [line.split(",")[1] for line in only] == [" tests/test_new.py:1"]
    # CI checks the changed test files only: here not test_clock.py, which the package broke
    assert t.changed_tests(repo, base, "HEAD") == ["tests/test_new.py", "tests/test_old.py"]


def test_with_no_changed_test_file_the_changed_run_checks_nothing_and_says_so(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert t.main(["--base", "HEAD", "--changed"]) == 0
    assert capsys.readouterr().out == "type ratchet: no test file changed, so nothing was checked\n"
