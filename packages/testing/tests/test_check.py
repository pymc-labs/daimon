"""daimon-check: the fast check of only what a change touches.

It prints nothing and exits 0 on a clean change, and one line per finding (the rule, the
file and line, and the fix) with exit 1. Which checks run, and on what, comes from the
changed files.
"""

import shutil
import subprocess
import sys
from pathlib import Path

from daimon.testing.check import (
    GENERATORS,
    NOTICE,
    TYPE_CHECKER,
    hook_files,
    related_tests,
    source_folders,
)

_ROOT = Path(__file__).resolve().parents[3]
_MODULE = "packages/core/daimon/core/area/x.py"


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


def _check(repo: Path, base: str) -> subprocess.CompletedProcess[str]:
    script = Path(sys.executable).parent / "daimon-check"
    return subprocess.run(
        [str(script), "--base", base], cwd=repo, capture_output=True, text=True, check=False
    )


def _repo(tmp_path: Path, files: dict[str, str], *, ratchet: bool = False) -> tuple[Path, str]:
    """A git repo holding `files` (and the ratchet's scripts), and its first commit."""
    repo = tmp_path / "repo"
    (repo / "scripts").mkdir(parents=True)
    if ratchet:
        for script in [_ROOT / "scripts/ratchet.py", *(_ROOT / "scripts").glob("_ratchet_*.py")]:
            shutil.copy(script, repo / "scripts" / script.name)
    _git(repo, "init", "-q")
    _git(repo, "config", "user.email", "check@example.invalid")
    _git(repo, "config", "user.name", "check")
    return repo, _commit(repo, files)


def test_daimon_check_prints_nothing_on_a_clean_change_and_one_line_per_finding(
    tmp_path: Path,
) -> None:
    repo, base = _repo(tmp_path, {_MODULE: "def f(x: int) -> int:\n    return x\n"}, ratchet=True)
    _commit(repo, {_MODULE: "def f(x: int) -> int:\n    return x + 1\n"})
    clean = _check(repo, base)
    assert (clean.returncode, clean.stdout, clean.stderr) == (0, "", "")
    _commit(repo, {_MODULE: "def f(x: int) -> int:\n    return x + 1  # type: ignore\n"})
    planted = _check(repo, base)
    assert planted.returncode == 1
    assert planted.stdout.splitlines() == [
        f"suppressions, {_MODULE}:1, f: 1 against 0 at its base ({_MODULE}::f). "
        "Fix: fix the type error, or add a stub in typings/ or a typed wrapper"
    ]


def test_uncommitted_changes_to_tracked_files_print_one_notice_line(tmp_path: Path) -> None:
    repo, base = _repo(tmp_path, {_MODULE: "X = 1\n"})
    _commit(repo, {_MODULE: "X = 2\n"})
    (repo / _MODULE).write_text("X = 3\n")
    run = _check(repo, base)
    assert (run.returncode, run.stdout, run.stderr.splitlines()) == (0, "", [NOTICE])
    _git(repo, "checkout", "--", _MODULE)
    (repo / "scratch.py").write_text("Y = 1\n")  # an untracked file is not a change
    assert _check(repo, base).stderr == ""


_CHECKER = f'[tool.{TYPE_CHECKER}]\ninclude = ["pkg"]\n'


def test_a_branch_that_only_deletes_a_module_still_checks_its_package(tmp_path: Path) -> None:
    repo, base = _repo(
        tmp_path,
        {
            "pyproject.toml": _CHECKER,
            "pkg/__init__.py": "",
            "pkg/a.py": "def x() -> int:\n    return 1\n",
            "pkg/b.py": "from pkg.a import x\n\nY = x()\n",
        },
    )
    (repo / "pkg/a.py").unlink()
    _commit(repo, {})
    run = _check(repo, base)
    assert run.returncode == 1, run.stdout + run.stderr
    assert [line.split(". Fix:")[0] for line in run.stdout.splitlines()] == [
        'type error, pkg/b.py:1, Import "pkg.a" could not be resolved (reportMissingImports)'
    ]


def test_a_tool_that_does_not_run_is_a_finding(tmp_path: Path) -> None:
    repo, base = _repo(
        tmp_path,
        {
            "pyproject.toml": _CHECKER + '\n[tool.ruff]\nline-length = "wide"\n',
            "pyrightconfig.json": '{"include": ["pkg"],,}\n',
            "pkg/a.py": "X = 1\n",
        },
    )
    _commit(repo, {"pkg/a.py": "X = 2\n"})
    run = _check(repo, base)
    assert run.returncode == 1, run.stdout + run.stderr
    lines = [line.split(". Fix:")[0] for line in run.stdout.splitlines()]
    assert lines[:2] == [
        "ruff, pkg/a.py:1, ruff did not run: ruff failed",
        "ruff format, pkg/a.py:1, ruff format did not run: ruff failed",
    ]
    assert lines[2].startswith(f"{TYPE_CHECKER}, pkg:1, {TYPE_CHECKER} did not run: Config file")
    assert len(lines) == 3


def test_the_tests_for_a_change_are_its_test_files_and_those_named_after_its_modules() -> None:
    changed = [
        "packages/testing/daimon/testing/host_clock.py",
        "scripts/ratchet.py",
        "packages/testing/tests/test_check.py",
        "packages/core/tests/conftest.py",
        "packages/core/daimon/core/__init__.py",
    ]
    assert related_tests(_ROOT, changed) == [
        "packages/testing/tests/test_host_clock.py",
        "tests/test_ratchet.py",
        "packages/testing/tests/test_check.py",
    ]


def test_the_type_checker_runs_on_each_changed_package_s_source_folder() -> None:
    changed = [
        "packages/core/daimon/core/release.py",
        "packages/core/daimon/core/turn/run.py",
        "packages/core/tests/test_x.py",
        "scripts/ratchet.py",
        "qa/live/tests/test_y.py",
    ]
    assert source_folders(_ROOT, changed) == ["packages/core/daimon"]


def test_a_generator_check_runs_on_its_pre_commit_inputs() -> None:
    inputs = hook_files(_ROOT, "env-example-check")
    assert inputs.search("packages/core/daimon/core/config.py")
    assert not inputs.search("packages/core/daimon/core/release.py")
    assert not hook_files(_ROOT, "no-such-hook").search("packages/core/daimon/core/config.py")
    guides = next(g for g in GENERATORS if g.script.endswith("generate_architecture.py"))
    inputs = guides.triggers(_ROOT)
    for path in (
        "architecture.toml",
        "packages/core/daimon/core/turn/CLAUDE.md",
        "packages/core/daimon/core/new_area/__init__.py",
        "packages/core/daimon/core/turn/admission.py",  # a file `start_at` may name
        "apps/harness/src/daimon_harness/service.py",
    ):
        assert inputs.search(path), path
    assert not inputs.search("docs/architecture.md")
    assert not inputs.search("CLAUDE.md"), "the root CLAUDE.md is not an area guide"
