"""scripts/ratchet.py run as CI and `daimon-check` run it, on temporary git repos.

Each planted change fails with its rule's one-line message; an untouched old file over its
budgets passes; a file is read in the encoding its coding line names; and an ids file that
does not parse is one finding at the head, and no base to compare with at the base.
"""

import importlib.util
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("ratchet", _ROOT / "scripts/ratchet.py")
assert _spec and _spec.loader
r = importlib.util.module_from_spec(_spec)
sys.modules["ratchet"] = r
_spec.loader.exec_module(r)


def _fn(name: str, lines: int, branches: int = 0) -> str:
    """A function of exactly `lines` lines with C901 complexity `1 + branches`."""
    body = "".join(f"    if x == {i}:\n        x = {i}\n" for i in range(branches))
    filler = "".join(f"    x = x + {i}\n" for i in range(lines - 2 - 2 * branches))
    return f"def {name}(x):\n{body}{filler}    return x\n"


_PYPROJECT = (
    '[tool.ruff]\ntarget-version = "py312"\n\n[tool.ruff.lint.mccabe]\nmax-complexity = 15\n'
)
_AREA = "packages/core/daimon/core/area"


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


def _repo(tmp_path: Path) -> tuple[Path, str]:
    """A repo holding the ratchet's scripts and an old module, and its base commit."""
    repo = tmp_path / "repo"
    (repo / "scripts").mkdir(parents=True)
    scripts = _ROOT / "scripts"
    for path in [scripts / "ratchet.py", scripts / "core_module_allow.json"]:
        shutil.copy(path, repo / "scripts" / path.name)
    for path in scripts.glob("_ratchet_*.py"):
        shutil.copy(path, repo / "scripts" / path.name)
    _git(repo, "init", "-q")
    _git(repo, "config", "user.email", "ratchet@example.invalid")
    _git(repo, "config", "user.name", "ratchet")
    old = {
        "pyproject.toml": _PYPROJECT,
        f"{_AREA}/old.py": _fn("f", 78) + "\n\n" + _fn("g", 3),
        f"{_AREA}/huge.py": _fn("h", 120, branches=20)
        + "".join(f"X{i} = {i}\n" for i in range(800)),
    }
    return repo, _commit(repo, old)


def _ratchet(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    cmd = [sys.executable, str(repo / "scripts/ratchet.py"), *args]
    return subprocess.run(cmd, cwd=repo, capture_output=True, text=True, check=False)


PLANTED = {
    "suppression": (
        {
            f"{_AREA}/old.py": _fn("f", 78)
            + "\n\n"
            + _fn("g", 3).replace("    return x\n", "    return x  # type: ignore\n")
        },
        f"suppressions, {_AREA}/old.py:81, g: 1 against 0 at its base ({_AREA}/old.py::g). Fix: fix the type error",
    ),
    "grown past 80": (
        {f"{_AREA}/old.py": _fn("f", 82) + "\n\n" + _fn("g", 3)},
        f"length, {_AREA}/old.py:1, f: 82 lines, over the limit of 80 (it was 78 at its base",
    ),
    "new 900-line file": (
        {f"{_AREA}/big.py": "".join(f"X{i} = {i}\n" for i in range(900))},
        f"file length, {_AREA}/big.py:1, a new file of 900 lines, over the limit of 800. Fix: split it",
    ),
    "string patch": (
        {
            "packages/core/tests/test_area.py": 'from unittest import mock\n\n\ndef test_x():\n    with mock.patch("daimon.core.area.old.f"):\n        pass\n'
        },
        "string patch, packages/core/tests/test_area.py:5, a new file has 1, and may have none. Fix: pass a fake",
    ),
    "anthropic import": (
        {f"{_AREA}/client.py": "import anthropic\n\nCLIENT = anthropic.AsyncAnthropic\n"},
        f"anthropic import, {_AREA}/client.py:1, a new file has 1, and may have none. Fix: reach the model",
    ),
}


@pytest.mark.parametrize("case", sorted(PLANTED))
def test_a_planted_change_fails_with_the_rule_s_message(tmp_path: Path, case: str) -> None:
    repo, base = _repo(tmp_path)
    files, message = PLANTED[case]
    _commit(repo, files)
    run = _ratchet(repo, "--base", base)
    assert run.returncode == 1, run.stdout + run.stderr
    assert [line for line in run.stdout.splitlines()[1:] if message in line], run.stdout


def test_an_unchanged_old_file_over_budget_passes_and_sdk_ports_may_import_anthropic(
    tmp_path: Path,
) -> None:
    repo, base = _repo(tmp_path)
    assert _ratchet(repo).stdout.strip() == "ratchet: no --base given, so nothing was checked"
    ports = "packages/core/daimon/core/turn/sdk_ports.py"
    _commit(
        repo,
        {f"{_AREA}/new.py": _fn("k", 10), ports: "import anthropic\n\nC = anthropic.Anthropic\n"},
    )
    run = _ratchet(repo, "--base", base)
    assert run.returncode == 0, run.stdout
    assert run.stdout.endswith(
        "0 base files, 2 head files; 0 definitions kept or moved, 1 new; 0 findings\n"
    )
    assert _ratchet(repo, "--base", base, "--quiet").stdout == ""


def test_a_file_is_read_in_the_encoding_its_coding_line_names(tmp_path: Path) -> None:
    repo, _ = _repo(tmp_path)
    latin = (
        "# -*- coding: latin-1 -*-\nNAME = 'caf\u00e9'\n\n\ndef f(x: int) -> int:\n    return x\n"
    )
    path = repo / _AREA / "latin.py"
    path.write_bytes(latin.encode("latin-1"))
    base = _commit(repo, {})
    path.write_bytes(latin.replace("return x\n", "return x  # type: ignore\n").encode("latin-1"))
    _commit(repo, {})
    env = {**os.environ, "PYTHONUTF8": "1"}  # the process default is not the file's encoding
    cmd = [sys.executable, str(repo / "scripts/ratchet.py"), "--base", base, "--quiet"]
    run = subprocess.run(cmd, cwd=repo, capture_output=True, text=True, check=False, env=env)
    assert [line.split(". Fix:")[0] for line in run.stdout.splitlines()] == [
        f"suppressions, {_AREA}/latin.py:5, f: 1 against 0 at its base ({_AREA}/latin.py::f)"
    ], run.stderr


IDS_FILE = "packages/core/daimon/core/ids.py"
IDS = 'from typing import NewType\n\nTenantId = NewType("TenantId", str)\n'


def test_an_ids_file_that_does_not_parse_is_one_finding_and_no_base_to_compare_with(
    tmp_path: Path,
) -> None:
    repo, _ = _repo(tmp_path)
    base = _commit(repo, {IDS_FILE: IDS})
    broken = _commit(repo, {IDS_FILE: IDS + "BadId = NewType(\n"})
    run = _ratchet(repo, "--base", base, "--quiet")
    assert [line.split(". Fix:")[0] for line in run.stdout.splitlines()] == [
        f"syntax, {IDS_FILE}:4, the file does not parse: '(' was never closed"
    ], run.stderr
    _commit(repo, {IDS_FILE: IDS + 'OrgId = NewType("OrgId", str)\n'})
    run = _ratchet(repo, "--base", broken, "--quiet")
    assert (run.returncode, run.stdout) == (0, ""), run.stderr
    assert "the ids file at the base does not parse, so no id was compared" in run.stderr
