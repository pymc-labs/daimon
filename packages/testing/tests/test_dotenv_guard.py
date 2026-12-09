"""A test run never loads a `.env` from a folder above it.

The Teams library calls `load_dotenv(find_dotenv(usecwd=True))` when it is imported, which
loads the first `.env` found walking up from the working folder. The test runs pytest in a
child process from a folder whose parent holds a `.env`, watches the library make that call
with the parent's file, and checks the file's variable never reaches the environment. It
takes about 8 s: only a child pytest that imports the Teams library shows this package's
plugin acting before that import.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

_PROBE = "DAIMON_DOTENV_GUARD_PROBE"

_CHECK = f'''
import os
from pathlib import Path

import dotenv

_calls: list[str] = []
_load = dotenv.load_dotenv


def _watched(path: str = "", *args: object, **kwargs: object) -> bool:
    _calls.append(str(path))
    return _load(path, *args, **kwargs)


dotenv.load_dotenv = _watched

import daimon.adapters.teams.setup_card  # noqa: E402  imports the Teams library


def test_the_library_asks_for_the_parent_env_file_and_gets_nothing() -> None:
    assert _calls == [str(Path.cwd().parent / ".env")]
    assert os.environ.get("{_PROBE}") is None  # never let a failure print the environment
'''


def test_importing_the_teams_adapter_under_pytest_loads_no_parent_env_file(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text(f"{_PROBE}=leaked\n")
    run_in = tmp_path / "child"
    run_in.mkdir()
    (run_in / "test_check.py").write_text(_CHECK)
    env = {key: value for key, value in os.environ.items() if key != "PYTHON_DOTENV_DISABLED"}

    result = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "test_check.py"],
        cwd=run_in,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )

    assert result.returncode == 0, result.stdout[-2000:]
