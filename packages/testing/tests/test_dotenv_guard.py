"""A test run never loads a `.env` from a folder above it.

The Teams library loads the first `.env` it finds walking up from the working folder when
it is imported. Each case runs pytest in a child process from a folder whose parent holds
a `.env`, so the walk would find it; the control case leaves out this package's plugin and
shows the file would otherwise be loaded. Each case takes about 8 s: a child pytest
that imports the Teams library is the only way to see the plugin act before that import.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

_PROBE = "DAIMON_DOTENV_GUARD_PROBE"

_CHECK = f'''
import os

import daimon.adapters.teams.setup_card  # imports the Teams library, which loads .env


def test_the_parent_env_file_is_not_loaded() -> None:
    assert "{_PROBE}" not in os.environ
'''


@pytest.mark.parametrize(
    ("plugin_args", "loaded"),
    [
        pytest.param((), False, id="with-the-plugin"),
        pytest.param(("-p", "no:daimon_db_preflight"), True, id="control-without-it"),
    ],
)
def test_importing_the_teams_adapter_under_pytest_loads_no_parent_env_file(
    tmp_path: Path, plugin_args: tuple[str, ...], loaded: bool
) -> None:
    (tmp_path / ".env").write_text(f"{_PROBE}=leaked\n")
    run_in = tmp_path / "child"
    run_in.mkdir()
    (run_in / "test_check.py").write_text(_CHECK)
    env = {key: value for key, value in os.environ.items() if key != "PYTHON_DOTENV_DISABLED"}

    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-p",
            "no:cacheprovider",
            *plugin_args,
            "test_check.py",
        ],
        cwd=run_in,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )

    assert (result.returncode != 0) is loaded, result.stdout[-2000:]
