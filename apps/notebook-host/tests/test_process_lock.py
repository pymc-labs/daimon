"""One host process per data directory (``notebook_host.process_lock``).

A take-back is safe only with one host over the files (``formal/notebook_undo``):
the slug lock and the stores' whole-file writes are per process.

Measured: 1 test, 0.3 s; most of it is starting the second Python process.
"""

from __future__ import annotations

import runpy
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

set_unjailed_test_env: Callable[[pytest.MonkeyPatch], None] = runpy.run_path(
    str(Path(__file__).parent / "conftest.py")
)["set_unjailed_test_env"]

_SECOND = """
import sys
from pathlib import Path
from notebook_host.process_lock import HostAlreadyRunningError, hold_data_dir
try:
    hold_data_dir(Path(sys.argv[1]))
except HostAlreadyRunningError as err:
    print(err)
    sys.exit(3)
"""


def test_a_second_host_over_the_same_data_folder_refuses_to_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import notebook_host.main as main_mod
    from notebook_host.config import load_settings

    monkeypatch.setenv("DAIMON_NOTEBOOK__DATA_DIR", str(tmp_path))
    monkeypatch.setenv("DAIMON_NOTEBOOK__ADMIN_SECRET", "test-secret")
    set_unjailed_test_env(monkeypatch)
    settings = load_settings(_env_file=None)
    with TestClient(main_mod.create_app(settings)):
        second = subprocess.run(
            [sys.executable, "-c", _SECOND, str(tmp_path)],
            capture_output=True, text=True, timeout=30, check=False,
        )  # fmt: skip
        assert second.returncode == 3, second.stderr
        assert "another notebook host is already using" in second.stdout
    # Stopped: the folder is free again.
    again = subprocess.run(
        [sys.executable, "-c", _SECOND, str(tmp_path)],
        capture_output=True, text=True, timeout=30, check=False,
    )  # fmt: skip
    assert again.returncode == 0, again.stdout + again.stderr
