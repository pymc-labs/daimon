"""Tests never read the `.env` of the checkout they run in."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

_ENV = "DAIMON_MCP__JWT_SECRET=from-the-dotenv\nDAIMON_MCP__PUBLIC_URL=http://dotenv.invalid\n"
_INNER = """
from pathlib import Path

from daimon.core.config import AnthropicEnvSettings


class Probe(AnthropicEnvSettings):
    mcp: dict[str, str] = {}


def test_checkout_file_is_skipped():
    assert Path(".env").is_file()
    assert Probe().mcp == {}


def test_a_file_the_test_wrote_is_read(tmp_path, monkeypatch):
    (tmp_path / ".env").write_text("DAIMON_MCP__JWT_SECRET=mine\\n")
    monkeypatch.chdir(tmp_path)
    assert Probe().mcp == {"jwt_secret": "mine"}
"""


def test_the_checkouts_env_file_is_ignored_and_a_tests_own_is_read(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text(_ENV)
    (tmp_path / "pytest.ini").write_text("[pytest]\n")
    (tmp_path / "test_inner.py").write_text(_INNER)
    # A variable the developer exported wins over any file, so the inner run gets none of them,
    # nor the outer run's own pytest options.
    env = {name: value for name, value in os.environ.items() if not name.startswith("DAIMON_")}
    env.pop("PYTEST_ADDOPTS", None)
    done = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "test_inner.py"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert done.returncode == 0, done.stdout + done.stderr
