import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def test_make_test_migrates_only_the_test_database(tmp_path: Path) -> None:
    uv = tmp_path / "uv"
    uv.write_text(
        """#!/bin/sh
set -eu
case "$2" in
    python) echo create ;;
    alembic)
        test "$DAIMON_DATABASE_URL" = "$DAIMON_DATABASE__TEST_URL"
        echo "$*" ;;
    pytest)
        test "$DAIMON_DATABASE_URL" = "application"
        test "$DAIMON_DATABASE__TEST_URL" = "$EXPECTED"
        echo "$*" ;;
    *) exit 1 ;;
esac
"""
    )
    uv.chmod(0o755)
    url = "postgresql+asyncpg://localhost/daimon_test_nc_example"
    result = subprocess.run(
        ["make", "-s", "test", "PYTEST_ARGS=-q tests"],
        cwd=ROOT,
        env={
            **os.environ,
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
            "DAIMON_DATABASE_URL": "application",
            "DAIMON_DATABASE__TEST_URL": url,
            "EXPECTED": url,
        },
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == [
        "create",
        "run alembic upgrade head",
        "run pytest -q tests",
    ]


@pytest.mark.parametrize("target", ["daimon", "daimon_test_nc_dev?application_name=other"])
def test_setup_refuses_unowned_database_before_connecting(target: str) -> None:
    result = subprocess.run(
        ["bash", "scripts/setup-test-db.sh"],
        cwd=ROOT,
        env={
            **os.environ,
            "UV_NO_SYNC": "1",
            "DAIMON_DATABASE__TEST_URL": f"postgresql+asyncpg://localhost:1/{target}",
        },
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert "daimon_test_nc_" in result.stderr
    assert "Traceback" not in result.stderr
