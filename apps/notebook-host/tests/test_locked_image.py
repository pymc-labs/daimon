"""The notebook image must install the root lock's complete optional stack."""

import re
import subprocess
from pathlib import Path

import pytest
from notebook_host import lifecycle

from scripts import check_notebook_host_image


def test_image_exports_root_lock_with_both_extras_and_syncs_hashes() -> None:
    dockerfile = (Path(__file__).parents[1] / "Dockerfile").read_text()
    assert "uv export --locked --no-dev --package notebook-host" in dockerfile
    assert "--extra ds --extra pymc" in dockerfile
    assert "uv pip sync" in dockerfile
    assert "--require-hashes" in dockerfile
    assert "check_report_host_lock.py" in dockerfile
    assert "RUN --network=none" in dockerfile
    assert "check_notebook_host_image.py" in dockerfile
    assert re.search(
        r"COPY --from=ghcr\.io/astral-sh/uv:[^@\s]+@sha256:[0-9a-f]{64} /uv /uvx\b",
        dockerfile,
    )
    assert "uv sync --no-dev" not in dockerfile
    assert 'CMD ["/opt/notebook-host/bin/python", "-m", "notebook_host"]' in dockerfile


def test_final_image_checks_start_and_export_without_network() -> None:
    dockerfile = (Path(__file__).parents[1] / "Dockerfile").read_text()
    parts = re.split(
        r"\nFROM mirror\.gcr\.io/library/python:3\.12-slim@sha256:[0-9a-f]{64}\n",
        dockerfile,
    )
    assert len(parts) == 2
    builder, runtime = parts
    assert "RUN --network=none" not in builder
    assert "RUN --network=none" in runtime
    assert "--mount=type=bind,from=builder" in runtime
    assert "import notebook_host.main" in runtime
    assert "uv --version" in runtime


def test_image_proof_rejects_an_unfinished_export(monkeypatch: pytest.MonkeyPatch) -> None:
    def timeout(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        raise subprocess.TimeoutExpired(cmd, timeout=1)

    monkeypatch.setattr(lifecycle.subprocess, "run", timeout)
    with pytest.raises(RuntimeError, match="notebook export did not finish"):
        check_notebook_host_image.main()
