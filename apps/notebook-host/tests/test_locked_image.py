"""The notebook image must install the root lock's complete optional stack."""

from pathlib import Path


def test_image_exports_root_lock_with_both_extras_and_syncs_hashes() -> None:
    dockerfile = (Path(__file__).parents[1] / "Dockerfile").read_text()
    assert "uv export --locked --no-dev --package notebook-host" in dockerfile
    assert "--extra ds --extra pymc" in dockerfile
    assert "uv pip sync" in dockerfile
    assert "--require-hashes" in dockerfile
    assert "COPY --from=ghcr.io/astral-sh/uv:0.9.11 /uv /uvx" in dockerfile
    assert "uv sync --no-dev" not in dockerfile
    assert 'CMD ["/opt/notebook-host/bin/python", "-m", "notebook_host"]' in dockerfile
