"""Prove the installed notebook environment can finish a data-stack cell."""

from __future__ import annotations

import tempfile
from pathlib import Path

from notebook_host.jail import get_slug_paths
from notebook_host.lifecycle import validate_notebook


def main() -> None:
    with tempfile.TemporaryDirectory() as root:
        paths = get_slug_paths(Path(root), "locked-stack")
        paths.notebook.parent.mkdir(parents=True, exist_ok=True)
        paths.notebook.write_text(
            "import marimo\n"
            "app = marimo.App()\n"
            "@app.cell\n"
            "def _():\n"
            "    from pathlib import Path\n"
            "    import pandas as pd\n"
            "    import pymc as pm\n"
            "    assert pd.DataFrame({'a': [1]}).shape == (1, 1)\n"
            "    assert pm.__version__\n"
            "    Path('data/proof.txt').write_text('complete', encoding='utf-8')\n"
            "    return ()\n",
            encoding="utf-8",
        )
        result = validate_notebook("locked-stack", paths, timeout_s=90.0)
        if not result.ok or result.timed_out:
            raise RuntimeError(f"notebook export did not finish: {result.errors}")
        proof = paths.data / "proof.txt"
        if not proof.is_file() or proof.read_text(encoding="utf-8") != "complete":
            raise RuntimeError("notebook cell did not finish")


if __name__ == "__main__":
    main()
