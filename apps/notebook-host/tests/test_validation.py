"""Integration tests for notebook_host.lifecycle.validate_notebook.

These spawn a REAL `marimo export` subprocess from the installed environment, so
they are opt-in — set ``DAIMON_NOTEBOOK_VALIDATION_IT=1`` to run them. They stay
out of the default suite to keep CI fast and avoid a heavy subprocess on the
constrained GH runner. The handler-level behaviour is covered by the stub-
validator tests in test_admin.py; these confirm the real marimo export actually
flags a cell collision and that the output parser catches it.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest
from notebook_host.jail import get_slug_paths
from notebook_host.lifecycle import validate_notebook

pytestmark = pytest.mark.skipif(
    os.environ.get("DAIMON_NOTEBOOK_VALIDATION_IT") != "1"
    or not (Path(sys.executable).parent / "marimo").is_file(),
    reason="set DAIMON_NOTEBOOK_VALIDATION_IT=1 with marimo installed beside Python",
)

# These notebooks test the dataflow check rather than library availability.
_CLEAN = """
import marimo

app = marimo.App()

@app.cell
def _():
    import marimo as mo
    mo.md("# ok")
    return (mo,)
"""

# `i` is defined as a loop variable in two cells → MultipleDefinitionError.
_COLLISION = """
import marimo

app = marimo.App()

@app.cell
def _():
    for i in range(3):
        pass
    return ()

@app.cell
def _():
    for i in range(3):
        pass
    return ()
"""


def test_validate_notebook_passes_clean_notebook(tmp_path: Path) -> None:
    paths = get_slug_paths(tmp_path, "clean")
    paths.notebook.parent.mkdir(parents=True, exist_ok=True)
    paths.notebook.write_text(_CLEAN)
    result = validate_notebook("clean", paths, timeout_s=120.0)
    assert result.ok, f"a clean notebook should validate; got errors: {result.errors}"


def test_validate_notebook_completes_baked_data_stack(tmp_path: Path) -> None:
    paths = get_slug_paths(tmp_path, "data_stack")
    paths.notebook.parent.mkdir(parents=True, exist_ok=True)
    paths.notebook.write_text(
        "import marimo\n"
        "app = marimo.App()\n"
        "@app.cell\n"
        "def _():\n"
        "    import pandas as pd\n"
        "    import pymc as pm\n"
        "    assert pd.DataFrame({'a': [1]}).shape == (1, 1)\n"
        "    assert pm.__version__\n"
        "    return ()\n",
        encoding="utf-8",
    )
    result = validate_notebook("data_stack", paths, timeout_s=120.0)
    assert result.ok and not result.timed_out, (
        f"the baked pandas and pymc cell must finish: {result.errors}"
    )


def test_validate_notebook_flags_loop_variable_collision(tmp_path: Path) -> None:
    paths = get_slug_paths(tmp_path, "collision")
    paths.notebook.parent.mkdir(parents=True, exist_ok=True)
    paths.notebook.write_text(_COLLISION)
    result = validate_notebook("collision", paths, timeout_s=120.0)
    assert not result.ok, "a cross-cell loop-variable collision must fail validation"
    assert any("MultipleDefinitionError" in e for e in result.errors), (
        f"the collision should be reported as MultipleDefinitionError; got: {result.errors}"
    )


# `cowsay` is tiny, pure-python, dependency-free, and not in the host's baked
# set — a faithful stand-in for fastf1 without the heavy telemetry stack.
_SANDBOX_DEP = """
# /// script
# requires-python = ">=3.12"
# dependencies = ["marimo", "cowsay"]
# ///
import marimo

app = marimo.App()

@app.cell
def _():
    import cowsay
    return (cowsay,)
"""


def test_validate_notebook_sandbox_installs_declared_dependency(tmp_path: Path) -> None:
    """A PEP 723 dep outside the baked set imports cleanly under --sandbox."""
    paths = get_slug_paths(tmp_path, "sandbox")
    paths.notebook.parent.mkdir(parents=True, exist_ok=True)
    paths.notebook.write_text(_SANDBOX_DEP)
    result = validate_notebook("sandbox", paths, timeout_s=180.0, sandbox=True)
    assert result.ok, (
        f"a declared dependency must be installed and importable under --sandbox; "
        f"got errors: {result.errors}"
    )


def test_validate_notebook_without_sandbox_cannot_import_undeclared_dependency(
    tmp_path: Path,
) -> None:
    """Control: the same import fails on the baked env — sandbox is what fixes it."""
    paths = get_slug_paths(tmp_path, "no_sandbox")
    paths.notebook.parent.mkdir(parents=True, exist_ok=True)
    paths.notebook.write_text(_SANDBOX_DEP)
    result = validate_notebook("no_sandbox", paths, timeout_s=120.0, sandbox=False)
    assert not result.ok, (
        "cowsay is not baked into the host env; the import must fail without sandbox"
    )
