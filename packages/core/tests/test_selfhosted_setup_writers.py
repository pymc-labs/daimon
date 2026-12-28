"""The setup row of a self-hosted harness has one writer: `daimon selfhosted init`.

A setup names the harness origin and token variable that every catalog refresh and turn
trusts. A second writer in any adapter or service would skip the CLI's safety checks, so
this scans every package for the store call and for the ORM class.
"""

from __future__ import annotations

import ast
from pathlib import Path

_PACKAGES = Path(__file__).resolve().parents[2]
_CLI = "adapters/cli/daimon/adapters/cli/commands/selfhosted.py"
_STORE = "core/daimon/core/stores/selfhosted_catalog.py"
_ORM = "core/daimon/core/_models.py"


def _sources() -> set[Path]:
    return {
        path
        for path in _PACKAGES.glob("**/daimon/**/*.py")
        if "/tests/" not in path.as_posix()
        and "alembic" not in path.parts
        and "testing" not in path.parts
    }


def _relative(paths: set[Path]) -> set[str]:
    return {path.relative_to(_PACKAGES).as_posix() for path in paths}


def test_only_the_cli_command_calls_upsert_setup() -> None:
    callers: set[Path] = set()
    for path in _sources():
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Call):
                name = getattr(node.func, "attr", getattr(node.func, "id", None))
                if name == "upsert_setup":
                    callers.add(path)
    assert _relative(callers) == {_CLI}, (
        f"setups are written by `daimon selfhosted init` only, found {sorted(_relative(callers))}"
    )


def test_only_the_store_touches_the_setup_table() -> None:
    users = {
        path
        for path in _sources()
        if any(
            isinstance(node, ast.Name) and node.id == "SelfHostedSetup"
            for node in ast.walk(ast.parse(path.read_text()))
        )
    }
    assert _relative(users) <= {_STORE, _ORM}, (
        f"only the catalog store reads or writes the setup table, found {sorted(_relative(users))}"
    )
