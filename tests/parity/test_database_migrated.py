"""Every process that opens the database says how to migrate an empty one.

A missing table otherwise shows as a raw SQL traceback on the first query. Processes are
found from the source: any adapter module that builds an engine.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
from daimon.adapters.cli import main as cli_main
from daimon.core.db import MIGRATE_HINT
from sqlalchemy.exc import ProgrammingError

ROOT = Path(__file__).resolve().parents[2] / "packages" / "adapters"

# Modules that build an engine and do not call the check, each with its reason.
UNCHECKED = {
    "sidecar/daimon/adapters/sidecar/main.py": (
        "Its database login has no table access, and its start audit already refuses a "
        "database without the tables (`audit_sidecar_identity`)."
    ),
}


def _calls(tree: ast.AST) -> set[str]:
    return {
        node.func.id
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    }


def test_every_process_that_opens_the_database_checks_it_is_migrated() -> None:
    building: dict[str, bool] = {}
    for path in sorted(ROOT.glob("*/daimon/adapters/**/*.py")):
        calls = _calls(ast.parse(path.read_text()))
        if calls & {"build_engine", "create_async_engine"}:
            building[path.relative_to(ROOT).as_posix()] = "ensure_database_migrated" in calls
    # The CLI's one entry point answers for every command (the test below).
    served = {where: checked for where, checked in building.items() if not where.startswith("cli/")}
    assert len(served) >= 9, f"the scan finds every adapter: {sorted(served)}"
    missing = {where for where, checked in served.items() if not checked}
    assert missing == set(UNCHECKED), "call ensure_database_migrated before serving"


def test_a_cli_command_on_an_unmigrated_database_prints_the_command_to_run(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    class _Undefined(Exception):
        sqlstate = "42P01"

    def _app(**_kwargs: object) -> None:
        raise ProgrammingError("SELECT 1 FROM tenants", {}, _Undefined("no such relation"))

    monkeypatch.setattr(cli_main, "app", _app)
    with pytest.raises(SystemExit) as stopped:
        cli_main.main()

    assert stopped.value.code == 1, "the command failed"
    assert capsys.readouterr().err.strip() == MIGRATE_HINT, "the hint alone, no traceback"
