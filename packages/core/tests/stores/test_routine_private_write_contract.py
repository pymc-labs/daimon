"""Make each new production mention of routine privacy a reviewed change."""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

_PACKAGES = Path(__file__).parents[3]
_STORE = "core/daimon/core/stores/routines.py"

# These are existing mentions, not permission to write. A changed count or new file
# requires a reviewer to check for another writer or operator requester. Creation,
# owner/operator edits and automatic demotion remain in the store; the CLI creates
# the sole operator requester. Read sites and model/migration declarations also count.
_REVIEWED_COUNTS = {
    "adapters/cli/daimon/adapters/cli/commands/routines.py": 16,
    "adapters/cli/daimon/adapters/cli/commands/workflows.py": 1,
    "adapters/discord/daimon/adapters/discord/routine_delivery.py": 2,
    "adapters/teams/daimon/adapters/teams/routines_panel.py": 1,
    "core/alembic/versions/0239_workflows.py": 2,
    "core/daimon/core/_models.py": 29,
    "core/daimon/core/door_decision.py": 3,
    "core/daimon/core/features/registry.py": 5,
    "core/daimon/core/ops_catalog.py": 2,
    "core/daimon/core/routine_service.py": 2,
    "core/daimon/core/scheduler.py": 3,
    "core/daimon/core/stores/file_uploads.py": 1,
    "core/daimon/core/stores/retention.py": 1,
    "core/daimon/core/stores/routines.py": 43,
    "core/daimon/core/stores/scoped_config_read.py": 6,
}
_PRIVATE = re.compile(r"\bprivate\b", re.I)
_ROUTINE = re.compile(r"\bRoutine\b")
_ROUTES = re.compile(r"\b(?:_save_routine_edit|PrivateRequester)\b")


def _counts(packages: Path) -> dict[str, int]:
    found = {}
    for path in packages.rglob("*.py"):
        relative = path.relative_to(packages)
        # Test suites and testing packages cannot run as production routes.
        if path.name.startswith("test_") or {"tests", "testing"} & set(relative.parts):
            continue
        source = path.read_text()
        route_mentions = len(_ROUTES.findall(source))
        private_mentions = (
            len(_PRIVATE.findall(source))
            if _ROUTINE.search(source) or "_save_routine_edit" in source
            else 0
        )
        if count := route_mentions + private_mentions:
            found[relative.as_posix()] = count
    return found


def test_private_flag_and_operator_routes_have_reviewed_mention_counts() -> None:
    assert _counts(_PACKAGES) == _REVIEWED_COUNTS, (
        "Review any changed private-flag mention, save-helper call or operator requester "
        "in production Python before updating the per-file counts."
    )


def test_operator_audit_uses_the_saved_row_for_its_direction() -> None:
    tree = ast.parse((_PACKAGES / _STORE).read_text())
    update = next(
        node
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "update_routine"
    )
    audit = next(
        node
        for node in ast.walk(update)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "append_event"
        and any(
            key.arg == "operation"
            and isinstance(key.value, ast.Constant)
            and key.value.value == "operator_private"
            for key in node.keywords
        )
    )
    reason = next(key.value for key in audit.keywords if key.arg == "reason")
    assert ast.unparse(reason) == "'on' if changed.private else 'off'"
    assert any(
        isinstance(node, ast.Compare) and ast.unparse(node) == "current.private != changed.private"
        for node in ast.walk(update)
    )


@pytest.mark.parametrize(
    ("body", "count"),
    [
        ("_models.Routine(private=True)", 1),
        ("dict(private=True); _models.Routine", 1),
        ("from daimon.core.stores.routines import _save_routine_edit", 1),
        ("from daimon.core.stores.routines import PrivateRequester as Req", 1),
        ('_models.Routine; text("UPDATE routines SET PRIVATE = true")', 1),
    ],
)
def test_ratchet_counts_a_new_production_route(tmp_path: Path, body: str, count: int) -> None:
    core = tmp_path / "core" / "daimon" / "core" / "new_route.py"
    core.parent.mkdir(parents=True)
    core.write_text(f"def third():\n    {body}\n")
    assert _counts(tmp_path) == {"core/daimon/core/new_route.py": count}
