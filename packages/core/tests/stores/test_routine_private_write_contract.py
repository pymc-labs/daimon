"""Tripwire that asks for review of new routine privacy mentions.

This cannot see writes assembled from strings at runtime or prove no other write exists.
"""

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
# Each pair is (save-helper or requester mentions, private-flag mentions).
_REVIEWED_COUNTS: dict[str, tuple[int, int]] = {
    "adapters/cli/daimon/adapters/cli/commands/routines.py": (2, 18),
    "adapters/cli/daimon/adapters/cli/commands/workflows.py": (0, 1),
    "adapters/discord/daimon/adapters/discord/routine_delivery.py": (0, 2),
    "adapters/mcp/daimon/adapters/mcp/tools/routines.py": (0, 33),
    "adapters/mcp/daimon/adapters/mcp/tools/schedules.py": (0, 20),
    "adapters/teams/daimon/adapters/teams/http_service.py": (0, 2),
    "adapters/teams/daimon/adapters/teams/private_replies.py": (0, 5),
    "adapters/teams/daimon/adapters/teams/routines_panel.py": (0, 1),
    "core/alembic/versions/0224_ops_events.py": (0, 1),
    "core/alembic/versions/0239_workflows.py": (0, 2),
    "core/alembic/versions/0299_message_choices.py": (0, 1),
    "core/alembic/versions/0301_connections_first_use.py": (0, 2),
    "core/alembic/versions/0302_private_routines.py": (0, 7),
    "core/daimon/core/_models.py": (0, 29),
    "core/daimon/core/config.py": (0, 26),
    "core/daimon/core/connections/chat_cards.py": (0, 2),
    "core/daimon/core/connections/model.py": (0, 1),
    "core/daimon/core/door_decision.py": (0, 3),
    "core/daimon/core/erasure.py": (0, 1),
    "core/daimon/core/features/registry.py": (0, 6),
    "core/daimon/core/fire/run.py": (0, 12),
    "core/daimon/core/ops_catalog.py": (0, 8),
    "core/daimon/core/platform_words.py": (0, 10),
    "core/daimon/core/privacy.py": (0, 11),
    "core/daimon/core/routine_move.py": (0, 2),
    "core/daimon/core/routine_owner_notice.py": (0, 1),
    "core/daimon/core/routine_service.py": (2, 14),
    "core/daimon/core/scheduler.py": (0, 3),
    "core/daimon/core/stores/file_uploads.py": (0, 1),
    "core/daimon/core/stores/retention.py": (0, 1),
    "core/daimon/core/stores/routines.py": (8, 37),
    # Historical room owner bindings cannot choose an answer, so their private-copy
    # access branch was removed. The remaining mentions are unrelated read sites.
    "core/daimon/core/stores/scoped_config_read.py": (0, 2),
    "core/daimon/core/tool_titles.py": (0, 1),
    "core/daimon/core/turn/person_calls.py": (0, 5),
    "core/daimon/core/workflows/chat_cards.py": (0, 11),
    "core/daimon/core/workflows/publish_asks.py": (0, 2),
    "core/daimon/core/workflows/routine_translation.py": (0, 7),
    "core/daimon/core/workflows/views.py": (0, 7),
}
_PRIVATE = re.compile(r"\bprivate\b", re.I)
_ROUTINE_CONTEXT = re.compile(
    r"\b(?:Routine|_save_routine_edit|create_routine)\b|[\"']routines[\"']|"
    r"(?i:\b(?:update|insert\s+into)\s+routines\b)"
)
_ROUTES = re.compile(r"\b(?:_save_routine_edit|PrivateRequester)\b")


def _counts(packages: Path) -> dict[str, tuple[int, int]]:
    found: dict[str, tuple[int, int]] = {}
    for path in packages.rglob("*.py"):
        relative = path.relative_to(packages)
        # Test suites and testing packages cannot run as production routes.
        if path.name.startswith("test_") or {"tests", "testing"} & set(relative.parts):
            continue
        source = path.read_text()
        route_mentions = len(_ROUTES.findall(source))
        private_mentions = len(_PRIVATE.findall(source)) if _ROUTINE_CONTEXT.search(source) else 0
        if route_mentions or private_mentions:
            found[relative.as_posix()] = (route_mentions, private_mentions)
    return found


def test_private_flag_and_operator_routes_have_reviewed_mention_counts() -> None:
    """Tripwire for human review, not proof: runtime-built writes can escape it."""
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
        ("_models.Routine(private=True)", (0, 1)),
        ("dict(private=True); _models.Routine", (0, 1)),
        ("from daimon.core.stores.routines import _save_routine_edit", (1, 0)),
        ("from daimon.core.stores.routines import PrivateRequester as Req", (1, 0)),
        ('text("UPDATE routines SET PRIVATE = true")', (0, 1)),
        ('text("InSeRt InTo routines (private) values (true)")', (0, 1)),
        ('sa.table("routines", sa.column("private"))', (0, 1)),
        ("create_routine(session, private=True)", (0, 1)),
    ],
    ids=[
        "qualified-model",
        "dict-builder",
        "save-helper",
        "aliased-requester",
        "bare-update-sql",
        "bare-insert-sql",
        "quoted-table",
        "create-helper",
    ],
)
def test_ratchet_counts_a_new_production_route(
    tmp_path: Path, body: str, count: tuple[int, int]
) -> None:
    core = tmp_path / "core" / "daimon" / "core" / "new_route.py"
    core.parent.mkdir(parents=True)
    core.write_text(f"def third():\n    {body}\n")
    assert _counts(tmp_path) == {"core/daimon/core/new_route.py": count}


@pytest.mark.parametrize("route", ['PrivateRequester("operator", "ops")', "_save_routine_edit()"])
def test_ratchet_keeps_route_and_flag_mentions_separate(tmp_path: Path, route: str) -> None:
    core = tmp_path / "core" / "daimon" / "core" / "new_route.py"
    core.parent.mkdir(parents=True)
    core.write_text("Routine()  # private\n")
    before = _counts(tmp_path)
    core.write_text(f"Routine(); {route}\n")
    after = _counts(tmp_path)
    assert before != after
    assert before["core/daimon/core/new_route.py"] == (0, 1)
    assert after["core/daimon/core/new_route.py"] == (1, 0)
