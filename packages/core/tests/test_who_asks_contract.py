"""Every call that may ask who answers a place has an explicit owner and reason."""

from __future__ import annotations

import ast
from dataclasses import dataclass
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
NAMES = frozenset(
    {
        "ScopeContext",
        "resolve",
        "resolve_config",
        "merge",
        "answering",
        "answering_agent",
        "current_answer_name",
        "channel_agent_id",
        "channel_agent_selection",
        "load_roster",
        "thread_pick_for",
        "load_rule_viewer",
        "load_location_responders",
        "load_agent_details",
        "load_here_card",
        "links_at",
        "pick_agent",
        "is_agent_reachable",
        "is_agent_reachable_in_tenant",
        "is_agent_shared_for_key_changes",
        # What archiving leaves in a Space: the archive is refused while the agent answers one.
        "_forget_archived_agent",
        # Replacing a seeded agent and converting one can leave a Space's name reaching
        # nothing, owed before the rollout.
        "_archive_retired",
        "_move_rows",
        # A failed create archives an agent that a Space may name by then, owed too.
        "_discard_created",
    }
)
Key = tuple[str, str, str, int]


@dataclass(frozen=True)
class Row:
    kind: str
    keyword: str
    reason: str


def _rows() -> dict[Key, Row]:
    rows: dict[Key, Row] = {}
    for line in (Path(__file__).with_name("who_asks_inventory.tsv")).read_text().splitlines():
        if line.startswith("#") or not line:
            continue
        path, owner, name, ordinal, kind, keyword, reason = line.split("|", 6)
        key = (path, owner, name, int(ordinal))
        assert key not in rows
        rows[key] = Row(kind, keyword, reason)
    return rows


def scan_one(path: str, tree: ast.Module) -> dict[Key, ast.Call]:
    calls: dict[tuple[str, str, str], list[ast.Call]] = {}
    for top in tree.body:
        owners: list[tuple[str, ast.FunctionDef | ast.AsyncFunctionDef]] = []
        if isinstance(top, (ast.FunctionDef, ast.AsyncFunctionDef)):
            owners = [(top.name, top)]
        elif isinstance(top, ast.ClassDef):
            owners = [
                (f"{top.name}.{method.name}", method)
                for method in top.body
                if isinstance(method, (ast.FunctionDef, ast.AsyncFunctionDef))
            ]
        for owner, function in owners:
            for call in ast.walk(function):
                if not isinstance(call, ast.Call):
                    continue
                name = (
                    call.func.id
                    if isinstance(call.func, ast.Name)
                    else call.func.attr
                    if isinstance(call.func, ast.Attribute)
                    else None
                )
                if name in NAMES:
                    calls.setdefault((path, owner, name), []).append(call)
    return {
        (*key, ordinal): call
        for key, group in calls.items()
        for ordinal, call in enumerate(
            sorted(group, key=lambda item: (item.lineno, item.col_offset)), 1
        )
    }


def _carries(call: ast.Call, keyword: str) -> bool:
    if keyword == "**requester_fields":
        return any(
            arg.arg is None
            and isinstance(arg.value, ast.Call)
            and isinstance(arg.value.func, ast.Name)
            and arg.value.func.id == "requester_fields"
            for arg in call.keywords
        )
    return any(arg.arg == keyword for arg in call.keywords)


def check_rows(found: dict[Key, ast.Call], rows: dict[Key, Row]) -> None:
    assert found.keys() == rows.keys(), (
        f"unclassified calls: {sorted(found.keys() - rows.keys())}; "
        f"missing calls: {sorted(rows.keys() - found.keys())}"
    )
    for key, row in rows.items():
        assert row.kind in {"person", "owed", "place", "other"} and row.reason, key
        if row.kind == "person":
            assert row.keyword, key
            assert _carries(found[key], row.keyword), key
        else:
            assert not row.keyword, key


def _routing_aliases(tree: ast.Module) -> list[str]:
    hidden: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.ImportFrom) or node.module is None:
            continue
        if node.module not in {
            "daimon.adapters.discord.channel_agent",
            "daimon.core.agent_details",
            "daimon.core.channel_backend",
            "daimon.core.dm_routing",
            "daimon.core.here_card",
            "daimon.core.stores.scoped_config_read",
            "daimon.core.stores.answering",
            "daimon.core.scope",
            "daimon.core.rule_views",
            "daimon.core.roster",
            "daimon.core.thread_model_switch",
            "daimon.core.web_links",
        }:
            continue
        for alias in node.names:
            if alias.name in NAMES and alias.asname is not None and alias.asname not in NAMES:
                hidden.append(f"{node.lineno}:{alias.name} as {alias.asname}")
    return hidden


def test_every_answer_question_call_has_a_class_and_person_argument() -> None:
    found: dict[Key, ast.Call] = {}
    aliases: list[str] = []
    manual_fields: list[str] = []
    for root in (ROOT / "packages/core/daimon/core", ROOT / "packages/adapters"):
        for path in root.rglob("*.py"):
            if "tests" in path.parts:
                continue
            relative = path.relative_to(ROOT).as_posix()
            tree = ast.parse(path.read_text())
            found.update(scan_one(relative, tree))
            aliases.extend(f"{relative}:{alias}" for alias in _routing_aliases(tree))
            manual_fields.extend(f"{relative}:{line}" for line in _manual_requester_fields(tree))
    check_rows(found, _rows())
    assert not aliases, f"hidden routing imports: {aliases}"
    assert not manual_fields, f"answer contexts must use requester_fields: {manual_fields}"


def test_scan_rejects_an_extra_call_or_dropped_person_or_hidden_alias() -> None:
    source = "from daimon.core.stores.answering import answering as hidden\nasync def new():\n    await load_here_card()\n"
    found = scan_one("synthetic.py", ast.parse(source))
    with pytest.raises(AssertionError, match="unclassified calls"):
        check_rows(found, {})
    assert _routing_aliases(ast.parse(source))
    with pytest.raises(AssertionError):
        check_rows(
            found,
            {("synthetic.py", "new", "load_here_card", 1): Row("person", "requester_id", "viewer")},
        )


def _manual_requester_fields(tree: ast.Module) -> list[int]:
    return [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "ScopeContext"
        and any(
            keyword.arg in {"requester_present", "requester_internal", "requester_role_ids"}
            for keyword in node.keywords
        )
    ]


def test_requester_field_scan_rejects_a_hand_assembled_answer_context() -> None:
    assert _manual_requester_fields(
        ast.parse("ScopeContext(requester_present=True, requester_role_ids=())")
    )


ROLLOUT_MAY_START = False
MEMORY_CONDITION = ROOT / "packages/adapters/discord/tests/test_memory_guest.py"


def _rollout_ready(may_start: bool, rows: dict[Key, Row]) -> None:
    owed = [key for key, row in rows.items() if row.kind == "owed"]
    assert not may_start or not owed, f"answer callers owed before rollout: {owed}"


def test_space_rollout_waits_for_every_person_answer_reader() -> None:
    rows = _rows()
    assert all(
        row.kind == "other" for (path, _, _, _), row in rows.items() if "commands/memory.py" in path
    )
    assert "test_a_guest_with_a_spaces_role_in_a_room_and_in_a_thread_has_no_command_or_view" in (
        MEMORY_CONDITION.read_text()
    )
    _rollout_ready(ROLLOUT_MAY_START, rows)
    with pytest.raises(AssertionError, match="owed before rollout"):
        _rollout_ready(True, {("example.py", "owner", "call", 1): Row("owed", "", "pending")})
