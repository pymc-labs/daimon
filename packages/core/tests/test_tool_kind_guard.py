"""A new kind of tool must not fall into a branch written for the other kinds."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
KINDS = {"write", "needs_a_person", "file_edit"}
WHY = {
    "cli/commands/cutover/swap.py": "rules of the cutover, not kinds of tool",
    "cli/commands/mcp_registration.py": "counts each kind for the operator",
    "core/connections/declared.py": "an operator's `write` rule",
    "core/door_approval.py": "a card is always asked for `needs_a_person`",
    "core/door_issue.py": "narrows the kind for the type checker",
    "core/door_routine.py": "the Gmail draft is a plain write",
    "core/door_selection.py": "the Gmail draft, and an operator's `write` rule",
    "core/mcp_identity.py": "the Gmail draft is a plain write",
    "core/personal_access.py": "an operator's `read` or `write` rule",
    "core/personal_tools.py": "an operator's `write` rule",
    "mcp/door_transport.py": "the Gmail draft is a plain write",
}
"""Where a kind may be compared with a word. Elsewhere ask `is_write`, `needs_exact_card` or
`may_run_under_sitting` of the door package, which answer for every kind."""


def test_kinds_of_tools_are_compared_only_where_listed() -> None:
    found: set[str] = set()
    for path in ROOT.glob("**/daimon/**/*.py"):
        text = path.read_text(encoding="utf-8")
        if "door.tools" not in text and "ToolKind" not in text:
            continue
        compared = {
            constant.value
            for node in ast.walk(ast.parse(text))
            if isinstance(node, ast.Compare)
            for constant in ast.walk(node)
            if isinstance(constant, ast.Constant) and isinstance(constant.value, str)
        }
        if compared & KINDS:
            inside = path.relative_to(ROOT).as_posix()
            name = inside.split("/daimon/", 1)[1].removeprefix("adapters/")
            found.add(name)
    assert found == set(WHY), "use the door package's questions, or list the file with a reason"
