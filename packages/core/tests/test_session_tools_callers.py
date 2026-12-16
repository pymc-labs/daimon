"""Every production `session_tools` call says whether the session has skills.

Skills need the read tool, and Anthropic refuses a session or an update with skills and
no read. `session_tools(has_skills=True)` keeps read on; a caller that leaves the flag
at its default could strip read from a session with skills again. Found by AST, so a
new caller is checked without being listed.
"""

from __future__ import annotations

import ast
from pathlib import Path

_PACKAGES = Path(__file__).resolve().parents[2]


def _production_files() -> list[Path]:
    roots = [*_PACKAGES.glob("*/daimon"), *_PACKAGES.glob("adapters/*/daimon")]
    return [path for root in roots for path in root.rglob("*.py") if "tests" not in path.parts]


def _calls(path: Path) -> list[ast.Call]:
    source = path.read_text(encoding="utf-8")
    if "session_tools" not in source:
        return []
    tree = ast.parse(source, filename=str(path))
    return [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and (
            (isinstance(node.func, ast.Name) and node.func.id == "session_tools")
            or (isinstance(node.func, ast.Attribute) and node.func.attr == "session_tools")
        )
    ]


def test_every_session_tools_call_passes_has_skills() -> None:
    found: list[str] = []
    missing: list[str] = []
    for path in _production_files():
        for call in _calls(path):
            where = f"{path.relative_to(_PACKAGES)}:{call.lineno}"
            found.append(where)
            if not any(keyword.arg == "has_skills" for keyword in call.keywords):
                missing.append(where)
    assert len(found) >= 8, f"the AST walk lost the callers: {found}"
    assert not missing, f"session_tools without has_skills: {missing}"
