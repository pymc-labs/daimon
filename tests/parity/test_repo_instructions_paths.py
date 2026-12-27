"""Every path that checks out a repository gives the agent that repo's CLAUDE.md.

Paths are found from the source: any module that opens repository access
(`prepare_app_access`, `open_turn_checkout`) either adds the block or is listed here.
"""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] / "packages"

# Modules that open access and add no block, each with its reason.
WITHOUT = {
    "core/daimon/core/github_app_session.py": (
        "Refreshes the tokens of a running session. Its prompt was set when it started, so "
        "a Claude conversation keeps the file as it was then."
    ),
    "core/daimon/core/github_turn_router.py": (
        "Opens access for its callers: the hosts that check out are scanned here, and a "
        "GitHub connector turn on OpenAI or Gemini has no checkout."
    ),
}


def _calls(path: Path) -> set[str]:
    return {
        node.func.id
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    }


def test_every_repository_checkout_when_opened_then_its_instructions_are_read() -> None:
    adds: dict[str, bool] = {}
    for path in sorted(ROOT.glob("**/daimon/**/*.py")):
        if "tests" in path.relative_to(ROOT).parts:
            continue
        calls = _calls(path)
        if calls & {"prepare_app_access", "open_turn_checkout"}:
            adds[path.relative_to(ROOT).as_posix()] = "repo_instructions" in calls
    with_block = {where for where, added in adds.items() if added}
    assert with_block == {
        "core/daimon/core/sessions.py",
        "core/daimon/core/turn/selfhosted_host.py",
    }, "Claude sessions and self-hosted replies are the two that check out a repository"
    assert set(adds) - with_block == set(WITHOUT), "call repo_instructions, or say why not"
