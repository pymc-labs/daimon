"""Executable record of watch reports for self-hosted agents, on every path.

Every report, in the watch's own thread, a new thread or its owner's DM, hands its wake
row to the one turn (`run_prepared_turn`, `watch_row=`). For a self-hosted agent that
turn is prepared read-only from its watch origin (`_prepare_selfhosted`): the harness
runs no built-in and pauses every server tool for the host's watch posture, the same
rule Anthropic's session enforces. A report prepared any other way is refused. MCP, the
CLI and the scheduler make and list watches but run no report. OpenAI and Gemini
reports stay refused, and the provider guide says so. `test_selfhosted_e2e_paths` runs a
DM report through the real harness and shows pi is given no built-in.
"""

from __future__ import annotations

import ast
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGES = REPO_ROOT / "packages"

#: The paths that run a report, by where it is posted.
REPORTING = {
    "adapters/discord/daimon/adapters/discord/bot.py",
    "adapters/slack/daimon/adapters/slack/app.py",
    "adapters/teams/daimon/adapters/teams/app.py",
    "adapters/web/daimon/adapters/web/turns.py",
    "core/daimon/core/direct_messages.py",
}


def _passes_watch_row(path: Path) -> bool:
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Call) and any(k.arg == "watch_row" for k in node.keywords):
            func = node.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
            if name in ("run_prepared_turn", "_run_admitted_dm_turn", "_run_unattended_turn"):
                return True
    return False


def test_every_report_hands_its_row_to_the_one_gated_turn() -> None:
    found = {
        str(path.relative_to(PACKAGES))
        for path in PACKAGES.glob("**/daimon/**/*.py")
        if "tests" not in path.parts and _passes_watch_row(path)
    }
    assert found == REPORTING, "a report path that skips the gated turn would not be read-only"


def test_the_provider_guide_refuses_reports_only_on_openai_and_gemini() -> None:
    lines = (REPO_ROOT / "docs" / "providers.md").read_text().splitlines()
    start = lines.index("### What a provider does not carry")
    gaps = " ".join(lines[start : start + 20]).split("- **")
    [selfhosted] = [gap for gap in gaps if gap.startswith("Self-hosted:")]
    [native] = [gap for gap in gaps if gap.startswith("OpenAI and Gemini:")]
    assert "watch" not in selfhosted and "watch reports" in native
