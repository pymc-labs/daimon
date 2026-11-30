"""Which workflow surfaces check a publish's places with the platform (`Env.destinations`).

Where one does, a channel gone or closed to the bot is a publish error; elsewhere a channel
Daimon has not seen is a warning and the run's post notes say what failed. Every `Env(` in
the source is found by AST: it passes `destinations=` or is listed here with its reason.
"""

from __future__ import annotations

import ast
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

#: The surfaces that check, by file.
CHECKED = {
    # The caller's Discord, Slack or Teams view, as routines check a destination.
    "packages/adapters/mcp/daimon/adapters/mcp/tools/workflows.py",
    # Partly: `--as` a Discord member, with the bot's REST credential, as `routines create`
    # checks. The CLI holds no Slack or Teams user view, so there its places go unchecked
    # and `validate` says so.
    "packages/adapters/cli/daimon/adapters/cli/commands/workflows.py",
}
#: The surfaces that don't, by file, and why.
GAPS = {
    # A card press answers within the platform's three-second window without deferring
    # (a form must be the first answer), so it makes no more platform reads.
    "packages/core/daimon/core/workflows/chat_cards.py": "card presses answer at once",
    # The web app's channel picker lists only channels Daimon has seen; it has no platform read.
    "packages/adapters/web/daimon/adapters/web/workflows.py": "no platform read on the web",
    # Ask Daimon's context is the draft view: it never probes (`probe=False`).
    "packages/adapters/web/daimon/adapters/web/turns.py": "never probes",
}


def _envs() -> dict[str, bool]:
    """Each source file that builds an `Env`, and whether every one passes `destinations=`."""
    found: dict[str, bool] = {}
    for path in REPO_ROOT.glob("packages/**/daimon/**/*.py"):
        if "tests" in path.parts:
            continue
        calls = [
            node
            for node in ast.walk(ast.parse(path.read_text()))
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "Env"
        ]
        if calls:
            name = path.relative_to(REPO_ROOT).as_posix()
            found[name] = all(any(k.arg == "destinations" for k in c.keywords) for c in calls)
    return found


def test_every_workflow_env_checks_places_or_is_a_listed_gap() -> None:
    envs = _envs()
    assert {f for f, checks in envs.items() if checks} == CHECKED, envs
    assert {f for f, checks in envs.items() if not checks} == set(GAPS), (
        "list a new surface's reason in GAPS, or pass it a destination check"
    )


def test_every_workflow_env_lists_agents_skills_and_environments() -> None:
    """X08: each surface checks a step's agent, skills and Code environment alike."""
    short: list[str] = []
    for path in REPO_ROOT.glob("packages/**/daimon/**/*.py"):
        if "tests" in path.parts:
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "Env":
                given = {k.arg for k in node.keywords}
                if not {"agents", "skills", "environments"} <= given:
                    short.append(f"{path.relative_to(REPO_ROOT).as_posix()}:{node.lineno}")
    assert short == [], short
