"""Executable record: the "Waiting for the AI service" headline, the ended label and the
asker ping on a stop or error card are Discord's alone.

Slack and Teams cards never say they are waiting and end without either label or ping;
they have no port yet. If one gains it, update this record rather than delete it. The
timed headline (`card_timer`) is on all three, and each turn path must read it.
"""

from __future__ import annotations

import ast
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2] / "packages/adapters"
_CARDS = {
    "discord": _ROOT / "discord/daimon/adapters/discord/embed.py",
    "slack": _ROOT / "slack/daimon/adapters/slack/blockkit.py",
    "teams": _ROOT / "teams/daimon/adapters/teams/card.py",
}


def _headline_keywords(path: Path) -> set[str]:
    calls = [
        node
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "format_headline"
    ]
    assert calls, path
    return {kw.arg for call in calls for kw in call.keywords if kw.arg}


def test_only_discord_shows_the_waiting_headline() -> None:
    assert "waiting" in _headline_keywords(_CARDS["discord"])
    assert all("waiting" not in _headline_keywords(_CARDS[p]) for p in ("slack", "teams"))


def test_only_discord_labels_the_end_and_pings_the_asker() -> None:
    users = {
        path.relative_to(_ROOT).parts[0]
        for path in _ROOT.glob("*/daimon/**/*.py")
        if "ended_label" in path.read_text() or "_asker_to_mention" in path.read_text()
    }
    assert users == {"discord"}


def test_every_card_words_its_headline_by_card_timer() -> None:
    assert all("timed" in _headline_keywords(path) for path in _CARDS.values())


def test_every_turn_card_is_built_with_the_card_timer() -> None:
    """Each production build of Slack's and Teams's turn card passes `card_timer`.

    Discord's builds are checked in its own `test_feature_reads_per_agent.py`.
    """
    built = {"slack": "SlackTurnLifecycle", "teams": "TeamsTurnLifecycle"}
    for platform, name in built.items():
        calls = [
            node
            for path in (_ROOT / platform).glob("daimon/**/*.py")
            for node in ast.walk(ast.parse(path.read_text()))
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == name
        ]
        assert calls, platform
        missed = [
            call.lineno for call in calls if not any(k.arg == "card_timer" for k in call.keywords)
        ]
        assert not missed, f"{name} built without card_timer at lines {missed}"
