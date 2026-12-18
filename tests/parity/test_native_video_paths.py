"""Executable record of which inbound chat paths offer a shared clip as native video.

`daimon.core.media.video` is the one rule: a turn's clips become video blocks only
where the backend watches video (Gemini, and a self-hosted model that lists video), and
every clip keeps its download line.
Discord channels and DMs offer their clips. The other paths still hand a clip over by
link only, which works on every backend; each is listed here with its reason, so a
path that starts passing images without deciding about video fails this test.
Found from the code: every adapter call that passes `image_blocks` to a turn.
"""

from __future__ import annotations

import ast
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
TURN_ENTRIES = frozenset({"run_prepared_turn", "reply_to_dm_result"})

#: Paths that pass images but deliberately no video yet, and why.
LINK_ONLY: dict[str, str] = {
    "slack/daimon/adapters/slack/app.py": "not wired yet: a Slack clip stays its link line",
    "teams/daimon/adapters/teams/app.py": "not wired yet: a Teams clip stays its link line",
    "web/daimon/adapters/web/turns.py": "not wired yet: a web clip stays its link line",
}


def _turn_calls() -> dict[str, bool]:
    """Each adapter file with a turn call passing images: whether it also offers video."""
    found: dict[str, bool] = {}
    adapters = REPO_ROOT / "packages/adapters"
    for path in sorted(adapters.glob("*/daimon/**/*.py")):
        for node in ast.walk(ast.parse(path.read_text())):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
            keywords = {k.arg for k in node.keywords}
            if name in TURN_ENTRIES and "image_blocks" in keywords:
                key = str(path.relative_to(adapters))
                found[key] = found.get(key, True) and "video_attachments" in keywords
    return found


def test_every_path_that_passes_images_offers_video_or_says_why_not() -> None:
    calls = _turn_calls()
    offering = {path for path, video in calls.items() if video}
    assert offering == {
        "discord/daimon/adapters/discord/bot.py",
        "discord/daimon/adapters/discord/commands/direct_messages.py",
    }
    assert set(calls) - offering == set(LINK_ONLY), (
        "a path passing images must offer video, or be listed in LINK_ONLY with its reason"
    )
