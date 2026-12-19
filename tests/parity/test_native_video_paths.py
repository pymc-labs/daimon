"""Executable record that every inbound chat path passing images also offers video.

`daimon.core.media.video` is the one rule: a turn's clips become video blocks only
where the backend watches video (Gemini, and a self-hosted model that lists video), and
every clip keeps its download line. A path that starts passing images without its clips
fails this test.
Found from the code: every adapter call that passes `image_blocks` to a turn.
"""

from __future__ import annotations

import ast
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
TURN_ENTRIES = frozenset({"run_prepared_turn", "reply_to_dm_result"})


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


def test_every_path_that_passes_images_offers_video() -> None:
    calls = _turn_calls()
    assert set(calls) == {
        "discord/daimon/adapters/discord/bot.py",
        "discord/daimon/adapters/discord/commands/direct_messages.py",
        "slack/daimon/adapters/slack/app.py",
        "slack/daimon/adapters/slack/direct_messages.py",
        "teams/daimon/adapters/teams/app.py",
        "web/daimon/adapters/web/turns.py",
    }, "a new path that passes images is listed here once it also passes its clips"
    assert all(calls.values()), sorted(path for path, video in calls.items() if not video)
