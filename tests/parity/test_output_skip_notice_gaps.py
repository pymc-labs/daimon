"""Record where ordinary chat cannot show a skipped-output notice."""

from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

CARD_ROUTES = (
    "packages/adapters/discord/daimon/adapters/discord/output_delivery.py",
    "packages/adapters/slack/daimon/adapters/slack/output_delivery.py",
)

# These callbacks have only a log route for file skips. Adding a person-facing
# card on either platform needs its own delivery path and a replacement test.
# Until then, work files past the limit of ten stay out there without a word.
LOG_ONLY_GAPS = {
    "teams": (
        "packages/adapters/teams/daimon/adapters/teams/output_delivery.py",
        "teams.output.skipped",
        "The existing Teams file-skip callback records a log, not a card.",
    ),
    "web": (
        "packages/adapters/web/daimon/adapters/web/turns.py",
        "web.output.skipped",
        "The existing web file-skip callback records a log, not a chat notice.",
    ),
}


def test_skipped_output_notice_routes_and_recorded_gaps() -> None:
    for path in CARD_ROUTES:
        source = (ROOT / path).read_text()
        assert "render_skip_notice(skipped" in source, path
    for path, event, reason in LOG_ONLY_GAPS.values():
        source = (ROOT / path).read_text()
        assert reason and event in source and "reason=file.reason" in source, path
        assert "render_skip_notice" not in source, path
