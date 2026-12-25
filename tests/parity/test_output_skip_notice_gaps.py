"""Record where ordinary chat cannot show a skipped-output notice."""

from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# Each shows the core words for the limit of ten, a file too large, a link and a listing
# that stopped. A Teams chat that can take no files at all (every group chat) shows none:
# each notice says how to get the file there, which would be untrue.
CARD_ROUTES = (
    "packages/adapters/discord/daimon/adapters/discord/output_delivery.py",
    "packages/adapters/slack/daimon/adapters/slack/output_delivery.py",
    "packages/adapters/teams/daimon/adapters/teams/output_delivery.py",
)

# A web reply has no block for a notice that a reload keeps, so the callback only logs.
# It withholds the notice of ten, and the files past it stay listed for later replies.
WEB = "packages/adapters/web/daimon/adapters/web/turns.py"


def test_skipped_output_notice_routes_and_recorded_gaps() -> None:
    for path in CARD_ROUTES:
        source = (ROOT / path).read_text()
        assert "render_skip_notice(" in source, path
    source = (ROOT / WEB).read_text()
    assert "web.output.skipped" in source and "raise NoticeWithheld(" in source
    assert "render_skip_notice" not in source
