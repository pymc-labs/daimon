"""Every chat app shows a person the core notice of files a reply could not send."""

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
    "packages/adapters/web/daimon/adapters/web/turns.py",
)


def test_every_chat_app_shows_the_core_words_for_a_skipped_file() -> None:
    for path in CARD_ROUTES:
        assert "render_skip_notice(" in (ROOT / path).read_text(), path
