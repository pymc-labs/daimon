"""Check that reply history exposes a cursor and that it advances to another page.

Read-only. Set DAIMON_TEST_SLACK_BOT_TOKEN, DAIMON_TEST_SLACK_CHANNEL, and
DAIMON_TEST_SLACK_THREAD_TS to a thread with at least two replies visible to the bot.
Run: uv run python probes/manual/slack_reply_pages.py

The expected shapes are documented at
https://docs.slack.dev/reference/methods/conversations.replies/. They have not been
observed with this probe in this worktree because test credentials are unavailable.
"""

import sys
import urllib.parse
from pathlib import Path
from typing import cast

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import base_url, cannot_ask, compare, get_json, key


def page(
    base: str, token: str, channel: str, thread: str, cursor: str | None = None
) -> dict[str, object]:
    query = {"channel": channel, "ts": thread, "oldest": thread, "inclusive": "false", "limit": "1"}
    if cursor is not None:
        query["cursor"] = cursor
    params = urllib.parse.urlencode(query)
    status, body = get_json(
        f"{base}/conversations.replies?{params}", {"Authorization": f"Bearer {token}"}
    )
    if status != 200 or not isinstance(body, dict):
        cannot_ask(f"reply read returned HTTP {status}")
    return cast("dict[str, object]", body)


def look() -> dict[str, object]:
    base = base_url("https://slack.com/api")
    token = key("DAIMON_TEST_SLACK_BOT_TOKEN")
    channel = key("DAIMON_TEST_SLACK_CHANNEL")
    thread = key("DAIMON_TEST_SLACK_THREAD_TS")
    first = page(base, token, channel, thread)
    metadata = first.get("response_metadata")
    cursor = metadata.get("next_cursor") if isinstance(metadata, dict) else None
    if not first.get("has_more") or not isinstance(cursor, str) or not cursor:
        cannot_ask("test thread needs at least two visible reply pages")
    second = page(base, token, channel, thread, cursor)
    first_messages = first.get("messages")
    second_messages = second.get("messages")
    return {
        "first page succeeded": first.get("ok") is True,
        "first page has a next cursor": bool(cursor),
        "second page succeeded": second.get("ok") is True,
        "second page contains messages": isinstance(second_messages, list)
        and bool(second_messages),
        "cursor advances the page": first_messages != second_messages,
    }


if __name__ == "__main__":
    compare(__file__, look())
