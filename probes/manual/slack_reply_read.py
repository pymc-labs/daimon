"""Does Slack still answer a one-reply read of a thread the way the restart sweep expects?

After a restart Daimon reads a turn's progress card by asking for its thread with `oldest` and
`latest` set to the card's own time, inclusive, `limit=1`. It expects the thread's first message
and then the card; the first message alone when the card is gone; the card alone when asked for
by its own time; and `thread_not_found` for a time that belongs to no thread. Only reads.

Needs DAIMON_TEST_SLACK_BOT_TOKEN, and in a channel the bot is in, DAIMON_TEST_SLACK_CHANNEL,
DAIMON_TEST_SLACK_THREAD_TS (a thread with at least one reply) and DAIMON_TEST_SLACK_REPLY_TS
(one of its replies). Run: uv run python probes/manual/slack_reply_read.py
"""

import sys
import urllib.parse
from pathlib import Path
from typing import cast

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import base_url, compare, get_json, key


def replies(base: str, token: str, channel: str, **query: str) -> tuple[list[str], str | None]:
    """The times of the messages Slack returns, and its error when it gives one."""
    params = urllib.parse.urlencode({"channel": channel, **query})
    _, body = get_json(
        f"{base}/conversations.replies?{params}", {"Authorization": f"Bearer {token}"}
    )
    answer = cast("dict[str, object]", body) if isinstance(body, dict) else {}
    messages = answer.get("messages")
    times: list[str] = []
    if isinstance(messages, list):
        for message in cast("list[object]", messages):
            sent = (
                cast("dict[str, object]", message).get("ts") if isinstance(message, dict) else None
            )
            if isinstance(sent, str):
                times.append(sent)
    error = answer.get("error")
    return times, error if isinstance(error, str) else None


def look() -> dict[str, object]:
    base = base_url("https://slack.com/api")
    token = key("DAIMON_TEST_SLACK_BOT_TOKEN")
    channel = key("DAIMON_TEST_SLACK_CHANNEL")
    thread = key("DAIMON_TEST_SLACK_THREAD_TS")
    reply = key("DAIMON_TEST_SLACK_REPLY_TS")
    window = {"oldest": reply, "latest": reply, "inclusive": "true", "limit": "1"}
    card, _ = replies(base, token, channel, ts=thread, **window)
    missing = f"{float(reply) + 0.000001:.6f}"
    absent, _ = replies(
        base, token, channel, ts=thread, **{**window, "oldest": missing, "latest": missing}
    )
    alone, _ = replies(base, token, channel, ts=reply, limit="1")
    _, unknown = replies(base, token, channel, ts="1.000001", limit="1")
    return {
        "a reply read through its thread is the thread's first message then the reply": card
        == [thread, reply],
        "a reply that is gone leaves the thread's first message alone": absent == [thread],
        "a reply asked for by its own time comes back alone": alone == [reply],
        "a time that belongs to no thread is": unknown,
    }


if __name__ == "__main__":
    compare(__file__, look())
