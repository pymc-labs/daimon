"""Does Slack answer the posts behind a recovery notice the way Daimon relies on?

With DAIMON_FEATURES__SLACK_MESSAGE_LIFECYCLE=on Daimon tells people in a thread about a
message it did not answer, and that message may be deleted by then. This posts such a notice
under a deleted first message, under a deleted reply, and under a deleted first message that
still has replies. None of them may show in the channel by itself. It also reads the shape of
an ephemeral answer, and edits a card so that its button goes away.

Posts, so run it by hand in a test workspace. It deletes what it posts; only the ephemeral
message cannot be deleted, and its one reader loses it when Slack reloads. It sends no flood:
what a rate limit answers is not asked here.

Not run yet, because it needs a test workspace, so no value in the JSON file is observed:
- documented: the two about the ephemeral answer and the two about the edit
  (https://docs.slack.dev/reference/methods/chat.postEphemeral/ and chat.update/)
- synthetic: the three about a deleted message, which are what Daimon relies on
Each of those three also prints what Slack answered, which nothing compares.

Needs DAIMON_TEST_SLACK_BOT_TOKEN, and DAIMON_TEST_SLACK_CHANNEL and DAIMON_TEST_SLACK_USER,
a channel the bot is in and a person in it. Run: uv run python probes/manual/slack_notice_posts.py
"""

import json
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import cast

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import (
    HTTP_TIMEOUT,
    MAX_BODY_BYTES,
    base_url,
    cannot_ask,
    clean_up,
    compare,
    get_json,
    key,
    no_redirect,
)

LINE = {"type": "section", "text": {"type": "mrkdwn", "text": "A probe of Daimon's."}}
CANCEL = {"type": "button", "action_id": "probe", "text": {"type": "plain_text", "text": "Cancel"}}
NOTICE = {"attachments": [{"color": "#ED4245", "fallback": "A probe.", "blocks": [LINE]}]}
PAUSE_S = 1.0
"""Slack takes about one post a second in a channel."""


class Channel:
    """One test channel, and what was posted there."""

    def __init__(self, base: str, token: str, channel: str) -> None:
        self.base, self.channel = base, channel
        self.auth = {"Authorization": f"Bearer {token}"}
        self.made: list[str] = []

    def call(self, method: str, **args: object) -> dict[str, object]:
        request = urllib.request.Request(
            f"{self.base}/{method}",
            data=json.dumps({"channel": self.channel, **args}).encode(),
            headers={**self.auth, "Content-Type": "application/json; charset=utf-8"},
        )
        with no_redirect().open(request, timeout=HTTP_TIMEOUT) as response:
            body = json.loads(response.read(MAX_BODY_BYTES))
        return cast("dict[str, object]", body) if isinstance(body, dict) else {}

    def ask(self, method: str, **args: object) -> dict[str, object]:
        """One call whose refusal is an answer too. No answer ends the probe."""
        time.sleep(PAUSE_S)
        try:
            answer = self.call(method, **args)
        except (OSError, ValueError) as error:
            cannot_ask(f"{method}: {type(error).__name__}")
        if method == "chat.postMessage" and isinstance(ts := answer.get("ts"), str):
            self.made.append(ts)
        return answer

    def must(self, method: str, **args: object) -> dict[str, object]:
        answer = self.ask(method, **args)
        if answer.get("ok") is not True:
            cannot_ask(f"{method}: {answer.get('error')}")
        return answer

    def post(self, **args: object) -> str:
        return str(self.must("chat.postMessage", **args)["ts"])

    def remove(self, ts: str) -> None:
        self.must("chat.delete", ts=ts)
        self.made.remove(ts)

    def deleted(self, ts: str) -> int:
        """How a delete ended, as an HTTP status."""
        answer = self.call("chat.delete", ts=ts)
        if answer.get("ok") is True:
            return 200
        return 404 if answer.get("error") == "message_not_found" else 400

    def read(self, method: str, **query: str) -> list[dict[str, object]]:
        params = urllib.parse.urlencode({"channel": self.channel, **query})
        _, body = get_json(f"{self.base}/{method}?{params}", self.auth)
        answer = cast("dict[str, object]", body) if isinstance(body, dict) else {}
        if answer.get("ok") is not True:
            cannot_ask(f"{method}: {answer.get('error')}")
        return cast("list[dict[str, object]]", answer.get("messages") or [])

    def shows_by_itself(self, under: str, thread: str) -> bool:
        """Whether a notice in this thread appears among the channel's own messages."""
        answer = self.ask("chat.postMessage", thread_ts=thread, **NOTICE)
        said = "accepted" if answer.get("ok") is True else answer.get("error")
        print(json.dumps({"asked": f"a notice under {under}", "answered": said}))
        if answer.get("ok") is not True:
            return False
        ts = str(answer["ts"])
        own = self.read("conversations.history", oldest=ts, latest=ts, inclusive="true", limit="1")
        return any(message.get("ts") == ts for message in own)


def look(slack: Channel, person: str) -> dict[str, object]:
    alone = slack.post(text="A probe: a first message.")
    slack.remove(alone)
    first = slack.post(text="A probe: a first message.")
    reply = slack.post(text="A probe: a reply.", thread_ts=first)
    slack.remove(reply)
    under_reply = slack.shows_by_itself("a deleted reply", reply)
    followed = slack.post(text="A probe: a first message.")
    slack.post(text="A probe: a reply.", thread_ts=followed)
    slack.remove(followed)
    ephemeral = slack.must("chat.postEphemeral", user=person, text="A probe.")
    card = slack.post(text="A card.", blocks=[LINE, {"type": "actions", "elements": [CANCEL]}])
    edited = slack.must("chat.update", ts=card, text="A card.", blocks=[LINE])
    read = slack.read("conversations.replies", ts=card, limit="1")
    blocks = cast("list[dict[str, object]]", read[0].get("blocks") or []) if read else []
    return {
        "a notice under a deleted first message shows in the channel by itself": (
            slack.shows_by_itself("a deleted first message", alone)
        ),
        "a notice under a deleted reply shows in the channel by itself": under_reply,
        "a notice under a deleted first message with replies shows in the channel by itself": (
            slack.shows_by_itself("a deleted first message with replies", followed)
        ),
        "an ephemeral answer has message_ts": isinstance(ephemeral.get("message_ts"), str),
        "an ephemeral answer has ts": "ts" in ephemeral,
        "an edited card keeps its time": edited.get("ts") == card,
        "an edited card shows": [block.get("type") for block in blocks],
    }


if __name__ == "__main__":
    test = Channel(
        base_url("https://slack.com/api"),
        key("DAIMON_TEST_SLACK_BOT_TOKEN"),
        key("DAIMON_TEST_SLACK_CHANNEL"),
    )
    try:
        seen = look(test, key("DAIMON_TEST_SLACK_USER"))
    finally:
        clean_up(test.made, cancel=test.deleted, delete=test.deleted)
    compare(__file__, seen)
