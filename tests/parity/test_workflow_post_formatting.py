"""A workflow post or ask is markdown on every chat platform, its title a heading, and its
files follow one rule (`prepare_files`) within each platform's limits.

The deliberate gaps, each asserted with its reason:

- Discord puts the files on the post's last message, under an ask's buttons too.
- Slack posts each file after the message: its upload API posts a message of its own and
  returns no id to record, and carries no blocks, so a file cannot join the rich message that
  `placed` and asks record.
- Teams cannot attach a file to a message: each follows it, uploaded to the channel's Files
  tab or offered to the person in a 1:1 chat (`TeamsOutputDelivery`).

A file that cannot be read becomes a line in every poster, and never blocks the post.
"""

from __future__ import annotations

import ast
import inspect
from types import ModuleType
from typing import Any

from daimon.adapters.discord import workflow_delivery as discord_posts
from daimon.adapters.slack import workflow_delivery as slack_posts
from daimon.adapters.slack.tables import render_slack_tables
from daimon.adapters.slack.workflow_asks import ask_blocks
from daimon.adapters.teams import workflow_delivery as teams_posts
from daimon.adapters.teams.workflow_asks import ask_card
from microsoft_teams.cards import TextBlock

ASK: dict[str, Any] = {
    "wait_id": "00000000-0000-0000-0000-000000000001",
    "title": "Check the draft",
    "shape": "approve",
    "routes": [{"name": "reject", "label": "Reject"}, {"name": "approve", "label": "Approve"}],
}
WORDS = "## Check the draft\n\n**Hi** there\n\n```\n# not a heading\n```"


def _calls(module: ModuleType, name: str) -> list[ast.Call]:
    tree = ast.parse(inspect.getsource(module))
    return [
        n
        for n in ast.walk(tree)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == name
    ]


def _sends(module: ModuleType, name: str) -> list[ast.Call]:
    """Each call of `name`, direct or bound through `partial(name, ...)`."""
    bound = [c for c in _calls(module, "partial") if c.args and ast.unparse(c.args[0]) == name]
    return [*_calls(module, name), *bound]


def _limits(module: ModuleType) -> dict[str, str]:
    [call] = _calls(module, "prepare_files")
    return {k.arg or "": ast.unparse(k.value) for k in call.keywords}


def test_every_poster_files_by_the_one_rule_and_puts_their_lines_in_its_words() -> None:
    for module in (discord_posts, slack_posts, teams_posts):
        assert _calls(module, "prepare_files"), f"{module.__name__} splits files by the rule"
        # Discord's `post_words` hands the lines on to `post_text` with the DM's server.
        words = _calls(module, "post_text") + _calls(module, "post_words")
        lined = [c for c in words if any(k.arg == "lines" for k in c.keywords)]
        assert lined, f"{module.__name__} puts the files' lines in the post's words"


def test_the_recorded_file_gaps_still_hold() -> None:
    assert _limits(discord_posts) == {"per_file": "room", "per_message": "room"}, (
        "Discord: files on the message within its upload limit"
    )
    assert _limits(slack_posts) == {"per_file": "SLACK_MAX_BYTES_PER_FILE", "per_message": "0"}, (
        "Slack: each file after the message, as its upload records no message"
    )
    assert _limits(teams_posts) == {"per_file": "MAX_BYTES_PER_FILE", "per_message": "0"}, (
        "Teams: no file goes on the message, each follows it"
    )


def test_a_file_that_cannot_be_read_is_a_line_in_every_poster_and_never_blocks_the_post() -> None:
    for module in (discord_posts, slack_posts, teams_posts):
        later = _sends(module, "deliver_routine_files")
        assert later and all(any(k.arg == "unreadable" for k in c.keywords) for c in later), (
            f"{module.__name__}: the files sent after the message name an unreadable one"
        )
    assert _calls(discord_posts, "load_files"), (
        "Discord: the files on the message are read through the one rule"
    )


async def test_an_asks_title_is_a_heading_everywhere() -> None:
    [(_, block)] = await render_slack_tables(WORDS)
    blocks = ask_blocks(block, ASK)
    assert blocks[0]["type"] == "markdown", f"Slack: a markdown block, not mrkdwn: {blocks}"
    assert blocks[0]["text"].startswith("## Check the draft\n\n**Hi**"), blocks[0]
    assert blocks[1]["type"] == "actions", "Slack: the buttons follow the words"

    body = ask_card(WORDS, ASK).body or []
    texts = [(b.text, b.weight) for b in body if isinstance(b, TextBlock)]
    assert texts[:2] == [
        ("Check the draft", "Bolder"),
        ("**Hi** there\n\n```\n# not a heading\n```", None),
    ], f"Teams: the heading a bold block, code left as written: {texts}"

    send = inspect.getsource(discord_posts)
    assert "content=chunk" in send and "escape" not in send, "Discord: the markdown as written"


async def test_a_thread_asks_tags_sit_on_their_own_line_above_its_heading() -> None:
    """`post_text` puts a thread ask's tags on a line of their own, so its title stays a heading."""
    [(_, block)] = await render_slack_tables(f"<@U1> <@U2>\n{WORDS}")
    assert block["text"].startswith("<@U1> <@U2>\n## Check the draft"), f"Slack: {block}"
    body = ask_card(f"@Ana @Bo\n{WORDS}", ASK).body or []
    texts = [(b.text, b.weight) for b in body if isinstance(b, TextBlock)]
    assert texts[:2] == [("@Ana @Bo", None), ("Check the draft", "Bolder")], f"Teams: {texts}"
