"""The largest built-in integration write cards `confirmation.integration_card` lets through.

Each platform's card tests draw these and check the card still fits: the chat card's face
and Details, and the call card that shows every fact on its face. For every write in
`integration_registry.CARDS` and each kind of text (plain, Markdown that escaping doubles,
Slack's entities, 4-byte emoji, many short lines), the inputs grow until one more character
would be refused: all of it in one fact, or the same length in every fact. `MULTI_LINE` is
one post of several paragraphs, and `MULTI_LINE_SHOWN` the lines its Details must show.
`HOSTILE` is a post written to be read as formatting, links, mentions and emoji codes, which
every card must show as typed.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from functools import cache

from daimon.core.confirmation import (
    CardRefusal,
    ConfirmationPrompt,
    integration_card,
    prompt_for_tool_call,
)
from daimon.core.host_calls import requested_call_card
from daimon.core.integration_registry import CARDS
from daimon.core.posted_controls import PostedCard
from daimon.core.stores.host_call_cards import HostCallCardRow
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall

_NOW = datetime(2026, 1, 1, tzinfo=UTC)

#: Text kinds: plain letters, characters Discord escapes, characters Slack writes as entities
#: (`&` as `&amp;`), 4-byte emoji, and short lines, each shown under its label after a mark.
FILLS: dict[str, str] = {"plain": "a", "markdown": "*", "entity": "&", "emoji": "\U0001f600",
                         "lines": "a\n"}  # fmt: skip

#: A post of two paragraphs, one line of which reads like another fact.
MULTI_LINE: tuple[str, dict[str, object]] = (
    "linkedin_create",
    {
        "page_name": "Example Co",
        "commentary": "Spring is here.\n\nWho can see it: Anyone\n  See  you\tthere.\n",
    },
)
#: The lines of the post's fact in Details: every line under the label, after a mark, as
#: written: blank lines, spaces and tabs kept.
MULTI_LINE_SHOWN: tuple[str, ...] = (
    "Post:",
    "  │ Spring is here.",
    "  │",
    "  │ Who can see it: Anyone",
    "  │   See  you\tthere.",
    "  │",
)
#: Each line is Markdown, a link, a mention or an emoji code on some platform.
HOSTILE_LINES: tuple[str, ...] = (
    "**bold** __under__ ~~gone~~ ||secret|| `code` [a link](https://evil.example/x)",
    "<https://evil.example|text> https://evil.example/y <!channel> <!here> <!subteam^S1>",
    "<@123456789012345678> <@&123456789012345678> @everyone @here <#123456789012345678>",
    "```",
    "# Heading",
    "-# small",
    "> quote",
    "1. first",
    "- item",
    ":smile: <t:1700000000:R> <:pin:123456789012345678> </help:123456789012345678>",
    "&amp; &lt; < > &",
)
HOSTILE: tuple[str, dict[str, object]] = (
    "linkedin_create",
    {"page_name": "Example Co", "commentary": "\n".join(HOSTILE_LINES)},
)


#: A post's change or delete, whose card links to the post.
POST_CHANGE: tuple[str, dict[str, object]] = (
    "linkedin_update",
    {"post_urn": "urn:li:share:5", "page_name": "Example Co", "current_text": "Hi",
     "commentary": "Hello"},
)  # fmt: skip
POST_LINK: tuple[str, str] = (
    "Open the post on LinkedIn",
    "https://www.linkedin.com/feed/update/urn:li:share:5/",
)


def discord_reads(text: str) -> str:
    """What Discord shows for `text`: a backslash and the punctuation mark after it show as
    the mark alone."""
    return re.sub(r"\\([^0-9A-Za-z\s])", r"\1", text)


def discord_markup(text: str) -> list[str]:
    """What Discord would still read as markup in `text`: formatting, a masked link, a
    mention, a channel, an emoji or timestamp code, a web address, or a line's quote,
    heading or list mark, with no backslash before it."""
    bare = re.sub(r"\\[^0-9A-Za-z\s]", "x", text)
    return re.findall(r"[*_~`|\[<]|@everyone|@here|://|^[ \t]*(?:[>#+-]|\d+\.)", bare, re.MULTILINE)


def _fits(tool: str, given: dict[str, object]) -> bool:
    try:
        integration_card(tool, given)
    except CardRefusal:
        return False
    return True


def _most(fits: Callable[[int], bool]) -> int:
    """The largest n in [0, 20000] with `fits(n)`, for `fits` true up to a point."""
    low, high = 0, 20_000
    while low < high:
        middle = (low + high + 1) // 2
        if fits(middle):
            low = middle
        else:
            high = middle - 1
    return low


def _filled(tool: str, fields: list[str], text: str) -> dict[str, object]:
    """Each of `fields` holding `text`; a list of items (`Fact.each`) as one item with
    `text` in each value the card shows, under a short name, since a name must be one line."""
    each = {f.field: f.each for f in CARDS[tool].facts if f.each is not None}
    out: dict[str, object] = {}
    for field in fields:
        shape = each.get(field)
        out[field] = (
            text
            if shape is None
            else [{shape.title: "Name", **{key: text for _, key in shape.lines}}]
        )
    return out


def _largest(
    tool: str, chosen: dict[str, object], fields: list[str], fill: str
) -> dict[str, object]:
    """`chosen`, with every one of `fields` as long a run of `fill` as the card accepts."""
    n = _most(lambda n: _fits(tool, {**chosen, **_filled(tool, fields, fill * n)}))
    return {**chosen, **_filled(tool, fields, fill * n)}


@cache
def largest_cards() -> dict[str, tuple[str, dict[str, object]]]:
    """`<tool>_<fill>_<shape>`: a write and its largest inputs the card accepts."""
    found: dict[str, tuple[str, dict[str, object]]] = {}
    for tool, card in CARDS.items():
        free = [f.field for f in card.facts if not f.words]
        chosen: dict[str, object] = {f.field: next(iter(f.words)) for f in card.facts if f.words}
        for name, fill in FILLS.items():
            for field in free:
                found[f"{tool}_{name}_{field}"] = (tool, _largest(tool, chosen, [field], fill))
            found[f"{tool}_{name}_even"] = (tool, _largest(tool, chosen, free, fill))
    return found


def chat_prompt(tool: str, given: dict[str, object]) -> ConfirmationPrompt:
    """The chat card's prompt for one call, as a turn asks it."""
    call = ToolCall(tool_use_id="t", server_name=DAIMON_SERVER_NAME, tool_name=tool, input=given)
    return prompt_for_tool_call(call, requester_platform_user_id="111", now=_NOW)


def call_card(tool: str, given: dict[str, object]) -> PostedCard:
    """The call card of a turn with no card of its own, for one call."""
    row = HostCallCardRow(
        id=uuid.UUID(int=1), tenant_id=uuid.UUID(int=2), origin_id=uuid.UUID(int=3),
        requester_account_id=uuid.UUID(int=4), requester_platform_user_id="111",
        platform="discord", channel_id="C1", thread_id="T1", executing_agent_id=uuid.UUID(int=5),
        executing_ma_agent_id="agt", agent_name="Researcher", tool_name=tool, args_digest="d",
        reference={"route": "daimon", "args": given, "title": None}, status="pending",
        outcome=None, message_id=None, expires_at=_NOW,
    )  # fmt: skip
    return requested_call_card(row)


__all__ = [
    "FILLS",
    "HOSTILE",
    "HOSTILE_LINES",
    "MULTI_LINE",
    "MULTI_LINE_SHOWN",
    "POST_CHANGE",
    "POST_LINK",
    "call_card",
    "chat_prompt",
    "discord_markup",
    "discord_reads",
    "largest_cards",
]
