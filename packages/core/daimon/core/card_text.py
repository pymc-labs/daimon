"""Other people's text on an approval card, shown exactly as it is written and sent.

A built-in integration's write card shows each value the write sends
(`confirmation.integration_card`), and the person approves what they read. So no value is
read as formatting, a link, a mention or an emoji code on any card, and a value with
characters a card can't show as they will appear is refused before any card.

Each platform draws a value through one function here:

- Discord: `discord_literal`, a backslash before each character that would start Discord's
  Markdown, a mention, a link, a custom emoji or a timestamp. Discord shows a backslash and
  any punctuation mark after it as that mark alone.
- Slack: `slack_literal`, a plain-text object with emoji codes off and `&`, `<` and `>`
  written as `&amp;`, `&lt;` and `&gt;`. Slack parses no formatting, link or mention in
  plain text, and decodes those three entities in any text (Slack's "Formatting message
  text", "Escaping text", read 2026-12-13), so typed `&amp;` shows as `&amp;`. This follows
  Slack's documentation; it was not seen in a live client. Slack's 3,000-character limit on
  one text object counts the encoded text (`slack_size`, `slack_runs`).
- Teams: `teams_literal`, a rich text block. Teams draws a text run without Markdown.

The web app draws text as text, keeping its spaces and line breaks.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Sequence
from typing import Final

#: What Discord reads as markup wherever it stands: emphasis, code, spoilers and strikes
#: (`\\ * _ ~ ` |`), a masked link's `[`, anything in `<…>` (a mention, a channel, a custom
#: emoji, a timestamp, a command), the `@` of `@everyone` and `@here`, and the `:` of a web
#: address, which Discord would make a link.
_DISCORD_ANYWHERE: Final = re.compile(r"[\\*_~`|\[<]|@(?=everyone|here)|:(?=//)")
#: And at the start of a line: a quote, a heading, subtext or a list (`> # - + 1.`).
_DISCORD_LINE_START: Final = re.compile(r"^([ \t]*)([>#+-]|\d+\.)", re.MULTILINE)

#: Invisible format characters a card shows as they will appear. Every other one (a
#: direction control, a zero-width space, a soft hyphen, a byte order mark) is refused.
_SHOWN_FORMAT: Final = frozenset(
    {
        # Zero-width joiner: joins emoji into one (a family, a job, a rainbow flag), and a
        # card draws that one emoji as the vendor will.
        "‍",
        # Zero-width non-joiner: written inside words in Persian and in Indic scripts; a
        # card draws the word as the vendor will.
        "‌",
    }
)
#: Tag characters spell a subdivision flag (England, Scotland, Wales) after a black flag,
#: drawn as that flag. Variation selectors, which pick an emoji's look, are marks, not
#: format characters, so they need no entry here.
_FLAG_TAGS: Final = range(0xE0020, 0xE0080)
#: Control characters, lone surrogates, and the line and paragraph separators, which some
#: cards break a line at and others don't. A line break and a tab are text.
_NEVER_SHOWN: Final = frozenset({"Cc", "Cs", "Zl", "Zp"})


def hidden_characters(text: str) -> bool:
    """Whether `text` holds a character a card can't show as it will appear."""
    for ch in text:
        if ch in "\n\t":
            continue
        kind = unicodedata.category(ch)
        if kind in _NEVER_SHOWN:
            return True
        if kind == "Cf" and ch not in _SHOWN_FORMAT and ord(ch) not in _FLAG_TAGS:
            return True
    return False


def discord_literal(text: str) -> str:
    """`text` as Discord shows it character for character."""
    text = _DISCORD_ANYWHERE.sub(lambda found: f"\\{found.group(0)}", text)
    return _DISCORD_LINE_START.sub(_line_start, text)


def _line_start(found: re.Match[str]) -> str:
    """A backslash before the mark that starts a line; a list's number keeps its digits."""
    space, mark = found.groups()
    return f"{space}{mark[:-1]}\\." if mark.endswith(".") else f"{space}\\{mark}"


#: Slack's documented cap on the characters of one text object.
SLACK_TEXT_LIMIT: Final = 3000
_SLACK_ENTITIES: Final = (("&", "&amp;"), ("<", "&lt;"), (">", "&gt;"))


def slack_encoded(text: str) -> str:
    """`text` with the three characters Slack decodes written as their entities, `&` first
    so no entity is written twice."""
    for char, entity in _SLACK_ENTITIES:
        text = text.replace(char, entity)
    return text


def slack_decoded(text: str) -> str:
    """What Slack shows for `text`: its three entities decoded, `&amp;` last."""
    for char, entity in reversed(_SLACK_ENTITIES):
        text = text.replace(entity, char)
    return text


def _slack_units(char: str) -> int:
    """One character's size in Slack's encoded text, in UTF-16 units: an emoji beyond the
    first plane counts two, whichever way Slack counts."""
    encoded = slack_encoded(char)
    return len(encoded) + sum(1 for c in encoded if ord(c) > 0xFFFF)


def slack_size(text: str) -> int:
    """How much of Slack's text limit `text` takes once encoded (`slack_literal`)."""
    return sum(_slack_units(c) for c in text)


def slack_runs(lines: Sequence[str], limit: int = SLACK_TEXT_LIMIT) -> list[str]:
    """`lines` packed, in order, into as few runs as fit `limit` each once encoded, a run's
    lines joined by line breaks. A line longer than `limit` is cut between characters, so
    no cut falls inside an entity or an emoji."""
    runs: list[str] = []
    for line in lines:
        pieces: list[str] = [""]
        size = 0
        for char in line:
            units = _slack_units(char)
            if size + units > limit:
                pieces.append("")
                size = 0
            pieces[-1] += char
            size += units
        for piece in pieces:
            if runs and slack_size(runs[-1]) + 1 + slack_size(piece) <= limit:
                runs[-1] = f"{runs[-1]}\n{piece}"
            else:
                runs.append(piece)
    return runs


def slack_literal(text: str) -> dict[str, object]:
    """`text` as a Slack text object shown character for character."""
    return {"type": "plain_text", "text": slack_encoded(text), "emoji": False}


def teams_literal(text: str, **style: object) -> dict[str, object]:
    """`text` as a Teams card block shown character for character; `style` is the text's
    (`isSubtle`) or the block's (`spacing`)."""
    block = {k: v for k, v in style.items() if k == "spacing"}
    run = {k: v for k, v in style.items() if k != "spacing"}
    return {
        "type": "RichTextBlock",
        "inlines": [{"type": "TextRun", "text": text, **run}],
        **block,
    }


__all__ = [
    "discord_literal",
    "hidden_characters",
    "SLACK_TEXT_LIMIT",
    "slack_decoded",
    "slack_encoded",
    "slack_literal",
    "slack_runs",
    "slack_size",
    "teams_literal",
]
