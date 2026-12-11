"""How a Daimon card reads in Discord: the one layout every Discord card uses.

A Daimon card in Discord is a Components V2 container with no accent colour,
so it draws no stripe down its side. This module holds the text layout of that
card and the raw component payload for code that posts without discord.py;
the Discord bot (`daimon.adapters.discord.card`) and the MCP server
(`daimon.adapters.mcp.tools.discord._card`) wrap the same blocks in
discord.py objects. No Discord SDK import here.

`tests/parity/test_discord_cards_no_stripe.py` keeps every Discord path on
this layout: no embeds, no accent colours.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Final, cast

#: Discord's message flag for a Components V2 message (`IS_COMPONENTS_V2`).
COMPONENTS_V2_FLAG: Final = 1 << 15

#: Discord caps the text of all of a V2 message's text displays at 4,000
#: characters; this leaves room for the buttons' labels and a later footer.
CARD_TEXT_BUDGET: Final = 3800

_TITLE_MAX: Final = 256
_FOOTER_MAX: Final = 500
_ELLIPSIS: Final = "…"

#: Component types (https://docs.discord.com/developers/components/reference).
_CONTAINER: Final = 17
_TEXT_DISPLAY: Final = 10


def _clip(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[: limit - 1] + _ELLIPSIS


def card_blocks(
    text: str | None = None,
    *,
    title: str | None = None,
    fields: Sequence[tuple[str, str]] = (),
    footer: str | None = None,
) -> list[str]:
    """The card's text blocks, in order, each one text display.

    The title is a small heading over the body, each field a bold name over its value, the
    footer small grey text: at most three blocks. They are clipped so the
    whole card stays within `CARD_TEXT_BUDGET`; the body gives way first.
    """
    head = f"### {_clip(title.strip(), _TITLE_MAX)}" if title and title.strip() else None
    body = text.strip() if text and text.strip() else None
    # All fields share one block, so a card is at most three text displays.
    field_block = "\n\n".join(f"**{name}**\n{value}" for name, value in fields if value)
    foot = "\n".join(f"-# {line}" for line in footer.splitlines() if line.strip()) if footer else ""
    foot = _clip(foot, _FOOTER_MAX)
    field_block = _clip(field_block, max(0, CARD_TEXT_BUDGET - len(foot) - len(head or "") - 2))
    room = CARD_TEXT_BUDGET - sum(len(block) + 1 for block in (head, field_block, foot) if block)
    lead = [head] if head else []
    if body and room > len(_ELLIPSIS) + 1:
        lead.append(_clip(body, room - 1))
    # The title and the body read as one block, as an embed's did.
    blocks: list[str] = ["\n".join(lead)] if lead else []
    if field_block:
        blocks.append(field_block)
    if foot:
        blocks.append(foot)
    return blocks


def card_components(
    text: str | None = None,
    *,
    title: str | None = None,
    fields: Sequence[tuple[str, str]] = (),
    footer: str | None = None,
) -> list[dict[str, Any]]:
    """The card as raw Components V2 JSON, for a REST body with `COMPONENTS_V2_FLAG`."""
    blocks = card_blocks(text, title=title, fields=fields, footer=footer)
    return [
        {
            "type": _CONTAINER,
            "components": [{"type": _TEXT_DISPLAY, "content": block} for block in blocks],
        }
    ]


def card_message_body(
    text: str | None = None,
    *,
    title: str | None = None,
    fields: Sequence[tuple[str, str]] = (),
    footer: str | None = None,
) -> dict[str, Any]:
    """A whole create or edit body: the card, the V2 flag, and no content or embeds."""
    return {
        "flags": COMPONENTS_V2_FLAG,
        "content": None,
        "embeds": [],
        "components": card_components(text, title=title, fields=fields, footer=footer),
    }


def component_text(components: Sequence[Any]) -> list[str]:
    """Every text display's content in a message's components, in order.

    Accepts the raw JSON dicts or discord.py component objects (anything with
    `children`/`components` and `content`), so readers of Daimon's own
    messages see a V2 card's words as they saw an embed's.
    """
    found: list[str] = []
    for component in components:
        if isinstance(component, dict):
            raw = cast(dict[str, Any], component)
            content: object = raw.get("content")
            children: object = raw.get("components")
            accessory: object = raw.get("accessory")
        else:
            content = getattr(component, "content", None)
            children = getattr(component, "children", None) or getattr(
                component, "components", None
            )
            accessory = getattr(component, "accessory", None)
        if isinstance(content, str) and content.strip():
            found.append(content.strip())
        if isinstance(children, list | tuple) and children:
            found.extend(component_text(cast(Sequence[Any], children)))
        if accessory is not None:
            found.extend(component_text([accessory]))
    return found
