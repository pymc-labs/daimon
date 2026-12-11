"""Daimon's Discord card: one container with no stripe, as a `LayoutView`.

Every message of Daimon's own in Discord (a notice, a confirmation, a setup
step) is built here, from `daimon.core.discord_card`'s layout. A card is a
Components V2 message: it carries no `content` and no embeds, and once sent it
can never be edited back to a classic message, so every later edit of it sends
a card again (`card_edit`).

Buttons ride inside the card, after a separator, as action rows.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any

from daimon.core.discord_card import card_blocks

import discord

__all__ = ["CardView", "card_container", "card_edit", "card_rows", "card_view", "notice_card"]

Container = discord.ui.Container[discord.ui.LayoutView]
Row = discord.ui.ActionRow[discord.ui.LayoutView]

#: Discord fits five buttons, or one select, in an action row.
_ROW_WIDTH = 5


class CardView(discord.ui.LayoutView):
    """A card's view; a plain `LayoutView` that sites may subclass for callbacks."""


def card_rows(items: Iterable[discord.ui.Item[Any]]) -> list[Row]:
    """Buttons and selects as action rows: a select alone, up to five buttons together."""
    rows: list[Row] = []
    current: Row | None = None
    for item in items:
        is_select = not isinstance(item, discord.ui.Button)
        if is_select or current is None or len(current.children) >= _ROW_WIDTH:
            current = discord.ui.ActionRow()
            rows.append(current)
        current.add_item(item)
        if is_select:
            current = None
    return rows


def card_container(
    text: str | None = None,
    *,
    title: str | None = None,
    fields: Sequence[tuple[str, str]] = (),
    footer: str | None = None,
    controls: Sequence[discord.ui.Item[Any]] = (),
) -> Container:
    """The card's container: its text blocks, then ``controls`` after a separator."""
    children: list[discord.ui.Item[discord.ui.LayoutView]] = [
        discord.ui.TextDisplay(block)
        for block in card_blocks(text, title=title, fields=fields, footer=footer)
    ]
    if controls:
        children.append(discord.ui.Separator())
        children.extend(controls)
    return discord.ui.Container(*children)


def card_view(
    text: str | None = None,
    *,
    title: str | None = None,
    fields: Sequence[tuple[str, str]] = (),
    footer: str | None = None,
    controls: Sequence[discord.ui.Item[Any]] = (),
    view: discord.ui.LayoutView | None = None,
    timeout: float | None = None,
) -> discord.ui.LayoutView:
    """A card as a `LayoutView`; pass ``view`` to fill a subclass that owns callbacks.

    ``controls`` are action rows (`card_rows`) or other V2 items.
    """
    target = view if view is not None else CardView(timeout=timeout)
    target.add_item(
        card_container(text, title=title, fields=fields, footer=footer, controls=controls)
    )
    return target


def notice_card(text: str, *, title: str | None = None) -> discord.ui.LayoutView:
    """One system notice, sent on its own, so it never reads as the agent's words."""
    return card_view(text, title=title)


def card_edit(view: discord.ui.LayoutView) -> dict[str, Any]:
    """Keyword arguments that edit any message into ``view``.

    A V2 message may hold no content or embeds, and an edit leaves both as they
    were unless told, so the edit clears them.
    """
    return {"view": view, "content": None, "embeds": []}
