"""Answering a press where the person looks.

In a direct message the pressed message itself changes: nobody else is there to hide the
answer from, and a private notice beside it is one more thing to read and dismiss. In a
server others read that message, so the presser alone gets a notice.

`tests/test_press_in_dm.py` keeps every path a direct message can reach on these helpers.
"""

from __future__ import annotations

from typing import Any

import structlog
from daimon.adapters.discord.card import is_card_message, notice_card
from daimon.core.posted_controls.confirmation import NOT_ANSWERED_FOOTER, NOT_ANSWERED_HEADLINE

import discord

__all__ = ["acknowledge", "pressed_in_dm", "tell_expired", "tell_presser"]

log = structlog.get_logger(__name__)

#: The line `tell_presser` adds to a card, so the next one replaces it.
LINE_ID = 90_001
#: Ends the message's own words where the line starts; it shows as nothing.
_LINE_MARK = "\N{INVISIBLE SEPARATOR}"
_NONE = discord.AllowedMentions.none()


def pressed_in_dm(interaction: discord.Interaction[Any]) -> discord.Message | None:
    """The message pressed in a direct message; None in a server, or for a command."""
    return interaction.message if interaction.guild_id is None else None


async def acknowledge(interaction: discord.Interaction[Any]) -> None:
    """Take the press before slow work; `tell_presser` or an edit of the message follows."""
    if pressed_in_dm(interaction) is not None:
        await interaction.response.defer()
    else:
        await interaction.response.defer(ephemeral=True, thinking=True)


async def tell_presser(
    interaction: discord.Interaction[Any],
    text: str,
    *,
    title: str | None = None,
    done: bool = False,
    card: discord.ui.LayoutView | None = None,
) -> None:
    """Say `text` to the presser: under the pressed message in a direct message, which keeps
    its buttons, and in a server as a notice only they see. `done` is for the last word of a
    form that worked: the message then loses its buttons. `card` is for a message nobody else
    sees: that card is drawn with the line, whatever the message shows by now."""
    if card is not None or pressed_in_dm(interaction) is not None:
        try:
            if not interaction.response.is_done():
                await interaction.response.defer()
            if card is not None:
                _put_line(card, text, done=done)
                edit: dict[str, Any] = {"view": card}
            else:
                # The message as it is now. It may have changed since the press (an answer, a
                # card redrawn), and the one the press carries would bring the old words back.
                edit = _with_line(await interaction.original_response(), text, done=done)
            await interaction.edit_original_response(**edit, allowed_mentions=_NONE)
            return
        except discord.HTTPException as err:  # too long with the line, or already deleted
            log.info("discord.press.line_not_shown", status=err.status, code=err.code)
    notice = notice_card(text, title=title)
    if interaction.response.is_done():
        await interaction.followup.send(view=notice, ephemeral=True, allowed_mentions=_NONE)
    else:
        await interaction.response.send_message(view=notice, ephemeral=True, allowed_mentions=_NONE)


async def tell_expired(interaction: discord.Interaction[Any], text: str) -> None:
    """A press on a question of Daimon's that ran out of time.

    In a direct message the question itself says so and loses its buttons, whenever it
    expired; in a server the presser gets `text` as a notice, as before."""
    if pressed_in_dm(interaction) is None:
        await tell_presser(interaction, text)
    else:
        words = f"**{NOT_ANSWERED_HEADLINE}**\n{NOT_ANSWERED_FOOTER}"
        await tell_presser(interaction, words, done=True)


def _with_line(message: discord.Message, text: str, *, done: bool) -> dict[str, Any]:
    """The edit that shows `message` as it is with `text` under it, and no earlier line."""
    if not is_card_message(message):
        own = message.content.partition(_LINE_MARK)[0]
        return {"content": f"{own}{_LINE_MARK}\n\n{text}", **({"view": None} if done else {})}
    view = discord.ui.LayoutView.from_message(message, timeout=None)
    _put_line(view, text, done=done)
    # A finished view is sent but not listened to: the buttons keep the callbacks they have.
    view.stop()
    return {"view": view}


def _put_line(view: discord.ui.LayoutView, text: str, *, done: bool) -> None:
    """Put `text` under a card, in place of an earlier line.

    When `done` its buttons go, and the separator before them."""
    card = next((c for c in view.children if isinstance(c, discord.ui.Container)), view)
    for earlier in [c for c in card.children if c.id == LINE_ID]:
        card.remove_item(earlier)
    if done:
        for gone in [
            c for c in card.children if isinstance(c, (discord.ui.ActionRow, discord.ui.Separator))
        ]:
            card.remove_item(gone)
    card.add_item(discord.ui.TextDisplay(text, id=LINE_ID))
