"""Discord renderer for a `PostedCard`, on the editing side.

The Discord bot process (worker VM) re-renders a posted card in place once
the form comes back; the MCP process (Cloud Run) posted it in the first
place. The two cannot import each other (import-linter's independence
contract), and `daimon.core.posted_controls` deliberately carries no Discord
SDK type, so each side owns a copy of this translation —
`daimon.adapters.mcp.tools.discord._posted_card` is the other one. The two
bodies are byte-identical on purpose and
`tests/parity/test_posted_card_renderer_parity.py` is the executable guard:
a divergent copy here would silently desync what a user sees when the card
is posted from what they see the moment it is edited, with nothing raising.

A `Container`, `TextDisplay` or `Separator` cannot live in a plain
`discord.ui.View` — those are components-v2 items — so `LayoutView` is the
only view type built here. That is also why the card carries no message
`content`: a components-v2 message may not have any, and a components-v2
message can never be edited back to a classic view.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from daimon.core.card_text import discord_literal
from daimon.core.posted_controls import CardButton, PostedCard

import discord

__all__ = ["build_card_view"]


def _build_card_button(button: CardButton) -> discord.ui.Button[discord.ui.LayoutView]:
    """One `CardButton` as a real button.

    A link button carries a url and nothing else; a form button carries the
    request token's `custom_id`, which is what the bot process matches its
    `DynamicItem` template against on a click.
    """
    if button.url is not None:
        return discord.ui.Button(label=button.label, url=button.url)
    plain = button.style == "secondary"
    style = discord.ButtonStyle.secondary if plain else discord.ButtonStyle.primary
    return discord.ui.Button(style=style, label=button.label, custom_id=button.custom_id)


def _card_footer(card: PostedCard) -> str | None:
    """The card's footer as Discord renders it, or `None` when it has none.

    Only the `requested` footer is a template: it names the requester as a
    mention and the expiry as a short-time timestamp ("Expires 15:42." in the
    reader's own clock), both of which are Discord spellings core cannot
    produce. Every other state's footer is final text.
    """
    if card.footer is None:
        return None
    if card.state != "requested":
        return card.footer
    if card.requester_platform_user_id is None or card.expires_at_unix is None:
        raise ValueError("a requested card must carry a requester and an expiry")
    return card.footer.format(
        requester=f"<@{card.requester_platform_user_id}>",
        expires=f"<t:{card.expires_at_unix}:t>",
    )


def build_card_view(
    card: PostedCard,
    *,
    button_factory: Callable[[CardButton], discord.ui.Item[Any]] | None = None,
) -> discord.ui.LayoutView:
    """Render one `PostedCard` as the V2 `LayoutView` Discord posts and edits.

    Component order is a contract: the bolded headline, the facts as one
    subtext block, then — only when the card has buttons — one action row,
    then the footer as subtext. An invisible separator sits between each
    pair, so the title, body, buttons and footer each get their own gap.
    No state wears an accent colour (a Daimon card has no stripe): the
    headline emoji and words are the state marker.

    The optional factory wraps persistent buttons owned by a registered SDK
    dynamic item and batches them into rows of five. The renderer binds no
    closures or authority to those buttons; ordinary cards retain one row.
    """
    container: discord.ui.Container[discord.ui.LayoutView] = discord.ui.Container()
    container.add_item(discord.ui.TextDisplay(f"**{card.headline}**"))
    if card.facts:
        container.add_item(discord.ui.Separator(visible=False))
        # Other people's text is escaped, so Discord shows it as written.
        facts = (discord_literal(f) if card.literal else f for f in card.facts)
        container.add_item(discord.ui.TextDisplay("\n\n".join(f"-# {fact}" for fact in facts)))
    if card.buttons:
        container.add_item(discord.ui.Separator(visible=False))
        row_size = 5 if button_factory is not None else len(card.buttons)
        for offset in range(0, len(card.buttons), row_size):
            action_row: discord.ui.ActionRow[discord.ui.LayoutView] = discord.ui.ActionRow()
            for button in card.buttons[offset : offset + row_size]:
                action_row.add_item(
                    button_factory(button)
                    if button_factory is not None
                    else _build_card_button(button)
                )
            container.add_item(action_row)
    footer = _card_footer(card)
    if footer is not None:
        container.add_item(discord.ui.Separator(visible=False))
        container.add_item(discord.ui.TextDisplay(f"-# {footer}"))
    view = discord.ui.LayoutView(timeout=None)
    view.add_item(container)
    return view
