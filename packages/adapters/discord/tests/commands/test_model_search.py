"""`/model`: the search past the 25 options a select holds."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import discord
from daimon.adapters.discord.commands import model as model_command
from daimon.adapters.discord.model_search import SEARCH_LABEL, ModelSearchModal
from daimon.core.thread_model_flow import ThreadOption, ThreadOptions

_OPTIONS = (ThreadOption("GPT-6", "openai:gpt-6"), ThreadOption("Agent default", "default"))


def _search_buttons(view: discord.ui.View) -> list[discord.ui.Item[discord.ui.View]]:
    return [i for i in view.children if getattr(i, "label", None) == SEARCH_LABEL]


async def test_the_picker_offers_search_only_when_the_list_was_cut() -> None:
    """A list that fits has no Search button; a cut one has it, and a miss is noted."""
    whole = model_command._ModelPicker(
        MagicMock(), MagicMock(), ThreadOptions(_OPTIONS), MagicMock()
    )  # pyright: ignore[reportPrivateUsage]
    assert not _search_buttons(whole)
    cut = model_command._ModelPicker(  # pyright: ignore[reportPrivateUsage]
        MagicMock(), MagicMock(), ThreadOptions(_OPTIONS, more=True), MagicMock()
    )
    assert _search_buttons(cut)
    missed = model_command._ModelPicker(  # pyright: ignore[reportPrivateUsage]
        MagicMock(), MagicMock(), ThreadOptions(_OPTIONS[1:], more=True), MagicMock(), "zzz"
    )
    assert missed.none_matched, "only the agent's own default is left"


async def test_a_submitted_search_redraws_the_menu_with_the_matches() -> None:
    """The form's text goes to the same picker the command builds, as the query."""
    cog = MagicMock()
    shown = model_command._ModelPicker(  # pyright: ignore[reportPrivateUsage]
        MagicMock(), MagicMock(), ThreadOptions(_OPTIONS), MagicMock()
    )
    cog.picker = AsyncMock(return_value=shown)
    picker = model_command._ModelPicker(  # pyright: ignore[reportPrivateUsage]
        cog, "place", ThreadOptions(_OPTIONS, more=True), MagicMock(), text="Pick."
    )
    modal = ModelSearchModal("", picker._searched)  # pyright: ignore[reportPrivateUsage]
    modal.query._value = " gpt "  # pyright: ignore[reportPrivateUsage]
    interaction = MagicMock()
    order: list[str] = []
    interaction.response.defer = AsyncMock(side_effect=lambda: order.append("defer"))
    interaction.edit_original_response = AsyncMock()
    cog.picker.side_effect = lambda *args: order.append("picker") or shown
    await modal.on_submit(interaction)
    assert order == ["defer", "picker"], "answered before the database is read"
    assert cog.picker.await_args.args[1:] == ("place", "gpt", "Pick.")
    assert interaction.edit_original_response.await_args.kwargs["view"] is shown


async def test_an_expired_picker_goes_away_in_a_dm_and_only_loses_its_menus_in_a_server() -> None:
    """The person opened it; in a private chat nothing is left to tidy up for anyone else."""
    for guild_id, deleted in ((None, True), (77, False)):
        shown = MagicMock(guild_id=guild_id)
        shown.delete_original_response = AsyncMock()
        shown.edit_original_response = AsyncMock()
        picker = model_command._ModelPicker(  # pyright: ignore[reportPrivateUsage]
            MagicMock(), MagicMock(), ThreadOptions(_OPTIONS), shown
        )
        await picker.on_timeout()
        assert shown.delete_original_response.await_count == int(deleted)
        assert shown.edit_original_response.await_count == int(not deleted)
