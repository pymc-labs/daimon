"""What the card for edits of one file says, and when its watch looks."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

import discord
import pytest
from daimon.adapters.discord.file_edit_card import FileEditCards, card_text, file_edit_view
from daimon.core.stores.file_grants import Card

ASKING = Card(
    id=uuid.UUID(int=1),
    account_id=uuid.UUID(int=2),
    platform_user_id="9",
    channel_id="33",
    message_id="44",
    status="asking",
    end_reason=None,
    file_id="1AbC",
    file_kind="document",
    title="Q4 plan",
    expires_at=None,
    version=1,
    shown_version=0,
    edits={},
)
LIVE = replace(ASKING, status="live", expires_at=datetime.fromtimestamp(1_800_000_000, UTC))


@pytest.mark.parametrize(
    ("title", "shown"),
    [
        ("Q4 plan", "Q4 plan"),
        ("", "Untitled document"),
        ("\u200b\n", "Untitled document"),
        ("one\n\n two\tthree", "one two three"),
        ("a\u202eb\u200bc", "abc"),
        ("x" * 200, "x" * 79 + "…"),
        ("**bold** @everyone <#3>", "\\*\\*bold\\*\\* @\u200beveryone \\<#3>"),
    ],
)
def test_a_title_stays_one_plain_line(title: str, shown: str) -> None:
    first, _, _ = card_text(replace(ASKING, title=title)).partition("\n")
    assert first == f'**Allow edits to the document "{shown}" for 30 minutes?**'


@pytest.mark.parametrize(
    ("reason", "edits", "text"),
    [
        (None, {}, "**Daimon can edit \"Q4 plan\"**|Until <t:1800000000:t>|No edits yet"),
        (None, {"confirmed": 1, "failed": 2, "open": 1},
         "**Daimon can edit \"Q4 plan\"**|Until <t:1800000000:t>|1 edit so far"),
        ("stopped", {"confirmed": 4, "open": 2},
         "**Stopped editing \"Q4 plan\"**|4 edits confirmed.|2 edits are still finishing."),
        ("expired", {}, "**Finished editing \"Q4 plan\"**|No edits confirmed.|Ask again to continue."),
        ("limit", {"confirmed": 98, "uncertain": 2},
         "**Paused editing \"Q4 plan\"**|98 edits confirmed.|Daimon will ask before it continues."
         "|2 edits could not be confirmed. Check the file."),
        ("switched_off", {"confirmed": 1},
         "**Stopped editing \"Q4 plan\"**|1 edit confirmed.|Daimon can't edit files right now."),
        ("agent_changed", {}, "**Stopped editing \"Q4 plan\"**|No edits confirmed."
         "|This agent was changed. Ask again to continue."),
        ("cancelled", {}, "**Not editing \"Q4 plan\"**|Nothing was changed."),
        ("unanswered", {}, "**This request has ended**|Ask again."),
        ("card_lost", {}, "**This request has ended**|Ask again."),
    ],
)  # fmt: skip
def test_each_state_says_what_happened(reason: Any, edits: dict[str, int], text: str) -> None:
    card = replace(LIVE, status="ended" if reason else "live", end_reason=reason, edits=edits)
    assert card_text(card) == text.replace("|", "\n")


def _buttons(card: Card) -> list[tuple[str | None, bool, str | None]]:
    return [
        (item.label, item.disabled, item.url)
        for item in file_edit_view(card).walk_children()
        if isinstance(item, discord.ui.Button)
    ]


def test_only_open_stays_on_an_ended_card_and_nothing_works_before_the_row_knows_it() -> None:
    link = ("Open spreadsheet", False, "https://docs.google.com/spreadsheets/d/1AbC/edit")
    card = replace(ASKING, file_kind="spreadsheet")
    assert card_text(card).startswith('**Allow edits to the spreadsheet "Q4 plan" for')
    assert card_text(card).endswith("same moment, their change can be lost.")
    assert "lost" not in card_text(ASKING)
    assert _buttons(card) == [("Allow", False, None), ("Cancel", False, None), link]
    waiting = replace(card, message_id=None)
    assert _buttons(waiting) == [("Allow", True, None), ("Cancel", True, None), link]
    assert _buttons(replace(card, status="live", expires_at=LIVE.expires_at)) == [
        ("Stop", False, None),
        link,
    ]
    assert _buttons(replace(card, status="ended", end_reason="stopped")) == [link]


async def test_the_watch_looks_only_while_this_process_holds_the_gateway(
    db_session_factory,
) -> None:
    holds = iter([False, True, True])
    reads = 0

    def sessions():
        nonlocal reads
        reads += 1
        if reads == 1:
            raise OSError("database away")
        return db_session_factory()

    cards = FileEditCards(
        discord.Client(intents=discord.Intents.none()),
        sessions,
        process="1",
        servers=lambda: (),
        may_draw=lambda: next(holds),
    )
    naps: list[float] = []

    async def sleep(seconds: float) -> None:
        naps.append(seconds)

    await cards.watch(should_stop=lambda: len(naps) == 3, sleep=sleep)
    assert reads == 2 and naps == [2.0] * 3
