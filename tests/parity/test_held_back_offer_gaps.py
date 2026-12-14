"""Executable record of where the held-back offer differs by chat app, and why.

When a room's answer leaves out something its asker could read in their own place, one
rule says what the room offers (`private_answer.held_back_offer`): "Private answer (only
me)" where the chat app answers the asker alone where they asked, else "Start private
conversation (in DM)", which asks the same question again as a new DM turn. No chat app answers
a turn to the asker alone in place: that needs a turn output that posts privately (a
Discord ephemeral follow-up, a Slack ephemeral message), which no adapter has. Discord
starts the DM conversation. Slack's turns are not placed for tools, so no history read in a
Slack room reads more than any place does and nothing is held back there; Teams is out of
scope. The web app and AI apps are the person's own places, with nothing to hold back.
No database -- this is a scope check.
"""

from __future__ import annotations

from daimon.adapters.discord import private_answer as discord_offer
from daimon.core.platform_words import WORDS
from daimon.core.private_answer import (
    ANSWERS_IN_PLACE,
    IN_DM,
    NO_OFFER,
    STARTS_IN_DM,
    held_back_offer,
)

NO_OFFER_BECAUSE = {
    "slack": (
        "tools called from a Slack room are not tied to a place, so the history search answers"
        " there as a place outside every Space: nothing is held back, so there is nothing to offer"
    ),
    "teams": "out of scope: Teams has no offer card and no DM start for a held-back answer",
}
"""Each chat app with no offer (`private_answer.NO_OFFER`), and why."""


def test_every_chat_app_has_an_offer_or_a_recorded_reason() -> None:
    apps = {*WORDS, "teams"}
    offered = {app for app in apps if held_back_offer(app) is not None}
    assert offered == set(STARTS_IN_DM) | set(ANSWERS_IN_PLACE)
    assert apps - offered == NO_OFFER == set(NO_OFFER_BECAUSE), "an app with no offer says why"


def test_no_chat_app_answers_in_place_and_discord_starts_the_dm_conversation() -> None:
    assert not ANSWERS_IN_PLACE
    assert held_back_offer("discord") == IN_DM
    assert discord_offer.BUTTON_LABEL == "Start private conversation (in DM)"
