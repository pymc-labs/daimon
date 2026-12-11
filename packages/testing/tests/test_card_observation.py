"""The card observer reads the turn card's phase from its shape, not a colour."""

from __future__ import annotations

import json

import pytest
from daimon.adapters.discord.embed import card_content, to_embed_data
from daimon.core.turn.card_state import CardState, TurnPhase
from daimon.testing.card_observation import (
    _delivered_state,  # pyright: ignore[reportPrivateUsage]
)


def _plain(phase: TurnPhase, **state: str) -> str:
    """The turn card as plain text, as cards in flight at a deploy still show."""
    data = to_embed_data(
        CardState(phase=phase, agent_name="Atlas", started_at=100.0, **state), now=165.0
    )
    return json.dumps({"content": card_content(data), "embeds": []})


def _card(phase: TurnPhase, **state: str) -> str:
    """The turn card as Daimon posts it: a card, its text in the container, Stop under it."""
    data = to_embed_data(
        CardState(phase=phase, agent_name="Atlas", started_at=100.0, **state), now=165.0
    )
    stop = {"type": 1, "components": [{"type": 2, "label": "Stop", "custom_id": "x"}]}
    container = {
        "type": 17,
        "components": [{"type": 10, "content": card_content(data)}, {"type": 14}, stop],
    }
    return json.dumps({"content": "", "embeds": [], "flags": 1 << 15, "components": [container]})


@pytest.mark.parametrize(
    ("payload", "phase", "expected"),
    [
        (_card(TurnPhase.THINKING), "running", "progress"),
        (_card(TurnPhase.TOOL_RUNNING), "terminal", "progress"),
        (_card(TurnPhase.DONE, cost_str="$0.01"), "terminal", "finalized"),
        (_card(TurnPhase.DONE, cost_str="$0.01"), "running", None),
        (_card(TurnPhase.ERROR, notice_title="Stopped."), "terminal", "finalized"),
        (_plain(TurnPhase.THINKING), "running", "progress"),
        (_plain(TurnPhase.DONE, cost_str="$0.01"), "terminal", "finalized"),
        (json.dumps({"content": "The answer.\n-# 1m 5s", "embeds": []}), "terminal", "finalized"),
        (json.dumps({"content": "", "embeds": [{"title": "Working on it…"}]}), "running", None),
        (json.dumps({"content": "", "embeds": []}), "terminal", None),
    ],
)
def test_turn_card_phase_comes_from_its_shape(
    payload: str, phase: str, expected: str | None
) -> None:
    assert _delivered_state(payload, phase, deleted=False) == expected  # type: ignore[arg-type]


def test_a_deleted_card_is_finalized_only_at_the_end() -> None:
    payload = _card(TurnPhase.THINKING)
    assert _delivered_state(payload, "terminal", deleted=True) == "finalized"
    assert _delivered_state(payload, "running", deleted=True) is None
