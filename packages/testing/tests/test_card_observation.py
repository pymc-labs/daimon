"""The card observer reads the turn card's phase from its shape, not a colour."""

from __future__ import annotations

import json

import pytest
from daimon.adapters.discord.embed import card_content, to_embed_data
from daimon.core.turn.card_state import CardState, TurnPhase
from daimon.testing.card_observation import (
    _delivered_state,  # pyright: ignore[reportPrivateUsage]
)


def _card(phase: TurnPhase, **state: str) -> str:
    data = to_embed_data(
        CardState(phase=phase, agent_name="Atlas", started_at=100.0, **state), now=165.0
    )
    return json.dumps({"content": card_content(data), "embeds": []})


@pytest.mark.parametrize(
    ("payload", "phase", "expected"),
    [
        (_card(TurnPhase.THINKING), "running", "progress"),
        (_card(TurnPhase.TOOL_RUNNING), "terminal", "progress"),
        (_card(TurnPhase.DONE, cost_str="$0.01"), "terminal", "finalized"),
        (_card(TurnPhase.DONE, cost_str="$0.01"), "running", None),
        (_card(TurnPhase.ERROR, notice_title="Stopped."), "terminal", "finalized"),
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
