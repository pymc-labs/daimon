"""The model search on a Teams agent's details card: who may ask, and what it answers."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from daimon.adapters.teams import setup_panel as module
from daimon.adapters.teams.card_actions import Actor
from daimon.core.model_switch import ModelPicker
from daimon.core.models_catalog import ModelChoice

TENANT = uuid.uuid4()


def _choice(index: int) -> ModelChoice:
    return ModelChoice(
        id=f"m{index}",
        label=f"Model {index}",
        description=None,
        is_default=False,
        provider="selfhosted",
    )


@pytest.fixture
def seams(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """The verified asker, the roster lookup, ownership and the picker, each replaced."""
    choices = tuple(_choice(i) for i in range(150))
    seam = SimpleNamespace(
        actor=AsyncMock(return_value=Actor("u1", TENANT, False, "chat")),
        owns=AsyncMock(return_value=False),
        picker=AsyncMock(return_value=ModelPicker(choices=choices, current=choices[0].model)),
    )
    monkeypatch.setattr(module, "card_actor", seam.actor)
    monkeypatch.setattr(module, "owns_agent", seam.owns)
    monkeypatch.setattr(module.SetupPanel, "_skill_target", AsyncMock(return_value=MagicMock()))
    monkeypatch.setattr(module.SetupPanel, "_model_picker", seam.picker)
    return seam


async def _search(query: str = "model 14") -> list[tuple[str, str]]:
    ctx = MagicMock()
    ctx.activity.value.dataset = "daimon.models:agent:Helper"
    ctx.activity.value.query_text = query
    runtime: Any = MagicMock()
    answer = await module.SetupPanel(runtime).on_search(ctx)
    return [(r.title, r.value) for r in answer.value.results]


async def test_an_owner_finds_a_model_past_what_the_card_lists(seams: SimpleNamespace) -> None:
    """The matches of the typed text, from the whole offer, for the agent's owner."""
    seams.owns.return_value = True
    found = await _search()
    assert [value for _, value in found] == [f"selfhosted:m{i}" for i in (14, *range(140, 150))]


async def test_an_admin_who_does_not_own_the_agent_finds_models_too(
    seams: SimpleNamespace,
) -> None:
    """The card's own rule: an admin edits any agent's settings."""
    seams.actor.return_value = Actor("u1", TENANT, True, "chat")
    assert [value for _, value in await _search()][0] == "selfhosted:m14"
    seams.owns.assert_not_awaited()


@pytest.mark.parametrize("verified", [False, True])
async def test_only_a_verified_admin_or_owner_gets_models(
    seams: SimpleNamespace, verified: bool
) -> None:
    """An unverified asker, or a member who does not own the agent, gets nothing."""
    seams.actor.return_value = Actor("u1", TENANT, False, "chat") if verified else None
    assert await _search() == []
    seams.picker.assert_not_awaited()
