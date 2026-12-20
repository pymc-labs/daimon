"""Executable record: Discord, Slack and Teams offer the same models for the same search.

All three read a conversation's model options from `thread_options`, so one typed text finds
the same models, in the same order, with the agent's own default last, on each. They differ
only in how a platform shows them and in how many it holds (Discord 25, Slack and Teams 100).
If a platform stops asking the shared flow, update this record rather than deleting it.
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from daimon.adapters.discord.commands import model as discord_model
from daimon.adapters.slack import thread_model as slack_model
from daimon.adapters.teams import thread_model as teams_model
from daimon.adapters.teams.card_actions import Actor
from daimon.core import thread_model_flow as flow
from daimon.core.model_switch import ModelPicker
from daimon.core.models_catalog import ModelChoice

_CHOICES = tuple(
    ModelChoice(
        id=f"m{i}", label=f"Model {i}", description=None, is_default=False, provider="selfhosted"
    )
    for i in range(150)
)


@pytest.fixture(autouse=True)
def _offer(monkeypatch: pytest.MonkeyPatch) -> None:
    picker = ModelPicker(choices=_CHOICES, current=_CHOICES[0].model)
    monkeypatch.setattr(flow.channel_backend, "backend_selection_enabled", lambda _turn: True)
    monkeypatch.setattr(flow, "thread_model_picker", AsyncMock(return_value=picker))


async def _discord(query: str, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    monkeypatch.setattr(discord_model, "is_guild_admin", AsyncMock(return_value=False))
    monkeypatch.setattr(discord_model, "_pick_in", AsyncMock(return_value=MagicMock()))
    monkeypatch.setattr(
        discord_model, "_runtime_of", lambda _i: SimpleNamespace(settings=MagicMock())
    )
    place = SimpleNamespace(thread=None)
    view = await discord_model.ModelCog.picker(MagicMock(), MagicMock(), place, query)  # type: ignore[arg-type]
    assert view is not None
    return [o.value for o in view.children[0].options]  # type: ignore[attr-defined]


async def _slack(query: str, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    monkeypatch.setattr(slack_model, "build_thread_pick", AsyncMock(return_value=MagicMock()))
    payload = {
        "team": {"id": "T1"},
        "user": {"id": "U1"},
        "channel": {"id": "C1"},
        "block_id": "thread_model:1700.1",
        "value": query,
    }
    answer = await slack_model.thread_model_suggestions(MagicMock(), payload)
    return [o["value"] for g in answer["option_groups"] for o in g["options"]]


async def _teams(query: str, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    actor = Actor("u1", uuid.uuid4(), False, "19:c@thread.tacv2;messageid=1")
    monkeypatch.setattr(teams_model, "card_actor", AsyncMock(return_value=actor))
    monkeypatch.setattr(teams_model, "_pick_for", AsyncMock(return_value=MagicMock()))
    ctx: Any = MagicMock()
    ctx.activity.conversation.conversation_type = "channel"
    ctx.activity.value.query_text = query
    answer = await teams_model.ThreadModelActions(MagicMock()).on_search(ctx)
    return [r.value for r in answer.value.results]


@pytest.mark.parametrize("query", ["model 14", "MODEL 7", "m149", "zzz"])
async def test_the_same_search_finds_the_same_models_on_each_platform(
    query: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Same matches, same order, the agent's own default last."""
    found = [await show(query, monkeypatch) for show in (_discord, _slack, _teams)]
    assert found[0] == found[1] == found[2], "one answer for all three"
    assert found[0][-1] == "default", "the agent's own default is last"
    assert (len(found[0]) > 1) == (query != "zzz"), "a miss leaves only the default"


async def test_without_a_search_discord_shows_25_and_slack_and_teams_100(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The lists differ only in how many the platform holds, and start the same."""
    discord = await _discord("", monkeypatch)
    slack = await _slack("", monkeypatch)
    teams = await _teams("", monkeypatch)
    assert (len(discord), len(slack), len(teams)) == (25, 100, 100)
    assert slack[:24] == discord[:24] == teams[:24], "the same first models"
