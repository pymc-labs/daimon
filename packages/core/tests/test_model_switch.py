"""The panels' shared model select, switch lines and effort pick."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest
from daimon.core import model_switch
from daimon.core.agent_catalog import provider_efforts
from daimon.core.backend_refusals import refusal_card
from daimon.core.channel_backend import AgentBackendRefused
from daimon.core.model_switch import (
    SELECT_LIMIT,
    ModelPicker,
    ModelSwitchPreview,
    SwitchRefusal,
    refusal_of,
    set_effort,
)
from daimon.core.models_catalog import ModelChoice
from mux.contracts.ids import ModelRef


def _choice(index: int) -> ModelChoice:
    return ModelChoice(
        id=f"m{index}",
        label=f"Model {index}",
        description=None,
        is_default=False,
        provider="openai",
    )


def test_the_select_keeps_the_current_model_within_the_limit() -> None:
    """A long catalog is cut to the select's limit with the current model kept."""
    choices = tuple(_choice(i) for i in range(40))
    picker = ModelPicker(choices=choices, current=choices[39].model)
    shown = picker.limited()
    assert len(shown) == SELECT_LIMIT, "a Discord select holds 25 options"
    assert choices[39] in shown, "the current model stays in the select"


def test_a_query_filters_on_label_or_id_before_the_cap() -> None:
    """A search finds a model past the cap, by label or id, and drops the current one if no match."""
    choices = tuple(_choice(i) for i in range(40))
    picker = ModelPicker(choices=choices, current=choices[0].model)
    assert [c.id for c in picker.limited(query="MODEL 3")] == [f"m{i}" for i in (3, *range(30, 40))]
    assert [c.id for c in picker.limited(query="m39")] == ["m39"], "by id, current not forced"
    assert len(picker.limited(query="model")) == SELECT_LIMIT, "capped after the filter"
    assert picker.limited(query="nothing") == ()


def test_a_short_list_is_shown_whole() -> None:
    """A catalog within the limit is shown as it is."""
    choices = tuple(_choice(i) for i in range(3))
    assert ModelPicker(choices=choices, current=choices[0].model).limited() == choices, "whole"


def test_a_pick_without_a_preview_applies_with_no_lines() -> None:
    """A Claude-to-Claude pick has nothing to say and is allowed."""
    switch = ModelSwitchPreview(
        model=ModelRef(provider="anthropic", id="claude-sonnet-4-6"),
        label="Sonnet",
        before="anthropic",
        preview=None,
    )
    assert switch.lines() == (), "nothing is off"
    assert switch.allowed, "a Claude-to-Claude pick is allowed"


def test_a_refusal_uses_the_shared_line() -> None:
    """Every panel words a refusal from the one table."""
    error = AgentBackendRefused("stale_preview")
    refusal = refusal_of(error, admin=False)
    assert (refusal.line, refusal.action) == refusal_card(error, admin=False), "the shared line"
    assert refusal.reason == "stale_preview", "the reason is kept"


def _effort_service(
    monkeypatch: pytest.MonkeyPatch, *, backend: str | None, editor: bool = True
) -> Any:
    preview = SimpleNamespace(allowed=True, setting_revision=4, digest="d", declared_drops=("x",))
    revision = SimpleNamespace(
        backend=backend,
        model=None,
        profile=None,
        requires=None,
        thread_mode=None,
        effort=None,
        environment=None,
        hosts=None,
    )
    service = SimpleNamespace(
        may_edit=AsyncMock(return_value=editor),
        current=AsyncMock(return_value=revision),
        preview_settings=AsyncMock(return_value=preview),
        set_settings=AsyncMock(),
        efforts=AsyncMock(side_effect=lambda _tenant, backend, _model: provider_efforts(backend)),
    )
    load = AsyncMock(return_value=(SimpleNamespace(tenant_id=None), SimpleNamespace()))
    monkeypatch.setattr(model_switch, "_load", load)
    return service


async def _set(service: Any, effort: str) -> object:
    return await set_effort(
        service,
        cast("Any", None),
        actor=cast("Any", None),
        agent_name="Ada",
        effort=effort,
        admin=False,
    )


async def test_an_effort_pick_keeps_the_model_and_applies_at_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An effort pick writes at the preview's revision, with no digest or drops to accept."""
    service = _effort_service(monkeypatch, backend="openai")
    assert await _set(service, "high") == "high", "the level is kept"
    _agent, settings, revision, _actor = service.set_settings.await_args.args
    assert (settings.effort, revision) == ("high", 4), "at the previewed revision"
    assert service.set_settings.await_args.kwargs == {}, "nothing to consent to"


async def test_an_effort_pick_is_refused_on_claude_for_a_non_editor_and_for_unknown_levels(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Claude has its own setting; a viewer and an unknown level write nothing."""
    claude = _effort_service(monkeypatch, backend=None)
    refused = await _set(claude, "high")
    assert isinstance(refused, SwitchRefusal), "Claude refuses"
    claude.set_settings.assert_not_awaited()
    viewer = _effort_service(monkeypatch, backend="openai", editor=False)
    assert isinstance(await _set(viewer, "high"), SwitchRefusal), "a viewer is refused"
    viewer.set_settings.assert_not_awaited()
    assert isinstance(
        await _set(_effort_service(monkeypatch, backend="openai"), "max"), SwitchRefusal
    ), "an unknown level is refused"
