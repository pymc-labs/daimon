"""C3: publish refuses a step's own model on an OpenAI lane exactly where the lane would,
the lane's model read through real admission (the channel's revision, else the agent's own)."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest
from daimon.core.turn.admission import admit_impl
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn_hold import RequesterOrg
from daimon.core.workflows import preflight
from daimon.core.workflows.spec import AgentNode, parse_spec

from ..turn.test_backend_selection import initial_backend as initial_backend
from ..turn.test_backend_selection import (
    preference_for,  # pyright: ignore[reportUnknownVariableType]
)
from ..turn.test_backend_selection import selector_host as selector_host
from ..turn.test_provider_dispatch import PROFILE, TENANT


async def _lane_revision(host: Any, own: bool) -> Any:
    """The revision real admission hands a new thread's lane at `channel`."""
    if not own:
        return (await host.admit("new-thread")).backend_revision
    service, agent, actor = preference_for(host)
    await service.set_backend(agent, "openai", 0, actor)
    picked: list[Any] = []

    async def proof(request: Any) -> Any:
        picked.append(request.admission.backend_revision)
        raise AdmissionDenied(reason="backend_unsupported")  # the fixture has no counterpart

    existing = next(iter(host.deps.turn_runtimes.values()))
    runtime = replace(existing, read_agent_counterpart=proof)
    deps = replace(host.deps, agent_backends=True, turn_runtimes={PROFILE: runtime})
    with pytest.raises(AdmissionDenied):
        await admit_impl(
            deps, origin="chat", tenant_id=TENANT, requester_org=RequesterOrg.HOST,
            platform="slack", external_user_id="caller", channel_id="channel",
            thread_id="new-thread", now=datetime.now(UTC),
        )  # fmt: skip
    [revision] = picked
    return revision


def _place(spec: Any, home: str = "channel") -> Any:
    workflow = SimpleNamespace(
        id=uuid.uuid4(), tenant_id=TENANT, name="T", home_channel_id=home, made_in=None,
        converted_from=None, updated_at=datetime.now(UTC),
    )  # fmt: skip
    return SimpleNamespace(tenant_id=TENANT, spec=spec, workflow=workflow)


@pytest.mark.parametrize(
    ("platform", "home", "at", "channel"),
    [
        ("slack", "C0", "C01:1.5", "C01"),  # a Slack thread names its channel
        ("discord", "100", "200", "100"),  # a Discord id is a thread under home
        ("discord", "100", "home", "100"),
    ],
)
async def test_a_step_model_reads_the_channel_admission_places_the_step_in(
    monkeypatch: pytest.MonkeyPatch, platform: str, home: str, at: str, channel: str
) -> None:
    """R7: a step `at` a thread reads its channel's revision, not a revision keyed by the thread."""
    from daimon.core import channel_backend

    asked: list[str] = []

    async def pinned(_: Any, ref: Any) -> Any:
        asked.append(ref.channel_id)
        return SimpleNamespace(model="m")

    monkeypatch.setattr(channel_backend, "current_backend", pinned)
    nodes: dict[str, Any] = {
        "a": {"kind": "agent", "agent": "x", "instructions": "go", "model": "m", "at": at,
              "next": "f"},
        "f": {"kind": "finish"},
    }  # fmt: skip
    spec = parse_spec({"schema": "daimon.workflow/v1", "name": "T", "start": "a", "nodes": nodes})
    node = spec.nodes["a"]
    assert isinstance(node, AgentNode)
    found = await preflight._step_model(None, _place(spec, home), "a", node, "openai", platform)  # pyright: ignore[reportPrivateUsage, reportArgumentType]
    assert (asked, found) == ([channel], [])


@pytest.mark.parametrize(
    ("initial_backend", "own"), [("openai", False), (None, True)], indirect=["initial_backend"]
)
async def test_publish_refuses_a_step_model_where_its_lane_would(
    selector_host: Any, own: bool
) -> None:
    lane = await _lane_revision(selector_host, own)
    assert lane is not None and lane.backend == "openai", lane
    for model in (lane.model, f"{lane.model}-other"):
        nodes: dict[str, Any] = {
            "a": {"kind": "agent", "agent": "test-agent", "instructions": "go", "model": model,
                  "next": "f"},
            "f": {"kind": "finish"},
        }  # fmt: skip
        document: dict[str, Any] = {"schema": "daimon.workflow/v1", "name": "T", "nodes": nodes}
        spec = parse_spec(document | {"start": "a"})
        node = spec.nodes["a"]
        assert isinstance(node, AgentNode)
        place = _place(spec)
        async with selector_host.sessions() as db:
            found = await preflight._step_model(db, place, "a", node, "openai", "slack")  # pyright: ignore[reportPrivateUsage, reportArgumentType]
        # `lane_turn` refuses a step whose model is not its admitted revision's.
        refused_at_run = node.model != lane.model
        assert [r.reason for r in found] == (["step_model"] if refused_at_run else []), (
            model,
            found,
        )


async def test_a_step_that_asks_at_a_held_place_is_refused_in_words_about_asking(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """R6: `ask_held` names the questions to turn off, not permissions."""
    from daimon.core.fire.admit import Refused
    from daimon.core.workflows import place as places
    from daimon.core.workflows import service

    account = uuid.uuid4()

    async def ids(*_: Any, **__: Any) -> dict[uuid.UUID, str]:
        return {account: "u1"}

    async def held(*_: Any, **__: Any) -> Any:
        return Refused("ask_held", error=places.ASK_HELD)

    monkeypatch.setattr(service.identity, "platform_external_ids", ids)
    monkeypatch.setattr(places, "admit_step", held)
    nodes: dict[str, Any] = {
        "a": {"kind": "agent", "agent": "x", "instructions": "go", "can_ask": True, "next": "f"},
        "f": {"kind": "finish"},
    }  # fmt: skip
    spec = parse_spec({"schema": "daimon.workflow/v1", "name": "T", "start": "a", "nodes": nodes})
    place = _place(spec)
    place.run_as_account_id = account
    env = SimpleNamespace(sm=None, settings=None)
    [found] = await service._admission_refusals(env, None, place, "slack", probe=False)  # pyright: ignore[reportPrivateUsage, reportArgumentType]
    assert found.reason == "ask_held" and "Turn off its questions" in found.message, found
    assert "Ask an admin" not in found.message
