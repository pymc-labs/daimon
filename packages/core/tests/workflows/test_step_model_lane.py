"""C3: publish refuses a step's own model on an OpenAI lane exactly where the lane would,
the lane's model read through real admission (the channel's revision, else the agent's own)."""

from __future__ import annotations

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
        place = SimpleNamespace(
            tenant_id=TENANT, spec=spec, workflow=SimpleNamespace(home_channel_id="channel")
        )
        async with selector_host.sessions() as db:
            found = await preflight._step_model(db, place, "a", node, "openai", "slack")  # pyright: ignore[reportPrivateUsage, reportArgumentType]
        # `lane_turn` refuses a step whose model is not its admitted revision's.
        refused_at_run = node.model != lane.model
        assert [r.reason for r in found] == (["step_model"] if refused_at_run else []), (
            model,
            found,
        )
