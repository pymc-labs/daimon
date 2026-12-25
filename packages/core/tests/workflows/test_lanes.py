"""Which steps share an agent session (`lanes.lane_key`)."""

from __future__ import annotations

from daimon.core.workflows.lanes import lane_key
from daimon.core.workflows.spec import AgentNode, parse_spec


def test_steps_with_another_place_or_personal_memory_never_share_a_session() -> None:
    agent = {"kind": "agent", "agent": "helper", "instructions": "go"}
    spec = parse_spec(
        {"schema": "daimon.workflow/v1", "name": "w", "start": "a", "nodes": {
            "a": agent | {"next": "b"}, "b": agent | {"next": "c"},
            "c": agent | {"at": "#team", "next": "d"}, "d": agent | {"memory": "personal", "next": "e"},
            "e": agent | {"at": "#team", "next": "f"}, "f": {"kind": "finish"},
        }}
    )  # fmt: skip
    lanes = {}
    for key, node in spec.nodes.items():
        if isinstance(node, AgentNode):
            lanes[key] = lane_key(spec, key, node, 1)
    assert lanes["a"] == lanes["b"] and lanes["c"] == lanes["e"], "same place, one session"
    assert len({lanes["a"], lanes["c"], lanes["d"]}) == 3, f"a place or memory apart: {lanes}"


def test_steps_on_another_model_never_share_a_session() -> None:
    """A session keeps the model it was created on, so a step's own model is a lane of its own."""
    agent = {"kind": "agent", "agent": "helper", "instructions": "go"}
    spec = parse_spec(
        {"schema": "daimon.workflow/v1", "name": "w", "start": "a", "nodes": {
            "a": agent | {"next": "b"}, "b": agent | {"model": "gpt-6", "next": "c"},
            "c": agent | {"model": "gpt-6", "next": "f"}, "f": {"kind": "finish"},
        }}
    )  # fmt: skip
    lanes = {k: lane_key(spec, k, n, 1) for k, n in spec.nodes.items() if isinstance(n, AgentNode)}
    assert lanes["b"] == lanes["c"], "steps on one model share their lane"
    assert lanes["a"] != lanes["b"] and lanes["b"].endswith("|model=gpt-6"), lanes
