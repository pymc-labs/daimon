"""Copying agents into another workspace: reference order, rewritten IDs and exact versions.

The target workspace is a small stateful fake of the agents API behind the
real SDK transport: an update that changes nothing keeps the version, any
other update raises it by one, and a metadata value of null removes the key.
"""

from __future__ import annotations

import json
import re
from typing import Any

import httpx
from daimon.core.stores.domain import WorkspaceMoveMapRow
from daimon.core.workspace_move import VERSION_BUMP_KEY
from daimon.core.workspace_move_copy import CopyReport, copy_agents
from daimon.testing import ma_agent
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic

PARENT = "agent_01PARENTaN19jjMqbk8DbNz9H"
HELPER = "agent_01HELPERaN19jjMqbk8DbNz9H"


class FakeAgentsWorkspace:
    def __init__(self) -> None:
        self.agents: dict[str, dict[str, Any]] = {}
        self.router = MARouter()
        self.router.add("POST", r"/v1/agents", self._create)
        self.router.add("GET", r"/v1/agents/(?P<id>[^/]+)", self._retrieve)
        self.router.add("POST", r"/v1/agents/(?P<id>[^/]+)", self._update)

    def _create(self, request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        body = json.loads(request.content)
        agent_id = f"agent_01COPY{len(self.agents):02d}aN19jjMqbk8DbNz"
        agent = ma_agent(name=body["name"], id=agent_id, version=1).model_dump(mode="json")
        agent.update({key: value for key, value in body.items() if value is not None})
        self.agents[agent_id] = agent
        return httpx.Response(200, json=agent)

    def _retrieve(self, _request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        return httpx.Response(200, json=self.agents[match["id"]])

    def _update(self, request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        agent = self.agents[match["id"]]
        body = json.loads(request.content)
        assert body.pop("version") == agent["version"], "updates carry the current version"
        before = json.dumps(agent, sort_keys=True)
        metadata = {**agent["metadata"], **body.pop("metadata", {})}
        agent["metadata"] = {key: value for key, value in metadata.items() if value is not None}
        agent.update(body)
        if json.dumps(agent, sort_keys=True) != before:
            agent["version"] += 1
        return httpx.Response(200, json=agent)


async def _copy(
    workspace: FakeAgentsWorkspace,
    sources: list[Any],
    copies: dict[str, WorkspaceMoveMapRow],
    ids: dict[str, str],
) -> tuple[CopyReport, list[WorkspaceMoveMapRow]]:
    recorded: list[WorkspaceMoveMapRow] = []

    async def record(row: WorkspaceMoveMapRow) -> None:
        recorded.append(row)

    report = CopyReport()
    async with build_fake_anthropic(workspace.router.dispatch) as target:
        await copy_agents(
            sources,
            target,
            copies=copies,
            id_map=ids,
            versions={},
            record=record,
            report=report,
            progress=lambda _line: None,
        )
    return report, recorded


async def test_copy_creates_parents_first_and_lands_on_the_source_versions() -> None:
    workspace = FakeAgentsWorkspace()
    helper = ma_agent(name="helper", id=HELPER, version=4, metadata={"daimon_parent": PARENT})
    parent = ma_agent(name="parent", id=PARENT, version=1, system="You are the parent.")

    report, recorded = await _copy(workspace, [helper, parent], {}, {})

    new = {row.old_id: row.new_id for row in recorded}
    copied_helper = workspace.agents[new[HELPER]]
    copied_parent = workspace.agents[new[PARENT]]
    assert copied_helper["metadata"]["daimon_parent"] == new[PARENT], (
        "a helper's copy names its parent's copy, so the parent was created first"
    )
    assert (copied_parent["version"], copied_helper["version"]) == (1, 4), (
        "each copy lands on its source's version"
    )
    assert VERSION_BUMP_KEY not in copied_helper["metadata"], "the bump key is removed at the end"
    assert copied_parent["system"] == "You are the parent.", "the definition is carried over"
    assert report.inexact_versions == [], "every version landed exactly"


async def test_recopy_brings_a_changed_source_up_to_its_new_version() -> None:
    workspace = FakeAgentsWorkspace()
    first = ma_agent(name="solo", id=PARENT, version=3, system="v3")
    _, recorded = await _copy(workspace, [first], {}, {})
    copies = {row.old_id: row for row in recorded}

    changed = ma_agent(name="solo", id=PARENT, version=6, system="v6")
    report, _ = await _copy(workspace, [changed], copies, {})

    copy = workspace.agents[copies[PARENT].new_id]
    assert (copy["version"], copy["system"]) == (6, "v6"), "the copy follows its source"
    assert report.updated == {"agent": 1}, "an existing copy is updated, not created again"

    report, _ = await _copy(
        workspace, [changed], {PARENT: recorded[0].model_copy(update={"source_version": "6"})}, {}
    )
    assert report.unchanged == {"agent": 1}, "an up-to-date copy is left alone"
