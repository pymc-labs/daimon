"""Copying agents into another workspace: reference order, rewritten IDs and exact versions.

The target workspace is a small stateful fake of the agents API behind the
real SDK transport: an update that changes nothing keeps the version, any
other update raises it by one, and a metadata value of null removes the key.
"""

from __future__ import annotations

import json
import re
from typing import Any

import anthropic
import httpx
import pytest
from daimon.core.stores.domain import WorkspaceMoveMapRow
from daimon.core.workspace_move import VERSION_BUMP_KEY, WorkspaceMoveError
from daimon.core.workspace_move_copy import CopyReport, Workspace, copy_agents, read_inventory
from daimon.testing import ma_agent, ma_environment
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response

PARENT = "agent_01PARENTaN19jjMqbk8DbNz9H"
HELPER = "agent_01HELPERaN19jjMqbk8DbNz9H"
TENANT = "7e8f64a8-390c-5e42-a6f1-dd9d116175ea"


class FakeAgentsWorkspace:
    def __init__(self) -> None:
        self.agents: dict[str, dict[str, Any]] = {}
        self.updates_allowed: int | None = None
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
        if self.updates_allowed is not None:
            if self.updates_allowed == 0:
                return httpx.Response(400, json={"error": {"type": "interrupted"}})
            self.updates_allowed -= 1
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
            Workspace.of(target),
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


async def test_copy_interrupted_mid_bumps_resumes_to_the_exact_version() -> None:
    workspace = FakeAgentsWorkspace()
    source = ma_agent(name="solo", id=PARENT, version=5, system="v5")
    workspace.updates_allowed = 1
    recorded: list[WorkspaceMoveMapRow] = []

    async def record(row: WorkspaceMoveMapRow) -> None:
        recorded.append(row)

    async with build_fake_anthropic(workspace.router.dispatch) as target:
        with pytest.raises(anthropic.BadRequestError):
            await copy_agents(
                [source],
                Workspace.of(target),
                copies={},
                id_map={},
                versions={},
                record=record,
                report=CopyReport(),
                progress=lambda _line: None,
            )
    workspace.updates_allowed = None

    report, _ = await _copy(workspace, [source], {row.old_id: row for row in recorded}, {})

    copy = workspace.agents[recorded[0].new_id]
    assert copy["version"] == 5, "the resumed copy still lands on its source's version"
    assert report.inexact_versions == [], "no bump was lost to the interruption"


async def test_inventory_reads_stored_skill_version_ids_without_looking_them_up() -> None:
    # A live API environment can have a null description, which the SDK model types
    # as required: the inventory must still read it.
    environment = ma_environment(metadata={"daimon_tenant": TENANT}).model_dump(mode="json")
    environment["description"] = None
    router = MARouter()
    for path in (r"/v1/agents", r"/v1/memory_stores"):
        router.add("GET", path, lambda _r, _m: list_response([]))
    router.add("GET", r"/v1/environments", lambda _r, _m: list_response([environment]))

    async with build_fake_anthropic(router.dispatch) as source:
        inventory = await read_inventory(
            Workspace.of(source),
            tenant_ids={TENANT},
            referenced_ids={
                "skver_01VERSIONaN19jjMqbk8DbNz9H",
                "skill_version_01VERSIONaN19jjMqbk8DbNz9H",
            },
        )

    assert inventory.not_live == {}, "a version ID travels with its skill, not as a resource"
    assert [env.description for env in inventory.environments] == [None], (
        "an environment with no description is read as the API returns it"
    )


async def test_copy_refuses_a_coordinator_agent() -> None:
    coordinator = ma_agent(name="lead", id=PARENT).model_dump(mode="json")
    coordinator["multiagent"] = {
        "type": "coordinator",
        "agents": [{"type": "agent", "id": HELPER, "version": 1}],
    }

    with pytest.raises(WorkspaceMoveError, match="coordinator"):
        await _copy(FakeAgentsWorkspace(), [type(ma_agent()).model_validate(coordinator)], {}, {})
