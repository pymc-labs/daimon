"""Copying into another workspace: reference order, rewritten IDs, exact versions, re-runs.

The target workspace is a small stateful fake of the agents API behind the
real SDK transport: an update that changes nothing keeps the version, any
other update raises it by one, and a metadata value of null removes the key.
A re-run reads as little as it can, so the re-run tests count requests too.
"""

from __future__ import annotations

import io
import json
import re
import zipfile
from typing import Any

import anthropic
import httpx
import pytest
from daimon.core.stores.domain import WorkspaceMoveMapRow
from daimon.core.workspace_move import VERSION_BUMP_KEY, IdMap, WorkspaceMoveError
from daimon.core.workspace_move_copy import (
    CopyReport,
    Workspace,
    copy_agents,
    copy_memory_stores,
    copy_skills,
    read_inventory,
)
from daimon.testing import ma_agent, ma_environment
from mux.testing.drivers.anthropic.ma import (
    FakeMemoryStoreState,
    MARouter,
    build_fake_anthropic,
    list_response,
    make_fake_memory_store_handler,
    not_found_response,
    skill_response,
)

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
    for path in (r"/v1/agents", r"/v1/memory_stores", r"/v1/skills"):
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


SKILL = "skill_01SKILLaN19jjMqbk8DbNz9H"
SKILL_COPY = "skill_01COPYaN19jjMqbk8DbNz9H"


def _version(version: str) -> dict[str, Any]:
    return {
        "id": f"skill_version_01V{version}aN19jjMqbk8DbN",
        "created_at": f"2026-01-01T00:00:0{version[-1]}Z",
        "description": "d",
        "directory": "demo",
        "name": "demo",
        "skill_id": SKILL,
        "type": "skill_version",
        "version": version,
    }


def _skill_zip() -> bytes:
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w") as bundle:
        bundle.writestr("demo/SKILL.md", "---\nname: demo\n---\n")
    return archive.getvalue()


async def test_recopy_reads_a_skill_only_when_the_listing_shows_a_new_version() -> None:
    reads: list[str] = []
    source = MARouter()
    skill = {**skill_response(SKILL), "latest_version": "1002"}
    source.add("GET", rf"/v1/skills/{SKILL}", lambda _r, _m: httpx.Response(200, json=skill))
    source.add(
        "GET",
        rf"/v1/skills/{SKILL}/versions",
        lambda _r, _m: list_response([_version("1001"), _version("1002")]),
    )
    source.add(
        "GET",
        rf"/v1/skills/{SKILL}/versions/[^/]+/content",
        lambda _r, _m: httpx.Response(200, content=_skill_zip()),
    )
    target = MARouter()
    target.add(
        "POST",
        rf"/v1/skills/{SKILL_COPY}/versions",
        lambda _r, _m: httpx.Response(200, json={**_version("2002"), "skill_id": SKILL_COPY}),
    )
    copied = WorkspaceMoveMapRow(
        kind="skill", old_id=SKILL, new_id=SKILL_COPY, source_version="1001"
    )
    first = WorkspaceMoveMapRow(
        kind="skill_version", old_id="1001", new_id="2001", source_version=SKILL
    )

    def logged(request: httpx.Request) -> httpx.Response:
        reads.append(request.url.path)
        return source.dispatch(request)

    async def run(latest: str) -> tuple[CopyReport, list[WorkspaceMoveMapRow]]:
        recorded: list[WorkspaceMoveMapRow] = []

        async def record(row: WorkspaceMoveMapRow) -> None:
            recorded.append(row)

        report = CopyReport()
        async with (
            build_fake_anthropic(logged) as source_client,
            build_fake_anthropic(target.dispatch) as target_client,
        ):
            await copy_skills(
                [SKILL],
                Workspace.of(source_client),
                Workspace.of(target_client),
                copies={SKILL: copied},
                version_copies={"1001": first},
                record=record,
                report=report,
                progress=lambda _line: None,
                latest={SKILL: latest},
            )
        return report, recorded

    report, recorded = await run(latest="1001")
    assert (report.unchanged, reads, recorded) == ({"skill": 1}, [], []), (
        "a skill the listing shows at its recorded version is not read at all"
    )

    report, recorded = await run(latest="1002")
    assert report.updated == {"skill": 1}, "a new latest version in the listing is copied"
    assert [(row.kind, row.old_id, row.new_id) for row in recorded[:2]] == [
        ("skill_version_id", _version("1002")["id"], _version("2002")["id"]),
        ("skill_version", "1002", "2002"),
    ], "only the new version is copied and recorded"
    assert recorded[-1].source_version == "1002", "the skill is recorded at its new version"


async def test_recopy_reads_a_store_text_only_when_its_hashes_changed() -> None:
    source_state, target_state = FakeMemoryStoreState(), FakeMemoryStoreState()
    full_reads: list[str] = []
    source_handler = make_fake_memory_store_handler(source_state)

    def logged(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("view") == "full":
            full_reads.append(request.url.path)
        return source_handler(request)

    async with (
        build_fake_anthropic(logged) as source_client,
        build_fake_anthropic(make_fake_memory_store_handler(target_state)) as target_client,
    ):
        store = await source_client.beta.memory_stores.create(
            name="/mnt/memory/a", metadata={"daimon_tenant": TENANT}
        )
        note = await source_client.beta.memory_stores.memories.create(
            store.id, path="/notes/a.md", content="alpha"
        )
        await source_client.beta.memory_stores.memories.create(
            store.id, path="/notes/b.md", content="beta"
        )
        copies: dict[str, WorkspaceMoveMapRow] = {}

        async def run() -> CopyReport:
            report = CopyReport()

            async def record(row: WorkspaceMoveMapRow) -> None:
                copies[row.old_id] = row

            await copy_memory_stores(
                [store],
                Workspace.of(source_client),
                Workspace.of(target_client),
                copies=dict(copies),
                id_map=IdMap(),
                record=record,
                report=report,
                progress=lambda _line: None,
            )
            return report

        assert (await run()).created == {"memory_store": 1}, "the first run copies the store"
        full_reads.clear()

        assert (await run()).unchanged == {"memory_store": 1}, "nothing changed in the source"
        assert full_reads == [], "an unchanged store is told by its hashes; no text is read"

        await source_client.beta.memory_stores.memories.update(
            note.id, memory_store_id=store.id, content="alpha, edited"
        )
        assert (await run()).updated == {"memory_store": 1}, "an edited memory is detected"

    copied = target_state.memories[copies[store.id].new_id]
    assert sorted((memory["path"], memory["content"]) for memory in copied) == [
        ("/notes/a.md", "alpha, edited"),
        ("/notes/b.md", "beta"),
    ], "the copy holds the edited text"


@pytest.mark.parametrize(
    "reply", ["malformed_deleted", "invalid_json_deleted", "malformed_kept", "redirect"]
)
async def test_retire_dropped_copy_uses_one_request_and_reconciles_the_missing_copy(
    reply: str,
) -> None:
    from daimon.core.workspace_move_copy import (
        SourceInventory,
        copy_deployment,
        retire_dropped_copies,
    )
    from mux.testing.drivers.anthropic.ma import combine_handlers

    state = FakeMemoryStoreState()
    memory = make_fake_memory_store_handler(state)
    empty_routes = MARouter()
    empty_routes.add_agent_list()
    empty_routes.add_environment_list()
    empty_routes.add("GET", r"/v1/skills", lambda _request, _match: list_response([]))
    fallback = combine_handlers(memory, empty_routes.dispatch)
    source = combine_handlers(make_fake_memory_store_handler(), empty_routes.dispatch)
    requested = ""
    other_id = ""
    deletes: list[str] = []

    def at_transport(request: httpx.Request) -> httpx.Response:
        if request.method == "DELETE":
            deletes.append(request.url.path.rsplit("/", 1)[-1])
            if request.url.path.endswith("/" + requested):
                if reply == "redirect":
                    return httpx.Response(
                        307, headers={"Location": f"/v1/memory_stores/{other_id}"}
                    )
                if reply in {"malformed_deleted", "invalid_json_deleted"}:
                    response = memory(request)
                    assert response.status_code == 200
                if reply == "invalid_json_deleted":
                    return httpx.Response(
                        200, content=b"{", headers={"Content-Type": "application/json"}
                    )
                return httpx.Response(200, json={"id": other_id, "type": "memory_store_deleted"})
        return fallback(request)

    recorded: list[WorkspaceMoveMapRow] = []

    async def record(row: WorkspaceMoveMapRow) -> None:
        recorded.append(row)

    async with (
        build_fake_anthropic(at_transport) as base_client,
        build_fake_anthropic(source) as source_client,
        httpx.AsyncClient(
            transport=httpx.MockTransport(at_transport), follow_redirects=True
        ) as http,
    ):
        client = base_client.with_options(http_client=http)
        requested = (await client.beta.memory_stores.create(name="DROP")).id
        other_id = (await client.beta.memory_stores.create(name="KEEP")).id
        workspace = Workspace.of(client)
        row = WorkspaceMoveMapRow(
            kind="memory_store", old_id="memstore_source", new_id=requested, source_version=None
        )
        empty = SourceInventory(
            agents=[], environments=[], memory_stores=[], skill_ids=[], not_live={}
        )
        report = CopyReport()
        if reply in {"malformed_kept", "redirect"}:
            with pytest.raises(WorkspaceMoveError):
                await retire_dropped_copies(
                    Workspace.of(source_client),
                    workspace,
                    empty,
                    copies=[row],
                    record=record,
                    report=report,
                )
            assert set(state.stores) == {requested, other_id}
            assert recorded == []
            assert report.retired == {}
        else:
            await retire_dropped_copies(
                Workspace.of(source_client),
                workspace,
                empty,
                copies=[row],
                record=record,
                report=report,
            )
            assert set(state.stores) == {other_id}
            assert [item.source_version for item in recorded] == ["deleted"]
            assert report.retired == {"memory_store": 1}
            _, rerun = await copy_deployment(
                Workspace.of(source_client),
                workspace,
                tenant_ids=set(),
                referenced_ids=[],
                copies=recorded[:],
                record=record,
                progress=lambda _: None,
            )
            assert rerun.retired == {}
            assert len(recorded) == 1
        assert deletes == [requested]


@pytest.mark.parametrize(
    ("evidence", "delete_count", "retirement", "error"),
    [
        ("live", 0, [], None),
        ("archived", 1, ["deleted"], None),
        (
            "archived_listing_live",
            0,
            [],
            "The source memory store's state could not be proven. This copy was not deleted.",
        ),
        (
            "archived_unlisted",
            0,
            [],
            "The source memory store's state could not be proven. This copy was not deleted.",
        ),
        ("absent", 1, ["deleted"], None),
        (
            "malformed_page_two",
            0,
            [],
            "The source memory store's state could not be proven. This copy was not deleted.",
        ),
        (
            "fetch_503",
            0,
            [],
            "The source memory store's state could not be proven. This copy was not deleted.",
        ),
    ],
)
async def test_retirement_requires_proof_the_source_is_archived_or_gone(
    evidence: str,
    delete_count: int,
    retirement: list[str],
    error: str | None,
) -> None:
    from daimon.core.workspace_move_copy import SourceInventory, retire_dropped_copies

    state = FakeMemoryStoreState()
    memory = make_fake_memory_store_handler(state)
    source_gets: list[str] = []
    delete_requests: list[str] = []
    recorded: list[WorkspaceMoveMapRow] = []

    def source(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/memory_stores":
            cursor = request.url.params.get("page")
            source_gets.append(cursor or "list")
            if evidence == "malformed_page_two":
                return httpx.Response(
                    200, json={"data": [], "next_page": "bad"} if cursor is None else {"error": "x"}
                )
            if evidence in {"archived", "archived_listing_live"}:
                listed_at = "2026-01-01T00:00:00Z" if evidence == "archived" else None
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            {
                                "id": "memstore_source",
                                "type": "memory_store",
                                "archived_at": listed_at,
                            }
                        ]
                    },
                )
            return httpx.Response(200, json={"data": []})
        assert request.url.path == "/v1/memory_stores/memstore_source"
        source_gets.append("fetch")
        if evidence == "fetch_503":
            return httpx.Response(503, json={"type": "error"})
        if evidence in {"absent", "malformed_page_two"}:
            return not_found_response("x")
        return httpx.Response(
            200,
            json={
                "id": "memstore_source",
                "type": "memory_store",
                "archived_at": None if evidence == "live" else "2026-01-01T00:00:00Z",
            },
        )

    def target(request: httpx.Request) -> httpx.Response:
        if request.method == "DELETE":
            delete_requests.append(request.method)
        return memory(request)

    async def record(row: WorkspaceMoveMapRow) -> None:
        recorded.append(row)

    async with (
        build_fake_anthropic(source) as source_client,
        build_fake_anthropic(target) as target_client,
    ):
        copied = await target_client.beta.memory_stores.create(name="COPY")
        item = WorkspaceMoveMapRow(
            kind="memory_store",
            old_id="memstore_source",
            new_id=copied.id,
            source_version=None,
        )
        empty = SourceInventory(
            agents=[], environments=[], memory_stores=[], skill_ids=[], not_live={}
        )
        report = CopyReport()
        run = retire_dropped_copies(
            Workspace.of(source_client),
            Workspace.of(target_client),
            empty,
            copies=[item],
            record=record,
            report=report,
        )
        if error is None:
            await run
        else:
            with pytest.raises(WorkspaceMoveError) as failure:
                await run
            assert str(failure.value) == error
    assert source_gets == (
        ["list", "bad", "fetch"] if evidence == "malformed_page_two" else ["list", "fetch"]
    )
    assert len(delete_requests) == delete_count
    assert [row.source_version for row in recorded] == retirement
    assert report.retired == ({"memory_store": 1} if delete_count else {})


async def test_target_redirects_cannot_prove_dropped_copy_retirement() -> None:
    from daimon.core.workspace_move_copy import SourceInventory, retire_dropped_copies

    state = FakeMemoryStoreState()
    memory = make_fake_memory_store_handler(state)
    requests: list[tuple[str, str]] = []
    sent = False
    recorded: list[WorkspaceMoveMapRow] = []

    def target(request: httpx.Request) -> httpx.Response:
        nonlocal sent
        requests.append((request.method, request.url.path))
        if request.method == "DELETE":
            sent = True
            return httpx.Response(503, json={"type": "error"})
        if request.url.path == "/away/missing":
            return not_found_response("x")
        if request.url.path == "/away/empty":
            return httpx.Response(200, json={"data": []})
        if sent:
            location = "/away/empty" if request.url.path == "/v1/memory_stores" else "/away/missing"
            return httpx.Response(307, headers={"Location": location})
        return memory(request)

    async def record(row: WorkspaceMoveMapRow) -> None:
        recorded.append(row)

    async with (
        build_fake_anthropic(make_fake_memory_store_handler()) as source,
        build_fake_anthropic(target) as base,
        httpx.AsyncClient(transport=httpx.MockTransport(target), follow_redirects=True) as http,
    ):
        client = base.with_options(http_client=http)
        copied = await client.beta.memory_stores.create(name="COPY")
        item = WorkspaceMoveMapRow(
            kind="memory_store",
            old_id="memstore_source",
            new_id=copied.id,
            source_version=None,
        )
        empty = SourceInventory(
            agents=[], environments=[], memory_stores=[], skill_ids=[], not_live={}
        )
        with pytest.raises(
            WorkspaceMoveError, match="The provider did not confirm the requested store deletion."
        ):
            await retire_dropped_copies(
                Workspace.of(source),
                Workspace.of(client),
                empty,
                copies=[item],
                record=record,
                report=CopyReport(),
            )
    assert requests == [
        ("POST", "/v1/memory_stores"),
        ("DELETE", f"/v1/memory_stores/{copied.id}"),
        ("GET", f"/v1/memory_stores/{copied.id}"),
        ("GET", "/v1/memory_stores"),
    ]
    assert recorded == []
    assert copied.id in state.stores


@pytest.mark.parametrize("malformed", [False, True])
async def test_source_inventory_requires_complete_memory_listing(malformed: bool) -> None:
    state = FakeMemoryStoreState()
    memory = make_fake_memory_store_handler(state)
    router = MARouter()
    router.add_agent_list()
    router.add_environment_list()
    router.add("GET", r"/v1/skills", lambda _request, _match: list_response([]))
    pages: list[str | None] = []

    def source(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/memory_stores" and request.method == "GET":
            cursor = request.url.params.get("page")
            pages.append(cursor)
            if malformed:
                return httpx.Response(200, json={})
            if cursor is None:
                return httpx.Response(200, json={"data": [], "next_page": "2"})
            return httpx.Response(200, json={"data": list(state.stores.values())})
        if request.url.path == "/v1/memory_stores":
            return memory(request)
        return router.dispatch(request)

    async with build_fake_anthropic(source) as native:
        store = await native.beta.memory_stores.create(
            name="SOURCE",
            metadata={"daimon_tenant": TENANT},
        )
        if malformed:
            with pytest.raises(
                WorkspaceMoveError,
                match="The provider's memory store listing could not be read completely.",
            ):
                await read_inventory(Workspace.of(native), tenant_ids={TENANT}, referenced_ids=[])
            assert pages == [None]
        else:
            inv = await read_inventory(Workspace.of(native), tenant_ids={TENANT}, referenced_ids=[])
            assert [entry.id for entry in inv.memory_stores] == [store.id]
            assert pages == [None, "2"]


@pytest.mark.parametrize(("status", "body"), [(404, {}), (503, {}), (200, None)])
async def test_workspace_store_reader_refuses_unproven_store_with_workspace_error(
    status: int,
    body: object,
) -> None:
    async with build_fake_anthropic(
        lambda _: httpx.Response(
            status, content=json.dumps(body), headers={"Content-Type": "application/json"}
        )
    ) as native:
        with pytest.raises(WorkspaceMoveError, match="A memory store could not be read."):
            await Workspace.of(native).memory_store("memstore_source")


@pytest.mark.parametrize(
    ("scenario", "error", "target_requests", "deleted_records"),
    [
        (
            "error-envelope",
            "The source memory store's state could not be proven. This copy was not deleted.",
            [],
            [],
        ),
        (
            "false-archived",
            "The source memory store's state could not be proven. This copy was not deleted.",
            [],
            [],
        ),
        (
            "accepted",
            "The provider did not confirm the requested store deletion.",
            ["delete", "fetch", "list"],
            [],
        ),
        (
            "repeated-delete-id",
            "The provider did not confirm the requested store deletion.",
            ["delete", "fetch", "list"],
            [],
        ),
        (
            "repeated-list-data",
            "The source memory store's state could not be proven. This copy was not deleted.",
            [],
            [],
        ),
        (
            "invalid-offset",
            "The source memory store's state could not be proven. This copy was not deleted.",
            [],
            [],
        ),
        (
            "later-source-unknown",
            "The source memory store's state could not be proven. This copy was not deleted.",
            ["delete"],
            [("memstore_source", "deleted")],
        ),
    ],
)
async def test_copy_deployment_requires_checked_store_evidence(
    scenario: str,
    error: str,
    target_requests: list[str],
    deleted_records: list[tuple[str, str]],
) -> None:
    from daimon.core.workspace_move_copy import copy_deployment
    from mux.testing.drivers.anthropic.ma import NotHandled, combine_handlers

    state = FakeMemoryStoreState()
    memory = make_fake_memory_store_handler(state)
    routes = MARouter()
    routes.add_agent_list()
    routes.add_environment_list()
    routes.add("GET", r"/v1/skills", lambda _request, _match: list_response([]))
    source_requests: list[str] = []
    observed_target: list[str] = []
    recorded: list[WorkspaceMoveMapRow] = []

    def source_store(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/memory_stores":
            source_requests.append("list")
            if scenario == "error-envelope" and source_requests == ["list", "list"]:
                return httpx.Response(
                    200, json={"type": "error", "error": {"message": "unavailable"}, "data": []}
                )
            if scenario == "repeated-list-data" and source_requests == ["list", "list"]:
                return httpx.Response(
                    200,
                    content=b'{"data":[{"id":"memstore_source","type":"memory_store"}],"data":[]}',
                    headers={"Content-Type": "application/json"},
                )
            return list_response([])
        if request.url.path == "/v1/memory_stores/memstore_source":
            source_requests.append("fetch")
            if scenario == "false-archived":
                return httpx.Response(
                    200,
                    json={"id": "memstore_source", "type": "memory_store", "archived_at": False},
                )
            if scenario == "invalid-offset":
                return httpx.Response(
                    200,
                    json={
                        "id": "memstore_source",
                        "type": "memory_store",
                        "archived_at": "2026-01-01T10:00:00+00:99",
                    },
                )
            return not_found_response("x")
        if request.url.path == "/v1/memory_stores/memstore_second":
            source_requests.append("fetch-second")
            return httpx.Response(503, json={"type": "error"})
        raise NotHandled

    def target_store(request: httpx.Request) -> httpx.Response:
        if request.method == "DELETE":
            observed_target.append("delete")
            if scenario == "accepted":
                return httpx.Response(
                    202,
                    json={
                        "id": request.url.path.rsplit("/", 1)[-1],
                        "type": "memory_store_deleted",
                    },
                )
            if scenario == "repeated-delete-id":
                store_id = request.url.path.rsplit("/", 1)[-1]
                return httpx.Response(
                    200,
                    content=(
                        '{"id":"memstore_other","id":"'
                        + store_id
                        + '","type":"memory_store_deleted"}'
                    ).encode(),
                    headers={"Content-Type": "application/json"},
                )
        if (
            scenario in {"accepted", "repeated-delete-id"}
            and observed_target
            and request.method == "GET"
        ):
            if request.url.path.startswith("/v1/memory_stores/"):
                observed_target.append("fetch")
                # The exact read cannot settle the attempt. The listing still shows the store.
                return httpx.Response(503, json={"type": "error"})
            if request.url.path == "/v1/memory_stores":
                observed_target.append("list")
        return memory(request)

    async def record(row: WorkspaceMoveMapRow) -> None:
        recorded.append(row)

    async with (
        build_fake_anthropic(combine_handlers(source_store, routes.dispatch)) as source,
        build_fake_anthropic(combine_handlers(target_store, routes.dispatch)) as target,
    ):
        copied = await target.beta.memory_stores.create(name="COPY")
        copies = [
            WorkspaceMoveMapRow(
                kind="memory_store", old_id="memstore_source", new_id=copied.id, source_version=None
            )
        ]
        if scenario == "later-source-unknown":
            second = await target.beta.memory_stores.create(name="SECOND COPY")
            copies.append(
                WorkspaceMoveMapRow(
                    kind="memory_store",
                    old_id="memstore_second",
                    new_id=second.id,
                    source_version=None,
                )
            )
        with pytest.raises(WorkspaceMoveError) as failure:
            await copy_deployment(
                Workspace.of(source),
                Workspace.of(target),
                tenant_ids=set(),
                referenced_ids=[],
                copies=copies,
                record=record,
                progress=lambda _: None,
            )
    assert str(failure.value) == error
    assert observed_target == target_requests
    assert [(row.old_id, row.source_version) for row in recorded] == deleted_records
    if scenario == "later-source-unknown":
        assert source_requests == ["list", "list", "fetch", "fetch-second"]
        assert set(state.stores) == {copies[1].new_id}
    else:
        assert source_requests == ["list", "list", "fetch"]
        assert set(state.stores) == {copied.id}


async def test_copy_deployment_copies_a_repeated_listed_store_once() -> None:
    from daimon.core.workspace_move_copy import copy_deployment
    from mux.testing.drivers.anthropic.ma import combine_handlers

    source_state, target_state = FakeMemoryStoreState(), FakeMemoryStoreState()
    source_memory = make_fake_memory_store_handler(source_state)
    target_memory = make_fake_memory_store_handler(target_state)
    routes = MARouter()
    routes.add_agent_list()
    routes.add_environment_list()
    routes.add("GET", r"/v1/skills", lambda _request, _match: list_response([]))
    pages: list[str | None] = []
    creates: list[str] = []
    mappings: dict[str, WorkspaceMoveMapRow] = {}

    def source(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/memory_stores":
            cursor = request.url.params.get("page")
            pages.append(cursor)
            stores = list(source_state.stores.values())
            if cursor is None:
                return httpx.Response(200, json={"data": stores, "next_page": "second"})
            return list_response(stores)
        return source_memory(request)

    def target(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/v1/memory_stores":
            creates.append(request.url.path)
        return target_memory(request)

    async def record(row: WorkspaceMoveMapRow) -> None:
        mappings[row.old_id] = row

    async with (
        build_fake_anthropic(combine_handlers(source, routes.dispatch)) as native_source,
        build_fake_anthropic(combine_handlers(target, routes.dispatch)) as native_target,
    ):
        store = await native_source.beta.memory_stores.create(
            name="SOURCE", metadata={"daimon_tenant": TENANT}
        )

        async def run() -> CopyReport:
            _, report = await copy_deployment(
                Workspace.of(native_source),
                Workspace.of(native_target),
                tenant_ids={TENANT},
                referenced_ids=[],
                copies=list(mappings.values()),
                record=record,
                progress=lambda _: None,
            )
            return report

        assert (await run()).created == {"memory_store": 1}
        assert creates == ["/v1/memory_stores"]
        assert len(mappings) == 1
        assert list(mappings) == [store.id]
        assert list(target_state.stores) == [mappings[store.id].new_id]
        assert (await run()).unchanged == {"memory_store": 1}
        assert creates == ["/v1/memory_stores"]
        assert pages == [None, "second", None, "second"]
