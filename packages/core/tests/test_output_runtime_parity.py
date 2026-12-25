"""Every provider's outputs are delivered once through one sweep, then leave the listing.

Anthropic runs over the transport-level fake client, Gemini over its real driver
with a fake transport (a workspace file cannot be removed, so a ledger hides it),
self-hosted over its real driver with a fake harness, and OpenAI over its real
driver and SDK with fake HTTP responses.
"""

from __future__ import annotations

import ast
import base64
import io
import re
import tarfile
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import httpx
import pytest
from daimon.core.headless_runner import LaneFiles
from daimon.core.output_delivery import (
    DeliverableFile,
    NoticedFiles,
    OutputDeliveryDeferred,
    SkippedFile,
    render_oversize_notice,
    render_skip_notice,
    sweep_outputs,
)
from daimon.core.output_runtime import AnthropicOutputRuntime, ArtifactOutputRuntime, OutputRuntime
from daimon.core.routine_files import stage_files
from daimon.testing.builders import file_meta
from daimon.testing.workflows import make_world
from mux.contracts.actions import UserMessage
from mux.contracts.events import TextPart
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef, ResourceRef, Revision, Scope
from mux.contracts.ports import Agents, Environments
from mux.contracts.resources import (
    Agent,
    AgentSpec,
    Environment,
    EnvironmentSpec,
    SessionSpec,
)
from mux.drivers.gemini import GeminiManagedAgents
from mux.drivers.openai import (
    MemoryRecoveryJournal,
    MemoryUsageRevisions,
    OpenAIDriver,
    SDKTransport,
)
from mux.drivers.selfhosted import SelfHostedDriver, wire
from mux.drivers.selfhosted.transport import DirectTransport
from mux.state.memory import MemoryStateStore
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from mux.testing.drivers.gemini.fake import FakeTransport, MemoryStorage
from openai import AsyncOpenAI
from sqlalchemy.ext.asyncio import AsyncSession

SCOPE = Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="allowed")
NOW = datetime(2026, 8, 25, 12, 0, 0, tzinfo=UTC)
STAMP = NOW.isoformat()
FILES = {"report.csv": b"a,b\n1,2\n", "notes.txt": b"hello"}


async def _no_sleep(_: float) -> None:
    return None


async def _deliver(runtime: OutputRuntime) -> dict[str, bytes]:
    got: dict[str, bytes] = {}

    async def post(file: DeliverableFile) -> None:
        got[file.filename] = file.content

    count = await sweep_outputs(runtime, post=post, sleep=_no_sleep)
    assert count == len(got), "the count is the number of files posted"
    return got


def _anthropic() -> tuple[OutputRuntime, list[str]]:
    live = {f"file_{i}": (name, body) for i, (name, body) in enumerate(FILES.items())}
    deleted: list[str] = []

    def on_list(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        return list_response(
            [
                file_meta(id=id_, created_at=NOW, filename=name, size_bytes=len(body)).model_dump(
                    mode="json"
                )
                for id_, (name, body) in live.items()
            ]
        )

    def on_delete(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        deleted.append(match.group(1))
        live.pop(match.group(1), None)
        return httpx.Response(200, json={"id": match.group(1), "type": "file_deleted"})

    router = MARouter()
    router.add("GET", r"/v1/files", on_list)
    router.add(
        "GET",
        r"/v1/files/([^/]+)/content",
        lambda request, match: httpx.Response(200, content=live[match.group(1)][1]),
    )
    router.add("DELETE", r"/v1/files/([^/]+)", on_delete)
    client = build_fake_anthropic(router.dispatch)
    return AnthropicOutputRuntime(client, "sesn_1", scope=SCOPE), deleted


def test_anthropic_runtime_declares_no_skipped_entries() -> None:
    runtime, _ = _anthropic()
    assert runtime.skipped_output_entries == ()


def _snapshot(files: dict[str, bytes], links: tuple[str, ...] = ()) -> bytes:
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w:gz") as archive:
        for path, data in files.items():
            info = tarfile.TarInfo(path)
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
        for path in links:
            info = tarfile.TarInfo(path)
            info.type, info.linkname = tarfile.SYMTYPE, "../../elsewhere"
            archive.addfile(info)
    return out.getvalue()


async def _gemini(
    *, page_limit: int = 200, max_pages: int = 50
) -> tuple[OutputRuntime, FakeTransport]:
    transport = FakeTransport()
    ma = GeminiManagedAgents(
        transport, storage=MemoryStorage(), state_store=MemoryStateStore(), account_scope_id="p"
    )
    agent = await ma.agents.create(
        SCOPE,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        key="agent",
    )
    env = await ma.environments.create(SCOPE, EnvironmentSpec(name="e"), key="env")
    session = await ma.sessions.create(
        SCOPE,
        SessionSpec(
            agent=agent.ref,
            agent_revision=agent.revision,
            environment=env.ref,
            config_revision=1,
            extensions={
                "gemini.session": ExtensionConfig(
                    namespace="gemini.session",
                    version=1,
                    value={
                        "thread": {
                            "channel": {"tenant_id": "t", "platform": "discord", "channel_id": "c"},
                            "thread_id": "th",
                        },
                        "binding_id": "binding",
                    },
                )
            },
        ),
        key="session",
    )
    stamp = datetime.now(UTC).isoformat()
    transport.responses.append(
        {
            "id": "i1",
            "status": "completed",
            "created": stamp,
            "updated": stamp,
            "environment_id": "e1",
            "steps": [],
            "usage": None,
        }
    )
    await ma.events.send(
        SCOPE, session.ref, (UserMessage(content=(TextPart(text="hi"),)),), key="s"
    )
    transport.snapshots["e1"] = _snapshot(FILES)
    return (
        ArtifactOutputRuntime(
            ma.artifacts, session.ref, scope=SCOPE, page_limit=page_limit, max_pages=max_pages
        ),
        transport,
    )


@pytest.mark.parametrize("output_file", [True, False])
async def test_gemini_workspace_rule_reaches_staging_and_chat(
    db_session: AsyncSession, output_file: bool
) -> None:
    runtime, transport = await _gemini()
    files = {f".venv/lib/{n}.py": b"x" for n in range(3000)}
    if output_file:
        files["outputs/report.csv"] = b"ok"
    transport.snapshots["e1"] = _snapshot(files, (".venv/bin/python",))
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    staged, notes = await stage_files(world.sm, runtime, tenant_id=world.tenant_id)
    expected = ["outputs/report.csv"] if output_file else []
    assert [file.filename for file in staged] == expected and notes == []
    posted: list[str] = []
    skipped: list[SkippedFile] = []

    async def post(file: DeliverableFile) -> None:
        posted.append(file.filename)

    async def on_skip(file: SkippedFile) -> None:
        skipped.append(file)

    await sweep_outputs(runtime, post=post, on_skip=on_skip, sleep=_no_sleep)
    assert posted == expected and skipped == []


async def test_gemini_chat_caps_files_and_names_skipped_link_once() -> None:
    runtime, transport = await _gemini()
    transport.snapshots["e1"] = _snapshot(
        {f"outputs/file-{n:02}.csv": b"x" for n in range(25)},
        ("outputs/linked.csv",),
    )
    posted: list[str] = []
    skipped: list[SkippedFile] = []
    noticed = NoticedFiles()

    async def post(file: DeliverableFile) -> None:
        posted.append(file.filename)

    async def on_skip(file: SkippedFile) -> None:
        skipped.append(file)

    await sweep_outputs(runtime, post=post, on_skip=on_skip, noticed=noticed, sleep=_no_sleep)
    assert len(posted) == 10
    assert {file.reason for file in skipped} == {"count", "link"}
    assert len(skipped) == 2
    await sweep_outputs(runtime, post=post, on_skip=on_skip, noticed=noticed, sleep=_no_sleep)
    assert len(posted) == 20
    assert sum(file.reason == "count" for file in skipped) == 2
    assert sum(file.reason == "link" for file in skipped) == 1


async def test_gemini_chat_counts_deferred_offers_and_notices_once() -> None:
    runtime, transport = await _gemini()
    transport.snapshots["e1"] = _snapshot({f"outputs/file-{n:02}.csv": b"x" for n in range(12)})
    offered: list[str] = []
    skipped: list[SkippedFile] = []

    async def offer(file: DeliverableFile) -> None:
        offered.append(file.filename)
        if len(offered) > 5:
            raise OutputDeliveryDeferred("waiting for consent")

    async def on_skip(file: SkippedFile) -> None:
        skipped.append(file)

    posted = await sweep_outputs(runtime, post=offer, on_skip=on_skip, sleep=_no_sleep)
    assert posted == 5
    assert len(offered) == 10
    assert [file.reason for file in skipped] == ["count"]


async def _reply(
    runtime: OutputRuntime, noticed: NoticedFiles | None = None, *, max_bytes: int = 1000
) -> tuple[list[str], list[SkippedFile]]:
    posted: list[str] = []
    skipped: list[SkippedFile] = []

    async def post(file: DeliverableFile) -> None:
        posted.append(file.filename)

    async def on_skip(file: SkippedFile) -> None:
        skipped.append(file)

    await sweep_outputs(
        runtime,
        post=post,
        on_skip=on_skip,
        sleep=_no_sleep,
        noticed=noticed,
        max_bytes=max_bytes,
    )
    return posted, skipped


async def test_files_held_back_by_the_outputs_folder_are_not_the_next_replys_news() -> None:
    runtime, transport = await _gemini()
    work = {"scratch.py": b"x", "data/raw.json": b"{}"}
    transport.snapshots["e1"] = _snapshot({"outputs/report.csv": b"ok", **work}, ("linked.csv",))
    noticed = NoticedFiles()
    assert await _reply(runtime, noticed) == (["outputs/report.csv"], [])
    assert await _reply(runtime, noticed) == ([], [])
    transport.snapshots["e1"] = _snapshot(
        {"outputs/report.csv": b"ok", **work, "analysis.csv": b"new", "scratch.py": b"changed"}
    )
    assert await _reply(runtime) == (["analysis.csv", "scratch.py"], [])


async def test_a_file_the_caller_never_takes_holds_nothing_back() -> None:
    """Agent chat keeps charts only: a table in the outputs folder must not hide them."""
    runtime, transport = await _gemini()
    transport.snapshots["e1"] = _snapshot({"outputs/data.csv": b"1", "chart.png": b"p"})
    kept: list[str] = []

    async def keep(file: DeliverableFile) -> None:
        kept.append(file.filename)

    def charts(names: Sequence[str]) -> list[int]:
        return [index for index, name in enumerate(names) if name.endswith(".png")]

    await sweep_outputs(runtime, post=keep, order=charts, sleep=_no_sleep)
    assert kept == ["chart.png"]


async def test_an_offer_still_waiting_uses_none_of_the_replys_limit() -> None:
    runtime, transport = await _gemini()
    waiting = {f"outputs/file-{n:02}.csv": b"x" for n in range(10)}
    transport.snapshots["e1"] = _snapshot({**waiting, "outputs/summary.csv": b"new"})
    offered: list[str] = []

    async def offer(file: DeliverableFile) -> None:
        if file.filename in waiting:
            raise OutputDeliveryDeferred(file.file_id, still_waiting=True)
        offered.append(file.filename)

    await sweep_outputs(runtime, post=offer, sleep=_no_sleep)
    assert offered == ["outputs/summary.csv"]


async def test_only_a_file_that_can_be_sent_holds_work_files_back() -> None:
    runtime, transport = await _gemini()
    noticed = NoticedFiles()
    transport.snapshots["e1"] = _snapshot(
        {"outputs/big.csv": b"x" * 20, "one.csv": b"1"}, ("outputs/linked.csv",)
    )
    posted, skipped = await _reply(runtime, noticed, max_bytes=10)
    assert posted == ["one.csv"] and [file.reason for file in skipped] == ["link", "oversize"]
    transport.snapshots["e1"] = _snapshot(
        {"outputs/big.csv": b"x" * 20, "one.csv": b"1", "two.csv": b"2"}, ("outputs/linked.csv",)
    )
    assert await _reply(runtime, noticed, max_bytes=10) == (["two.csv"], [])


async def test_a_reply_names_all_its_links_in_one_notice() -> None:
    runtime, transport = await _gemini()
    names = [f"link-{n:03}" for n in range(300)]
    transport.snapshots["e1"] = _snapshot({}, tuple(names))
    noticed = NoticedFiles()
    _, skipped = await _reply(runtime, noticed)
    assert [file.entries for file in skipped] == [_links(*names)]
    assert render_skip_notice(skipped[0]) == (
        "`link-000`, `link-001`, `link-002` and 297 more could not be sent because they were "
        "links. Ask me to save them as regular files."
    )
    assert await _reply(runtime, noticed) == ([], [])


async def test_a_later_step_of_a_lane_gets_its_own_work_file(db_session: AsyncSession) -> None:
    runtime, transport = await _gemini()
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    transport.snapshots["e1"] = _snapshot({"outputs/report.csv": b"ok", "scratch.py": b"x"})
    first, _ = await stage_files(world.sm, runtime, tenant_id=world.tenant_id, step=True)
    assert [file.filename for file in first] == ["outputs/report.csv"]

    async def keep(keys: frozenset[str]) -> None:
        del keys

    lane = LaneFiles(take=keep)
    await lane.snapshot(runtime)
    transport.snapshots["e1"] = _snapshot(
        {"outputs/report.csv": b"ok", "scratch.py": b"x", "analysis.csv": b"new"}
    )
    second, notes = await stage_files(
        world.sm, runtime, tenant_id=world.tenant_id, step=True, earlier=lane.keys
    )
    assert [file.filename for file in second] == ["analysis.csv"] and notes == []


def _links(*paths: str) -> tuple[tuple[str, str], ...]:
    return tuple((path, "link") for path in paths)


async def test_plain_work_file_reaches_staging_and_chat(db_session: AsyncSession) -> None:
    runtime, transport = await _gemini()
    transport.snapshots["e1"] = _snapshot({"report.csv": b"ok"}, ("linked.csv",))
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    staged, notes = await stage_files(world.sm, runtime, tenant_id=world.tenant_id)
    assert [file.filename for file in staged] == ["report.csv"]
    assert notes == [
        "`linked.csv` could not be sent because it was a link. Ask me to save it as a regular file."
    ]
    assert await _deliver(runtime) == {"report.csv": b"ok"}
    skipped: list[SkippedFile] = []

    async def post(file: DeliverableFile) -> None:
        pass

    async def on_skip(file: SkippedFile) -> None:
        skipped.append(file)

    await sweep_outputs(runtime, post=post, on_skip=on_skip, sleep=_no_sleep)
    assert [(file.filename, file.reason) for file in skipped] == [("linked.csv", "link")]


async def test_artifact_listing_names_its_page_bound(db_session: AsyncSession) -> None:
    runtime, transport = await _gemini(page_limit=2, max_pages=2)
    transport.snapshots["e1"] = _snapshot({f"outputs/file-{n}.csv": b"x" for n in range(5)})
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    staged, notes = await stage_files(world.sm, runtime, tenant_id=world.tenant_id)
    assert len(staged) == 4
    assert "I could check only the first 4 files; ask me to check the rest." in notes
    skipped: list[SkippedFile] = []

    async def on_skip(file: SkippedFile) -> None:
        skipped.append(file)

    async def post(file: DeliverableFile) -> None:
        pass

    await sweep_outputs(runtime, post=post, on_skip=on_skip, sleep=_no_sleep)
    assert [file.reason for file in skipped] == ["listing_limit"]


async def test_listing_limit_notice_failure_keeps_sending_files() -> None:
    runtime, transport = await _gemini(page_limit=2, max_pages=2)
    transport.snapshots["e1"] = _snapshot({f"outputs/file-{n}.csv": b"x" for n in range(5)})
    posted: list[str] = []

    async def post(file: DeliverableFile) -> None:
        posted.append(file.filename)

    async def broken_notice(file: SkippedFile) -> None:
        raise RuntimeError("notice unavailable")

    await sweep_outputs(runtime, post=post, on_skip=broken_notice, sleep=_no_sleep)
    assert posted == [f"outputs/file-{n}.csv" for n in range(4)]


async def test_gemini_runtime_keeps_plain_output_and_reports_skipped_link() -> None:
    runtime, transport = await _gemini()
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w") as archive:
        link = tarfile.TarInfo("outputs/linked.csv")
        link.type, link.linkname = tarfile.SYMTYPE, "../../outside"
        archive.addfile(link)
        plain = tarfile.TarInfo("outputs/report.csv")
        plain.size = 4
        archive.addfile(plain, io.BytesIO(b"data"))
    transport.snapshots["e1"] = out.getvalue()
    assert [item.filename for item in await runtime.list_outputs()] == ["outputs/report.csv"]
    assert isinstance(runtime, ArtifactOutputRuntime)
    assert runtime.skipped_output_entries == (("outputs/linked.csv", "link"),)


class _Record:
    """An agent or environment port that only answers `retrieve`."""

    def __init__(self, value: Agent | Environment) -> None:
        self.value = value

    async def retrieve(self, scope: Scope, ref: ResourceRef) -> Agent | Environment:
        return self.value


class _SelfHostedHarness:
    """The harness output routes over files the agent saved in its workspace."""

    def __init__(self, *, legacy: bool = False) -> None:
        self.saved = dict(FILES)
        self.legacy = legacy
        self.listed_size: dict[str, int] = {}
        self.reads = 0

    def _ids(self) -> dict[str, str]:
        return {wire.output_id(path, f"1-{len(body)}-1"): path for path, body in self.saved.items()}

    def handle(self, request: httpx.Request) -> httpx.Response:
        if self.legacy:
            return httpx.Response(404, json={"detail": "Not Found"})
        tail = request.url.path.split("/outputs", 1)[1].strip("/").split("/")
        ids = self._ids()
        if tail == [""]:
            listed = [
                {
                    "id": key,
                    "path": path,
                    "size_bytes": self.listed_size.get(path, len(self.saved[path])),
                    "modified_at": STAMP,
                }
                for key, path in ids.items()
            ]
            return httpx.Response(200, json={"outputs": listed})
        path = ids[tail[0]]
        if tail[1:] == ["delete"]:
            del self.saved[path]
            return httpx.Response(200, json={"deleted": True, "id": tail[0]})
        self.reads += 1
        body = base64.b64encode(self.saved[path]).decode()
        return httpx.Response(
            200, json={"id": tail[0], "size_bytes": len(self.saved[path]), "content_b64": body}
        )


async def _selfhosted(client: httpx.AsyncClient) -> OutputRuntime:
    def ref(kind: str) -> ResourceRef:
        return ResourceRef(
            provider="selfhosted", kind=kind, id=kind, account_scope_id="t", tenant_id="t"
        )

    spec = AgentSpec(name="a", model=ModelRef(provider="selfhosted", id="model"))
    agent = Agent(ref=ref("agent"), revision=Revision(local=1), spec=spec, created_at=NOW)
    env = Environment(
        ref=ref("environment"),
        revision=Revision(local=1),
        spec=EnvironmentSpec(name="e", execution="self_hosted"),
        created_at=NOW,
    )
    driver = SelfHostedDriver(
        DirectTransport(client, base_url="https://harness", token="token"),
        account_scope_id="t",
        agents=cast(Agents, _Record(agent)),
        environments=cast(Environments, _Record(env)),
        authorization=lambda scope, kind, id_: scope == SCOPE,
        model="model",
    )
    session = await driver.sessions.create(
        SCOPE,
        SessionSpec(
            agent=agent.ref,
            agent_revision=agent.revision,
            environment=env.ref,
            config_revision=1,
        ),
        key="session",
    )
    return ArtifactOutputRuntime(driver.artifacts, session.ref, scope=SCOPE)


async def test_anthropic_outputs_are_delivered_once_then_deleted() -> None:
    runtime, deleted = _anthropic()
    assert await _deliver(runtime) == FILES, "every file is posted with its bytes"
    assert sorted(deleted) == ["file_0", "file_1"], "each posted file is deleted"
    assert await _deliver(runtime) == {}, "nothing is delivered twice"


async def test_openai_delivers_outputs_from_every_page_once() -> None:
    expected = {f"report-{i}.txt": str(i).encode() for i in range(105)}
    live = dict(expected)
    pages: list[tuple[int, str | None]] = []
    session_path = "/v1/agents/sessions/s"

    def record(name: str) -> dict[str, str | int]:
        return {
            "id": name,
            "session_id": "s",
            "turn_id": "turn",
            "path": f"/mnt/data/{name}",
            "size_bytes": len(live[name]),
            "created_at": int(NOW.timestamp()),
        }

    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == session_path:
            return httpx.Response(200, json={"id": "s"})
        suffix = path.removeprefix(session_path + "/artifacts")
        if suffix == "":
            limit = int(request.url.params["limit"])
            assert 0 < limit <= 100
            after = request.url.params.get("after")
            pages.append((limit, after))
            names = list(live)
            start = names.index(after) + 1 if after is not None else 0
            batch = names[start : start + limit]
            return httpx.Response(
                200,
                json={
                    "data": [record(name) for name in batch],
                    "has_more": start + len(batch) < len(names),
                    "last_id": batch[-1] if batch else None,
                },
            )
        name, _, content = suffix.strip("/").partition("/")
        if request.method == "DELETE":
            del live[name]
            return httpx.Response(200, json={"id": name, "deleted": True})
        if content == "content":
            return httpx.Response(200, content=live[name])
        return httpx.Response(200, json=record(name))

    http = httpx.AsyncClient(transport=httpx.MockTransport(handle))
    async with AsyncOpenAI(api_key="test", http_client=http) as sdk:
        driver = OpenAIDriver(
            SDKTransport(sdk),
            account_scope_id="a",
            journal=MemoryRecoveryJournal(),
            usage_revisions=MemoryUsageRevisions(),
            authorization=lambda scope, kind, id_: scope == SCOPE,
        )
        session = ResourceRef(
            provider="openai",
            kind="session",
            id="s",
            account_scope_id="a",
            tenant_id="t",
            account_id="a",
        )
        runtime = ArtifactOutputRuntime(driver.artifacts, session, scope=SCOPE)
        assert await _deliver(runtime) == expected
        assert pages == [(100, None), (100, "report-99.txt")]
        assert live == {}
        assert await _deliver(runtime) == {}


async def test_selfhosted_outputs_are_delivered_once_then_deleted() -> None:
    """Files a self-hosted agent saves reach the reply, then leave its workspace."""
    harness = _SelfHostedHarness()
    async with httpx.AsyncClient(transport=httpx.MockTransport(harness.handle)) as client:
        runtime = await _selfhosted(client)
        assert await _deliver(runtime) == FILES, "every saved file is posted with its bytes"
        assert harness.saved == {}, "each posted file is deleted from the workspace"
        assert await _deliver(runtime) == {}, "nothing is delivered twice"


async def test_selfhosted_outputs_when_harness_predates_files_then_reply_unaffected() -> None:
    """A harness without the output routes delivers no files and raises nothing."""
    harness = _SelfHostedHarness(legacy=True)
    async with httpx.AsyncClient(transport=httpx.MockTransport(harness.handle)) as client:
        runtime = await _selfhosted(client)
        assert await _deliver(runtime) == {}, "an old harness delivers nothing"
    assert harness.saved == FILES, "nothing is deleted on an old harness"


async def test_selfhosted_output_when_over_harness_limit_then_noticed_once_and_never_read() -> None:
    """A file the harness will not hand over is announced once, never fetched or retried."""
    harness = _SelfHostedHarness()
    harness.saved = {"big.bin": b"x"}
    harness.listed_size = {"big.bin": wire.OUTPUT_FILE_MAX_BYTES + 1}
    skipped: list[SkippedFile] = []
    noticed = NoticedFiles()

    async def post(file: DeliverableFile) -> None:
        raise AssertionError(f"posted {file.filename}")

    async def on_skip(file: SkippedFile) -> None:
        skipped.append(file)

    async with httpx.AsyncClient(transport=httpx.MockTransport(harness.handle)) as client:
        runtime = await _selfhosted(client)
        for _ in range(2):
            await sweep_outputs(
                runtime,
                post=post,
                on_skip=on_skip,
                noticed=noticed,
                sleep=_no_sleep,
                max_bytes=200 * 1024 * 1024,
            )
    assert harness.reads == 0, "a file over the harness limit is never downloaded"
    assert [file.filename for file in skipped] == ["big.bin"], "announced once"
    notice = render_oversize_notice(skipped[0], max_bytes=200 * 1024 * 1024)
    assert "over the 32 MB upload limit" in notice, f"the harness limit is quoted: {notice}"


async def test_gemini_outputs_are_delivered_once_then_ledgered() -> None:
    runtime, transport = await _gemini()
    assert await _deliver(runtime) == FILES, "every file is posted with its bytes"
    assert await _deliver(runtime) == {}, "the ledger hides delivered workspace files"
    transport.snapshots["e1"] = _snapshot({**FILES, "notes.txt": b"edited"})
    assert await _deliver(runtime) == {"notes.txt": b"edited"}, (
        "a rewritten file is delivered again"
    )


_ALLOWED = {"output_delivery.py", "output_ports_compat.py", "output_runtime.py"}


def test_no_module_sweeps_or_lists_files_outside_the_runtime_layer() -> None:
    root = Path(__file__).resolve().parents[2]
    offenders: list[str] = []
    for path in root.glob("*/**/daimon/**/*.py"):
        if path.name in _ALLOWED or "tests" in path.parts or ".venv" in path.parts:
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Attribute) and node.attr in {"sweep_session_outputs"}:
                offenders.append(f"{path}:{node.lineno}")
            if isinstance(node, ast.Name) and node.id == "sweep_session_outputs":
                offenders.append(f"{path}:{node.lineno}")
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "list"
                and isinstance(node.func.value, ast.Attribute)
                and node.func.value.attr == "files"
            ):
                offenders.append(f"{path}:{node.lineno}")
    assert not offenders, f"output files go through the output runtime: {offenders}"
