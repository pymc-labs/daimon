"""Offline binary snapshot and immutable inline bundle proofs."""

import hashlib
import io
import tarfile
import threading
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import pytest
from mux.contracts.actions import UserMessage
from mux.contracts.events import TextPart
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef, PageRequest, Scope, SkillRef
from mux.contracts.ports import DismissesArtifacts
from mux.contracts.resources import (
    AgentSpec,
    EnvironmentSpec,
    Session,
    SessionSpec,
    SkillUpload,
    SkillUploadFile,
    WorkspaceSource,
)
from mux.drivers.gemini import GeminiManagedAgents
from mux.drivers.gemini.resources import parse_snapshot
from mux.drivers.gemini.skill_deployment import GCSBundleDeployment, file_manifest
from mux.drivers.gemini.storage import ALL, Keys, Records
from mux.drivers.gemini.transport import Object
from mux.errors import (
    ContinuityLost,
    OperationConflict,
    ProviderError,
    ScopeViolation,
    UnsupportedCapability,
)
from mux.state.memory import MemoryStateStore
from mux.testing.drivers.gemini.fake import FakeTransport, MemoryStorage

SCOPE = Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="allowed")
type Resources = tuple[GeminiManagedAgents, FakeTransport, MemoryStorage, MemoryStateStore]


@pytest.fixture
async def resources() -> Resources:
    transport, storage, state = FakeTransport(), MemoryStorage(), MemoryStateStore()
    return (
        GeminiManagedAgents(
            transport, storage=storage, state_store=state, account_scope_id="project"
        ),
        transport,
        storage,
        state,
    )


def bundle(body: bytes = b"# Original", title: str = "original") -> SkillUpload:
    return SkillUpload(
        display_title=title,
        files=(
            SkillUploadFile(path="SKILL.md", content=body),
            SkillUploadFile(path="scripts/run.py", content=b"print(1)\n"),
        ),
    )


async def session(
    ma: GeminiManagedAgents,
    agent: AgentSpec,
    env: EnvironmentSpec,
    skills: tuple[SkillRef, ...] = (),
) -> Session:
    a = await ma.agents.create(SCOPE, agent, key="agent")
    e = await ma.environments.create(SCOPE, env, key="env")
    return await ma.sessions.create(
        SCOPE,
        SessionSpec(
            agent=a.ref,
            agent_revision=a.revision,
            environment=e.ref,
            config_revision=1,
            skills=skills,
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


async def send(
    ma: GeminiManagedAgents,
    transport: FakeTransport,
    s: Session,
    key: str = "send",
    id_: str = "i1",
) -> None:
    stamp = datetime.now(UTC).isoformat()
    transport.responses.append(
        {
            "id": id_,
            "status": "completed",
            "created": stamp,
            "updated": stamp,
            "environment_id": "e1",
            "steps": [],
            "usage": None,
        }
    )
    await ma.events.send(SCOPE, s.ref, (UserMessage(content=(TextPart(text="hello"),)),), key=key)


async def chunks(body: bytes) -> AsyncIterator[bytes]:
    yield body[:3]
    yield body[3:]


def snapshot(files: dict[str, bytes]) -> bytes:
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w:gz") as archive:
        for path, data in files.items():
            info = tarfile.TarInfo(path)
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
    return out.getvalue()


def snapshot_with_links(files: dict[str, bytes], links: tuple[str, ...]) -> bytes:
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


@pytest.mark.asyncio
async def test_pinned_bundle_survives_publish_restart_and_mounts_exact_sources(
    resources: Resources,
) -> None:
    ma, transport, storage, state = resources
    original = await ma.skills.create(SCOPE, bundle(), key="skill")
    assert original.latest_version is not None
    s = await session(
        ma,
        AgentSpec(
            name="a",
            model=ModelRef(provider="gemini", id="gemini-3.8-flash"),
            skills=(original.latest_version,),
        ),
        EnvironmentSpec(name="e"),
    )
    newer = await ma.skills.publish_version(
        SCOPE, original.id, bundle(b"# New", "new"), key="publish"
    )
    assert newer.ref != original.latest_version
    ma = GeminiManagedAgents(
        transport, storage=storage, state_store=state.restart(), account_scope_id="project"
    )
    assert await ma.skills.create(SCOPE, bundle(), key="skill") == original
    assert (
        await ma.skills.publish_version(SCOPE, original.id, bundle(b"# New", "new"), key="publish")
        == newer
    )
    await send(ma, transport, s)
    assert transport.requests[0]["environment"] == {
        "type": "remote",
        "sources": [
            {
                "type": "inline",
                "target": f".agents/skills/{original.id}/SKILL.md",
                "content": "# Original",
            },
            {
                "type": "inline",
                "target": f".agents/skills/{original.id}/scripts/run.py",
                "content": "print(1)\n",
            },
        ],
    }
    await send(ma, transport, s, "second", "i2")
    assert transport.requests[1]["environment"] == "e1"
    with pytest.raises(ProviderError, match="skill_in_use"):
        await ma.skills.delete(SCOPE, original.id, key="delete")


@pytest.mark.asyncio
async def test_host_upload_exact_binary_replay_and_scope_without_provider_io(
    resources: Resources,
) -> None:
    ma, transport, storage, state = resources
    data = b"\x00\xff" + bytes(range(256)) * 300
    first = await ma.artifacts.upload(
        SCOPE, chunks(data), filename="raw.bin", media_type="application/octet-stream", key="upload"
    )
    ma = GeminiManagedAgents(
        transport, storage=storage, state_store=state.restart(), account_scope_id="project"
    )
    assert (
        await ma.artifacts.upload(
            SCOPE,
            chunks(data),
            filename="raw.bin",
            media_type="application/octet-stream",
            key="upload",
        )
        == first
    )
    assert b"".join([part async for part in ma.artifacts.download(SCOPE, first.ref)]) == data
    with pytest.raises(OperationConflict):
        await ma.artifacts.upload(
            SCOPE,
            chunks(b"changed"),
            filename="raw.bin",
            media_type="application/octet-stream",
            key="upload",
        )
    for change in ({"tenant_id": "other"}, {"account_id": "other"}, {"account_scope_id": "other"}):
        with pytest.raises(ScopeViolation):
            await ma.artifacts.retrieve(SCOPE, first.ref.model_copy(update=change))
    with pytest.raises(ScopeViolation):
        await ma.artifacts.upload(
            SCOPE.model_copy(update={"principal_id": "other"}),
            chunks(data),
            filename="raw.bin",
            media_type="application/octet-stream",
            key="upload",
        )
    receipt = await ma.artifacts.delete(SCOPE, first.ref, key="delete")
    assert await ma.artifacts.delete(SCOPE, first.ref, key="delete") == receipt
    assert not transport.requests and not transport.snapshot_reads


@pytest.mark.asyncio
async def test_inline_uploaded_text_mount_and_binary_mount_refusal(resources: Resources) -> None:
    ma, transport, _, _ = resources
    text = await ma.artifacts.upload(
        SCOPE, chunks(b"hello\n"), filename="input.txt", media_type="text/plain", key="upload"
    )
    env = EnvironmentSpec(
        name="e",
        sources=(WorkspaceSource(kind="file", target_path="inputs/input.txt", artifact=text.ref),),
    )
    s = await session(
        ma, AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")), env
    )
    await send(ma, transport, s)
    assert transport.requests[0]["environment"] == {
        "type": "remote",
        "sources": [{"type": "inline", "target": "inputs/input.txt", "content": "hello\n"}],
    }
    with pytest.raises(ProviderError, match="artifact_in_use"):
        await ma.artifacts.delete(SCOPE, text.ref, key="delete")
    binary = await ma.artifacts.upload(
        SCOPE,
        chunks(b"\xff"),
        filename="binary",
        media_type="application/octet-stream",
        key="binary",
    )
    with pytest.raises(UnsupportedCapability, match="binary_inline_source"):
        await ma.environments.create(
            SCOPE,
            env.model_copy(
                update={
                    "sources": (
                        WorkspaceSource(kind="file", target_path="binary", artifact=binary.ref),
                    )
                }
            ),
            key="binary-env",
        )
    assert len(transport.requests) == 1


@pytest.mark.asyncio
async def test_output_snapshot_pagination_is_stable_and_download_revalidates_bytes(
    resources: Resources,
) -> None:
    ma, transport, storage, state = resources
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(name="e"),
    )
    await send(ma, transport, s)
    data = b"\x00\xff" + bytes(range(256)) * 300
    transport.snapshots["e1"] = snapshot({"a.bin": data, "nested/b.txt": b"B"})
    filtered = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest(limit=1), turn_id="i1")
    first = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest(limit=1))
    assert first.has_more and first.next_cursor is not None
    assert filtered.next_cursor != first.next_cursor
    ma = GeminiManagedAgents(
        transport, storage=storage, state_store=state.restart(), account_scope_id="project"
    )
    transport.snapshots["e1"] = snapshot({"a.bin": data, "c.txt": b"new"})
    second = await ma.artifacts.list(
        SCOPE, s.ref, page=PageRequest(limit=1, cursor=first.next_cursor)
    )
    assert second.data[0].filename == "nested/b.txt" and not second.has_more
    assert transport.snapshot_reads == ["e1", "e1"]
    assert (
        b"".join([part async for part in ma.artifacts.download(SCOPE, first.data[0].ref)]) == data
    )
    with pytest.raises(ProviderError, match="artifact_unavailable"):
        _ = [part async for part in ma.artifacts.download(SCOPE, second.data[0].ref)]
    transport.snapshots["e1"] = snapshot({"a.bin": b"changed"})
    with pytest.raises(ProviderError, match="artifact_changed"):
        _ = [part async for part in ma.artifacts.download(SCOPE, first.data[0].ref)]
    # A workspace file cannot be removed: deleting records it as delivered.
    await ma.artifacts.delete(SCOPE, first.data[0].ref, key="delete")
    transport.snapshots["e1"] = snapshot({"a.bin": b"changed", "c.txt": b"new"})
    relisted = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert [a.filename for a in relisted.data] == ["a.bin", "c.txt"], (
        "a changed file is a new artifact; the delivered original is not listed"
    )
    transport.snapshots["e1"] = snapshot({"a.bin": data, "c.txt": b"new"})
    relisted = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert [a.filename for a in relisted.data] == ["c.txt"], "delivered file left the listing"
    transport.snapshots["e1"] = ProviderError("not_found", retryable=False)
    with pytest.raises(ContinuityLost) as lost:
        _ = [part async for part in ma.artifacts.download(SCOPE, first.data[0].ref)]
    assert lost.value.binding_id == "binding"


@pytest.mark.asyncio
async def test_an_unchanged_file_keeps_its_id_on_a_later_turn(resources: Resources) -> None:
    """A host tells the files a turn made from those an earlier turn left by id."""
    ma, transport, _, _ = resources
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(name="e"),
    )
    await send(ma, transport, s)
    transport.snapshots["e1"] = snapshot({"kept.csv": b"a", "edited.csv": b"1"})
    first = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    await send(ma, transport, s, "next-turn", "i2")
    transport.snapshots["e1"] = snapshot({"kept.csv": b"a", "edited.csv": b"2", "new.csv": b"n"})
    later = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    before = {a.filename: a.ref.id for a in first.data}
    after = {a.filename: a.ref.id for a in later.data}
    assert after["kept.csv"] == before["kept.csv"], "same path and bytes, same id"
    assert after["edited.csv"] != before["edited.csv"], "new bytes are a new file"
    assert b"".join([p async for p in ma.artifacts.download(SCOPE, later.data[0].ref)])


@pytest.mark.asyncio
async def test_a_file_names_its_turn_only_when_every_earlier_turn_was_listed_at_its_end(
    resources: Resources,
) -> None:
    """A turn listed while it still ran may have left more files afterwards."""
    ma, transport, _, _ = resources
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(name="e"),
    )
    transport.snapshots["e1"] = snapshot({"a.csv": b"1"})
    stamp = datetime.now(UTC).isoformat()
    running: Object = {
        "id": "i1",
        "status": "in_progress",
        "created": stamp,
        "updated": stamp,
        "environment_id": "e1",
        "steps": [],
        "usage": None,
    }
    transport.responses.append(running)
    text = (UserMessage(content=(TextPart(text="hello"),)),)
    await ma.events.send(SCOPE, s.ref, text, key="send")
    page = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert (page.turn_id, [a.turn_id for a in page.data]) == ("i1", ["i1"])
    call: Object = {"type": "code_execution_call", "id": "c", "arguments": {"code": "ls"}}
    transport.saved["i1"] = {**running, "status": "completed", "steps": [call]}
    await ma.sessions.retrieve(SCOPE, s.ref)
    await send(ma, transport, s, "second", "i2")
    transport.snapshots["e1"] = snapshot({"a.csv": b"1", "b.csv": b"1"})
    page = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert (page.turn_id, [a.turn_id for a in page.data]) == ("i2", ["i1", None])
    await send(ma, transport, s, "third", "i3")
    transport.snapshots["e1"] = snapshot({"a.csv": b"1", "b.csv": b"1", "c.csv": b"1"})
    page = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert (page.turn_id, [a.turn_id for a in page.data]) == ("i3", ["i1", None, "i3"])


@pytest.mark.parametrize("path", ["../escape", "/absolute", "a/../b", "a\\b"])
def test_snapshot_rejects_unsafe_paths(path: str) -> None:
    with pytest.raises(ProviderError, match="invalid_snapshot"):
        parse_snapshot(snapshot({path: b"data"}))


@pytest.mark.parametrize("kind", [tarfile.SYMTYPE, tarfile.LNKTYPE, tarfile.FIFOTYPE])
def test_snapshot_skips_links_and_special_files_beside_plain_file(kind: bytes) -> None:
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w") as archive:
        info = tarfile.TarInfo("unsafe")
        info.type, info.linkname = kind, "../../outside"
        archive.addfile(info)
        plain = tarfile.TarInfo("report.csv")
        plain.size = 4
        archive.addfile(plain, io.BytesIO(b"data"))
    assert parse_snapshot(out.getvalue()) == {"report.csv": b"data"}


def test_snapshot_keeps_an_in_archive_hard_link_as_a_second_file() -> None:
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w") as archive:
        plain = tarfile.TarInfo("outputs/report.csv")
        plain.size = 4
        archive.addfile(plain, io.BytesIO(b"data"))
        link = tarfile.TarInfo("outputs/report-copy.csv")
        link.type, link.linkname = tarfile.LNKTYPE, "outputs/report.csv"
        archive.addfile(link)
    assert parse_snapshot(out.getvalue()) == {
        "outputs/report.csv": b"data",
        "outputs/report-copy.csv": b"data",
    }


def test_snapshot_keeps_file_after_three_thousand_other_entries() -> None:
    # Synthetic archive: the real snapshot endpoint's tar shape is exercised by the SDK test.
    files = {f"cache/{n}.txt": b"x" for n in range(3000)}
    files["outputs/report.csv"] = b"ok"
    assert parse_snapshot(snapshot(files))["outputs/report.csv"] == b"ok"


def test_snapshot_refuses_link_with_escaping_name() -> None:
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w") as archive:
        link = tarfile.TarInfo("../outside")
        link.type, link.linkname = tarfile.SYMTYPE, "report.csv"
        archive.addfile(link)
    with pytest.raises(ProviderError, match="invalid_snapshot"):
        parse_snapshot(out.getvalue())


@pytest.mark.asyncio
async def test_output_listing_reports_skipped_link_and_keeps_plain_file(
    resources: Resources,
) -> None:
    ma, transport, _, _ = resources
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(name="e"),
    )
    await send(ma, transport, s)
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w") as archive:
        link = tarfile.TarInfo("outputs/missing.csv")
        link.type, link.linkname = tarfile.SYMTYPE, "../../outside"
        archive.addfile(link)
        plain = tarfile.TarInfo("outputs/report.csv")
        plain.size = 2
        archive.addfile(plain, io.BytesIO(b"ok"))
    transport.snapshots["e1"] = out.getvalue()
    page = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert [a.filename for a in page.data] == ["outputs/report.csv"]
    assert page.skipped_entries == (("outputs/missing.csv", "link"),)


@pytest.mark.asyncio
@pytest.mark.parametrize("output_file", [True, False])
async def test_workspace_ignores_dependency_files_and_links(
    resources: Resources, output_file: bool
) -> None:
    ma, transport, _, _ = resources
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(name="e"),
    )
    await send(ma, transport, s)
    files = {f".venv/lib/{n}.py": b"x" for n in range(3000)}
    if output_file:
        files["outputs/report.csv"] = b"ok"
    transport.snapshots["e1"] = snapshot_with_links(files, (".venv/bin/python",))
    page = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert [a.filename for a in page.data] == (["outputs/report.csv"] if output_file else [])
    assert page.skipped_entries == ()


@pytest.mark.asyncio
async def test_skipped_entries_obey_mount_placed_and_cache_exclusions(resources: Resources) -> None:
    ma, transport, storage, _ = resources
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(name="e"),
    )
    await send(ma, transport, s)
    async with storage.transaction() as records:
        record = records.sessions[s.ref.id]
        record.request["environment"] = {
            "type": "remote",
            "sources": [
                {
                    "type": "repository",
                    "source": "https://example.com/r",
                    "target": "outputs/source",
                }
            ],
        }
        record.placed["outputs/placed.csv"] = "e1:placed"
    transport.snapshots["e1"] = snapshot_with_links(
        {"outputs/report.csv": b"ok"},
        (
            "outputs/source/linked.csv",
            "outputs/placed.csv",
            "outputs/__pycache__/cache.pyc",
            "outputs/linked.csv",
        ),
    )
    page = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert [a.filename for a in page.data] == ["outputs/report.csv"]
    assert page.skipped_entries == (("outputs/linked.csv", "link"),)


@pytest.mark.asyncio
async def test_work_folder_fallback_excludes_a_cloned_repository(resources: Resources) -> None:
    ma, transport, _, _ = resources
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(name="e"),
    )
    await send(ma, transport, s)
    transport.snapshots["e1"] = snapshot(
        {"repo/.git/config": b"x", "repo/report.csv": b"x", "work/report.csv": b"ok"}
    )
    page = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert [a.filename for a in page.data] == ["work/report.csv"]


@pytest.mark.asyncio
async def test_listing_leaves_out_tool_folders_but_keeps_the_outputs_folder_whole(
    resources: Resources,
) -> None:
    ma, transport, _, _ = resources
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(name="e"),
    )
    await send(ma, transport, s)
    transport.snapshots["e1"] = snapshot_with_links(
        {
            ".git/config": b"the workspace root is not a clone",
            ".hidden/data.csv": b"no",
            ".netrc": b"no",
            "build/site.zip": b"no",
            "env/pyvenv.cfg": b"no",
            "env/notes.txt": b"no",
            "outputs/.env": b"ok",
            "outputs/.hidden/report.csv": b"ok",
            "outputs/build/site.zip": b"ok",
            "outputs/repo/.git/config": b"no",
            "outputs/repo/report.csv": b"ok",
            "repo/.git": b"gitdir: elsewhere",
            "repo/other.csv": b"no",
            "report.csv": b"ok",
            "src/.secret": b"no",
        },
        (".profile", "env/bin/python", "linked.csv", "outputs/dist/linked.zip", "repo/linked.csv"),
    )
    page = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert [a.filename for a in page.data] == [
        "outputs/.env",
        "outputs/.hidden/report.csv",
        "outputs/build/site.zip",
        "outputs/repo/report.csv",
        "report.csv",
    ]
    assert page.skipped_entries == (("linked.csv", "link"), ("outputs/dist/linked.zip", "link"))


@pytest.mark.asyncio
async def test_a_session_saves_only_its_newest_listing(resources: Resources) -> None:
    """Its row is read and written on every turn. One that already holds many shrinks."""
    ma, transport, storage, _ = resources
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(name="e"),
    )
    await send(ma, transport, s)
    async with storage.transaction() as records:
        for n in range(6):
            records.artifact_pages[f"old-{n}"] = s.ref.id, None, "asc", ("a", "b")
    files = {"a.csv": b"1", "b.csv": b"1"}
    for n in range(3):
        files[f"new-{n}.csv"] = b"1"
        transport.snapshots["e1"] = snapshot(files)
        page = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest(limit=1))
        async with storage.transaction() as records:
            assert [len(saved[3]) for saved in records.artifact_pages.values()] == [len(files)]
        assert page.next_cursor is not None
        rest = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest(cursor=page.next_cursor))
        assert len(rest.data) == len(files) - 1


@pytest.mark.asyncio
async def test_a_listing_ends_an_older_ones_cursor_but_never_its_first_page() -> None:
    class Overtaken(MemoryStorage):
        """Runs `then` once, right after the next listing is saved."""

        then: Callable[[], Awaitable[object]] | None = None

        @asynccontextmanager
        async def transaction(
            self, keys: Keys = ALL, *, after_dispatch: bool = False
        ) -> AsyncIterator[Records]:
            async with super().transaction(keys, after_dispatch=after_dispatch) as records:
                yield records
            then, self.then = self.then, None
            if then is not None:
                await then()

    transport, storage = FakeTransport(), Overtaken()
    ma = GeminiManagedAgents(
        transport, storage=storage, state_store=MemoryStateStore(), account_scope_id="project"
    )
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(name="e"),
    )
    await send(ma, transport, s)
    transport.snapshots["e1"] = snapshot({"a.csv": b"1", "b.csv": b"1"})

    async def list_again() -> None:
        transport.snapshots["e1"] = snapshot({"a.csv": b"1", "b.csv": b"1", "c.csv": b"1"})
        await ma.artifacts.list(SCOPE, s.ref, page=PageRequest(limit=1))

    storage.then = list_again
    page = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest(limit=1))
    assert [a.filename for a in page.data] == ["a.csv"] and page.turn_id == "i1"
    with pytest.raises(ScopeViolation, match="snapshot cursor"):
        await ma.artifacts.list(SCOPE, s.ref, page=PageRequest(cursor=page.next_cursor))


@pytest.mark.asyncio
async def test_a_listing_hashes_each_file_once_and_off_the_event_loop(
    resources: Resources, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Thousands of files hashed on the loop hold up every other chat."""
    ma, transport, _, _ = resources
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(name="e"),
    )
    await send(ma, transport, s)
    files = {f"{n}.csv": b"file %d" % n for n in range(3)}
    transport.snapshots["e1"] = snapshot(files)
    hashed: list[tuple[bytes, bool]] = []
    sha256 = hashlib.sha256

    def spy(data: bytes = b"") -> object:
        if data in files.values():
            hashed.append((data, threading.current_thread() is threading.main_thread()))
        return sha256(data)

    monkeypatch.setattr(hashlib, "sha256", spy)
    await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert sorted(hashed) == [(data, False) for data in files.values()]


@pytest.mark.asyncio
async def test_dismissed_files_leave_later_listings_until_they_change(
    resources: Resources,
) -> None:
    ma, transport, _, _ = resources
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(name="e"),
    )
    await send(ma, transport, s)
    transport.snapshots["e1"] = snapshot({"a.csv": b"1", "b.csv": b"1", "c.csv": b"1"})
    first = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert isinstance(ma.artifacts, DismissesArtifacts)
    await ma.artifacts.dismiss(SCOPE, s.ref, [a.ref for a in first.data[:2]])
    transport.snapshots["e1"] = snapshot({"a.csv": b"1", "b.csv": b"2", "c.csv": b"1"})
    second = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert [a.filename for a in second.data] == ["b.csv", "c.csv"]
    other = SCOPE.model_copy(update={"tenant_id": "another"})
    with pytest.raises(ScopeViolation):
        await ma.artifacts.dismiss(other, s.ref, [first.data[2].ref])


def test_snapshot_rejects_duplicate_normalized_paths_and_malformed_archives() -> None:
    with pytest.raises(ProviderError, match="invalid_snapshot"):
        parse_snapshot(snapshot({"same": b"1", "./same": b"2"}))
    with pytest.raises(ProviderError, match="invalid_snapshot"):
        parse_snapshot(b"not a tar archive")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "files",
    [
        (SkillUploadFile(path="other", content=b"x"),),
        (SkillUploadFile(path="../SKILL.md", content=b"x"),),
        (
            SkillUploadFile(path="SKILL.md", content=b"x"),
            SkillUploadFile(path="SKILL.md", content=b"y"),
        ),
    ],
)
async def test_invalid_bundles_refuse_before_provider_io(
    resources: Resources, files: tuple[SkillUploadFile, ...]
) -> None:
    ma, transport, _, _ = resources
    with pytest.raises(ValueError):
        await ma.skills.create(SCOPE, SkillUpload(files=files), key="invalid")
    assert not transport.requests


@pytest.mark.asyncio
async def test_skill_scope_delete_and_cross_operation_key_replay(resources: Resources) -> None:
    ma, _, _, _ = resources
    skill = await ma.skills.create(SCOPE, bundle(), key="skill")
    with pytest.raises(ScopeViolation):
        await ma.skills.retrieve(SCOPE.model_copy(update={"tenant_id": "other"}), skill.id)
    receipt = await ma.skills.delete(SCOPE, skill.id, key="delete")
    assert await ma.skills.delete(SCOPE, skill.id, key="delete") == receipt
    with pytest.raises(OperationConflict):
        await ma.skills.create(SCOPE, bundle(), key="delete")


@pytest.mark.asyncio
async def test_oversized_upload_closes_input_and_commits_nothing(
    resources: Resources, monkeypatch: pytest.MonkeyPatch
) -> None:
    ma, transport, _, _ = resources
    monkeypatch.setattr("mux.drivers.gemini.resources.MAX_ARTIFACT_BYTES", 4)
    closed: list[bool] = []

    async def source() -> AsyncIterator[bytes]:
        try:
            yield b"12345"
        finally:
            closed.append(True)

    with pytest.raises(ProviderError, match="artifact_too_large"):
        await ma.artifacts.upload(
            SCOPE, source(), filename="large", media_type="text/plain", key="large"
        )
    assert closed == [True]
    valid = await ma.artifacts.upload(
        SCOPE, chunks(b"1234"), filename="large", media_type="text/plain", key="large"
    )
    assert valid.size_bytes == 4 and not transport.requests


def test_snapshot_enforces_compressed_and_expanded_limits(monkeypatch: pytest.MonkeyPatch) -> None:
    archive = snapshot({"large": b"x" * 1000})
    monkeypatch.setattr("mux.drivers.gemini.resources.MAX_SNAPSHOT_BYTES", len(archive) - 1)
    with pytest.raises(ProviderError, match="snapshot_too_large"):
        parse_snapshot(archive)
    monkeypatch.setattr("mux.drivers.gemini.resources.MAX_SNAPSHOT_BYTES", 20000)
    monkeypatch.setattr("mux.drivers.gemini.resources.MAX_SNAPSHOT_MEMBER_BYTES", 999)
    with pytest.raises(ProviderError, match="invalid_snapshot"):
        parse_snapshot(archive)
    monkeypatch.setattr("mux.drivers.gemini.resources.MAX_SNAPSHOT_MEMBER_BYTES", 1000)
    monkeypatch.setattr("mux.drivers.gemini.resources.MAX_SNAPSHOT_BYTES", 1999)
    with pytest.raises(ProviderError, match="snapshot_too_large"):
        parse_snapshot(snapshot({"a": b"a" * 1000, "b": b"b" * 1000}))


@pytest.mark.asyncio
async def test_mount_alias_overlap_with_pinned_skills_refuses_before_io(
    resources: Resources,
) -> None:
    ma, transport, _, _ = resources
    skill = await ma.skills.create(SCOPE, bundle(), key="skill")
    assert skill.latest_version is not None
    artifact = await ma.artifacts.upload(
        SCOPE, chunks(b"override"), filename="SKILL.md", media_type="text/plain", key="input"
    )
    with pytest.raises(ValueError, match="overlap"):
        await session(
            ma,
            AgentSpec(
                name="a",
                model=ModelRef(provider="gemini", id="gemini-3.8-flash"),
                skills=(skill.latest_version,),
            ),
            EnvironmentSpec(
                name="e",
                sources=(
                    WorkspaceSource(
                        kind="file",
                        target_path=f"/workspace/.agents/skills/{skill.id}/SKILL.md",
                        artifact=artifact.ref,
                    ),
                ),
            ),
        )
    assert not transport.requests


@pytest.mark.asyncio
async def test_foreign_snapshot_query_and_cursor_fail_before_io(resources: Resources) -> None:
    ma, transport, _, _ = resources
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(name="e"),
    )
    await send(ma, transport, s)
    transport.snapshots["e1"] = snapshot({"a": b"A", "b": b"B"})
    first = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest(limit=1))
    assert first.next_cursor is not None
    for ref in (
        s.ref.model_copy(update={"tenant_id": "foreign"}),
        s.ref.model_copy(update={"account_scope_id": "foreign"}),
    ):
        with pytest.raises(ScopeViolation):
            await ma.artifacts.list(SCOPE, ref, page=PageRequest())
    with pytest.raises(ScopeViolation):
        await ma.artifacts.list(
            SCOPE, s.ref, page=PageRequest(cursor=first.next_cursor, order="desc")
        )
    assert transport.snapshot_reads == ["e1"]


@pytest.mark.asyncio
async def test_snapshot_turn_race_refuses_catalogue_commit(
    resources: Resources, monkeypatch: pytest.MonkeyPatch
) -> None:
    ma, transport, storage, _ = resources
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(name="e"),
    )
    await send(ma, transport, s)

    async def raced_download(environment_id: str) -> bytes:
        assert environment_id == "e1"
        await send(ma, transport, s, "new-turn", "i2")
        return snapshot({"stale": b"old"})

    monkeypatch.setattr(transport, "download_snapshot", raced_download)
    with pytest.raises(ProviderError, match="snapshot_turn_changed"):
        await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    async with storage.transaction() as records:
        assert not records.artifacts and not records.artifact_pages


@pytest.mark.asyncio
async def test_snapshot_network_failure_returns_typed_error_without_partial_bytes(
    resources: Resources,
) -> None:
    ma, transport, _, _ = resources
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(name="e"),
    )
    await send(ma, transport, s)
    transport.snapshots["e1"] = snapshot({"binary": bytes(range(256))})
    found = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    transport.snapshots["e1"] = ProviderError("transient_network", retryable=True)
    emitted: list[bytes] = []
    with pytest.raises(ProviderError) as exc:
        async for part in ma.artifacts.download(SCOPE, found.data[0].ref):
            emitted.append(part)
    assert exc.value.category == "transient_network" and not emitted


@pytest.mark.parametrize("kind", [tarfile.DIRTYPE, tarfile.SYMTYPE, tarfile.FIFOTYPE])
def test_snapshot_refuses_an_entry_that_carries_data_before_skipping_it(kind: bytes) -> None:
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w") as archive:
        info = tarfile.TarInfo("entry")
        info.type, info.size, info.linkname = kind, 10, "elsewhere"
        archive.addfile(info, io.BytesIO(b"1234567890"))
    with pytest.raises(ProviderError, match="invalid_snapshot"):
        parse_snapshot(out.getvalue())


@pytest.mark.asyncio
async def test_relative_workspace_directory_is_distinct_from_workspace_root(
    resources: Resources,
) -> None:
    ma, transport, _, _ = resources
    artifact = await ma.artifacts.upload(
        SCOPE, chunks(b"input"), filename="file", media_type="text/plain", key="input"
    )
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(
            name="e",
            sources=(
                WorkspaceSource(kind="file", target_path="workspace/file", artifact=artifact.ref),
                WorkspaceSource(kind="file", target_path="/workspace/file", artifact=artifact.ref),
            ),
        ),
    )
    await send(ma, transport, s)
    assert transport.requests[0]["environment"] == {
        "type": "remote",
        "sources": [
            {"type": "inline", "target": "workspace/file", "content": "input"},
            {"type": "inline", "target": "/workspace/file", "content": "input"},
        ],
    }


@pytest.mark.asyncio
async def test_session_skills_mount_beside_the_agents_own(resources: Resources) -> None:
    """A template's per-session skill copies mount next to the agent's own skills."""
    ma, transport, _, _ = resources
    own = await ma.skills.create(SCOPE, bundle(), key="own")
    extra = await ma.skills.create(SCOPE, bundle(b"# Extra", "extra"), key="extra")
    assert own.latest_version is not None and extra.latest_version is not None, "pinned"
    s = await session(
        ma,
        AgentSpec(
            name="a",
            model=ModelRef(provider="gemini", id="gemini-3.8-flash"),
            skills=(own.latest_version,),
        ),
        EnvironmentSpec(name="e"),
        skills=(extra.latest_version,),
    )
    await send(ma, transport, s)
    sources = transport.requests[0]["environment"]["sources"]  # type: ignore[index]
    targets = [source["target"] for source in sources]  # type: ignore[index,union-attr]
    assert targets == [
        f".agents/skills/{own.id}/SKILL.md",
        f".agents/skills/{own.id}/scripts/run.py",
        f".agents/skills/{extra.id}/SKILL.md",
        f".agents/skills/{extra.id}/scripts/run.py",
    ], f"both skills mount: {targets}"


@pytest.mark.asyncio
async def test_first_turn_lists_the_agents_files_but_never_its_mounted_skills(
    resources: Resources,
) -> None:
    """Every installed skill sits in the first snapshot; none of it is an output."""
    ma, transport, _, _ = resources
    own = await ma.skills.create(SCOPE, bundle(), key="own")
    extra = await ma.skills.create(SCOPE, bundle(b"# Extra", "extra"), key="extra")
    assert own.latest_version is not None and extra.latest_version is not None, "pinned"
    s = await session(
        ma,
        AgentSpec(
            name="a",
            model=ModelRef(provider="gemini", id="gemini-3.8-flash"),
            skills=(own.latest_version,),
        ),
        EnvironmentSpec(name="e"),
        skills=(extra.latest_version,),
    )
    await send(ma, transport, s)
    transport.snapshots["e1"] = snapshot(
        {
            f".agents/skills/{own.id}/SKILL.md": b"# Original",
            f".agents/skills/{own.id}/scripts/run.py": b"print(1)\n",
            f".agents/skills/{extra.id}/SKILL.md": b"# Edited by the agent",
            f".agents/skills/{extra.id}/scripts/run.py": b"print(1)\n",
            f".agents/skills/{own.id}/dashboard.html": b"<html>",
            f".agents/skills/{own.id}/scripts/__pycache__/run.cpython-312.pyc": b"\x00",
            "report.md": b"# Report",
        }
    )
    listed = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert [a.filename for a in listed.data] == ["report.md"], (
        "installed skills, hidden skill folders, and Python caches are not outputs"
    )


@pytest.mark.asyncio
async def test_mounted_input_file_is_an_output_only_once_the_agent_changes_it(
    resources: Resources,
) -> None:
    ma, transport, _, _ = resources
    text = await ma.artifacts.upload(
        SCOPE, chunks(b"hello\n"), filename="input.txt", media_type="text/plain", key="upload"
    )
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(
            name="e",
            sources=(
                WorkspaceSource(kind="file", target_path="inputs/input.txt", artifact=text.ref),
                WorkspaceSource(kind="file", target_path="/workspace/top.txt", artifact=text.ref),
            ),
        ),
    )
    await send(ma, transport, s)
    transport.snapshots["e1"] = snapshot(
        {"inputs/input.txt": b"hello\n", "top.txt": b"hello\n", "notes.txt": b"n"}
    )
    listed = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert [a.filename for a in listed.data] == ["notes.txt"], "unchanged mounts are not outputs"
    transport.snapshots["e1"] = snapshot(
        {"inputs/input.txt": b"hello, edited\n", "top.txt": b"hello\n", "notes.txt": b"n"}
    )
    listed = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert [a.filename for a in listed.data] == ["inputs/input.txt", "notes.txt"], (
        "an edited mounted file is the agent's work"
    )


@pytest.mark.asyncio
async def test_session_saved_before_the_rule_stops_listing_its_installed_files(
    resources: Resources,
) -> None:
    """The rule reads only the request every session saved at creation, nothing new.

    A session made earlier, here with GCS skill directories and a repository clone,
    is covered after a restart with no migration. A GCS skill hides its own files;
    one whose bundle is unknown hides its whole directory.
    """
    ma, transport, storage, state = resources
    own = await ma.skills.create(SCOPE, bundle(), key="own")
    assert own.latest_version is not None and own.latest_version.version is not None, "pinned"
    version = own.latest_version.version
    s = await session(
        ma,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        EnvironmentSpec(name="e"),
    )
    await send(ma, transport, s)
    async with storage.transaction() as records:
        records.skills[own.id].deployments[version] = GCSBundleDeployment(
            "t", "a", "project", version, "gs://bucket/own/", file_manifest(bundle())
        )
        records.sessions[s.ref.id].request["environment"] = {
            "type": "remote",
            "sources": [
                {"type": "gcs", "source": "gs://bucket/own/", "target": f".agents/skills/{own.id}"},
                {"type": "gcs", "source": "gs://bucket/v1/", "target": ".agents/skills/s1"},
                {"type": "repository", "source": "https://example.com/r", "target": "repo"},
            ],
        }
    ma = GeminiManagedAgents(
        transport, storage=storage, state_store=state.restart(), account_scope_id="project"
    )
    transport.snapshots["e1"] = snapshot(
        {
            f".agents/skills/{own.id}/SKILL.md": b"# Edited",
            f".agents/skills/{own.id}/scripts/run.py": b"print(1)\n",
            f".agents/skills/{own.id}/dashboard.html": b"<html>",
            ".agents/skills/s1/SKILL.md": b"# Skill",
            ".agents/skills/s1/dashboard/app.js": b"js",
            "repo/README.md": b"readme",
            "chart.png": b"png",
        }
    )
    listed = await ma.artifacts.list(SCOPE, s.ref, page=PageRequest())
    assert [a.filename for a in listed.data] == ["chart.png"], (
        f"an existing session must not deliver its installed or hidden files: {listed.data}"
    )
