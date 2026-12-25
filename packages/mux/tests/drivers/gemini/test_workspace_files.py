"""Files are found and fetched one by one, and known by size and stamp, not by content."""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime

import httpx
import pytest
from mux.contracts.actions import UserMessage
from mux.contracts.events import TextPart
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef, PageRequest, Scope
from mux.contracts.resources import (
    AgentSpec,
    Artifact,
    EnvironmentSpec,
    Session,
    SessionSpec,
    WorkspaceSource,
)
from mux.drivers.gemini import GeminiManagedAgents, resources
from mux.drivers.gemini.storage import ArtifactRecord
from mux.drivers.gemini.transport import EnvironmentListing, SDKTransport, Transport
from mux.errors import ContinuityLost, ProviderError
from mux.state.memory import MemoryStateStore
from mux.testing.drivers.gemini.fake import FakeTransport, MemoryStorage
from mux.testing.isolated_sdk import build_gemini_client

SCOPE = Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="allowed")
MIB = 1024 * 1024


def completed(turn: int = 1) -> dict[str, object]:
    stamp = datetime.now(UTC).isoformat()
    return {
        "id": f"i{turn}",
        "status": "completed",
        "created": stamp,
        "updated": stamp,
        "environment_id": "e1",
        "steps": [],
        "usage": None,
    }


class Chat:
    """One session over the real driver."""

    def __init__(self, transport: Transport, session: Session, ma: GeminiManagedAgents) -> None:
        self.transport, self.session, self.ma, self.turns = transport, session, ma, 0

    async def turn(self) -> None:
        self.turns += 1
        if isinstance(self.transport, FakeTransport):
            self.transport.responses.append(completed(self.turns))  # type: ignore[arg-type]
        say = (UserMessage(content=(TextPart(text="hi"),)),)
        await self.ma.events.send(SCOPE, self.session.ref, say, key=f"k{self.turns}")

    async def list(self) -> dict[str, Artifact]:
        page = await self.ma.artifacts.list(SCOPE, self.session.ref, page=PageRequest())
        return {artifact.filename: artifact for artifact in page.data}

    async def read(self, artifact: Artifact) -> bytes:
        return b"".join([part async for part in self.ma.artifacts.download(SCOPE, artifact.ref)])

    async def deliver(self) -> list[str]:
        """Send all that is new, as a chat reply does."""
        found = await self.list()
        for artifact in found.values():
            await self.read(artifact)
            await self.ma.artifacts.delete(SCOPE, artifact.ref, key=artifact.ref.id)
        return list(found)


async def chat(
    transport: Transport,
    storage: MemoryStorage | None = None,
    inputs: dict[str, bytes] | None = None,
) -> Chat:
    ma = GeminiManagedAgents(
        transport,
        storage=storage or MemoryStorage(),
        state_store=MemoryStateStore(),
        account_scope_id="project",
    )
    sources: list[WorkspaceSource] = []
    for path, body in (inputs or {}).items():

        async def one(body: bytes = body) -> AsyncIterator[bytes]:
            yield body

        file = await ma.artifacts.upload(
            SCOPE, one(), filename=path, media_type="text/plain", key=path
        )
        sources.append(WorkspaceSource(kind="file", target_path=path, artifact=file.ref))
    agent = await ma.agents.create(
        SCOPE,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        key="agent",
    )
    env = await ma.environments.create(
        SCOPE, EnvironmentSpec(name="e", sources=tuple(sources)), key="env"
    )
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
    made = Chat(transport, session, ma)
    await made.turn()
    return made


async def test_a_small_file_is_found_and_sent_without_reading_the_machine() -> None:
    """Over the real SDK. The machine holds what the agent installed: an archive of 617 MB,
    read whole to look for three files, ended the process that read it."""
    machine, handed_out = 64 * MIB, 0
    files = {"workspace/big.bin": machine, "workspace/outputs/sales.csv": 8}

    async def zeros(size: int) -> AsyncIterator[bytes]:
        nonlocal handed_out
        for start in range(0, size, 65536):
            handed_out += (length := min(65536, size - start))
            yield bytes(length)

    def reply(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/interactions"):
            return httpx.Response(200, json=completed())
        if path.endswith(":download"):
            return httpx.Response(200, content=zeros(machine))
        name = path.partition("/environments/e1/files/")[2]
        if request.url.params.get("alt") == "media":
            return httpx.Response(200, content=zeros(files[name]))
        assert name == "workspace", path
        stamp = "2026-12-25T13:56:45Z"
        entries = [
            {"path": p, "type": "FILE", "size_bytes": str(n), "modified": stamp}
            for p, n in files.items()
        ]
        return httpx.Response(200, json={"files": entries})

    with build_gemini_client(transport=httpx.MockTransport(reply)) as client:
        async with client.aio:
            talk = await chat(SDKTransport(client))
            found = await talk.list()
            assert handed_out == 0, "a listing reads no file"
            assert {a.filename: a.size_bytes for a in found.values()} == {
                "outputs/sales.csv": 8,
                "big.bin": machine,
            }
            assert await talk.read(found["outputs/sales.csv"]) == bytes(8)
    assert handed_out == 8


async def test_a_file_that_grew_since_its_listing_is_stopped_at_its_listed_size() -> None:
    transport = FakeTransport()
    talk = await chat(transport)
    transport.leave("e1", {"outputs/log.txt": 100})
    listed = (await talk.list())["outputs/log.txt"]
    transport.leave("e1", {"outputs/log.txt": 512 * MIB})
    with pytest.raises(ProviderError, match="artifact_changed"):
        await talk.read(listed)
    assert transport.bytes_read <= 65536


@pytest.mark.parametrize("renewed", [False, True], ids=["stamps kept", "stamps renewed"])
async def test_an_untouched_file_is_never_sent_again_whatever_a_resume_does_to_stamps(
    renewed: bool,
) -> None:
    transport = FakeTransport()
    talk = await chat(transport)
    files = {"outputs/report.csv": b"one", "work.csv": b"work"}
    transport.leave("e1", files)
    found = await talk.list()
    await talk.read(found["outputs/report.csv"])
    # The first was read and sent; the second was only left out.
    await talk.ma.artifacts.dismiss(SCOPE, talk.session.ref, [a.ref for a in found.values()])  # type: ignore[attr-defined]
    for _ in range(3):
        await talk.turn()
        transport.leave("e1", files, renew_stamps=renewed)
        assert await talk.list() == {}
    await talk.turn()
    transport.leave("e1", {**files, "outputs/report.csv": b"two"}, renew_stamps=renewed)
    assert await talk.deliver() == ["outputs/report.csv"], "same size, new bytes"


async def test_a_file_waiting_for_a_later_reply_keeps_its_id_when_stamps_are_renewed() -> None:
    """Its id tells that an earlier turn made it: a new one would hold back this turn's files."""
    transport = FakeTransport()
    talk = await chat(transport)
    transport.leave("e1", {"outputs/a.csv": b"1"})
    before = await talk.list()
    await talk.turn()
    transport.leave("e1", {"outputs/a.csv": b"1"}, renew_stamps=True)
    assert await talk.list() == before


async def test_a_file_written_again_with_the_same_bytes_is_not_sent_again() -> None:
    transport = FakeTransport()
    talk = await chat(transport)
    transport.leave("e1", {"outputs/a.csv": b"1", "outputs/b.csv": b"1"})
    assert await talk.deliver() == ["outputs/a.csv", "outputs/b.csv"]
    transport.leave("e1", {"outputs/b.csv": b"1"})
    transport.leave("e1", {"outputs/a.csv": b"1", "outputs/b.csv": b"1"})
    assert await talk.deliver() == []


async def test_a_work_file_nobody_read_returns_once_it_is_rewritten_at_the_same_size() -> None:
    transport = FakeTransport()
    talk = await chat(transport)
    transport.leave("e1", {"a.csv": b"1", "b.csv": b"1"})
    found = await talk.list()
    await talk.ma.artifacts.dismiss(SCOPE, talk.session.ref, [a.ref for a in found.values()])  # type: ignore[attr-defined]
    transport.leave("e1", {"a.csv": b"1", "b.csv": b"2"})
    assert list(await talk.list()) == ["b.csv"], "the other file shows that stamps hold"


async def test_comparing_rewritten_files_is_bounded() -> None:
    transport = FakeTransport()
    talk = await chat(transport)
    files = {f"outputs/{n:02}.bin": 3 * MIB for n in range(12)}
    transport.leave("e1", files)
    assert len(await talk.deliver()) == 12
    transport.bytes_read = 0
    transport.leave("e1", files, renew_stamps=True)
    assert await talk.list() == {}
    assert 0 < transport.bytes_read <= resources.MAX_COMPARED_BYTES


async def test_files_past_the_comparing_bound_are_neither_repeated_nor_lost() -> None:
    """Every stamp moved, and more files than one listing reads: the rest wait for the next."""
    transport = FakeTransport()
    talk = await chat(transport)
    files = {f"outputs/{n:02}.csv": b"old" for n in range(resources.MAX_COMPARED_FILES + 5)}
    transport.leave("e1", files)
    assert len(await talk.deliver()) == len(files)
    last = f"outputs/{resources.MAX_COMPARED_FILES + 4:02}.csv"
    transport.leave("e1", {**files, last: b"new"}, renew_stamps=True)
    assert await talk.list() == {}, "not reached yet"
    assert await talk.deliver() == [last]
    assert await talk.deliver() == []


@pytest.mark.parametrize("path", ["outputs/sent.csv", "inputs/a.txt"], ids=["sent", "mounted"])
async def test_a_rewritten_file_that_could_not_be_read_is_listed_once_it_can(path: str) -> None:
    class Breaks(FakeTransport):
        broken = False

        async def open_file(self, environment_id: str, path: str) -> AsyncIterator[bytes]:
            if self.broken:
                raise ProviderError("overloaded", retryable=True)
            return await super().open_file(environment_id, path)

    transport = Breaks()
    talk = await chat(transport, inputs={"inputs/a.txt": b"one"})
    transport.leave("e1", {path: b"one"})
    await talk.deliver()
    transport.leave("e1", {path: b"two"})
    transport.broken = True
    assert await talk.list() == {}
    transport.broken = False
    assert await talk.deliver() == [path]


async def test_a_mounted_input_is_read_once_and_only_when_its_size_is_the_same() -> None:
    transport = FakeTransport()
    talk = await chat(transport, inputs={"inputs/a.txt": b"hello", "inputs/b.txt": b"hello"})
    transport.leave("e1", {"inputs/a.txt": b"hello", "inputs/b.txt": b"HELLO", "n.txt": 4 * MIB})
    assert list(await talk.list()) == ["inputs/b.txt", "n.txt"], "b was edited"
    assert transport.opened == ["workspace/inputs/a.txt", "workspace/inputs/b.txt"]
    assert list(await talk.list()) == ["inputs/b.txt", "n.txt"]
    assert len(transport.opened) == 2 and transport.bytes_read == 10


async def test_an_agent_that_ran_no_tool_has_no_files_and_a_lost_environment_is_said() -> None:
    transport = FakeTransport()
    talk = await chat(transport)
    transport.leave("e1", {})
    assert await talk.list() == {}
    transport.workspaces["e1"] = ProviderError("not_found", retryable=False)
    with pytest.raises(ContinuityLost):
        await talk.list()


async def test_a_listing_that_stopped_still_checks_the_outputs_folder() -> None:
    transport = FakeTransport()
    talk = await chat(transport)
    clutter = {f"node_modules/{n}.js": 1 for n in range(20_000)}
    transport.leave("e1", {**clutter, "outputs/report.csv": b"ok"})
    page = await talk.ma.artifacts.list(SCOPE, talk.session.ref, page=PageRequest())
    assert [a.filename for a in page.data] == ["outputs/report.csv"]
    assert page.stopped_after == 20_000
    assert transport.listed == ["workspace", "workspace/outputs"]


async def test_a_listing_that_hangs_ends_as_a_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    class Hangs(FakeTransport):
        async def list_files(self, environment_id: str, path: str) -> EnvironmentListing:
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    monkeypatch.setattr(resources, "LISTING_DEADLINE_S", 0.01)
    talk = await chat(Hangs())
    with pytest.raises(ProviderError, match="file_list_timeout") as late:
        await talk.list()
    assert late.value.retryable


async def test_a_name_the_api_could_not_be_asked_for_costs_only_that_file() -> None:
    transport = FakeTransport()
    talk = await chat(transport)
    transport.leave("e1", {"outputs/a\\b.csv": b"1", "outputs/ok.csv": b"1", "c\\d": b"1"})
    page = await talk.ma.artifacts.list(SCOPE, talk.session.ref, page=PageRequest())
    assert [a.filename for a in page.data] == ["outputs/ok.csv"]
    assert page.skipped_entries == (("outputs/a\\b.csv", "other"),)


@pytest.mark.parametrize("prefix", ["", "workspace/"], ids=["workspace root", "machine root"])
async def test_an_open_chat_is_not_sent_again_what_it_got_before_files_had_stamps(
    prefix: str,
) -> None:
    transport, storage = FakeTransport(), MemoryStorage()
    talk = await chat(transport, storage)
    transport.leave("e1", {"outputs/sent.csv": b"sent", "work.csv": b"left out"})
    old = await talk.list()
    # As the older version saved them: ids made from the content, and no `files`.
    async with storage.transaction() as records:
        record = records.sessions[talk.session.ref.id]
        record.files, record.listed_root = None, "i1"
        records.artifact_pages.clear()
        for name, artifact in old.items():
            digest = hashlib.sha256(
                {"outputs/sent.csv": b"sent", "work.csv": b"left out"}[name]
            ).hexdigest()
            ref = artifact.ref.model_copy(update={"id": f"content-{name}"})
            saved = artifact.model_copy(
                update={
                    "ref": ref,
                    "filename": prefix + name,
                    "native": {"storage": "environment_snapshot", "environment_id": "e1"},
                }
            )
            records.artifacts[ref.id] = ArtifactRecord(saved, digest)
            records.delivered_artifacts[ref.id] = talk.session.ref.id
    asked_again = old["outputs/sent.csv"].ref.model_copy(update={"id": "content-outputs/sent.csv"})
    body = [part async for part in talk.ma.artifacts.download(SCOPE, asked_again)]
    assert body == [b"sent"], "a card in the chat still opens its file"
    await talk.turn()
    transport.leave(
        "e1", {"outputs/sent.csv": b"SENT", "work.csv": b"left out", "outputs/new.csv": b"n"}
    )
    page = await talk.ma.artifacts.list(SCOPE, talk.session.ref, page=PageRequest())
    assert [a.filename for a in page.data] == ["outputs/new.csv", "outputs/sent.csv"]
    assert {a.turn_id for a in page.data} == {None}, "an earlier turn may have made them"
    assert list(await talk.list()) == ["outputs/new.csv", "outputs/sent.csv"]
