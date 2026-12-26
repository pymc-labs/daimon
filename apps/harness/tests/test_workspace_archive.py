"""A session's working files move to a new session (`workspace`) before its first turn."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import os
import tarfile
import threading
from pathlib import Path

import httpx
import pytest
from daimon_harness import checkpoint_archive, service
from mux.drivers.selfhosted.wire import WORKSPACE_TOO_LARGE, WorkspaceArchive

from .conftest import FakeModelAdapter, serve_harness, turn


def work(home: Path, session: str) -> Path:
    return home / "sessions" / hashlib.sha256(session.encode()).hexdigest()[:32] / "work"


def path(session: str) -> str:
    return f"/v0/sessions/{session}/workspace?session_id={session}"


async def used_session(client: httpx.AsyncClient, home: Path) -> Path:
    """session-1 after a turn that wrote `result.txt`, plus files of its own."""
    (await client.post("/v0/turns", json=turn("tool"))).raise_for_status()
    async with asyncio.timeout(10):
        while not (work(home, "session-1") / "result.txt").exists():
            await asyncio.sleep(0.01)
    root = work(home, "session-1")
    (root / "notes").mkdir()
    (root / "notes" / "plan.txt").write_text("step two")
    (root / ".git-credentials").write_text("https://x:token@example.com")
    (root / "link").symlink_to(root / "notes" / "plan.txt")
    return root


async def archive(client: httpx.AsyncClient) -> WorkspaceArchive:
    reply = await client.get(path("session-1"))
    assert reply.status_code == 200, reply.text
    return WorkspaceArchive.model_validate(reply.json())


async def test_working_files_round_trip_into_a_new_session(tmp_path: Path) -> None:
    """Files go across with their folders; secrets are skipped and links named as left out."""
    async with serve_harness(tmp_path / "a", FakeModelAdapter()) as (client, _, home):
        await used_session(client, home)
        exported = await archive(client)
        via_envelope = await client.post(
            "/invocations?session_id=session-1",
            json={
                "c3": {"method": "GET", "path": "/v0/sessions/session-1/workspace", "body": None}
            },
        )
        assert via_envelope.json()["sha256"] == exported.sha256, "invocations reach the route"
    assert (exported.left_out, exported.left_out_count) == (["link"], 1), exported.left_out
    body = exported.model_dump(include={"content_b64", "sha256"})
    async with serve_harness(tmp_path / "b", FakeModelAdapter()) as (client, model, home):
        reply = await client.post(path("session-2"), json=body)
        assert reply.json() == {"restored": True}, reply.text
        restored = work(home, "session-2")
        assert (restored / "result.txt").read_text() == "durable"
        assert (restored / "notes" / "plan.txt").read_text() == "step two"
        assert not (restored / ".git-credentials").exists(), "a secret file never travels"
        assert not (restored / "link").exists()
        second = await client.post(path("session-2"), json=body)
        assert (second.status_code, second.json()["detail"]) == (409, "session_used")
        assert model.calls == 0, "restoring runs no turn"


async def test_a_running_or_used_session_is_refused(tmp_path: Path) -> None:
    """No archive while a turn runs; no restore into a session that already had a turn."""
    async with serve_harness(tmp_path, FakeModelAdapter()) as (client, model, _):
        accepted = await client.post(
            "/v0/turns", json=turn("wait"), headers={"Accept": "application/json"}
        )
        assert accepted.status_code == 202, accepted.text
        await asyncio.wait_for(model.started.wait(), 5)
        reply = await client.get(path("session-1"))
        assert (reply.status_code, reply.json()["detail"]) == (409, "turn_running")
        empty = hashlib.sha256(b"").hexdigest()
        reply = await client.post(path("session-1"), json={"content_b64": "", "sha256": empty})
        assert (reply.status_code, reply.json()["detail"]) == (409, "session_used")


async def test_over_the_carry_or_disk_limit_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """413 past the compressed carry limit, and past the receiving conversation's disk limit."""
    async with serve_harness(tmp_path / "a", FakeModelAdapter()) as (client, _, home):
        root = await used_session(client, home)
        (root / "data.bin").write_bytes(os.urandom(2 * 1024 * 1024))
        body = (await archive(client)).model_dump(include={"content_b64", "sha256"})
        monkeypatch.setattr("daimon_harness.workspace_archive.WORKSPACE_MAX_BYTES", 1024 * 1024)
        reply = await client.get(path("session-1"))
        assert (reply.status_code, reply.json()["detail"]) == (413, WORKSPACE_TOO_LARGE)
    monkeypatch.setenv("HARNESS_DISK_MB", "1")
    async with serve_harness(tmp_path / "b", FakeModelAdapter()) as (client, _, home):
        reply = await client.post(path("session-2"), json=body)
        assert (reply.status_code, reply.json()["detail"]) == (413, WORKSPACE_TOO_LARGE)
        assert not (work(home, "session-2") / "data.bin").exists()


async def sent_file(client: httpx.AsyncClient, root: Path, name: str, data: bytes) -> None:
    """Save `outputs/name` and mark it sent, as Daimon does after attaching it."""
    (root / "outputs").mkdir(exist_ok=True)
    (root / "outputs" / name).write_bytes(data)
    base = "/v0/sessions/session-1/outputs"
    [file] = (await client.get(base)).json()["outputs"]
    (await client.post(f"{base}/{file['id']}/delete")).raise_for_status()


async def test_sent_files_move_without_being_sent_again(tmp_path: Path) -> None:
    """The new session holds the sent file and lists only the unsent one."""
    async with serve_harness(tmp_path / "a", FakeModelAdapter()) as (client, _, home):
        root = await used_session(client, home)
        await sent_file(client, root, "sent.csv", b"a,b")
        (root / "outputs" / "new.csv").write_text("c,d")
        body = (await archive(client)).model_dump(include={"content_b64", "sha256"})
    async with serve_harness(tmp_path / "b", FakeModelAdapter()) as (client, _, home):
        (await client.post(path("session-2"), json=body)).raise_for_status()
        assert (work(home, "session-2") / "outputs" / "sent.csv").read_bytes() == b"a,b"
        listed = (await client.get("/v0/sessions/session-2/outputs")).json()["outputs"]
        assert [file["path"] for file in listed] == ["new.csv"], listed


async def test_over_the_carry_limit_sent_files_stay_behind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Large files the person already has never cost the agent its other working files."""
    async with serve_harness(tmp_path / "a", FakeModelAdapter()) as (client, _, home):
        root = await used_session(client, home)
        await sent_file(client, root, "big.bin", os.urandom(2 * 1024 * 1024))
        (root / "outputs" / "new.csv").write_text("c,d")
        monkeypatch.setattr("daimon_harness.workspace_archive.WORKSPACE_MAX_BYTES", 1024 * 1024)
        exported = await archive(client)
    assert sorted(exported.left_out) == ["link", "outputs/big.bin"], exported.left_out
    assert exported.left_out_count == 2
    body = exported.model_dump(include={"content_b64", "sha256"})
    async with serve_harness(tmp_path / "b", FakeModelAdapter()) as (client, _, home):
        (await client.post(path("session-2"), json=body)).raise_for_status()
        moved = work(home, "session-2")
        assert (moved / "notes" / "plan.txt").read_text() == "step two"
        assert [file.name for file in (moved / "outputs").iterdir()] == ["new.csv"]


def test_past_the_archive_caps_sent_files_go_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The record of sent files is stored first and the outputs last, in any folder order."""
    root = tmp_path / "work"
    for index in range(10):
        (root / f"{index}").mkdir(parents=True)
        (root / f"{index}" / "plan.txt").write_bytes(b"x" * 10)
    (root / "outputs").mkdir()
    (root / "outputs" / "sent.bin").write_bytes(b"x" * 60)
    (root / ".daimon").mkdir()
    (root / ".daimon" / "sent-outputs.json").write_text("{}")
    monkeypatch.setattr(checkpoint_archive, "MAX_BYTES", 110)
    with (tmp_path / "work.tar").open("w+b") as output:
        report = checkpoint_archive.export_work(root, output)
    with tarfile.open(tmp_path / "work.tar") as saved:
        files = [member.name for member in saved if member.isfile()]
    assert files[0] == ".daimon/sent-outputs.json" and len(files) == 11, files
    assert report["skipped"] == [{"path": "outputs/sent.bin", "reason": "size_cap"}]


async def test_a_changed_archive_is_refused(tmp_path: Path) -> None:
    """The digest must match the bytes, and the bytes must be a safe archive."""
    async with serve_harness(tmp_path, FakeModelAdapter()) as (client, _, _):
        data = b"not a gzip archive"
        wrong = {"content_b64": base64.b64encode(data).decode(), "sha256": "0" * 64}
        reply = await client.post(path("session-1"), json=wrong)
        assert (reply.status_code, reply.json()["detail"]) == (422, "digest_mismatch")
        bad = {**wrong, "sha256": hashlib.sha256(data).hexdigest()}
        reply = await client.post(path("session-1"), json=bad)
        assert (reply.status_code, reply.json()["detail"]) == (422, "invalid_workspace")


async def test_no_turn_starts_while_the_files_are_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A turn posted during an export starts only once the export is done."""
    reading, go = threading.Event(), threading.Event()
    real = service.export_workspace

    def held(home: Path, sandbox: tuple[Path, int] | None) -> WorkspaceArchive:
        reading.set()
        go.wait(10)
        return real(home, sandbox)

    monkeypatch.setattr(service, "export_workspace", held)
    async with serve_harness(tmp_path, FakeModelAdapter()) as (client, model, home):
        go.set()
        await used_session(client, home)
        await archive(client)  # the first turn has ended
        go.clear()
        reading.clear()
        exported = asyncio.create_task(archive(client))
        await asyncio.to_thread(reading.wait, 10)
        model.started.clear()
        second = turn(turn_id="turn-2", key="key-2")
        accept = {"Accept": "application/json"}
        posted = asyncio.create_task(client.post("/v0/turns", json=second, headers=accept))
        with pytest.raises(TimeoutError):  # the turn waits for the export
            await asyncio.wait_for(model.started.wait(), 2)
        go.set()
        await exported
        assert (await posted).status_code == 202
        await asyncio.wait_for(model.started.wait(), 5)
