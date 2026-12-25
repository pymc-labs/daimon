from __future__ import annotations

import asyncio
import base64
import hashlib
import io
import json
import sqlite3
import stat
import subprocess
from pathlib import Path

import pytest
from daimon_harness.checkpoint_archive import export_work
from daimon_harness.checkpoints import Checkpoints
from daimon_harness.journal import Journal
from daimon_harness.runtime import TurnContext
from daimon_harness.workspace_exec import clone, prepare
from daimon_harness.workspace_setup import secret_values
from mux.drivers.selfhosted.wire import Event, TextPart, TurnRequest, TurnSecrets
from pydantic import JsonValue

from .conftest import FakeModelAdapter, serve_harness, turn
from .test_checkpoints import MemoryBlobs

KEY = "key-value-7f3a9c2e"
TOKEN = "ghs_token7f3a9c2e"
CONTENT = b"file-content-7f3a9c2e"
URL = "https://127.0.0.1:9/owner/name"  # Refused at once on loopback: no network.
MARKERS = (KEY.encode(), TOKEN.encode(), CONTENT)


class InputAdapter(FakeModelAdapter):
    """Records the request the loop receives and prints the private files through bash."""

    def __init__(self) -> None:
        super().__init__()
        self.requests: list[TurnRequest] = []

    async def run(self, context: TurnContext, history: list[JsonValue]) -> list[JsonValue]:
        self.requests.append(context.request)

        async def execute() -> JsonValue:
            return await context.bash("cat ~/.daimon/.env 2>/dev/null; true")

        await context.tool("call-0", "bash", {"command": "cat"}, execute)
        return await super().run(context, history)


def inputs_turn(
    *, turn_id: str = "turn-1", key: str = "key-1", token: str | None = TOKEN
) -> dict[str, object]:
    part = {
        "type": "file",
        "media_type": "text/plain",
        "filename": "notes.txt",
        "data_b64": base64.b64encode(CONTENT).decode(),
    }
    request = {
        **turn(turn_id=turn_id, key=key),
        "input": [{"type": "text", "text": "hello"}, part, part],
        "repositories": [{"url": URL, "path": "owner/name"}],
    }
    if token is not None:
        request["secrets"] = {
            "keys_file": f'export API_KEY="{KEY}"\nSHORT=abc\n',
            "repository_tokens": {URL: token},
        }
    return request


def events(text: str) -> list[Event]:
    return [
        Event.model_validate_json(line[6:]) for line in text.splitlines() if line[:6] == "data: "
    ]


def mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


async def test_file_parts_keys_file_and_repositories_reach_the_tool_home_and_never_the_journal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("HARNESS_CONFIRM_TOOLS", "")
    async with serve_harness(tmp_path, InputAdapter()) as (client, model, home):
        capabilities = (await client.get("/v0/healthz")).json()["capabilities"]
        assert {"file_parts", "keys_file", "repositories"} <= set(capabilities)
        first = events((await client.post("/v0/turns", json=inputs_turn())).text)
        assert first[-1].data["outcome"] == "completed", "a failed clone does not fail the turn"
        work = home / "sessions" / hashlib.sha256(b"session-1").hexdigest()[:32] / "work"
        saved = [work / "uploads/notes.txt", work / "uploads/notes-1.txt"]
        # The token stays in the service's own session directory, which no tool can enter.
        kept = home / ".daimon/sessions/session-1/repository-tokens.json"
        private = [work / ".daimon/.env", kept]
        assert [path.read_bytes() for path in saved] == [CONTENT, CONTENT], "-1 on a collision"
        assert [mode(path) for path in saved + private] == [0o600] * 4, "inputs are private"
        assert KEY in private[0].read_text() and TOKEN in private[1].read_text()
        assert URL in (work / ".daimon/gitconfig").read_text(), "git uses the forwarder"
        assert not (work / "owner/name").exists(), "a failed clone leaves no partial checkout"

        loop_request = model.requests[0]
        note = loop_request.input[-1]
        assert isinstance(note, TextPart) and loop_request.secrets is None
        assert [part.type for part in loop_request.input] == ["text", "text"], "no file parts"
        assert note.text.splitlines()[1:] == [
            "Files sent with this message: ~/uploads/notes.txt, ~/uploads/notes-1.txt.",
            "The keys file /mnt/session/uploads/.env is ~/.daimon/.env here.",
            f"Could not clone {URL} into ~/owner/name.",
        ]
        output = str(next(e for e in first if e.type == "tool_result").data["output"])
        assert "[redacted]" in output and "abc" in output, "values of 8+ characters are redacted"

        digest = "sha256:" + hashlib.sha256(CONTENT).hexdigest()
        with sqlite3.connect(home / ".daimon/turns.sqlite3") as db:
            stored = json.loads(db.execute("SELECT request FROM turns").fetchone()[0])
        assert "secrets" not in stored and stored["input"][1]["data_b64"] == digest

        for path in home.rglob("*"):
            if path.is_file() and path not in saved + private:
                content = path.read_bytes()
                assert not any(marker in content for marker in MARKERS), path.name
        archive = io.BytesIO()
        report = export_work(work, archive)
        assert not report["degraded"], "skipping the secrets is not a degraded checkpoint"
        assert KEY.encode() not in archive.getvalue() and TOKEN.encode() not in archive.getvalue()

        for replay in (inputs_turn(token=None), inputs_turn(token="rotated-token-123")):
            response = await client.post("/v0/turns", json=replay)
            assert events(response.text) == first, "a replay ignores its secrets"
        assert model.calls == 1

        plain = {**turn(turn_id="turn-2", key="key-2")}
        assert events((await client.post("/v0/turns", json=plain)).text)[-1].data["outcome"] == (
            "completed"
        )
        assert not any(path.exists() for path in private), "absent secrets remove the files"
    captured = capfd.readouterr()
    assert not any(marker.decode() in captured.out + captured.err for marker in MARKERS)


async def test_undecodable_file_part_and_invalid_secrets_answer_422_without_echo(
    tmp_path: Path,
) -> None:
    async with serve_harness(tmp_path, InputAdapter()) as (client, model, _):
        undecodable = inputs_turn()
        undecodable["input"] = [
            {"type": "text", "text": "hello"},
            {"type": "file", "media_type": "text/plain", "filename": "a.txt", "data_b64": "no!"},
        ]
        oversized = {**inputs_turn(), "secrets": {"keys_file": KEY * 5000}}
        unlisted = {**inputs_turn(), "secrets": {"repository_tokens": {URL + "x": TOKEN}}}
        for request in (undecodable, oversized, unlisted):
            response = await client.post("/v0/turns", json=request)
            assert response.status_code == 422
            assert KEY not in response.text and TOKEN not in response.text, "no echo"
        assert model.calls == 0


def test_secret_values_redact_keys_file_values_of_eight_characters_or_more() -> None:
    keys_file = "\n".join(
        [
            "# COMMENT=not-a-secret-value",
            "PLAIN=plain-value-1",
            'export QUOTED="quoted-value-2"',
            "SINGLE='single-value-3'",
            "SHORT=1234567",
            "EIGHT=12345678",
            "no separator here",
        ]
    )
    values = secret_values(TurnSecrets(keys_file=keys_file, repository_tokens={URL: TOKEN}))
    assert sorted(values.values()) == sorted(
        ["plain-value-1", "quoted-value-2", "single-value-3", "12345678", TOKEN]
    )
    assert secret_values(None) == {}


def test_a_continued_turn_reads_back_the_keys_file_and_follows_no_link(tmp_path: Path) -> None:
    """A continued turn hides the keys file its first run wrote."""
    keys = f'export API_KEY="{KEY}"\n'
    (tmp_path / ".daimon").mkdir()
    (tmp_path / ".daimon" / ".env").write_text(keys)
    assert prepare(tmp_path, {"files": [], "read": True})["keys_file"] == keys
    (tmp_path / ".daimon" / ".env").unlink()
    (tmp_path / ".daimon" / ".env").symlink_to(tmp_path / "elsewhere")
    (tmp_path / "elsewhere").write_text(keys)
    assert prepare(tmp_path, {"files": [], "read": True})["keys_file"] == ""


def test_a_turn_finds_the_folder_its_files_go_out_from(tmp_path: Path) -> None:
    prepare(tmp_path, {"files": []})
    (tmp_path / "outputs" / "report.txt").write_text("kept")
    prepare(tmp_path, {"files": []})
    assert (tmp_path / "outputs" / "report.txt").read_text() == "kept"


def test_clone_copies_a_local_repository_once_and_never_fetches_it_again(tmp_path: Path) -> None:
    origin = tmp_path / "origin"
    subprocess.run(["git", "init", "-q", "-b", "main", str(origin)], check=True)

    def commit(text: str) -> None:
        (origin / "README").write_text(text)
        subprocess.run(["git", "-C", str(origin), "add", "README"], check=True)
        identity = ["-c", "user.name=test", "-c", "user.email=test@example.com"]
        subprocess.run(["git", "-C", str(origin), *identity, "commit", "-qm", text], check=True)

    commit("first")
    work = tmp_path / "work"
    work.mkdir()
    assert clone(work, origin.as_uri(), "owner/name", "main")
    assert (work / "owner/name/README").read_text() == "first"
    commit("second")
    assert clone(work, origin.as_uri(), "owner/name", None), "a present checkout counts"
    assert (work / "owner/name/README").read_text() == "first", "and is never fetched"
    assert not clone(work, (tmp_path / "missing").as_uri(), "owner/missing", None)
    assert not (work / "owner/missing").exists()


async def test_a_clone_goes_through_the_tool_environments_proxy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A pool container's only way out is its proxy, so the clone must be given it too."""
    asked: list[bytes] = []

    async def proxy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        asked.append(await reader.readline())
        writer.close()

    server = await asyncio.start_server(proxy, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    monkeypatch.setenv("HARNESS_TOOL_ENV", json.dumps({"HTTPS_PROXY": f"http://127.0.0.1:{port}"}))
    monkeypatch.setenv("HARNESS_CONFIRM_TOOLS", "")
    request = {**turn(), "repositories": [{"url": "https://example.invalid/o/r", "path": "o/r"}]}
    async with server, serve_harness(tmp_path, FakeModelAdapter()) as (client, _, _):
        ended = events((await client.post("/v0/turns", json=request)).text)[-1]
    assert ended.data["outcome"] == "completed"
    assert asked and asked[0].startswith(b"CONNECT example.invalid:443 ")


def test_write_ahead_record_holds_no_secret_or_file_and_ignores_secrets(tmp_path: Path) -> None:
    checkpoints, journal = Checkpoints(MemoryBlobs()), Journal(tmp_path)
    records = [
        checkpoints.write_ahead(journal, TurnRequest.model_validate(inputs_turn(token=token)))
        for token in (TOKEN, None)
    ]
    assert not any(marker in records[0] for marker in MARKERS)
    assert len({json.loads(record)["digest"] for record in records}) == 1, "same claim digest"
