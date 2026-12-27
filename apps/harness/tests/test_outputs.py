from __future__ import annotations

import asyncio
import base64
import hashlib
import os
from pathlib import Path
from typing import cast

import httpx
import pytest
from daimon_harness import output_exec
from mux.drivers.selfhosted.wire import OutputsResponse, output_id

from .conftest import FakeModelAdapter, turn

Harness = tuple[httpx.AsyncClient, FakeModelAdapter, Path]
BASE = "/v0/sessions/session-1/outputs"


async def outputs_dir(client: httpx.AsyncClient, home: Path) -> Path:
    (await client.post("/v0/turns", json=turn())).raise_for_status()
    work = home / "sessions" / hashlib.sha256(b"session-1").hexdigest()[:32] / "work"
    (work / "outputs").mkdir(exist_ok=True)
    return work / "outputs"


async def listed(client: httpx.AsyncClient) -> OutputsResponse:
    response = await client.get(BASE, params={"session_id": "session-1"})
    assert response.status_code == 200, response.text
    return OutputsResponse.model_validate(response.json())


async def test_outputs_when_saved_then_listed_read_and_kept_once_sent(harness: Harness) -> None:
    """A saved file is listed and read back; once sent it leaves the listing, not the disk."""
    client, _, home = harness
    outputs = await outputs_dir(client, home)
    (outputs / "nested").mkdir()
    (outputs / "nested" / "report.csv").write_bytes(b"a,b\n1,2\n")
    files = (await listed(client)).outputs
    assert [(f.path, f.size_bytes) for f in files] == [("nested/report.csv", 8)], files
    read = (await client.get(f"{BASE}/{files[0].id}")).json()
    assert base64.b64decode(read["content_b64"]) == b"a,b\n1,2\n", "content must round-trip"
    deleted = await client.post(f"{BASE}/{files[0].id}/delete")
    assert deleted.json() == {"deleted": True, "id": files[0].id}, deleted.text
    assert (outputs / "nested" / "report.csv").read_bytes() == b"a,b\n1,2\n", "the agent keeps it"
    assert (await listed(client)).outputs == [], "a sent file is not sent again"
    assert (await client.get(f"{BASE}/{files[0].id}")).status_code == 404, "gone from the listing"
    assert (await client.post(f"{BASE}/{files[0].id}/delete")).status_code == 404, "sent once"


async def test_outputs_when_sent_file_saved_again_then_listed(harness: Harness) -> None:
    """A changed file is sent again, and so is an unchanged one the agent touches."""
    client, _, home = harness
    outputs = await outputs_dir(client, home)
    report = outputs / "report.csv"
    for save in (lambda: report.write_text("a"), lambda: report.write_text("a\nb"), report.touch):
        save()
        [file] = (await listed(client)).outputs
        assert (await client.post(f"{BASE}/{file.id}/delete")).status_code == 200
        assert (await listed(client)).outputs == []


async def test_outputs_when_several_sent_at_once_then_each_recorded(harness: Harness) -> None:
    """Two replies marking files at the same moment never lose each other's record."""
    client, _, home = harness
    outputs = await outputs_dir(client, home)
    for index in range(8):
        (outputs / f"{index}.txt").write_text("x")
    files = (await listed(client)).outputs
    await asyncio.gather(*(client.post(f"{BASE}/{file.id}/delete") for file in files))
    assert (await listed(client)).outputs == []


def test_outputs_when_home_may_only_be_entered_then_opened(tmp_path: Path) -> None:
    """The tool identity enters the session home (0710) through its group and cannot list it."""
    (tmp_path / "work" / "outputs").mkdir(parents=True)
    (tmp_path / "work" / "outputs" / "a.txt").write_text("hi")
    tmp_path.chmod(0o100)
    try:
        found = output_exec.operate(tmp_path, "list", "", "", 10)
    finally:
        tmp_path.chmod(0o700)
    assert [file["path"] for file in cast(list[dict[str, object]], found["outputs"])] == ["a.txt"]


async def test_outputs_when_no_workspace_then_empty(harness: Harness) -> None:
    """A session that never ran lists nothing instead of failing."""
    client, _, _ = harness
    assert (await listed(client)).outputs == [], "no workspace means no files"


async def test_outputs_when_links_then_skipped_and_refused(
    harness: Harness, tmp_path: Path
) -> None:
    """Symlinked files and directories and hard links never leave the workspace."""
    client, _, home = harness
    outputs = await outputs_dir(client, home)
    secret = tmp_path / "secret.txt"
    secret.write_text("private")
    (outputs / "link.txt").symlink_to(secret)
    (outputs / "linked-dir").symlink_to(tmp_path)
    os.link(secret, outputs / "hard.txt")
    (outputs / "ok.txt").write_text("fine")
    assert [f.path for f in (await listed(client)).outputs] == ["ok.txt"], "links must be skipped"
    info = secret.stat()
    for path in ("link.txt", "hard.txt", "linked-dir/secret.txt"):
        forged = output_id(path, f"{info.st_mtime_ns}-{info.st_size}-{info.st_ino}")
        response = await client.get(f"{BASE}/{forged}")
        assert response.status_code in {404, 422}, (path, response.text)
        assert "private" not in response.text, "linked content must never be returned"
        assert (await client.post(f"{BASE}/{forged}/delete")).status_code in {404, 422}, path
    assert secret.exists(), "a link target must never be deleted"


async def test_outputs_when_directory_is_symlink_then_empty(
    harness: Harness, tmp_path: Path
) -> None:
    """An outputs directory replaced by a symlink delivers nothing."""
    client, _, home = harness
    outputs = await outputs_dir(client, home)
    outputs.rmdir()
    (tmp_path / "elsewhere").mkdir()
    (tmp_path / "elsewhere" / "secret.txt").write_text("private")
    outputs.symlink_to(tmp_path / "elsewhere")
    assert (await listed(client)).outputs == [], "a symlinked outputs directory must be ignored"


@pytest.mark.parametrize("path", ["../escape.txt", "a/../../b", "/etc/passwd", "a//b", "."])
async def test_outputs_when_path_escapes_then_refused(harness: Harness, path: str) -> None:
    """Ids carrying `..`, absolute or empty parts are refused before any file access."""
    client, _, home = harness
    await outputs_dir(client, home)
    response = await client.get(f"{BASE}/{output_id(path, '1-1-1')}")
    assert response.status_code == 422, response.text


async def test_outputs_when_file_changed_then_conflict_and_kept(harness: Harness) -> None:
    """A file rewritten after listing is neither read under the old id nor deleted."""
    client, _, home = harness
    outputs = await outputs_dir(client, home)
    (outputs / "draft.txt").write_text("one")
    [file] = (await listed(client)).outputs
    (outputs / "draft.txt").write_text("two, longer")
    assert (await client.get(f"{BASE}/{file.id}")).status_code == 409, "stale id must not read"
    assert (await client.post(f"{BASE}/{file.id}/delete")).status_code == 409, "stale delete"
    assert (outputs / "draft.txt").read_text() == "two, longer", "rewritten file must survive"


async def test_outputs_when_too_large_then_refused(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A file over the read cap is refused with 413."""
    client, _, home = harness
    monkeypatch.setattr("daimon_harness.outputs.OUTPUT_FILE_MAX_BYTES", 4)
    outputs = await outputs_dir(client, home)
    (outputs / "big.bin").write_bytes(b"12345")
    [file] = (await listed(client)).outputs
    assert (await client.get(f"{BASE}/{file.id}")).status_code == 413, "over the cap"


async def test_outputs_when_many_files_then_truncated(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Listing stops at the file cap and says so."""
    client, _, home = harness
    monkeypatch.setattr("daimon_harness.outputs.OUTPUT_FILES_MAX", 2)
    outputs = await outputs_dir(client, home)
    for index in range(4):
        (outputs / f"{index}.txt").write_text("x")
    result = await listed(client)
    assert len(result.outputs) == 2 and result.truncated, result
    for file in result.outputs:
        (await client.post(f"{BASE}/{file.id}/delete")).raise_for_status()
    result = await listed(client)
    assert [f.path for f in result.outputs] == ["2.txt", "3.txt"], "sent files take no place"
    assert not result.truncated, result


async def test_outputs_when_many_folders_then_all_listed(harness: Harness) -> None:
    """More folders than the reader may hold open at once still give every file."""
    client, _, home = harness
    outputs = await outputs_dir(client, home)
    for index in range(80):
        (outputs / f"{index}" / "deep").mkdir(parents=True)
        (outputs / f"{index}" / "deep" / "a.txt").write_text("x")
    result = await listed(client)
    assert (len(result.outputs), result.truncated) == (80, False)


async def test_outputs_through_invocations_then_same_routes(harness: Harness) -> None:
    """The Foundry invocations envelope reaches list, read and delete."""
    client, _, home = harness
    outputs = await outputs_dir(client, home)
    (outputs / "a.txt").write_text("hi")

    async def invoke(method: str, path: str) -> httpx.Response:
        query = {"session_id": "session-1", "after_seq": 0}
        body = {"c3": {"method": method, "path": path, "query": query, "body": None}}
        return await client.post("/invocations", json=body)

    [file] = (await invoke("GET", BASE)).json()["outputs"]
    read = (await invoke("GET", f"{BASE}/{file['id']}")).json()
    assert base64.b64decode(read["content_b64"]) == b"hi", read
    assert (await invoke("POST", f"{BASE}/{file['id']}/delete")).json()["deleted"] is True
    assert (await invoke("POST", BASE)).status_code == 404, "unknown method must 404"


async def test_outputs_when_unauthenticated_then_rejected(harness: Harness) -> None:
    """The output routes require the same bearer token as every other route."""
    client, _, _ = harness
    response = await client.get(BASE, headers={"Authorization": "Bearer wrong"})
    assert response.status_code == 401, response.text


def test_output_delete_when_file_swapped_after_pinning_then_still_listed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only the version that was listed counts as sent, never one saved meanwhile."""
    outputs = tmp_path / "work" / "outputs"
    outputs.mkdir(parents=True)
    (outputs / "draft.txt").write_text("one")
    expected = output_exec.version(os.stat(outputs / "draft.txt"))
    real = output_exec.record_sent

    def saved_again(work: int, sent: output_exec.Sent, path: str, info: os.stat_result) -> None:
        (outputs / "draft.txt").write_text("two, longer")
        real(work, sent, path, info)

    monkeypatch.setattr(output_exec, "record_sent", saved_again)
    output_exec.operate(tmp_path, "delete", "draft.txt", expected, 10)
    [file] = cast(
        list[dict[str, object]], output_exec.operate(tmp_path, "list", "", "", 10)["outputs"]
    )
    assert file["size_bytes"] == len("two, longer"), "the new version is still to be sent"


@pytest.mark.parametrize(
    "record", ["not json", "[]", '{"a.txt": 1}', '{"a.txt": "x"}', "[" * 100_000]
)
def test_outputs_when_record_is_damaged_then_file_listed(tmp_path: Path, record: str) -> None:
    """The agent can write the record of sent files; a bad one never hides or breaks a listing."""
    (tmp_path / "work" / "outputs").mkdir(parents=True)
    (tmp_path / "work" / "outputs" / "a.txt").write_text("hi")
    (tmp_path / "work" / ".daimon").mkdir()
    (tmp_path / "work" / ".daimon" / "sent-outputs.json").write_text(record)
    found = output_exec.operate(tmp_path, "list", "", "", 10)
    assert [file["path"] for file in cast(list[dict[str, object]], found["outputs"])] == ["a.txt"]


def test_output_delete_when_record_is_linked_then_refused(tmp_path: Path) -> None:
    """A record folder swapped for a link is not followed, and the file stays to be sent."""
    outputs = tmp_path / "work" / "outputs"
    outputs.mkdir(parents=True)
    (outputs / "a.txt").write_text("hi")
    (tmp_path / "elsewhere").mkdir()
    (tmp_path / "work" / ".daimon").symlink_to(tmp_path / "elsewhere")
    expected = output_exec.version(os.stat(outputs / "a.txt"))
    with pytest.raises(output_exec.Refused):
        output_exec.operate(tmp_path, "delete", "a.txt", expected, 10)
    assert list((tmp_path / "elsewhere").iterdir()) == [], "nothing is written through a link"
    assert output_exec.operate(tmp_path, "list", "", "", 10)["outputs"], "still to be sent"
