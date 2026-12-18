from __future__ import annotations

import asyncio
import base64
import json
import os
from pathlib import Path

import pytest
from daimon_harness import runtime as runtime_module
from daimon_harness.disk_exec import ENTRY_MIN, count
from daimon_harness.errors import HarnessError, ToolErrorResult
from daimon_harness.runtime import TurnContext, discard_event
from daimon_harness.workspace_setup import SetupReply, setup
from mux.drivers.selfhosted.wire import TurnRequest

from .conftest import turn

OVER = "commands can read and delete files but not write them. Delete files to continue."


def context(home: Path) -> TurnContext:
    return TurnContext(TurnRequest.model_validate(turn()), home, discard_event)


async def test_over_the_limit_a_command_only_reads_and_deletes_until_files_are_deleted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HARNESS_DISK_MB", "1")
    runtime = context(tmp_path)
    under = await runtime.bash("head -c 300K /dev/zero > a && echo written")
    assert under == "exit_code=0\nwritten\n"
    # One file grows only to the limit, whatever the command asks for.
    await runtime.bash("head -c 2M /dev/zero > b")
    assert (runtime.work / "b").stat().st_size < 1 << 20
    over = await runtime.bash("cat a | wc -c; echo more > c")
    assert over.startswith("This conversation's files use 1 MiB of its 1 MiB limit, so " + OVER)
    assert "307200" in over and not (runtime.work / "c").stat().st_size
    assert "exit_code=0" in await runtime.bash("rm a b c")
    assert await runtime.bash("echo more > c && cat c") == "exit_code=0\nmore\n"


async def test_a_command_writing_past_the_limit_is_stopped_while_it_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HARNESS_DISK_MB", "1")
    monkeypatch.setattr(runtime_module, "DISK_CHECK_S", 0.1)
    runtime = context(tmp_path)
    with pytest.raises(ToolErrorResult) as stopped:
        await runtime.bash("i=0; while :; do head -c 100K /dev/zero > f$i; i=$((i+1)); done")
    assert str(stopped.value.output).startswith("The command was stopped. This conversation's")
    assert OVER in str(stopped.value.output)
    assert count([str(runtime.work)], os.getuid()) < 64 << 20, "the overshoot is bounded"


async def test_a_command_filling_a_deleted_file_is_stopped_when_the_disk_is_almost_full(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HARNESS_DISK_MB", "64")
    monkeypatch.setattr(runtime_module, "DISK_CHECK_S", 0.1)
    runtime = context(tmp_path)
    # The count cannot see a deleted file; free space can. Pretend the disk is almost full.
    monkeypatch.setattr(runtime_module, "DISK_RESERVE", max(runtime.disk_free()) + (1 << 30))
    with pytest.raises(ToolErrorResult) as stopped:
        await runtime.bash("exec 3>f; rm f; while :; do head -c 1M /dev/zero >&3; sleep 0.01; done")
    assert str(stopped.value.output).startswith("The command was stopped. The disk has ")
    assert "kept free, so commands that write are stopped." in str(stopped.value.output)
    assert "exit_code=0" in await runtime.bash("ls"), "a command that does not write runs"


async def test_over_the_limit_the_file_tools_read_but_do_not_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime = context(tmp_path)
    await runtime.bash("head -c 2M /dev/zero > big; echo kept > note")
    monkeypatch.setenv("HARNESS_DISK_MB", "1")
    with pytest.raises(ToolErrorResult) as refused:
        await runtime.async_file_operation("write", "new.txt", content="text")
    assert str(refused.value.output).endswith(OVER)
    assert await runtime.async_file_operation("read", "note") == "kept\n"
    assert not (runtime.work / "new.txt").exists()


def test_the_count_sees_through_modes_and_counts_a_hard_link_once(tmp_path: Path) -> None:
    hidden = tmp_path / "hidden"
    hidden.mkdir()
    (hidden / "data").write_bytes(b"x" * 100_000)
    os.link(hidden / "data", tmp_path / "link")
    (tmp_path / "empty").touch()
    hidden.chmod(0o000)
    try:
        total = count([str(tmp_path)], os.getuid())
        assert hidden.stat().st_mode & 0o777 == 0, "the folder gets its mode back"
    finally:
        hidden.chmod(0o700)
    data = (hidden / "data").stat().st_blocks * 512
    assert total == data + 2 * ENTRY_MIN, "the data once, the folder and the empty file"


async def test_a_setup_is_stopped_by_the_disk_watch_and_files_over_the_limit_are_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def hold(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.read()  # the clone waits on its proxy until it is stopped
        writer.close()

    async def watch(self: TurnContext, start: float, limit: int) -> str:
        await asyncio.sleep(0.2)
        return "Over."

    server = await asyncio.start_server(hold, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    monkeypatch.setenv("HARNESS_TOOL_ENV", json.dumps({"HTTPS_PROXY": f"http://127.0.0.1:{port}"}))
    monkeypatch.setattr(TurnContext, "watch_disk", watch)
    runtime = context(tmp_path)
    clone = {
        "files": [],
        "repositories": [{"url": "https://example.invalid/o/r", "path": "o/r", "ref": None}],
    }
    async with server:
        with pytest.raises(HarnessError, match=r"^Workspace setup was stopped\. Over\.$"):
            await setup(runtime, clone, SetupReply)
    assert not runtime.process_groups
    await runtime.bash("head -c 2M /dev/zero > big")
    monkeypatch.setenv("HARNESS_DISK_MB", "1")
    upload = {"files": [["a.txt", base64.b64encode(b"a").decode()]]}
    with pytest.raises(HarnessError, match="^Files sent with this message were not saved. "):
        await setup(runtime, upload, SetupReply)
    assert not (runtime.work / "uploads").exists()
