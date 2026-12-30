from __future__ import annotations

import asyncio
import base64
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from daimon_harness import runtime as runtime_module
from daimon_harness.disk_exec import ENTRY_MIN, count, written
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
    # Another conversation's command reads all the while the disk fills.
    reading = context(tmp_path / "other")
    reader = asyncio.create_task(reading.bash("until [ -e done ]; do sleep 0.05; done; echo read"))
    with pytest.raises(ToolErrorResult) as stopped:
        await runtime.bash("exec 3>f; rm f; while :; do head -c 1M /dev/zero >&3; sleep 0.01; done")
    assert str(stopped.value.output).startswith("The command was stopped. The disk has ")
    assert "kept free, so commands stop while they, or processes left running" in str(
        stopped.value.output
    )
    assert not reader.done(), "the command that only reads runs on"
    (reading.work / "done").touch()
    assert (await reader).endswith("exit_code=0\nread\n")
    assert "exit_code=0" in await runtime.bash("ls"), "a command that does not write runs"


async def test_a_writer_in_a_session_of_its_own_stops_its_conversations_command_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HARNESS_DISK_MB", "64")
    monkeypatch.setattr(runtime_module, "DISK_CHECK_S", 0.1)
    runtime = context(tmp_path)
    monkeypatch.setattr(runtime_module, "DISK_RESERVE", max(runtime.disk_free()) + (1 << 30))
    reading = context(tmp_path / "other")
    reader = asyncio.create_task(reading.bash("until [ -e done ]; do sleep 0.05; done; echo read"))
    # The writer leaves the command's session; the command itself only waits.
    fill = "exec 3>f; rm f; for i in $(seq 256); do [ -e done ] && break; head -c 1M /dev/zero >&3"
    detached = f"setsid sh -c '{fill}; sleep 0.01; done' >/dev/null 2>&1 &"
    try:
        async with hang_limit("the disk limited command to finish"):
            with pytest.raises(ToolErrorResult) as stopped:
                await runtime.bash(f"{detached} until [ -e done ]; do sleep 0.05; done")
        assert str(stopped.value.output).startswith("The command was stopped. The disk has ")
        assert not reader.done(), "another conversation's command that only reads runs on"
    finally:
        (runtime.work / "done").touch()
        (reading.work / "done").touch()
    assert (await reader).endswith("exit_code=0\nread\n")


@pytest.mark.parametrize(
    "prefix", ["", "setsid "], ids=["in the session", "in a session of its own"]
)
async def test_a_writer_the_helper_cannot_read_stops_its_conversations_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, prefix: str
) -> None:
    monkeypatch.setenv("HARNESS_DISK_MB", "64")
    monkeypatch.setattr(runtime_module, "DISK_CHECK_S", 0.1)
    runtime = context(tmp_path)
    monkeypatch.setattr(runtime_module, "DISK_RESERVE", max(runtime.disk_free()) + (1 << 30))
    # A process that made itself non-dumpable cannot be read for what it wrote.
    fill = (
        "import ctypes, os, time; ctypes.CDLL(None).prctl(4, 0); f = open('f', 'wb'); os.unlink('f')\n"
        "while not os.path.exists('done'): f.write(bytes(1 << 20)); f.flush(); time.sleep(0.01)"
    )
    (runtime.work / "fill.py").write_text(fill)
    writer = f"{prefix}{sys.executable} fill.py >/dev/null 2>&1 &"
    try:
        async with hang_limit("the disk limited command to finish"):
            with pytest.raises(ToolErrorResult) as stopped:
                await runtime.bash(f"{writer} until [ -e done ]; do sleep 0.05; done")
        assert str(stopped.value.output).startswith("The command was stopped. The disk has ")
    finally:
        (runtime.work / "done").touch()


def test_the_helper_lists_a_hidden_process_by_its_parent_and_leaves_out_exited_ones(
    tmp_path: Path,
) -> None:
    """Tools sharing the service's user: one that hides its environment belongs to the
    conversation its parent does, and a process that exited writes nothing more."""
    hide = "import ctypes, time; ctypes.CDLL(None).prctl(4, 0); time.sleep(30)"
    # The parent starts a hidden process and one that exits, which it never reaps.
    parent = (
        "import subprocess, sys, time\n"
        "children = [subprocess.Popen([sys.executable, '-c', sys.argv[1]]), subprocess.Popen('true')]\n"
        "print(*(child.pid for child in children), flush=True)\n"
        "time.sleep(30)"
    )
    environment = {**os.environ, "HOME": str(tmp_path)}
    ours = subprocess.Popen(
        [sys.executable, "-c", parent, hide],
        env=environment,
        stdout=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    others = subprocess.Popen([sys.executable, "-c", hide], env={**environment, "HOME": "/"})
    try:
        assert ours.stdout is not None
        hidden, exited = map(int, ours.stdout.readline().split())
        # Non-dumpable hands `/proc/<pid>/environ` to root; an exited process awaits its parent.
        while {os.stat(f"/proc/{pid}/environ").st_uid for pid in (hidden, others.pid)} != {0}:
            time.sleep(0.01)
        while Path(f"/proc/{exited}/stat").read_text().rpartition(")")[2].split()[0] != "Z":
            time.sleep(0.01)
        listed = {pid for pid, _, _ in written(os.getuid(), str(tmp_path))}
        assert hidden in listed
        assert others.pid not in listed, "another conversation's hidden process"
        assert exited not in listed
    finally:
        os.killpg(ours.pid, signal.SIGKILL)
        for process in (ours, others):
            process.kill()
            process.wait()


async def test_a_count_that_cannot_finish_says_so_and_no_command_waits_on_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(runtime_module, "DISK_COUNT_TIMEOUT", 0)
    runtime = context(tmp_path)
    uncounted = "could not be counted (too many files, or folders nested too deep)"
    assert uncounted in await runtime.bash("echo hi"), "the model is told why nothing is written"
    with pytest.raises(ToolErrorResult) as refused:
        await runtime.async_file_operation("write", "a.txt", content="x")
    assert uncounted in str(refused.value.output)
    hanging = asyncio.Event()

    async def count(*_: str) -> str | None:
        await hanging.wait()
        return None

    monkeypatch.setattr(runtime, "_disk_exec", count)
    runtime.disk_unmeasured = runtime_module.DISK_CHECK_S
    async with asyncio.timeout(10):
        assert "exit_code=0" in await runtime.bash("echo again"), "it never waits on a recount"
    assert runtime.disk_count is not None and not runtime.disk_count.done(), "which runs on"
    hanging.set()
    counted = runtime.disk_count
    await counted
    runtime.disk_used, runtime.disk_unmeasured = float(1 << 40), 0.0
    with pytest.raises(ToolErrorResult):
        await runtime.async_file_operation("write", "a.txt", content="x")
    assert runtime.disk_count is counted, "nothing ran since the last count: no recount"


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
    connected = asyncio.Event()
    holds = 0
    process_group: int | None = None

    async def hold(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal holds
        holds += 1
        connected.set()
        await reader.read()  # the clone waits on its proxy until it is stopped
        writer.close()

    async def watch(self: TurnContext, start: float, limit: int, pid: int | None = None) -> str:
        nonlocal process_group
        process_group = pid
        try:
            await asyncio.wait_for(connected.wait(), 10)  # sleep-ok: bound a missing proxy
        except TimeoutError:
            pytest.fail("the clone did not reach its proxy before the disk watch stopped it")
        return "Over."

    server = await asyncio.start_server(hold, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    monkeypatch.setenv("HARNESS_TOOL_ENV", json.dumps({"HTTPS_PROXY": f"http://127.0.0.1:{port}"}))
    runtime = context(tmp_path)
    clone = {
        "files": [],
        "repositories": [{"url": "https://example.invalid/o/r", "path": "o/r", "ref": None}],
    }
    async with server:
        with monkeypatch.context() as setup_watch:
            setup_watch.setattr(TurnContext, "watch_disk", watch)
            with pytest.raises(HarnessError, match=r"^Workspace setup was stopped\. Over\.$"):
                await setup(runtime, clone, SetupReply)
    assert not runtime.process_groups
    assert holds == 1, "the clone reached the proxy and was stopped while it waited"
    assert process_group is not None

    async def group_gone() -> bool:
        try:
            os.killpg(process_group, 0)
        except ProcessLookupError:
            return True
        return False

    assert await eventually(group_gone, seconds=10), (
        "the stopped clone's process group was not reaped"
    )
    await runtime.bash("head -c 2M /dev/zero > big")
    monkeypatch.setenv("HARNESS_DISK_MB", "1")
    upload = {"files": [["a.txt", base64.b64encode(b"a").decode()]]}
    with pytest.raises(HarnessError, match="^Files sent with this message were not saved. "):
        await setup(runtime, upload, SetupReply)
    assert not (runtime.work / "uploads").exists()
