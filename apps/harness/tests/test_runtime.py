from __future__ import annotations

import asyncio
from contextlib import suppress
from pathlib import Path

import pytest
from daimon_harness.errors import HarnessError, ToolErrorResult
from daimon_harness.runtime import TurnContext, command_limits, discard_event
from mux.drivers.selfhosted.wire import InlineSkill, Limits, TurnRequest
from pydantic import JsonValue

from .conftest import turn


def context(home: Path) -> TurnContext:
    return TurnContext(TurnRequest.model_validate(turn()), home, discard_event)


async def test_workspace_tools_and_skills(tmp_path: Path) -> None:
    runtime = context(tmp_path)
    assert runtime.write("nested/a.txt", "one two") == "written"
    assert runtime.read("nested/a.txt") == "one two"
    assert runtime.edit("nested/a.txt", "two", "three") == "edited"
    assert runtime.read("nested/a.txt") == "one three"
    with pytest.raises(ToolErrorResult):
        runtime.edit("nested/a.txt", "missing", "new")
    with pytest.raises(ToolErrorResult):
        runtime.write("../escape", "bad")
    (runtime.work / "link").symlink_to(tmp_path)
    with pytest.raises(ToolErrorResult):
        runtime.read("link/secret")
    runtime.request.skills = [
        InlineSkill(
            name="analysis", files={"SKILL.md": "Use the analysis skill", "data.txt": "data"}
        )
    ]
    instructions = await runtime.skills()
    assert "Use the analysis skill" in instructions
    assert (tmp_path / "skills/analysis/data.txt").read_text() == "data"


async def test_the_prompt_lists_skills_without_their_bodies(tmp_path: Path) -> None:
    """Each pinned skill costs its name, path and a bounded description; the model reads the
    body from the file when it uses the skill."""
    runtime = context(tmp_path)
    body = "BODY-" + "x" * 5000
    folded = "---\nname: b\ndescription: >\n  Two folded\n  lines.\nlicense: MIT\n---\n" + body
    runtime.request.skills = [
        InlineSkill(
            name="a", files={"SKILL.md": f"---\nname: a\ndescription: 'Plan.'\n---\n{body}"}
        ),
        InlineSkill(name="b", files={"SKILL.md": folded}),
        InlineSkill(name="c", files={"SKILL.md": f"# C\n\n{body}\nmore"}),
    ]
    prompt = await runtime.skills()
    assert "BODY-" + "x" * 1019 in prompt, "a description is bounded"
    assert "x" * 1020 not in prompt and "more" not in prompt and "license" not in prompt
    assert f"Skill a: {tmp_path / 'skills/a/SKILL.md'}\nPlan." in prompt
    assert "\nTwo folded lines.\n" in prompt and (tmp_path / "skills/c/SKILL.md").exists()


async def test_bash_cwd_credentials_and_cancel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime = context(tmp_path)
    monkeypatch.setenv("AZURE_OPENAI_API_KEY", "should-not-be-visible")
    output = await runtime.bash('pwd; test -z "$AZURE_OPENAI_API_KEY" && echo isolated')
    assert str(runtime.work) in output
    assert "isolated" in output
    task = asyncio.create_task(runtime.bash("sleep 120"))
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 3)


async def test_async_file_helpers_execute_and_refuse_unsafe_paths(tmp_path):
    runtime = context(tmp_path)
    assert (
        await runtime.async_file_operation("write", "nested/file", content="one two") == "written"
    )
    assert await runtime.async_file_operation("read", "nested/file") == "one two"
    assert (
        await runtime.async_file_operation("edit", "nested/file", old="two", new="three")
        == "edited"
    )
    assert await runtime.async_file_operation("read", "nested/file") == "one three"
    with pytest.raises(ToolErrorResult):
        await runtime.async_file_operation("write", "../escape", content="bad")
    (runtime.work / "link").symlink_to(tmp_path)
    with pytest.raises(ToolErrorResult):
        await runtime.async_file_operation("read", "link/secret")
    assert not runtime.process_groups


async def test_file_tools_read_a_path_as_the_shell_does(tmp_path):
    """A message's files are named `~/uploads/...`, which a model passes on as it is."""
    runtime = context(tmp_path)
    run = runtime.async_file_operation
    await run("write", "~/uploads/a b.txt", content="one two")
    assert (runtime.work / "uploads/a b.txt").exists() and not (runtime.work / "~").exists()
    await run("edit", "~/uploads/a b.txt", old="two", new="three")
    assert await run("read", f"{runtime.work}/uploads/a b.txt") == "one three"


@pytest.mark.parametrize(
    ("operation", "path", "fields", "reason"),
    [
        ("edit", "twice", {"old": "x", "new": "y"}, "old text occurs 2 times; include more"),
        ("edit", "twice", {"old": "z", "new": "y"}, "old text not found; read the file"),
        ("read", "missing", {}, "no such file or directory"),
        ("read", "binary", {}, "the file is not UTF-8 text"),
        ("write", "../escape", {"content": "x"}, "path is outside workspace and skills"),
        ("read", "~/../../secret", {}, "path is outside workspace and skills"),
    ],
)
async def test_a_refused_file_operation_tells_the_model_why(
    tmp_path, operation, path, fields, reason
):
    """A fixed reason the model can act on, never the path or the file's content."""
    runtime = context(tmp_path)
    (runtime.work / "twice").write_text("x x")
    (runtime.work / "binary").write_bytes(b"\xff\xfe\x00secret")
    with pytest.raises(ToolErrorResult) as refused:
        await runtime.async_file_operation(operation, path, **fields)
    assert str(refused.value.output).startswith(reason), refused.value.output


async def test_a_long_read_says_where_it_was_cut(tmp_path):
    runtime = context(tmp_path)
    (runtime.work / "long").write_text("a" * 100_001)
    output = await runtime.async_file_operation("read", "long")
    assert output.startswith("a" * 100_000 + "\n[truncated at 100000 characters"), "marked"


async def test_unjoined_worker_bounds_cleanup_and_refuses_further_tools(tmp_path):
    runtime = context(tmp_path)
    started, release = asyncio.Event(), asyncio.Event()

    async def uncooperative():
        started.set()
        while not release.is_set():
            with suppress(asyncio.CancelledError):
                await release.wait()
        return "finished"

    invocation = asyncio.create_task(runtime.tool("stuck", "write", {}, uncooperative))
    try:
        await started.wait()
        async with asyncio.timeout(10):
            with pytest.raises(HarnessError, match="session remains sealed"):
                await runtime.stop_workers()
        assert runtime.workers
        with pytest.raises(HarnessError, match="no longer accepts tools"):
            await runtime.tool("late", "write", {}, uncooperative)
    finally:
        release.set()
        await invocation
    assert not runtime.workers


async def test_tool_limit_blocks_execution(tmp_path: Path) -> None:
    runtime = context(tmp_path)
    runtime.request.limits.max_tool_calls = 0
    called = False

    async def execute() -> JsonValue:
        nonlocal called
        called = True
        return "unexpected"

    with pytest.raises(HarnessError, match="Maximum tool calls"):
        await runtime.tool("c", "read", {}, execute)
    assert not called


async def test_cancel_during_spawn_waits_for_process_cleanup(tmp_path, monkeypatch):
    import os
    import signal
    from contextlib import suppress

    runtime = context(tmp_path)
    create = asyncio.create_subprocess_exec
    started = asyncio.Event()
    release = asyncio.Event()
    children = []

    async def delayed_spawn(*args, **kwargs):
        child = await create(*args, **kwargs)
        if not any(str(arg).endswith("sandbox_exec.py") for arg in args):
            return child  # the disk count before the command spawns as well
        children.append(child)
        started.set()
        await release.wait()
        return child

    monkeypatch.setattr(asyncio, "create_subprocess_exec", delayed_spawn)
    task = asyncio.create_task(runtime.bash("sleep 120"))
    try:
        await asyncio.wait_for(started.wait(), 3)
        assert not runtime.process_groups
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done(), "cancel must wait for the in-flight spawn"
        task.cancel()  # Repeated cancellation must not cancel the cleanup task.
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 3)
        assert children[0].returncode is not None
        assert not runtime.process_groups
        with pytest.raises(ProcessLookupError):
            os.kill(children[0].pid, 0)
    finally:
        release.set()
        for child in children:
            with suppress(ProcessLookupError):
                os.killpg(child.pid, signal.SIGKILL)
            await child.wait()
        await asyncio.gather(task, return_exceptions=True)


async def test_bash_bounds_output_and_cancels_a_flooded_pipe(tmp_path: Path) -> None:
    runtime = context(tmp_path)
    output = await runtime.bash("printf '%0400000d' 0")
    assert output.startswith("exit_code=0\n")
    assert len(output) < 262_244
    assert "[output truncated]" in output
    task = asyncio.create_task(runtime.bash("while true; do printf '%010000d' 0; done"))
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 3)


async def test_binary_skill_cache_and_replacement(tmp_path: Path) -> None:
    import base64

    runtime = context(tmp_path)
    skill = InlineSkill(
        name="marimo_notebooks",
        files={"SKILL.md": "first", "old.txt": "old"},
        binary_files={"fonts/font.bin": base64.b64encode(b"\x00\xff").decode()},
    )
    runtime.request.skills = [skill]
    await runtime.skills()
    directory = tmp_path / "skills" / skill.name
    binary = directory / "fonts/font.bin"
    assert binary.read_bytes() == b"\x00\xff"
    binary.stat()
    before = binary.stat().st_mtime_ns
    assert "first" in await runtime.skills()
    assert binary.stat().st_mtime_ns == before
    marker = tmp_path / ".daimon/skills" / (skill.name + ".sha256")
    assert marker.read_text() == skill.sha256
    runtime.request.skills = [InlineSkill(name=skill.name, files={"SKILL.md": "second"})]
    assert "second" in await runtime.skills()
    assert not binary.exists()
    assert not (directory / "old.txt").exists()
    assert marker.read_text() == runtime.request.skills[0].sha256


async def test_skill_materialization_rejects_existing_symlinks(tmp_path: Path) -> None:
    runtime = context(tmp_path)
    runtime.request.skills = [InlineSkill(name="analysis", files={"SKILL.md": "safe"})]
    outside = tmp_path / "outside"
    outside.mkdir()
    skills = tmp_path / "skills"
    skills.mkdir()
    (skills / "analysis").symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink"):
        await runtime.skills()
    assert list(outside.iterdir()) == []


async def test_skill_digest_rechecked_before_materializing(tmp_path: Path) -> None:
    runtime = context(tmp_path)
    skill = InlineSkill(name="analysis", files={"SKILL.md": "safe"})
    skill.files["SKILL.md"] = "tampered"
    runtime.request.skills = [skill]
    with pytest.raises(ValueError, match="sha256"):
        await runtime.skills()
    assert not (tmp_path / "skills/analysis").exists()


async def test_builtin_tools_default_to_auto_and_explicit_ask_is_required(tmp_path: Path) -> None:
    from mux.drivers.selfhosted.wire import ActionRequest

    runtime = context(tmp_path)

    async def execute() -> JsonValue:
        return runtime.write("approved.txt", "yes")

    assert await runtime.tool("auto-call", "write", {}, execute) == "written"
    runtime.request.tool_policy = {"write": "ask"}
    (runtime.work / "approved.txt").unlink()
    pending = asyncio.create_task(runtime.tool("ask-call", "write", {}, execute))
    await asyncio.sleep(0)
    assert not (runtime.work / "approved.txt").exists()
    async with asyncio.timeout(2):
        while not runtime.pending:
            await asyncio.sleep(0)
    action_id = next(iter(runtime.pending))
    runtime.pending[action_id].set_result(ActionRequest(action_id=action_id, decision="allow"))
    assert await pending == "written"
    assert (runtime.work / "approved.txt").read_text() == "yes"


async def test_tool_runtime_error_is_paired_and_next_call_runs(tmp_path: Path) -> None:
    runtime = context(tmp_path)
    events: list[tuple[str, dict[str, JsonValue]]] = []

    async def emit(kind, data):
        events.append((kind, data))

    runtime.emit = emit

    async def broken() -> JsonValue:
        raise RuntimeError("private upstream details")

    assert await runtime.tool("bad", "remote", {}, broken, mcp=True) == "Tool failed: RuntimeError"
    assert events[-1] == (
        "tool_result",
        {"call_id": "bad", "output": "Tool failed: RuntimeError", "is_error": True},
    )

    async def working() -> JsonValue:
        return "ok"

    assert await runtime.tool("good", "read", {}, working) == "ok"
    runtime.request.limits.max_tool_calls = 2
    with pytest.raises(HarnessError, match="Maximum tool calls"):
        await runtime.tool("limit", "read", {}, working)
    assert events[-2][0] == "tool_use"
    assert events[-1][1]["call_id"] == "limit"
    assert events[-1][1]["is_error"] is True


async def test_shell_deadline_and_success_reap_background_jobs(tmp_path: Path) -> None:
    runtime = context(tmp_path)
    # The clock includes starting the shell, which a loaded machine can take longer than 0.1 s
    # to do: each stop says so, and a longer deadline shows the output it keeps.
    for deadline in (0.1, 0.4, 1.6, 6.4):
        runtime.request.limits.deadline_s = deadline
        with pytest.raises(ToolErrorResult) as stopped:
            await runtime.bash("echo started; sleep 60")
        said = f"timed out after {deadline} s and was stopped\n"
        assert stopped.value.output in (said, said + "started\n"), "said so"
        if stopped.value.output == said + "started\n":
            break
    else:
        pytest.fail("the shell never started")
    runtime.request.limits.deadline_s = 5
    output = await runtime.bash("nohup sleep 60 >/dev/null 2>&1 & echo $!")
    pid = int(output.splitlines()[-1])
    async with asyncio.timeout(3):
        while True:
            try:
                state = Path(f"/proc/{pid}/stat").read_text().split()[2]
            except (FileNotFoundError, ProcessLookupError):
                # A reaped process can disappear between opening and reading stat.
                break
            if state == "Z":
                break
            await asyncio.sleep(0.01)


@pytest.mark.parametrize(
    ("command_s", "deadline_s", "cpus", "expected"),
    [
        (None, 3600, 1, (300, 301)),  # unset: 300 seconds, as before
        (None, 120, 4, (120, 484)),
        (4200, 4500, 2, (4200, 8402)),
        (4200, 600, 1, (600, 601)),  # never past the turn's deadline
        (0.5, 60, 8, (0.5, 16)),
    ],
)
def test_command_limits_stop_by_the_clock_before_the_cpu_limit(
    command_s: float | None, deadline_s: float, cpus: int, expected: tuple[float, int]
) -> None:
    limits = Limits(max_tool_calls=1, deadline_s=deadline_s, command_s=command_s)
    seconds, cpu = command_limits(limits, cpus)
    assert (seconds, cpu) == expected
    assert cpu > seconds * cpus, "a command busy on every CPU reaches the clock first"


async def gone(pid: int) -> bool:
    """Whether a process ended (a zombie waiting for its reaper counts) within a moment."""
    async with asyncio.timeout(3):
        while True:
            try:
                if Path(f"/proc/{pid}/stat").read_text().split()[2] == "Z":
                    return True
            except (FileNotFoundError, ProcessLookupError):
                return True
            await asyncio.sleep(0.01)


@pytest.mark.parametrize("stop", ["command limit", "turn deadline", "cancel"])
async def test_a_stopped_command_leaves_no_process(tmp_path: Path, stop: str) -> None:
    runtime = context(tmp_path)
    runtime.request.limits.command_s = 1 if stop == "command limit" else 60
    runtime.request.limits.deadline_s = 1 if stop == "turn deadline" else 60
    pid_file = runtime.work / "background.pid"
    # Busy on one CPU with a child in the background: the clock, not the CPU limit, stops it.
    task = asyncio.create_task(
        runtime.bash("sleep 60 & echo $! > background.pid; while :; do :; done")
    )
    async with asyncio.timeout(3):
        while not pid_file.exists() or not pid_file.read_text().strip():
            await asyncio.sleep(0.01)
    if stop == "cancel":
        task.cancel()
    started = asyncio.get_running_loop().time()
    with pytest.raises(asyncio.CancelledError if stop == "cancel" else ToolErrorResult):
        await asyncio.wait_for(task, 5)
    assert asyncio.get_running_loop().time() - started < 3
    assert await gone(int(pid_file.read_text()))
    assert not runtime.process_groups


async def test_denied_tools_are_hidden_and_refused_with_exact_precedence(tmp_path: Path) -> None:
    from contextlib import AsyncExitStack

    from daimon_harness.tools import harness_tools

    runtime = context(tmp_path)
    runtime.request.tool_policy = {
        "bash": "deny",
        "sample/*": "deny",
        "sample/search": "auto",
        "sample/ask": "ask",
    }
    async with AsyncExitStack() as stack:
        shown = {tool.name for tool in await harness_tools(runtime, stack)}
    assert shown == {"read", "write", "edit", "glob", "grep"}
    assert runtime.permission("sample/search") == "auto"
    assert runtime.permission("sample/ask") == "ask"
    assert runtime.permission("sample/delete") == "deny"
    assert runtime.permission("other/search") == "auto"
    executed = False

    async def execute() -> JsonValue:
        nonlocal executed
        executed = True
        return "unexpected"

    for name in ("bash", "sample/delete"):
        assert await runtime.tool(name, name, {}, execute) == "Tool execution denied by policy"
    assert not executed


async def test_file_tools_refuse_symlinks_and_special_files(tmp_path):
    import os

    runtime = context(tmp_path)
    outside = tmp_path / "outside.txt"
    outside.write_text("must-not-read-or-overwrite")
    (runtime.work / "link").symlink_to(outside)
    for execute in (
        lambda: runtime.read("link"),
        lambda: runtime.write("link", "bad"),
        lambda: runtime.edit("link", "must", "bad"),
    ):
        with pytest.raises(ToolErrorResult):
            await asyncio.to_thread(execute)
    fifo = runtime.work / "pipe"
    os.mkfifo(fifo)
    async with asyncio.timeout(2):
        for execute in (
            lambda: runtime.read("pipe"),
            lambda: runtime.write("pipe", "bad"),
            lambda: runtime.edit("pipe", "old", "new"),
        ):
            with pytest.raises(ToolErrorResult):
                await asyncio.to_thread(execute)
    assert outside.read_text() == "must-not-read-or-overwrite"


async def test_file_parent_swap_never_escapes_workspace(tmp_path):
    import threading

    runtime = context(tmp_path / "sandbox")
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "file").write_text("outside-value")
    directory = runtime.work / "directory"
    directory.mkdir()
    (directory / "file").write_text("inside-value")
    moved = runtime.work / "moved"
    stop = threading.Event()

    def swap():
        while not stop.is_set():
            directory.rename(moved)
            directory.symlink_to(outside, target_is_directory=True)
            directory.unlink()
            moved.rename(directory)

    worker = threading.Thread(target=swap)
    worker.start()
    try:
        for _ in range(15):
            try:
                output = await asyncio.to_thread(runtime.read, "directory/file")
                assert output == "inside-value"
            except ToolErrorResult:
                pass
    finally:
        stop.set()
        worker.join(timeout=2)
    assert not worker.is_alive()
    assert (outside / "file").read_text() == "outside-value"


async def test_shell_uses_private_home_cwd_and_temporary_directory(tmp_path):
    import json

    runtime = context(tmp_path)
    result = await runtime.bash(
        "python3 -c 'import json,os,tempfile; "
        "f=tempfile.NamedTemporaryFile(); "
        'print(json.dumps([os.environ["HOME"],os.getcwd(),f.name]))\''
    )
    assert result.startswith("exit_code=0\n")
    home, cwd, temporary = json.loads(result.split("\n", 1)[1])
    assert home == cwd == str(runtime.work)
    assert Path(temporary).parent == runtime.home / "tmp"
    assert (runtime.home / "tmp").stat().st_mode & 0o777 == 0o700


async def test_host_tool_when_called_then_it_waits_for_the_host_result_and_never_runs(
    tmp_path: Path,
) -> None:
    """A host tool's call pauses as a `function_result` action; only the host's result
    answers it, and any other decision is a refusal."""
    from mux.drivers.selfhosted.wire import ActionRequest

    events: list[tuple[str, dict[str, JsonValue]]] = []

    async def emit(kind: str, data: dict[str, JsonValue]) -> None:
        events.append((kind, data))

    runtime = TurnContext(TurnRequest.model_validate(turn()), tmp_path, emit)

    async def execute() -> JsonValue:
        raise AssertionError("a host tool never runs in the harness")

    async def answer(decision: ActionRequest) -> JsonValue:
        call = asyncio.create_task(runtime.tool("c1", "lookup", {"q": 1}, execute, host=True))
        async with asyncio.timeout(2):
            while not runtime.pending:
                await asyncio.sleep(0)
        action_id = next(iter(runtime.pending))
        runtime.pending[action_id].set_result(decision.model_copy(update={"action_id": action_id}))
        return await call

    content = {"content": [{"type": "text", "text": "found"}], "is_error": True}
    assert await answer(ActionRequest(action_id="a", decision="result", result=content)) == "found"
    kinds = [(kind, data.get("kind") or data.get("executor")) for kind, data in events]
    assert kinds == [("tool_use", "host"), ("requires_action", "function_result"),
                     ("tool_result", None)], kinds  # fmt: skip
    assert events[-1][1]["is_error"] is True, "the host's failure reaches the model"
    assert await answer(ActionRequest(action_id="a", decision="allow")) == "Tool execution denied"
    why = "Nobody approved this in time, so it did not run. Do not retry it."
    assert await answer(ActionRequest(action_id="a", decision="deny", message=why)) == why
