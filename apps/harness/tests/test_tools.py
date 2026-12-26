"""The tool seam: one gate for every loop, the search tools and image reads."""

from __future__ import annotations

import asyncio
import base64
import json
import shutil
import subprocess
from contextlib import AsyncExitStack
from pathlib import Path

import pytest
from agents.tool import ToolOutputImage, ToolOutputText
from agents.tool_context import ToolContext
from daimon_harness import file_exec
from daimon_harness.codex_adapter import CodexConnection
from daimon_harness.errors import HarnessError
from daimon_harness.model_adapter import agents_sdk_tool
from daimon_harness.runtime import TurnContext
from daimon_harness.tools import HarnessTool, ToolOutput, harness_tools, without_images
from mux.drivers.selfhosted.wire import HostTool, TurnRequest
from pydantic import JsonValue

from .conftest import turn

PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/q842iQAAAABJRU5ErkJggg=="
)
HELPER_PATH = "/usr/bin:/bin"
needs_rg = pytest.mark.skipif(shutil.which("rg") is None, reason="ripgrep is not installed")
needs_helper_rg = pytest.mark.skipif(
    shutil.which("rg", path=HELPER_PATH) is None, reason="ripgrep is not in the helper's PATH"
)


def recording(
    home: Path, policy: dict[str, str] | None = None
) -> tuple[TurnContext, list[tuple[str, dict[str, JsonValue]]]]:
    events: list[tuple[str, dict[str, JsonValue]]] = []

    async def emit(kind: str, data: dict[str, JsonValue]) -> None:
        events.append((kind, data))

    request = TurnRequest.model_validate({**turn(), "tool_policy": policy or {}})
    return TurnContext(request, home, emit), events  # pyright: ignore[reportArgumentType]


async def tools_of(context: TurnContext, **kwargs: bool) -> dict[str, HarnessTool]:
    async with AsyncExitStack() as stack:
        return {tool.name: tool for tool in await harness_tools(context, stack, **kwargs)}


async def test_builtin_definitions_keep_their_agents_sdk_shape(tmp_path: Path) -> None:
    context, _ = recording(tmp_path)
    tools = {name: agents_sdk_tool(tool) for name, tool in (await tools_of(context)).items()}
    assert list(tools) == ["bash", "read", "write", "edit", "glob", "grep"]
    told = tools["bash"].description
    assert "at most 300 seconds" in told and "stopped when it returns" in told
    assert "pypdf" in told, "a model reads a PDF with what the image has only when told"
    read = tools["read"]
    assert read.description == "read in the persistent workspace"
    assert read.strict_json_schema
    assert read.params_json_schema == {
        "type": "object",
        "properties": {"path": {"type": "string"}},
        "required": ["path"],
        "additionalProperties": False,
    }
    assert tools["edit"].params_json_schema["required"] == ["path", "old", "new"]
    assert not tools["glob"].strict_json_schema
    assert tools["grep"].params_json_schema["required"] == ["pattern"]


async def test_agents_sdk_and_codex_get_the_same_result_from_one_seam(tmp_path: Path) -> None:
    context, events = recording(tmp_path)
    tools = await tools_of(context)
    sdk = agents_sdk_tool(tools["write"])
    arguments = json.dumps({"path": "a.txt", "content": "one two"})
    written = await sdk.on_invoke_tool(
        ToolContext(
            context=context, tool_name="write", tool_call_id="c1", tool_arguments=arguments
        ),
        arguments,
    )
    assert written == '"written"'

    class Writer:
        messages: list[dict[str, JsonValue]] = []

        def write(self, data: bytes) -> None:
            self.messages.append(json.loads(data))

        async def drain(self) -> None:
            pass

    class Process:
        stdin = Writer()

    connection = CodexConnection(Process(), context, {"harness_read": tools["read"]})  # pyright: ignore[reportArgumentType]
    await connection.event(
        {
            "id": 7,
            "method": "item/tool/call",
            "params": {"tool": "harness_read", "callId": "c2", "arguments": {"path": "a.txt"}},
        }
    )
    assert Process.stdin.messages[-1]["result"] == {
        "contentItems": [{"type": "inputText", "text": '"one two"'}],
        "success": True,
    }
    assert [kind for kind, _ in events] == ["tool_use", "tool_result"] * 2


async def test_search_tools_take_reads_decision_unless_named(tmp_path: Path) -> None:
    context, events = recording(tmp_path, {"read": "deny"})
    ran: list[str] = []

    async def spy(*args: object, **kwargs: object) -> str:
        ran.append("ran")
        return "unexpected"

    context.async_file_operation = spy  # pyright: ignore[reportAttributeAccessIssue]
    assert set(await tools_of(context)) == {"bash", "write", "edit"}
    denied = await (await tools_of(context, include_denied=True))["glob"].invoke(
        "c1", {"pattern": "*"}
    )
    assert denied.is_error and "denied by policy" in denied.text
    assert not ran
    assert [kind for kind, _ in events] == ["tool_use", "tool_result"]

    context, _ = recording(tmp_path, {"read": "deny", "grep": "auto"})
    context.async_file_operation = spy  # pyright: ignore[reportAttributeAccessIssue]
    shown = await tools_of(context)
    assert "grep" in shown and "glob" not in shown
    assert (await shown["grep"].invoke("c2", {"pattern": "x"})).text == '"unexpected"'


async def test_search_tool_waits_for_approval_when_read_asks(tmp_path: Path) -> None:
    context, events = recording(tmp_path, {"read": "ask"})
    ran: list[str] = []

    async def spy(*args: object, **kwargs: object) -> str:
        ran.append("ran")
        return "files"

    context.async_file_operation = spy  # pyright: ignore[reportAttributeAccessIssue]
    call = asyncio.create_task((await tools_of(context))["glob"].invoke("c1", {"pattern": "*"}))
    await asyncio.sleep(0.05)
    assert not call.done() and not ran
    assert events[-1][0] == "requires_action"
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call


async def test_tool_count_limit_applies_to_search_tools(tmp_path: Path) -> None:
    context, _ = recording(tmp_path)
    glob = (await tools_of(context))["glob"]
    context.tool_calls = context.request.limits.max_tool_calls
    with pytest.raises(HarnessError, match="Maximum tool calls"):
        await glob.invoke("c1", {"pattern": "*"})


@pytest.mark.parametrize("name", sorted(file_exec.SEARCHES | {"bash", "read", "delegate"}))
async def test_host_tools_cannot_take_a_builtin_name(tmp_path: Path, name: str) -> None:
    context, _ = recording(tmp_path)
    context.request.host_tools = [HostTool(name=name)]
    async with AsyncExitStack() as stack:
        with pytest.raises(HarnessError, match="reserved name"):
            await harness_tools(context, stack)


async def test_image_read_sends_bytes_to_the_loop_and_a_marker_to_the_journal(
    tmp_path: Path,
) -> None:
    context, events = recording(tmp_path)
    (context.work / "pic.png").write_bytes(PNG)
    tools = await tools_of(context)
    output = await tools["read"].invoke("c1", {"path": "pic.png"})
    assert output.images == (("image/png", base64.b64encode(PNG).decode()),)
    assert not output.is_error
    marker = f"[image image/png {len(PNG)}]"
    assert output.text == json.dumps(marker)
    assert events[-1] == (
        "tool_result",
        {"call_id": "c1", "output": marker, "is_error": False},
    )
    assert base64.b64encode(PNG).decode() not in json.dumps(events)

    parts = await agents_sdk_tool(tools["read"]).on_invoke_tool(
        ToolContext(
            context=context,
            tool_name="read",
            tool_call_id="c2",
            tool_arguments='{"path": "pic.png"}',
        ),
        '{"path": "pic.png"}',
    )
    assert isinstance(parts, list)
    assert [type(part) for part in parts] == [ToolOutputText, ToolOutputImage]
    assert parts[1].image_url == "data:image/png;base64," + base64.b64encode(PNG).decode()

    (context.work / "text.txt").write_text("plain")
    assert (await tools["read"].invoke("c3", {"path": "text.txt"})) == ToolOutput('"plain"')


async def test_image_over_five_mib_and_symlinked_image_are_refused(tmp_path: Path) -> None:
    context, _ = recording(tmp_path)
    (context.work / "big.png").write_bytes(PNG + b"\0" * (5 * 1024 * 1024))
    outside = tmp_path / "outside.png"
    outside.write_bytes(PNG)
    (context.work / "link.png").symlink_to(outside)
    read = (await tools_of(context))["read"]
    for path in ("big.png", "link.png"):
        output = await read.invoke("c-" + path, {"path": path})
        assert output.is_error and not output.images


def seed(home: Path) -> Path:
    work = home / "work"
    (work / "src/deep").mkdir(parents=True)
    (work / "src/a.py").write_text("alpha\nBeta\ngamma\n")
    (work / "src/deep/b.py").write_text("alpha again\n")
    (work / "notes.md").write_text("alpha note\n")
    (work / ".hidden").write_text("alpha hidden\n")
    (home / "skills/s").mkdir(parents=True)
    (home / "skills/s/SKILL.md").write_text("alpha skill\n")
    return work


def run(home: Path, operation: str, path: str = ".", **options: object) -> str:
    output = file_exec.operate(home, operation, path, **options)  # pyright: ignore[reportArgumentType]
    return str(output["output"])


@needs_rg
def test_glob_lists_sorted_relative_paths_and_skips_hidden(tmp_path: Path) -> None:
    seed(tmp_path)
    assert run(tmp_path, "glob", pattern="*.py").splitlines() == ["src/a.py", "src/deep/b.py"]
    assert run(tmp_path, "glob", "src", pattern="*.py").splitlines() == [
        "src/a.py",
        "src/deep/b.py",
    ]
    assert run(tmp_path, "glob", pattern="*.rs") == "no matches"
    skills = tmp_path / "skills"
    assert run(tmp_path, "glob", str(skills), pattern="*").splitlines() == [
        str(skills / "s/SKILL.md")
    ]


@needs_rg
def test_a_search_reads_a_path_as_the_shell_does(tmp_path: Path) -> None:
    work = seed(tmp_path)
    for pattern in ("~/src/*.py", f"{work}/src/*.py", "src/*.py"):
        assert run(tmp_path, "glob", pattern=pattern) == "src/a.py", pattern
    assert run(tmp_path, "glob", "~/src/deep", pattern="*.py") == "src/deep/b.py"
    assert run(tmp_path, "grep", "~", pattern="gamma", glob="~/src/*.py") == "src/a.py:3:gamma"


@needs_rg
def test_glob_is_capped_at_one_thousand_paths(tmp_path: Path) -> None:
    work = seed(tmp_path)
    for index in range(1100):
        (work / f"f{index:04}.txt").write_text("")
    lines = run(tmp_path, "glob", pattern="f*.txt").splitlines()
    assert len(lines) == 1001 and lines[-1] == "[truncated]"
    assert lines[:1000] == sorted(lines[:1000])


@needs_rg
def test_grep_options_and_output_cap(tmp_path: Path) -> None:
    work = seed(tmp_path)
    found = run(tmp_path, "grep", pattern="alpha", glob="*.py").splitlines()
    assert found == ["src/a.py:1:alpha", "src/deep/b.py:1:alpha again"]
    assert run(tmp_path, "grep", "src/a.py", pattern="beta") == "no matches"
    assert run(tmp_path, "grep", "src/a.py", pattern="beta", ignore_case=True) == "2:Beta"
    around = run(tmp_path, "grep", "src/a.py", pattern="Beta", context=1).splitlines()
    assert around == ["1-alpha", "2:Beta", "3-gamma"]
    (work / "huge.txt").write_text("alpha\n" * 100_000)
    assert run(tmp_path, "grep", "huge.txt", pattern="alpha").endswith("[truncated]")
    with pytest.raises(ValueError):
        run(tmp_path, "grep", pattern="(")


@needs_rg
@pytest.mark.parametrize("operation", ["glob", "grep"])
def test_search_never_leaves_the_roots_read_may_use(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    work = seed(tmp_path)
    secret = tmp_path / "secret"
    secret.mkdir()
    (secret / "key.txt").write_text("alpha secret")
    (work / "link").symlink_to(secret)
    (work / "src/inner").symlink_to(secret)
    started: list[object] = []
    monkeypatch.setattr(subprocess, "Popen", lambda *a, **k: started.append(a))
    for path in (
        "../secret",
        str(secret),
        "link",
        "link/key.txt",
        "src/inner",
        "src/inner/x",
        "..",
    ):
        with pytest.raises((ValueError, OSError)):
            run(tmp_path, operation, path, pattern="alpha")
    assert not started, "a refused path never starts a search"
    monkeypatch.undo()
    # A symlink met during the walk is not followed either.
    assert "secret" not in run(tmp_path, operation, pattern="alpha" if operation == "grep" else "*")


@needs_helper_rg
async def test_search_tools_run_through_the_gate_and_the_helper(tmp_path: Path) -> None:
    context, events = recording(tmp_path)
    seed(tmp_path)
    tools = await tools_of(context)
    listed = await tools["glob"].invoke("c1", {"pattern": "*.md"})
    assert listed.text == json.dumps("notes.md")
    searched = await tools["grep"].invoke("c2", {"pattern": "gamma", "context": 0})
    assert searched.text == json.dumps("src/a.py:3:gamma")
    escaped = await tools["grep"].invoke("c3", {"pattern": "x", "path": "../.."})
    assert escaped.is_error
    assert [kind for kind, _ in events] == ["tool_use", "tool_result"] * 3
    assert not context.process_groups


def test_mcp_images_leave_the_journal_for_the_loop() -> None:
    """Image blocks go to the loop as images; the journaled result keeps a sized marker."""
    images: list[tuple[str, str]] = []
    result: JsonValue = {
        "content": [
            {"type": "text", "text": "chart"},
            {"type": "image", "data": "aGk=", "mimeType": "image/png"},
        ],
        "isError": False,
    }
    assert without_images(result, images) == {
        "content": [
            {"type": "text", "text": "chart"},
            {"type": "text", "text": "[image image/png 2]"},
        ],
        "isError": False,
    }
    assert images == [("image/png", "aGk=")]


def test_plain_output_is_a_string_as_itself_and_anything_else_as_json() -> None:
    assert ToolOutput(json.dumps("line 1\nline 2")).plain == "line 1\nline 2"
    assert ToolOutput(json.dumps({"a": 1})).plain == '{"a": 1}'
