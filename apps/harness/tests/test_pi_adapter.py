"""The pi process layer: version pin, files, argv and environment, and the RPC channel."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import signal
import stat
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path

import pytest
from daimon_harness.errors import HarnessError
from daimon_harness.pi_adapter import (
    BRIDGE,
    PI_VERSION,
    PiModelAdapter,
    PiProcess,
    bridge_manifest,
    check_pi_version,
    pi_argv,
    pi_env,
    pi_files,
    pi_models,
    process_directory,
    told_files,
)
from daimon_harness.pi_history import from_jsonl, open_tool_calls
from daimon_harness.providers import ModelFields, Provider, ProviderRegistry
from daimon_harness.tools import HarnessTool, ToolOutput
from mux.drivers.selfhosted.wire import ModelEntry
from mux.testing.fake_model_server import call_tool, say
from mux.testing.fake_model_server.runner import serve
from pydantic import JsonValue


def fake_pi(directory: Path, output: str) -> str:
    path = directory / "pi"
    path.write_text(f"#!/bin/sh\necho '{output}'\n")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return str(path)


async def test_pinned_version_passes(tmp_path):
    await check_pi_version(fake_pi(tmp_path, PI_VERSION))


@pytest.mark.parametrize("output", ["1.10.1", "pi 1.10.0", ""])
async def test_other_output_is_refused(tmp_path, output):
    with pytest.raises(HarnessError) as refused:
        await check_pi_version(fake_pi(tmp_path, output))
    assert refused.value.kind == "pi_version", "a wrong version must fail with the pi_version kind"


async def test_missing_binary_is_refused(tmp_path):
    with pytest.raises(HarnessError) as refused:
        await check_pi_version(str(tmp_path / "absent"))
    assert refused.value.kind == "pi_version", "a missing binary must fail with the pi_version kind"


async def test_version_check_gives_pi_a_minimal_environment(tmp_path, monkeypatch):
    """The check runs pi with a few fixed variables, never the harness's own."""
    monkeypatch.setenv("OPENROUTER_API_KEY", "sk-must-not-leak")
    seen = tmp_path / "env.json"
    path = tmp_path / "pi"
    path.write_text(
        f"#!{sys.executable}\nimport json, os\n"
        f"open({str(seen)!r}, 'w').write(json.dumps(dict(os.environ)))\nprint({PI_VERSION!r})\n"
    )
    path.chmod(0o755)
    await check_pi_version(str(path))
    env = json.loads(seen.read_text())
    # Python itself may add LC_CTYPE when the locale is C.
    assert set(env) - {"LC_CTYPE"} == {"PATH", "HOME", "TMPDIR", "PI_OFFLINE"}, "fixed names only"
    assert env["PATH"] == "/usr/bin:/bin", "system directories only"


async def test_real_binary_matches_the_pin():
    binary = os.environ.get("HARNESS_PI_BINARY", "pi")
    if shutil.which(binary) is None:
        pytest.skip(f"install pi {PI_VERSION} to run the real binary test")
    await check_pi_version(binary)


# Process, files and RPC channel. The fake (`fake_pi.py`) speaks the RPC subset; the last test
# runs the real binary when `HARNESS_PI_BINARY` names one.

FAKE = Path(__file__).with_name("fake_pi.py")
PROVIDER = Provider(id="proof", api="chat_completions", base_url="https://up.example/v1")
ENTRY = ModelEntry(id="proof/up-model", provider="proof", name="Up model")
CAPABILITY = "cap-0123456789abcdef"


async def echo(call_id: str, arguments: dict[str, JsonValue]) -> ToolOutput:
    return ToolOutput(json.dumps(arguments["text"]))


echo_tool = HarnessTool(
    "echo_tool",
    "echo_tool",
    "Echo text back through the harness.",
    {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]},
    echo,
)


def fake_binary(directory: Path, script: list[JsonValue] | None = None) -> str:
    """The fake as an executable, so it starts like the real binary: no shell, no PATH lookup.
    Its script sits next to it."""
    (directory / "fake_pi.json").write_text(json.dumps(script or []))
    path = directory / "fake-pi"
    path.write_text(f"#!{sys.executable}\n" + FAKE.read_text())
    path.chmod(0o755)
    return str(path)


def files_for(base_url: str) -> dict[str, bytes]:
    return pi_files(pi_models(PROVIDER, ENTRY, base_url, CAPABILITY))


def told(tools: list[HarnessTool]) -> dict[str, bytes]:
    manifest = bridge_manifest(Path("/work"), tools, "daimon-continue-test")
    return told_files(manifest, "You are a test agent.")


@asynccontextmanager
async def running_fake(
    tmp_path: Path, script: list[JsonValue], base_url: str = "http://127.0.0.1:9/proof/v1"
) -> AsyncIterator[tuple[PiProcess, Path]]:
    with process_directory(tmp_path / "pi", files_for(base_url), None) as directory:
        argv = pi_argv(directory, "proof", "up-model", None)
        pi = await PiProcess.start(fake_binary(tmp_path, script), directory, argv, None)
        try:
            pi.tell(told([]))
            yield pi, directory
        finally:
            await pi.close(eof_wait=0.5, term_wait=0.5)


async def next_event(pi: PiProcess, kind: str) -> dict[str, JsonValue]:
    async with asyncio.timeout(10):
        async for event in pi.events():
            if event.get("type") == kind:
                return event
    raise AssertionError(f"pi output ended before {kind}")


@pytest.mark.parametrize(("effort", "thinking"), [(None, []), ("high", ["--thinking", "high"])])
def test_pi_argv_turns_every_discovery_off_and_loads_only_the_bridge(effort, thinking):
    """RPC, offline, one session file, the system prompt and the bridge as the only extension."""
    directory = Path("/home/harness/pi/0123")
    assert pi_argv(directory, "openrouter", "vendor/model-x", effort) == [
        "--mode", "rpc", "--offline", "--session", "/home/harness/pi/0123/session.jsonl",
        "--provider", "openrouter", "--model", "vendor/model-x", *thinking,
        "--system-prompt", "/home/harness/pi/0123/system.md",
        "--no-builtin-tools", "--no-mcp", "--no-skills", "--no-context-files",
        "--no-prompt-templates", "--no-themes", "-ne", "-e", str(BRIDGE),
    ], "pi must get exactly these flags; absent effort passes no thinking flag"  # fmt: skip
    assert BRIDGE.is_file(), "the bridge ships next to the adapter as package data"


@pytest.mark.parametrize(
    ("api", "pi_api"),
    [
        ("chat_completions", "openai-completions"),
        ("responses", "openai-responses"),
        ("messages", "anthropic-messages"),
    ],
)
def test_pi_models_points_pi_at_the_relay_with_the_capability(api, pi_api):
    """One provider, keyed by the capability, at the relay; one model with zero prices."""
    provider = Provider(id="proof", api=api, base_url="https://up.example/v1")
    entry = ModelEntry(
        id="proof/vendor/model-x",
        provider="proof",
        name="Model X",
        context_window=200000,
        max_output_tokens=8192,
        input=["text", "image", "file"],
        supports=["tools", "effort"],
    )
    assert pi_models(provider, entry, "http://127.0.0.1:5/proof/up.example/v1", CAPABILITY) == {
        "providers": {
            "proof": {
                "baseUrl": "http://127.0.0.1:5/proof/up.example/v1",
                "apiKey": CAPABILITY,
                "api": pi_api,
                "models": [
                    {
                        "id": "vendor/model-x",
                        "name": "Model X",
                        "reasoning": True,
                        "input": ["text", "image"],
                        "contextWindow": 200000,
                        "maxTokens": 8192,
                        "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0},
                        "thinkingLevelMap": {"off": "none"},
                    }
                ],
            }
        }
    }, "pi reaches only the relay, with the capability as its key"


def test_pi_models_falls_back_to_provider_defaults_then_a_small_window():
    """Unknown window: the provider's default, else 32768; unknown output limit: a bound common
    gateways accept, larger for a reasoning model, never the whole window."""
    plain = pi_models(PROVIDER, ENTRY, "http://relay", CAPABILITY)
    defaulted = pi_models(
        replace(PROVIDER, defaults=ModelFields(context_window=64000, supports=["effort"])),
        ENTRY,
        "http://relay",
        CAPABILITY,
    )
    model = plain["providers"]["proof"]["models"][0]  # type: ignore[index]
    assert (model["contextWindow"], model["reasoning"]) == (32768, False), "no window known"
    assert model["maxTokens"] == 8192, "a bound every common model accepts, not the window"
    model = defaulted["providers"]["proof"]["models"][0]  # type: ignore[index]
    assert (model["contextWindow"], model["reasoning"]) == (64000, True), "provider defaults"
    assert model["maxTokens"] == 16000, "room for reasoning, a quarter of the window at most"


async def test_an_unlisted_model_takes_the_provider_default_input(tmp_path):
    """A model no list names reads what the provider's defaults say, images included."""
    provider = replace(PROVIDER, defaults=ModelFields(input=["text", "image"]))
    registry = ProviderRegistry({"proof": provider}, None)
    adapter = PiModelAdapter(registry, {}, "pi", tmp_path, None)
    entry = await adapter.model_entry(registry.resolve("proof/up-model"))
    model = pi_models(provider, entry, "http://relay", CAPABILITY)["providers"]["proof"]["models"][
        0
    ]  # type: ignore[index]
    assert model["input"] == ["text", "image"]


def test_process_directory_without_uid_switching_is_private_and_removed(tmp_path):
    """Test mode: the harness owns every path, 0700 and 0600; nothing is left after exit."""
    files = files_for("http://relay") | told([echo_tool])
    header: dict[str, JsonValue] = {"type": "session", "version": 3, "id": "s", "cwd": "/old"}
    with process_directory(tmp_path / "pi", files, None, [header]) as directory:
        modes = {
            str(path.relative_to(directory)): stat.S_IMODE(path.stat().st_mode)
            for path in directory.rglob("*")
        }
        manifest = json.loads((directory / "bridge.json").read_text())
        settings = json.loads((directory / "agent/settings.json").read_text())
        session = from_jsonl((directory / "session.jsonl").read_bytes())
    assert stat.S_IMODE((tmp_path / "pi").stat().st_mode) == 0o711, "the root is traversable only"
    assert modes == {
        "agent": 0o700,
        "tmp": 0o700,
        "agent/settings.json": 0o600,
        "agent/models.json": 0o600,
        "bridge.json": 0o600,
        "system.md": 0o600,
        "session.jsonl": 0o600,
    }, "test mode keeps every file private to the harness"
    assert manifest["cwd"] == "/work", "pi's prompt names the tool workspace"
    assert [tool["name"] for tool in manifest["tools"]] == ["echo_tool"], "permitted tools only"
    assert manifest["tools"][0]["parameters"]["required"] == ["text"], "JSON Schema parameters"
    assert settings["retry"] == {"enabled": False, "provider": {"maxRetries": 0}}, "no retries"
    assert settings["cacheWarming"] == "off", "no hidden cache-warming requests"
    assert settings["httpIdleTimeoutMs"] == 0, "a silent reasoning model waits on the deadline"
    assert session == [{**header, "cwd": str(directory)}], "the header names this directory"
    assert list((tmp_path / "pi").iterdir()) == [], "the directory is removed after the process"


def test_process_directory_with_a_pi_uid_shares_files_through_the_harness_group(tmp_path):
    """Owned by pi, group the harness, setgid 2770 directories and 0660 files."""
    uid = os.getuid()  # chown to oneself needs no privilege; the real pi UID needs CAP_CHOWN
    with process_directory(tmp_path / "pi", {"system.md": b"x"}, uid) as directory:
        found = {
            str(path.relative_to(directory)): (
                path.stat().st_uid,
                path.stat().st_gid,
                path.stat().st_mode,
            )
            for path in (directory, *directory.rglob("*"))
        }
    group = os.getegid()
    directory_mode = stat.S_IFDIR | stat.S_ISGID | 0o770
    assert found == {
        ".": (uid, group, directory_mode),
        "agent": (uid, group, directory_mode),
        "tmp": (uid, group, directory_mode),
        "system.md": (uid, group, stat.S_IFREG | 0o660),
    }, "pi and the harness group must both read what the other writes"


async def test_start_gives_pi_only_its_own_environment_and_arguments(tmp_path, monkeypatch):
    """No harness variable reaches pi, keys included; own session, umask 007, cwd its directory."""
    monkeypatch.setenv("OPENROUTER_API_KEY", "sk-must-not-leak")
    monkeypatch.setenv("HARNESS_LOOP", "pi")
    async with running_fake(tmp_path, [{"expect": "get_state"}]) as (pi, directory):
        await pi.command({"type": "get_state"})
        started = json.loads((tmp_path / "fake_pi.log").read_text().splitlines()[0])["start"]
        argv = pi_argv(directory, "proof", "up-model", None)
        env = pi_env(directory, int(started["env"]["DAIMON_BRIDGE_TOLD"]))
    assert started["env"] == env, "pi's environment must be exactly pi_env, nothing inherited"
    assert started["argv"] == argv, "pi must get exactly the built arguments"
    assert (started["cwd"], started["umask"]) == (str(directory), 0o007), "cwd and umask"
    assert started["own_session"], "pi leads its own session so its group can be killed"


async def test_command_responses_reach_their_command_by_id_amid_events(tmp_path):
    """A later command's response may come first; events never resolve a command."""
    script: list[JsonValue] = [
        {"expect": "prompt", "defer": True},
        {"emit": {"type": "agent_start"}},
        {"emit": {"type": "response", "id": "999", "command": "stray", "success": True}},
        {"expect": "steer", "data": {"disposition": "queued"}},
        {"flush": True},
    ]
    async with running_fake(tmp_path, script) as (pi, _):
        prompt = asyncio.create_task(pi.command({"type": "prompt", "message": "hi"}))
        await next_event(pi, "agent_start")
        steer = await pi.command({"type": "steer", "message": "also"})
        assert steer["data"] == {"disposition": "queued"}, "the steer gets its own response"
        assert not prompt.done(), "the prompt waits for its own id"
        assert (await prompt)["command"] == "prompt", "the prompt gets its own response"
        stray = await next_event(pi, "response")
        assert stray["id"] == "999", "a response no command waits for is an event"


async def test_bridge_dialogs_get_the_harness_answer_or_a_cancel(tmp_path):
    """The tool call arrives as a dialog request; the reply or a cancel reaches pi."""
    tool = {"call_id": "call_1|fc_1", "name": "echo_tool", "arguments": {"text": "hi"}}
    script: list[JsonValue] = [{"tool": tool}, {"tool": tool}]
    async with running_fake(tmp_path, script) as (pi, _):
        request = await next_event(pi, "extension_ui_request")
        assert (request["method"], request["title"]) == ("input", "daimon.tool"), "bridge dialog"
        assert json.loads(str(request["placeholder"])) == tool, (
            "the call travels in the placeholder"
        )
        value = json.dumps({"content": [{"type": "text", "text": "hi"}], "is_error": False})
        await pi.reply(str(request["id"]), value)
        answered = await next_event(pi, "fake_reply")
        assert answered["value"] == value, "the result reaches pi unchanged"
        await pi.reply(str((await next_event(pi, "extension_ui_request"))["id"]), None)
        cancelled = await next_event(pi, "fake_reply")
        assert cancelled["cancelled"] is True and "value" not in cancelled, "None cancels"


async def test_fake_posts_its_model_request_to_the_url_in_the_models_file(tmp_path):
    """The model request step goes where pi would: models.json's base URL, with the capability."""
    async with serve() as (url, server):
        server.script([say("hello")])
        script: list[JsonValue] = [{"request": {"body": {"messages": [], "stream": False}}}]
        async with running_fake(tmp_path, script, base_url=url + "/proof/v1") as (pi, _):
            posted = await next_event(pi, "fake_request")
    assert posted["status"] == 200, "the fake server answers the request"
    (request,) = server.requests
    assert (request.path, request.body["model"]) == ("/proof/v1/chat/completions", "up-model"), (
        "the request goes to the base URL with pi's path and model"
    )


@pytest.mark.parametrize(
    ("script", "code"),
    [
        ([], 0),
        ([{"hang": {}}], -signal.SIGTERM),
        ([{"hang": {"ignore_term": True}}], -signal.SIGKILL),
    ],
)
async def test_close_escalates_from_eof_to_sigterm_to_sigkill(tmp_path, script, code):
    """EOF first, then SIGTERM to the group, then SIGKILL; waits are injected, never real."""
    async with running_fake(tmp_path, [{"expect": "get_state"}, *script]) as (pi, _):
        await pi.command({"type": "get_state"})
        assert await pi.close(eof_wait=0.3, term_wait=0.3) == code, (
            "the ladder stops at the step that works"
        )


async def test_refusals_bad_lines_and_exits_fail_the_waiting_command(tmp_path):
    """A refused command and an unreadable line are pi_protocol; an exit is pi_exit."""
    script: list[JsonValue] = [
        {"expect": "prompt", "success": False},
        {"expect": "steer", "defer": True},
        {"line": "not json"},
    ]
    async with running_fake(tmp_path, script) as (pi, _):
        with pytest.raises(HarnessError) as refused:
            await pi.command({"type": "prompt", "message": "hi"})
        assert refused.value.kind == "pi_protocol", "a refused command is a protocol error"
        with pytest.raises(HarnessError) as unreadable:
            await pi.command({"type": "steer", "message": "x"})
        assert unreadable.value.kind == "pi_protocol", "a bad line fails the waiting command"
        with pytest.raises(HarnessError) as stream:
            await next_event(pi, "never")
        assert stream.value.kind == "pi_protocol", "the event stream reports the bad line"
    async with running_fake(tmp_path, [{"exit": 3}]) as (pi, _):
        with pytest.raises(HarnessError) as exited:
            await pi.command({"type": "prompt", "message": "hi"})
        assert exited.value.kind == "pi_exit", "a command never answered fails when pi exits"


async def test_real_pi_runs_one_bridge_tool_call_against_a_fake_model(tmp_path):
    """The pinned binary in RPC mode: one tool call through the bridge, then an answer."""
    binary = os.environ.get("HARNESS_PI_BINARY")
    if not binary:
        pytest.skip(f"set HARNESS_PI_BINARY to pi {PI_VERSION} to run the real binary test")
    async with serve() as (url, server):
        server.script([call_tool("echo_tool", {"text": "hi"}), say("all done")])
        files = files_for(url + "/proof/v1")
        with process_directory(tmp_path / "pi", files, None) as directory:
            argv = pi_argv(directory, "proof", "up-model", None)
            pi = await PiProcess.start(binary, directory, argv, None)
            try:
                pi.tell(told([echo_tool]))
                await pi.command({"type": "prompt", "message": "please echo hi"})
                calls: list[JsonValue] = []
                async with asyncio.timeout(60):
                    async for event in pi.events():
                        if event.get("type") == "extension_ui_request":
                            calls.append(json.loads(str(event["placeholder"])))
                            result = {
                                "content": [{"type": "text", "text": "echoed"}],
                                "is_error": False,
                            }
                            await pi.reply(str(event["id"]), json.dumps(result))
                        elif event.get("type") == "agent_settled":
                            break
            finally:
                code = await pi.close()
            history = from_jsonl((directory / "session.jsonl").read_bytes())
    assert code == 0, "pi exits cleanly on EOF"
    assert [(c["name"], c["arguments"]) for c in calls if isinstance(c, dict)] == [
        ("echo_tool", {"text": "hi"})
    ], "the bridge sends the model's call to the harness"
    first, second = server.requests
    assert first.tool_names == ["echo_tool"], "only the bridge tool is offered"
    assert "echoed" in json.dumps(second.body["messages"]), "the harness result reaches the model"
    assert open_tool_calls(history) == [], "the session holds the call and its result"
