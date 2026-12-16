"""The CLI arm's turn server: each turn runs the CLI once, behind the item's token."""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest
from daimon_eval_sandbox.cli import cli_argv, turn_server

FAKE_CLI = """#!{python}
import json, os, sys
print(json.dumps({{"argv": sys.argv[1:], "stdin": sys.stdin.read(),
                  "token": os.environ.get("CLI_TOKEN"), "key": os.environ.get("ANTHROPIC_API_KEY"),
                  "as": os.environ.get("RUN_AS")}}))
"""


SLOW_CLI = """#!{python}
import time
print('{{"type":"system"}}', flush=True)
time.sleep(60)
"""


BAD_BYTES_CLI = """#!{python}
import sys
sys.stdout.buffer.write(b"a\\xffb\\n")
"""


@pytest.fixture(params=[FAKE_CLI])
def server_url(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[str]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake = bin_dir / "claude"
    fake.write_text(str(request.param).format(python=sys.executable))
    fake.chmod(0o755)
    env = {"PATH": f"{bin_dir}:{os.environ['PATH']}", "CLI_TOKEN": "tok", "CLI_KIND": "claude_code",
           "CLI_MODEL": "m", "CLI_TARGETS": "records", "ANTHROPIC_API_KEY": "placeholder"}  # fmt: skip
    server = turn_server(env, port=0, cwd=str(tmp_path), run_as=["env", "RUN_AS=exec"])
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}/turn"
    server.shutdown()


def test_turn_when_posted_with_the_token_then_the_cli_runs_on_the_prompt(server_url: str) -> None:
    auth = {"authorization": "Bearer tok"}
    reply = httpx.post(server_url, json={"prompt": "hi", "session": "s-1"}, headers=auth).json()
    ran = json.loads(reply["stdout"])
    assert reply["exit_code"] == 0 and ran["stdin"] == "hi", "the prompt goes on stdin"
    assert ran["argv"][-2:] == ["--resume", "s-1"], "a follow-up resumes the CLI's session"
    assert ran["token"] is None and ran["key"] == "placeholder", "the CLI never gets the token"
    assert ran["as"] == "exec", "each CLI runs behind the drop prefix"
    assert "--max-turns" in ran["argv"], "a looping turn ends on its own"
    servers = json.loads(ran["argv"][ran["argv"].index("--mcp-config") + 1])["mcpServers"]
    assert servers == {"records": {"type": "http", "url": "http://records.target.invalid/mcp"}}


def test_partial_and_stop_when_the_turn_finished_then_nothing_is_returned(server_url: str) -> None:
    auth = {"authorization": "Bearer tok"}
    assert httpx.post(server_url, json={"prompt": "hi"}, headers=auth).json()["stdout"]
    base = server_url.removesuffix("/turn")
    assert httpx.get(f"{base}/partial", headers=auth).json() == {"stdout": ""}, "nothing runs"
    assert httpx.post(f"{base}/stop", headers=auth).json() == {"stdout": ""}, "stop is a no-op"


@pytest.mark.parametrize("server_url", [BAD_BYTES_CLI], indirect=True)
def test_turn_when_the_cli_prints_invalid_utf8_then_it_is_replaced(server_url: str) -> None:
    reply = httpx.post(server_url, json={"prompt": "hi"}, headers={"authorization": "Bearer tok"})
    assert reply.json()["stdout"] == "a\ufffdb\n", "bad bytes never fail the turn"


def test_turn_when_the_token_is_wrong_then_nothing_runs(server_url: str) -> None:
    reply = httpx.post(server_url, json={"prompt": "hi"}, headers={"authorization": "Bearer x"})
    assert reply.status_code == 401, "only the worker may start a turn"


def test_codex_argv_when_resumed_then_flags_precede_resume_and_prompt_is_stdin() -> None:
    argv = cli_argv("codex_cli", "m", ["records"], "thread-1")
    assert argv[:3] == ["codex", "exec", "--json"], "JSONL output"
    assert 'mcp_servers.records.url="http://records.target.invalid/mcp"' in argv, "target set"
    assert argv[-3:] == ["resume", "thread-1", "-"], "resumes the thread, prompt on stdin"


@pytest.mark.parametrize("server_url", [SLOW_CLI], indirect=True)
def test_stop_when_a_turn_runs_then_the_cli_ends_and_its_output_so_far_returns(
    server_url: str,
) -> None:
    auth = {"authorization": "Bearer tok"}
    replies: list[httpx.Response] = []
    turn = threading.Thread(target=lambda: replies.append(
        httpx.post(server_url, json={"prompt": "hi"}, headers=auth, timeout=30)
    ))  # fmt: skip
    turn.start()
    base = server_url.removesuffix("/turn")
    for _ in range(100):
        if httpx.get(f"{base}/partial", headers=auth).json()["stdout"]:
            break
        time.sleep(0.05)
    stopped = httpx.post(f"{base}/stop", headers=auth, timeout=30).json()
    turn.join(timeout=30)
    assert stopped["stdout"] == '{"type":"system"}\n', "the output so far comes back"
    assert replies[0].json()["exit_code"] != 0, "the turn ends without waiting for the CLI"
