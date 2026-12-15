"""The CLI arm's turn server: each turn runs the CLI once, behind the item's token."""

from __future__ import annotations

import json
import os
import sys
import threading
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


@pytest.fixture
def server_url(tmp_path: Path) -> Iterator[str]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake = bin_dir / "claude"
    fake.write_text(FAKE_CLI.format(python=sys.executable))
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
    servers = json.loads(ran["argv"][ran["argv"].index("--mcp-config") + 1])["mcpServers"]
    assert servers == {"records": {"type": "http", "url": "http://records.target.invalid/mcp"}}


def test_turn_when_the_token_is_wrong_then_nothing_runs(server_url: str) -> None:
    reply = httpx.post(server_url, json={"prompt": "hi"}, headers={"authorization": "Bearer x"})
    assert reply.status_code == 401, "only the worker may start a turn"


def test_codex_argv_when_resumed_then_flags_precede_resume_and_prompt_is_stdin() -> None:
    argv = cli_argv("codex_cli", "m", ["records"], "thread-1")
    assert argv[:3] == ["codex", "exec", "--json"], "JSONL output"
    assert 'mcp_servers.records.url="http://records.target.invalid/mcp"' in argv, "target set"
    assert argv[-3:] == ["resume", "thread-1", "-"], "resumes the thread, prompt on stdin"
