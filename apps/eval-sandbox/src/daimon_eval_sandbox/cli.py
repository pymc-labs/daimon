"""The CLI arm's turn server (executor `cli`). Each `POST /turn` runs Claude Code or Codex CLI
once on the prompt it carries, resuming the CLI's session on follow-ups, and answers with the
JSONL the CLI printed; `POST /stop` ends it early. The server runs as root, so the executor uid
cannot read its token; the CLI runs as the executor uid (`run_as`) with its own HOME and a
placeholder provider key, which the gateway replaces. Its MCP servers are the item's live
targets at `<target>.target.invalid`, which the gateway hands to the world. Stdlib HTTP on the
harness port, behind the item's token."""

from __future__ import annotations

import contextlib
import hmac
import json
import os
import signal
import subprocess
import tempfile
import threading
from collections.abc import Sequence
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
from typing import Final

PORT: Final = 8088
WORKSPACE: Final = "/workspace"
TARGET_SUFFIX: Final = ".target.invalid"
#: Claude Code's web tools fetch from the provider's side, past the enclosure.
CLAUDE_DISALLOWED: Final = "WebSearch,WebFetch"
#: No update checks or telemetry: the gateway would refuse them anyway.
#: Model calls one Claude Code turn may make, so a looping turn ends on its own.
CLAUDE_MAX_TURNS: Final = 50
QUIET_ENV: Final = {"CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1", "DISABLE_AUTOUPDATER": "1"}


def mcp_url(target: str) -> str:
    return f"http://{target}{TARGET_SUFFIX}/mcp"


def cli_argv(kind: str, model: str, targets: list[str], session: str | None) -> list[str]:
    """The CLI's command line; the prompt goes on stdin. Approvals are off: the pod is the
    sandbox, and the CLI's shells run as the agent."""
    match kind:
        case "claude_code":
            servers = {t: {"type": "http", "url": mcp_url(t)} for t in targets}
            return ["claude", "-p", "--output-format", "stream-json", "--verbose", "--model", model,
                    "--mcp-config", json.dumps({"mcpServers": servers}), "--strict-mcp-config",
                    "--disallowedTools", CLAUDE_DISALLOWED, "--max-turns", str(CLAUDE_MAX_TURNS),
                    "--permission-mode",
                    "bypassPermissions", *(["--resume", session] if session else [])]  # fmt: skip
        case "codex_cli":
            servers = [a for t in targets for a in ("-c", f'mcp_servers.{t}.url="{mcp_url(t)}"')]
            return ["codex", "exec", "--json", "--model", model, "--skip-git-repo-check",
                    "--dangerously-bypass-approvals-and-sandbox", *servers,
                    *(["resume", session] if session else []), "-"]  # fmt: skip
        case _:
            raise SystemExit(f"unknown CLI {kind!r}")


class _Run:
    """The turn running now: its CLI, and what it printed so far."""

    def __init__(self, process: subprocess.Popen[str]) -> None:
        self.process, self.out, self.ended = process, list[str](), threading.Event()

    def stop(self, grace_s: float = 10) -> None:
        """End the CLI and everything it started; the turn still answers with its output."""
        if self.ended.is_set():
            return
        for sig in (signal.SIGTERM, signal.SIGKILL):
            with contextlib.suppress(ProcessLookupError):
                os.killpg(self.process.pid, sig)
            if self.ended.wait(grace_s):
                return


def turn_server(
    env: dict[str, str], *, port: int = PORT, cwd: str = WORKSPACE, run_as: Sequence[str] = ()
) -> HTTPServer:
    """The server: `POST /turn` runs one turn at a time, each CLI behind the `run_as` prefix;
    `GET /partial` shows the running turn's output so far, and `POST /stop` ends it and
    returns that output. The settings leave `env` first, so the CLI sees only the executor's
    environment."""
    token = env.pop("CLI_TOKEN")
    kind, model = env.pop("CLI_KIND"), env.pop("CLI_MODEL")
    targets = [t for t in env.pop("CLI_TARGETS", "").split(",") if t]
    env |= QUIET_ENV
    one_turn = threading.Lock()
    running: list[_Run] = []

    def _current() -> _Run | None:
        return next(iter(running), None)

    class Turn(BaseHTTPRequestHandler):
        def _answer(self, status: int, body: dict[str, object]) -> None:
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _allowed(self) -> bool:
            if hmac.compare_digest(self.headers.get("authorization", ""), f"Bearer {token}"):
                return True
            self.send_error(401)
            return False

        def do_GET(self) -> None:
            if self._allowed():
                self._answer(200, {"stdout": "".join(run.out) if (run := _current()) else ""})

        def do_POST(self) -> None:
            if not self._allowed():
                return
            if self.path == "/stop":
                run = _current()
                if run:
                    run.stop()
                self._answer(200, {"stdout": "".join(run.out) if run else ""})
                return
            asked: dict[str, str | None] = json.loads(
                self.rfile.read(int(self.headers.get("content-length", 0)))
            )
            if not one_turn.acquire(blocking=False):
                self._answer(409, {"error": "a turn is running"})
                return
            try:
                self._answer(200, self._run(asked))
            finally:
                one_turn.release()

        def _run(self, asked: dict[str, str | None]) -> dict[str, object]:
            with tempfile.TemporaryFile("w+", errors="replace") as errors:
                process = subprocess.Popen(
                    [*run_as, *cli_argv(kind, model, targets, asked.get("session"))],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors, text=True,
                    errors="replace", env=env, cwd=cwd, start_new_session=True,
                )  # fmt: skip
                run = _Run(process)
                running[:] = [run]
                assert process.stdin is not None and process.stdout is not None
                try:
                    with contextlib.suppress(BrokenPipeError):
                        process.stdin.write(asked["prompt"] or "")
                        process.stdin.close()
                    run.out.extend(process.stdout)
                    exit_code = process.wait()
                    run.ended.set()
                    errors.seek(0)
                    return {"exit_code": exit_code, "stdout": "".join(run.out),
                            "stderr": errors.read()[-4000:]}  # fmt: skip
                except BaseException:
                    with contextlib.suppress(ProcessLookupError):
                        os.killpg(process.pid, signal.SIGKILL)
                    process.wait()
                    raise
                finally:
                    run.ended.set()
                    running.clear()

    return ThreadingHTTPServer(("0.0.0.0", port), Turn)
