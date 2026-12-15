"""The CLI arm's turn server (executor `cli`). Each `POST /turn` runs Claude Code or Codex CLI
once on the prompt it carries, resuming the CLI's session on follow-ups, and answers with the
JSONL the CLI printed. The server runs as root, so the executor uid cannot read its token; the
CLI runs as the executor uid (`run_as`) with its own HOME and a placeholder provider key, which
the gateway replaces. Its MCP servers are the item's live targets at `<target>.target.invalid`,
which the gateway hands to the world. Stdlib HTTP on the harness port, behind the item's token."""

from __future__ import annotations

import hmac
import json
import subprocess
from collections.abc import Sequence
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Final

PORT: Final = 8088
WORKSPACE: Final = "/workspace"
TARGET_SUFFIX: Final = ".target.invalid"
#: Claude Code's web tools fetch from the provider's side, past the enclosure.
CLAUDE_DISALLOWED: Final = "WebSearch,WebFetch"
#: No update checks or telemetry: the gateway would refuse them anyway.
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
                    "--disallowedTools", CLAUDE_DISALLOWED, "--permission-mode",
                    "bypassPermissions", *(["--resume", session] if session else [])]  # fmt: skip
        case "codex_cli":
            servers = [a for t in targets for a in ("-c", f'mcp_servers.{t}.url="{mcp_url(t)}"')]
            return ["codex", "exec", "--json", "--model", model, "--skip-git-repo-check",
                    "--dangerously-bypass-approvals-and-sandbox", *servers,
                    *(["resume", session] if session else []), "-"]  # fmt: skip
        case _:
            raise SystemExit(f"unknown CLI {kind!r}")


def turn_server(
    env: dict[str, str], *, port: int = PORT, cwd: str = WORKSPACE, run_as: Sequence[str] = ()
) -> HTTPServer:
    """The server, which runs one turn at a time, each CLI behind the `run_as` prefix. The
    settings leave `env` first, so the CLI sees only the executor's environment."""
    token = env.pop("CLI_TOKEN")
    kind, model = env.pop("CLI_KIND"), env.pop("CLI_MODEL")
    targets = [t for t in env.pop("CLI_TARGETS", "").split(",") if t]
    env |= QUIET_ENV

    class Turn(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            if not hmac.compare_digest(self.headers.get("authorization", ""), f"Bearer {token}"):
                self.send_error(401)
                return
            length = int(self.headers.get("content-length", 0))
            asked: dict[str, str | None] = json.loads(self.rfile.read(length))
            done = subprocess.run(
                [*run_as, *cli_argv(kind, model, targets, asked.get("session"))],
                input=asked["prompt"],
                capture_output=True, text=True, env=env, cwd=cwd, check=False,
            )  # fmt: skip
            body = json.dumps({"exit_code": done.returncode, "stdout": done.stdout,
                               "stderr": done.stderr[-4000:]}).encode()  # fmt: skip
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    return HTTPServer(("0.0.0.0", port), Turn)
