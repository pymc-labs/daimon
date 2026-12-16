- **Eval runs can test a live MCP server.** A suite names servers the workspace's
  agents already connect, and admins add a login per profile. Admins and the
  suite's owner run them read-only; only admins run writes short of a confirm.
  A probe arm checks a server with no model. Claude Code and Codex CLI arms run
  in the sandbox. Summaries add latency, failure labels, a contract check
  against the suite's saved tools, and a blind export.
