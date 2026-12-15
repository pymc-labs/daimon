- **Eval runs can test a live MCP server.** The operator registers servers in
  `DAIMON_EVALS__TARGETS`, and suites name them. A run's safety policy refuses
  writes by default, and a probe arm checks a server with no model. Claude Code
  and Codex CLI arms run in the sandbox. Summaries add latency, failure labels,
  a contract check against the suite's saved tools, and a blind export.
