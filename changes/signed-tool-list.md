- **A signed-identity MCP server's read-only hints count.** For a signed server in
  `DAIMON_MCP_IDENTITY__SERVERS` that `DAIMON_TOOL_SAFETY__TRUSTED_ANNOTATIONS` names,
  Daimon lists the tools through its own relay with a copy of the session's relay
  credential, so the relay signs the read as that turn. A tool the server marks read-only
  then runs without an approval card in chat turns, wakes, routines, workflow agent steps
  and agent chat, on Managed Agents sessions; `daimon run`, hand-over checkpoints and long
  jobs do not read it. The copy lasts 30 seconds at most and is revoked when the read ends.
  Revoking the session's credential stops new reads; a read already under way ends within
  seconds. A read that takes over 3 seconds, fails, or has no relay credential leaves the
  tool's name to decide, as before, when Daimon asked the server directly and was refused
  ([Tool rules](docs/permissions.md#agent-tool-rules)).
