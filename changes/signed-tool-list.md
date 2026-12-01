- **A signed-identity MCP server's read-only hints count.** For a signed server in
  `DAIMON_MCP_IDENTITY__SERVERS` that `DAIMON_TOOL_SAFETY__TRUSTED_ANNOTATIONS` names,
  Daimon lists the tools through its own relay, with a two-minute copy of the session's
  relay credential, so the relay signs the read as that turn. A tool the server marks
  read-only then runs without an approval card, in chat, routines and agent chat. Before,
  Daimon asked the server directly with no credential and was refused, so the tool's name
  decided. A session with no relay credential, or any failed read, still leaves the name to
  decide
  ([Tool rules](docs/permissions.md#agent-tool-rules)).
