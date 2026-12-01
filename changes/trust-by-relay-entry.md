- **A relay server's tool hints count under any attached name.** A server attached at
  Daimon's own identity relay is trusted by the entry its URL names: put that
  `DAIMON_MCP_IDENTITY__SERVERS` name on `DAIMON_TOOL_SAFETY__TRUSTED_ANNOTATIONS` and
  its read-only hints count whatever name an agent attached it under. Before, the attached
  name had to equal the entry name, so a server shown under another name never had its
  hints read. A listed name attached at the relay URL of an entry that is not listed is
  not read at all. A server attached anywhere else is still trusted by its attached name,
  and overrides, denied entries and agent rules keep the attached name
  ([Tool rules](docs/permissions.md#agent-tool-rules)).
