- **A relay server's tool hints count under any attached name.** A server attached at
  Daimon's own identity relay is trusted by the entry its URL names: put that
  `DAIMON_MCP_IDENTITY__SERVERS` name on `DAIMON_TOOL_SAFETY__TRUSTED_ANNOTATIONS` and
  its read-only hints count whatever name an agent attached it under, where the entry
  allows the workspace and agent. Before, the attached name had to equal the entry name,
  so a server shown under another name never had its hints read. For a server attached
  at the relay a `DAIMON_TOOL_SAFETY__EFFECTS` pin or a `DAIMON_TOOL_SAFETY__DENIED`
  entry holds under the entry's name as well as the attached one, and no hint overrides
  it; where two pins disagree, write wins. A read pin keyed by an entry's name applies
  only to that entry at its relay URL, no longer to another server attached under that
  name. Agent rules keep the attached name. A listed name attached at the relay URL of an entry that is not
  listed is not read at all. An entry's name gives trust only through that entry's relay
  URL: a server attached anywhere else under an entry's name is no longer read, and
  neither is any server under it in a process with no `DAIMON_MCP__PUBLIC_URL`. A server
  attached directly under a listed name that is no relay entry is still trusted by that
  name
  ([Tool rules](docs/permissions.md#agent-tool-rules)).
