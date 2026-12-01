- **A relay server's tool hints count under any attached name.** A server attached at
  Daimon's own identity relay is trusted by the entry its URL names: put that
  `DAIMON_MCP_IDENTITY__SERVERS` name on `DAIMON_TOOL_SAFETY__TRUSTED_ANNOTATIONS` and
  its read-only hints count whatever name an agent attached it under, where the entry
  allows the workspace and agent. Before, the attached name had to equal the entry name,
  so a server shown under another name never had its hints read.
  `DAIMON_TOOL_SAFETY__EFFECTS` pins and `DAIMON_TOOL_SAFETY__DENIED` entries are matched
  by the attached name, as before; one keyed by such a server's entry name only stops
  that tool's read-only hint from counting. A listed name attached at the relay URL of an
  entry that is not listed is not read at all. An entry's name gives trust for hints only
  through that entry's relay URL: a server attached anywhere else under an entry's name
  no longer has its hints read, and neither does any server under it in a process with no
  `DAIMON_MCP__PUBLIC_URL`. Where a listed name's hints are not read for one of these
  reasons, a signed entry has no session credential (`daimon run`, a hand-over
  checkpoint), or an entry attached under another listed name gives no hint for a tool,
  the tool without an effects pin is treated as a write if the server's list could be
  read by that name before: at any URL that is not this deployment's relay, or at a relay
  URL the agent has a stored credential for. Otherwise it is classified by name, as
  before. So no tool runs that a hint read under its listed name would have held back.
  A direct server, or an entry attached under its own name, whose list fails or gives no
  hint for a tool is classified by name, as before. A server attached
  directly under a listed name that is no relay entry is still trusted by that name
  ([Tool rules](docs/permissions.md#agent-tool-rules)).
