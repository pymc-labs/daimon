- **Self-hosted agents take custom skills from Daimon's own catalog.** A skill,
  a channel skill or a new version is added from chat, the web editor, the CLI
  or MCP, with no Anthropic key and nothing uploaded to a provider. A skill is
  up to 28 MiB and a reply's skills together up to 56 MiB, counted after
  unpacking; one over is refused when added or left out of a reply with a
  notice. A reply's instructions list each skill's name and description, and the
  agent reads a skill in full only when it uses it. A skill synced from a GitHub
  repo gets each pushed or resynced version, and one gone from the repo is
  unpinned and deleted unless another agent or a channel uses it. After a
  convert, a resync updates the skills the convert copied.
