- **Self-hosted agents take custom skills.** A skill, a channel skill or a new
  version can be added to a self-hosted agent from chat, the web editor, the CLI
  or MCP, as on OpenAI and Gemini. Daimon keeps the skill in its own catalog and
  uploads nothing to a provider. A skill is up to 28 MiB and a reply's skills
  together up to 56 MiB, counted after unpacking and checked when the skill is
  added. Skills that still go over are left out of a reply with a notice.
  A team's library skill can be pinned too: Daimon copies it once, at the
  version a Claude agent would get, and anyone on the team can pin that copy.
  A skill synced from a GitHub repo works the same way: Daimon keeps each version in
  its catalog, pins it on the agent, and a push or **Resync** adds the next version.
  A skill gone from the repo is unpinned and its versions deleted, unless another
  agent or a channel still uses it. After a convert, a resync updates the skills
  the convert copied.
