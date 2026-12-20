- **The skill library works on the skills Daimon keeps.** A team's library skill
  is copied once at the version a Claude agent would get, and anyone on the team
  can pin the copy. A skill a connected server serves moves the self-hosted
  agents that follow it. Saving, restoring, forking, deleting and importing
  skills from a GitHub repository, the version history and the count all work
  with no Anthropic key. A delete is refused while a self-hosted agent or a
  channel uses the skill; `--force` unpins it first, from the agents `selfhosted
  init` made too. The skills page, the CLI, the MCP tools and an agent's GitHub
  panel list the library and a self-hosted agent's own skills with their
  versions and files; a version records when it was added, and one stored
  earlier shows no time.
