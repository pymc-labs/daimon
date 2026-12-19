- **The skill library works on Daimon's own skills and with no Anthropic key.**
  Saving, restoring, forking and deleting a library skill, importing skills from a
  GitHub repository (the skills page, the CLI, chat and the credential flows), and
  the version history and count all work on skills Daimon keeps for self-hosted
  agents. A delete is refused while a self-hosted agent or a channel still uses the
  skill, as for a Claude agent; `--force` removes the skill from those agents first,
  including the ones `selfhosted init` made, which no person owns.
