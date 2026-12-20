- **Self-hosted agents remember, and each agent has one memory.** The memory
  tools, the `memory` command on Discord, Slack and Teams, the web app's
  memory view and the `daimon memory` CLI work for self-hosted agents, with
  the same shared, personal and channel memory and the same rules as OpenAI
  and Gemini agents. A self-hosted agent keeps its memory in Daimon's
  database and never calls Anthropic for it; Claude, OpenAI and Gemini agents
  keep theirs on Anthropic, even when a self-hosted model replies. Converting
  an agent to or from self-hosted copies its memory and the receipt says what
  came along; a re-run after a failed convert finishes it, and a file the agent
  changed meanwhile keeps both versions. A memory takes no new file past 1,000
  files and grows no larger than 10 MB; one a convert brought over that size
  still takes edits and deletions. A person's personal memory is listed,
  forgotten and erased with the rest of their data.
