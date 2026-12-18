- **Self-hosted agents remember, and each agent has one memory.** The memory
  tools, the `memory` command on Discord, Slack and Teams, the web app's
  memory view and the `daimon memory` CLI work for self-hosted agents, with
  the same shared, personal and channel memory and the same rules as OpenAI
  and Gemini agents. An agent whose record is Daimon's keeps its memory in
  Daimon's database and never calls Anthropic for it; a Claude agent keeps
  its Anthropic memory even when a self-hosted model replies. Converting an
  agent copies its memory to the new side and the receipt says what came
  along. Without an Anthropic key, memory on Anthropic says so plainly. A
  memory holds at most 1,000 files and 10 MB, and a person's personal memory
  is listed, forgotten and erased with the rest of their data.
