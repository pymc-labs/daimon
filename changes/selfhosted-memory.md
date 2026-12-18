- **Self-hosted agents remember.** The memory tools, the `memory` command on
  Discord, Slack and Teams, the web app's memory view and the `daimon memory`
  CLI work for self-hosted agents, with the same shared, personal and channel
  memory and the same rules as OpenAI and Gemini agents. Daimon keeps this
  memory in its own database and never calls Anthropic for it, so no
  Anthropic key is needed. A person's personal memory is listed, forgotten
  and erased with the rest of their data. Memory an agent kept before it
  moved to self-hosted stays with its old backend and is not copied.
