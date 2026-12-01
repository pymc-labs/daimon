- **A signed-identity MCP server can learn who is behind an agent-chat turn.** With
  `"agent_chat_claims": true` on the server, a turn a person drives signed in to the hub
  signs that person and `chat: agent`, with no channel or message. Turns an agent, coding or
  CLI key drives sign nobody, and so does a conversation that carries a channel. A new
  conversation's first tool listing waits up to 10 s for its driver to be recorded. It is off
  by default
  ([An agent chat](docs/unattended.md#an-agent-chat)).
