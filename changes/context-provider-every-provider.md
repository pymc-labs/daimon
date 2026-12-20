- **A bound context provider and the connected-server briefing work on every provider.**
  Cards from a context provider and the answers of an agent's connected servers
  reach Gemini, OpenAI and self-hosted agents, as they do Claude agents. Only
  servers the reply can call are asked, so on Gemini, OpenAI and self-hosted
  agents only while connectors are on (`mcp_connector_relay`). The provider's
  once-per-session system part goes in the person's message on any model but a
  Claude model on Claude's own platform.
