- **Agent tool rules now apply to connector calls on OpenAI and Gemini turns.**
  These turns reach the agent's MCP connectors through Daimon, which ignored
  the agent's stored tool rules there. A connector call now reads them as a
  Claude turn does, including the channel's: a `deny` refuses, an `ask` shows a
  card in chat and refuses unattended, and an `allow` runs. A rule Daimon
  cannot read asks in chat and refuses unattended. In a workflow step, an
  `ask` goes to the step's approvers, as on Claude.
