- **Self-hosted agents reach GitHub.** A self-hosted agent's `github` connector
  reaches the repositories the agent is granted, with App tokens for that reply,
  as on OpenAI and Gemini. Daimon calls GitHub for the harness, which never holds
  the connector's token, and the access ends with the reply.
