- **`daimon run` works with agents on any provider.** `daimon sessions create`
  gives an agent on a self-hosted harness or Gemini a `chat_...` conversation
  that `daimon run --session` runs, with the same output and exit codes as on
  Claude and no charge to the team. An agent switched to another provider
  answers on that provider from these commands, never on Claude. OpenAI agents
  stay refused, as their sandbox can't run unwatched.
