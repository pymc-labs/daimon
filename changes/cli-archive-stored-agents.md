- **`daimon agents archive` works on every agent.** It failed on agents that
  Daimon stores itself: self-hosted, OpenAI and Gemini ones. Archiving a
  channel's own copy of such an agent failed the same way, and so did `daimon
  environments update`, `archive` and `delete` on environments Daimon stores.
  `update` still refuses a `config` block there.
