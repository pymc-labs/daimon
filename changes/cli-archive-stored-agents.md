- **`daimon agents archive` works on every agent.** It failed on agents that
  Daimon stores itself: self-hosted, OpenAI and Gemini ones. `daimon
  environments update`, `archive` and `delete` failed the same way on
  environments Daimon stores.
