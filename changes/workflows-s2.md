- **Workflow steps fail less, and say why when they do.** Agent steps on Gemini and
  OpenAI agents run with their own skills, a step's `timeout` is enforced, a step at
  a contained channel keeps its step tools (one that can ask is refused there), and a
  provider's daily cap waits like a spend limit. Errors now name their fix: oversized
  code results and saved state, bad inputs, a broken concurrency key, a called
  workflow's failure, and a workflow whose owner left. A called workflow's cost counts
  toward its caller, and its budget is what the caller has left.
