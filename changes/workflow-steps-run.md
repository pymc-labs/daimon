- **Workflow steps and expressions fail less, and say why when they do.** Agent
  steps on Gemini and OpenAI agents run with their own skills, a step's `timeout`
  is enforced, a step at a contained channel keeps its step tools, and a provider's
  daily cap waits like a spend limit. Output fields can nest and be optional.
  Expressions treat JSON numbers as one type, and a failing one names the field,
  the function and the value. Errors name their fix, and a called workflow's cost
  counts toward its caller. A Finish or Approval that lists files it cannot attach,
  a card field that fails to render, and a post cut by its direct-message, mention
  or file caps each leave a warning on the run.
