- **A workflow step on Claude is shown the Daimon tools its `tools:` list names.** Before,
  on an agent with all of Daimon's tools on, such a step was shown only Daimon's tool search,
  which a lead intake step may not use, so it could not read or decide its mail. On an agent
  that turns Daimon's tools on one by one, the step was also shown tools it could not use.
  A step that is not a lead intake step keeps its step tools and the tool search. If an agent
  with all tools on turns one off and a step lists it, the step is still shown it, and the
  call is refused. Steps on OpenAI, Gemini or a self-hosted model are shown what they were.
