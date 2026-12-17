- **Skills can load on demand.** Platform, agent and channel skills, and the
  artifacts skill, take a third value besides On and Off: Dynamic. A Claude
  agent in a chat then starts without those skills attached; it is told their
  names and what each is for, and loads one with `load_skill` when a task
  needs it (`list_loadable_skills` lists them). Built-in skills stay attached,
  and an Off above still wins. Where nothing can load them (Gemini, OpenAI,
  routines, agent chat), Dynamic attaches the skills as On. With no feature
  at Dynamic, sessions and tool lists are unchanged.
