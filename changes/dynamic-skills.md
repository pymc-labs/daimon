- **Skills can load on demand.** Platform, agent and channel skills, and
  artifacts, notebooks, Microsoft 365 and workflows, take a third value besides
  On and Off: Dynamic. An agent in a chat then starts without those skills
  attached, is told their names and what each is for, and loads one with
  `load_skill` when a task needs it; where its sandbox can reach Daimon it also
  gets a command that saves the skill's other files to disk. Claude agents load
  every kind and Gemini and OpenAI agents load channel skills; built-in skills
  stay attached, and where nothing can load them (routines, workflow steps,
  shared threads, agent chat, self-hosted agents) Dynamic attaches the skills
  as On. With no feature at Dynamic, nothing changes.
