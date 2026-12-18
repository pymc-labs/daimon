- **Skills can load on demand.** Platform, agent and channel skills, and
  artifacts, notebooks, Microsoft 365 and workflows, take a third value besides
  On and Off: Dynamic. An agent in a chat then starts without those skills
  attached, is told their names and what each is for, and loads one with
  `load_skill` when a task needs it. A skill with other files also comes with a
  command that saves them to disk, except on Gemini and in an OpenAI sandbox
  that can't reach Daimon; if it fails, the agent works from the skill's text
  and loads its other files one at a time. Claude agents load every kind, and
  Gemini and OpenAI agents their own and channel skills; built-in skills stay
  attached, and where nothing can load them (routines, workflow steps, shared threads,
  agent chat, self-hosted agents, pinned Gemini or OpenAI agents, agents whose
  Daimon tools are picked or ruled out) Dynamic attaches the skills as On. With
  no feature at Dynamic, conversations run as before, apart from the left-out
  notice, the channel skills Off fix in this release, and agent skills Off,
  which holds in new Gemini and OpenAI conversations on the agent's template.
