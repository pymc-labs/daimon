- **Earlier work stays with the access it was made under.** When your access in
  a room changes, for example from outside guest to member, or the agent's own
  limits there change, the agent starts a fresh conversation there. It no
  longer brings over the earlier conversation or its files. In a shared thread
  where each person brings their own access (a self-hosted agent, or an agent
  that runs as its own copy on OpenAI), it also starts over when the next
  person to write has different access. Every open conversation on an OpenAI,
  Gemini or self-hosted agent starts over once after this release.
