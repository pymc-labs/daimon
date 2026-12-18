- **A self-hosted agent runs copies of itself as workers of its reply.** An
  agent whose helpers roster is `self` gets up to three workers on its
  self-hosted replies, where OpenAI and Gemini agents use `ask_helper` copies. A
  worker's approval card shows on the reply and is answered there, and its model
  requests bill to the reply and count toward its spend limit and caps. As with
  helpers, only a reply a person asked for runs workers: no routine, watch,
  relay or helper's own turn does. A harness without workers refuses these
  agents' replies.
