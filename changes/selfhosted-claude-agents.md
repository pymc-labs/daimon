- **A Claude agent works on a self-hosted model.** With an Anthropic key, a
  channel pinned to a self-hosted model answers with the channel's Claude agent,
  and `daimon agents backend set <agent> selfhosted` keeps the agent's built-in
  tools, connectors, memory and Daimon's tools, as a move to OpenAI does. A
  Daimon tool that asks first still asks, and the Anthropic sandbox is a named
  loss. Its follow-ups, finished-job wakes, timers and watch reports run on the
  self-hosted model, so no side call reaches Anthropic, and a conversation's own
  model pick counts before its first reply. One Anthropic refuses ends once and
  tells the person. An agent whose environment `daimon selfhosted init` made
  replies too.
  Another of Daimon's own agents in a channel pinned to a self-hosted model
  answers there too, with its own instructions, skills, memory and tools. Any
  agent answering there, a Claude agent too, can run the calls a person approved
  and set watches on its conversation.
