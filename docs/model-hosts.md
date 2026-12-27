# Choose who runs an agent's model

On [self-hosted models](self-hosted-harness.md), a gateway passes
each request to one of several companies that run the model. An agent can be
held to some of these hosts.

<!-- knowledge: web -->
In the web app, open the agent's Model. Under Who may run it, choose Any host,
Only hosts that keep no data, or Choose hosts. The choice shows only for models
whose gateway can hold a request to a host, which OpenRouter can.
<!-- /knowledge -->

In chat, ask Daimon ("only let Cerebras run Researcher's model"), or use the
agent's details in `/agent-setup`. From the CLI:

```bash
daimon agents backend set Researcher selfhosted --model openrouter/openai/gpt-oss-120b --host Cerebras --hosts-keep-no-data
```

- **What it covers.** Every request with the agent's conversations: replies in
  every channel, titles, reply checks, helpers, retries and long jobs. If no
  allowed host can answer, the reply fails; no other host gets the text.
- **What it refuses.** A model none of the hosts runs, a gateway or a harness
  too old to obey, and Claude, OpenAI or Gemini. To use one, let any host run
  the agent first. `--host any` lifts the rule.
- **Whose word it is.** "Keeps no data" is OpenRouter's own statement about its
  hosts. Daimon leaves out those that may keep prompts for safety checks.
- **What OpenRouter keeps.** By its documentation, it stores no prompts or
  replies unless its account turns logging on, except content flagged as child
  abuse. It keeps token counts and timings, and may sort a small anonymous sample
  of prompts by topic.
- **What it leaves out.** A web search sends the model's query to a search
  service with its own terms; turn off `tool.web_search` to stop it.
  Connectors and commands still send what the agent gives them.

A host's price can be above the listed one. The balance check and the bound on
a reported cost use the dearest allowed host.
