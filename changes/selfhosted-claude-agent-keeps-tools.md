- **A Claude agent moved to a self-hosted model keeps its tools.** With an
  Anthropic key, `daimon agents backend set <agent> selfhosted` now carries the
  agent's built-in tools, connectors, memory and Daimon's tools, as a move to
  OpenAI does; a Daimon tool that asks first still asks. Its Anthropic sandbox
  is a named loss, since the reply runs in the harness.
