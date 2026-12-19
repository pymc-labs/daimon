- **Workflow steps run on the team's own agents.** A workflow step whose agent is one
  Daimon keeps itself, such as a self-hosted agent, runs on it with its environment. The
  step used to fail looking for that agent at Anthropic, and on an install with no
  Anthropic key every agent step failed that way.
