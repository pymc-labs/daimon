- **Workflow steps, routines and the CLI run on the team's own agents.** A name that
  one of Daimon's own agents or environments holds, such as a self-hosted one, means that
  one on every path: a workflow step, a routine, `daimon sessions` and `daimon smoke`.
  These used to look for it at Anthropic and fail, or run an older copy kept there.
  On an install with no Anthropic key, a workflow or routine that runs before anyone
  has chatted first sets up the team's default agent, as a chat does, instead of failing.
  A Claude agent still runs in its Anthropic environment when one of Daimon's own
  shares the name, as `daimon selfhosted init` makes one, on every path, agent chat over
  MCP included. The environment commands and tools then act on the Anthropic one, and a
  limited channel's network check counts both. Where the reply would come from
  Claude, an agent chat over MCP included, one of Daimon's own agents is refused with
  how to fix it.
