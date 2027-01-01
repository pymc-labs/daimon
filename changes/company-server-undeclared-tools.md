- **The screens show only the tools a company data server declares.** A tool
  that its operator took out of the declaration stayed on the connection's page
  and could still be picked for a rule or a workflow, where it never worked. A
  workflow step that still names such a tool must drop it before the workflow
  can be published again; a published workflow goes on running as before. An
  agent's saved toolset no longer offers a tool kept for contained steps.
  `daimon mcp identity-check-tools` also compares the declaration's `step_tools`.
