- **Clearer failures when creating or forking an agent from the CLI.**
  Daimon rolls back unfinished setup and tries to remove an unfinished provider
  agent. If removal fails, the CLI names the agent that needs to be archived.
