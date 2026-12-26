- **A server's agent list survives an agent rename.** An entry in the `agents` of
  a `DAIMON_MCP_IDENTITY__SERVERS` server may be an agent id as well as a name,
  and an id keeps working after `daimon agents rename`. The rename now refuses,
  and prints the id to list, while a server lists the agent by its old name, or
  lists the new name for another agent. Before, the agent was refused at the
  server after the rename, and the freed name let in whichever agent took it.
