- **Outside servers on agents become connections.** After the upgrade, Daimon moves each
  outside server in an agent's definition to a connection given to that agent alone. The
  agent keeps its tools, its key and the sign-ins of the people it answers, and nobody else
  can see or use the connection. The agent's owner manages it, or the admins where the agent
  has none. Tools found in the first 7 days are approved as they are; later changes wait for
  an admin. Daimon asks a person to sign in again where it holds no copy of their sign-in,
  and tells the admins which servers need them. Run `daimon connections move --dry-run`
  first to see what will move, and `daimon connections move --undo` before going back to an
  older version ([Self-hosting](docs/self-hosting.md#move-agents-servers-to-connections)).
