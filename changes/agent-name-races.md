- **Creating agents at the same time no longer stalls a small database pool.**
  If an agent is archived while you save its channel rule, Daimon refuses the
  change. A new agent with the same name keeps its own rules.
