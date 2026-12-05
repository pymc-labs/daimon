- **An agent asks to add a helper the person named instead of going on without it.**
  When a request names helpers the agent's roster lacks, `list_helpers` tells the agent
  to add them with `set_agent_helpers` (the person confirms) before it starts, or to say
  in its first reply that it can't and ask whether to go on with fewer. The helper tools
  also tell the agent that a helper other than `self` runs one ask at a time, so build
  and review go to different helpers, and to wait for every helper before its final
  answer ([Helper agents](docs/helpers.md#helper-agents)).
