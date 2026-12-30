- **Copies and subagents that Claude runs for an agent are shown and billed.** An
  agent on Claude that hands work to copies of itself or to other agents shows
  each of them on the progress card. Their model calls are billed like its own;
  they were left out before. Nothing they used before the update is charged.
  `get_turn_cost` counts them too, and web searches.
