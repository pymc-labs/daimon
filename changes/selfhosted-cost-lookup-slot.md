- **Waiting for a late cost no longer keeps a self-hosted agent busy.** For up
  to a minute after a stopped reply, its container held a place while it asked
  what the request cost, and another conversation could be told the agent was
  busy. It now makes room, and the cost is asked for again later.
