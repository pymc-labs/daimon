- **A workspace move lists the agent IDs other servers must be told.** Each moved
  agent gets a new UUID, and a server Daimon signs identities for still knows it
  by the old one. `daimon deployment move-workspace external-ids` prints each
  server's old and new agent UUIDs as JSON, and `rewrite` and `check` remind the
  operator to re-point those servers before the bots start
  ([Move to another Anthropic workspace](docs/operations.md#move-to-another-anthropic-workspace)).
