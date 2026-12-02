- **The relay's log line for each forwarded request names its method and how long it was held.**
  `mcp_identity.request_relayed`, and `mcp_identity.relay_failed` for a server's 5xx, now carry
  `http` (GET, POST or DELETE), `method` (the JSON-RPC method, or a batch's distinct ones; never
  a tool's name or input) and `held_ms` (the wait for the turn or the agent chat's driver to be
  recorded, 0 when none).
