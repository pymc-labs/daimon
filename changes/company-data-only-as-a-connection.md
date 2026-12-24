- **Company data only comes as a connection.** An agent no longer gets a company data
  server among its own tools, on any provider: it finds, reads and changes company data
  through the server's connection. A conversation that had the server before the upgrade
  keeps it until its next update, with the levels an admin set, for this one release. For
  the operator: the `agents` list of a company data server's entry in
  `DAIMON_MCP_IDENTITY__SERVERS` stops counting. Daimon accepts it and logs that it is
  ignored; keep it until `daimon connections move` has run, then delete it. The Spaces of
  the person who asks, the agent's own setting and the room decide. Where `connections` is
  off there is no company data, and an agent asked for it says so
  ([Connections](docs/connections.md#turn-connections-off)).
