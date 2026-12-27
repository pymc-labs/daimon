- **Company data is a connection.** Agents and coding tools read and change a company
  data server's data through its connection, once an admin has reviewed its tools and
  while `connections` is on; `find_company_data` and `read_company_data` are gone. The
  Spaces of the person who asks, the agent's setting and the room decide, so the `agents`
  list of the server's entry in `DAIMON_MCP_IDENTITY__SERVERS` stops counting: delete it
  after `daimon connections move` has run. A conversation that had the server before the
  upgrade keeps it until its next update, for this one release. What agents could use before
  the upgrade needs no review.
