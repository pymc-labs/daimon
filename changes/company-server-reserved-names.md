- **Two tool names are reserved on a company data server.** Daimon no longer
  starts when a server in `DAIMON_MCP_IDENTITY__SERVERS` declares a tool called
  `call_tool` or `unlisted_tool`. Rename such a tool on the server and in the
  declaration before you upgrade.
