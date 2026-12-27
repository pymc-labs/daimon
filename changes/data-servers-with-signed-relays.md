- **Use data servers alongside other signed tools.** An agent can use a data
  server in the same session as other signed servers that set
  `channel_scoped: false`. Routine reads also check the relay settings when
  they call the data server.
