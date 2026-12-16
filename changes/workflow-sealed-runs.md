- **Workflows can be sealed and read chat windows.** A private workflow with
  `sealed: true` shows run content only to its owner and can keep runs for fewer
  days with `retention_days`. An Action can call `daimon-mcp/read_window` as the
  run's person to read a whole Discord window. Code step inputs and results now
  hold 4 MiB each, set by `DAIMON_WORKFLOWS__CODE_IO_MAX_BYTES`.
