- **Workflows can be sealed and read chat windows.** A private workflow with
  `sealed: true` runs only as its owner, and shows run content only to the
  person it ran as. It can keep runs for fewer days with `retention_days`. An
  Action can call `daimon-mcp/read_window` to read a Discord window's public
  threads; chat agents never see that tool. Code step inputs and results hold
  4 MiB each, and a run's step results 64 MiB in all. `daimon workflows show-run
  --outputs` prints step inputs and outputs as JSON.
