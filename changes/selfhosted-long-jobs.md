- **Self-hosted agents run long jobs.** An approved `start_long_job` runs its
  command as one turn on the agent's harness, under the job's deadline and
  dollar limit, billed to its owner like a reply. Status, cancel and the
  completion wake work as for Claude agents. A harness that lacks
  `command_limit` or `cost_limit` fails the job with that reason; the `pi`
  loop has both. A running job is still stopped and billed after its model
  leaves the team's list.
