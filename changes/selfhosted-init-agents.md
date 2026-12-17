- **`daimon selfhosted init` can move agents and seed a keyless tenant.**
  `--agent` (repeatable) moves the named agents to the harness's default
  model, with the same checks and audit entry as an admin's change. A tenant
  with no provider key gets its default agents, so the first message is
  answered, and a run ends by listing what is left to do. `--auth-mode`,
  `--transport`, `--agent-name` and `--project-endpoint` are removed: the host
  reaches a harness with a bearer token over HTTP(S) only.
