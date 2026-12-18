- **`daimon selfhosted init` can move agents and seed a keyless tenant.**
  `--agent` (repeatable) moves the named agents to the harness's default
  model, with the same checks and audit entry as an admin's change. A tenant
  with no provider key gets its default agents on the harness, so the first
  message is answered, and a run ends by listing what is left to do.
  `--default-model`, `--side-call-model` and `--reply-limit-usd` are added;
  `--model`, `--input-usd`, `--output-usd`, `--cache-read-usd`, `--channel`,
  `--account-id`, `--manifest`, `--auth-mode`, `--transport`, `--agent-name`,
  `--project-endpoint` and `--environment-name` are removed: the environment
  takes the deployment default's name, the one turns look up. A rerun keeps
  the saved default and side-call models for each flag left out, and with no
  team yet the command says to add the bot to a workspace first.
