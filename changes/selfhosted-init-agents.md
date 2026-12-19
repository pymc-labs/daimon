- **`daimon selfhosted init` can move agents and seed a keyless team.**
  `--agent` (repeatable) moves the named agents to the harness's default model,
  with the same checks and audit entry as an admin's change. A team with no
  provider key gets its default agents on the harness, so the first message is
  answered, and a run ends by listing what is left to do. `--default-model`,
  `--side-call-model` and `--reply-limit-usd` set the models and the reply
  limit, and a rerun keeps each saved value whose flag is left out. Prices come
  from the harness's model list, so there are no price flags. The environment
  takes the deployment default's name, the one turns look up. With no team yet,
  the command says to add the bot to a workspace first.
