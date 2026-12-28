- **Self-hosted models work without a setup step.** Set
  `DAIMON_SELFHOSTED__HARNESS_URL` and the harness token, and every workspace
  can use the harness's models; `daimon selfhosted init` is only for a team that
  needs its own harness or limits, and existing setups keep their values. In
  Docker Compose the harness starts once `.env` holds a gateway key and the
  `COMPOSE_PROFILES` line from `.env.example`. A half-set or unreachable harness
  shows in the logs and in `runtime.health`.
