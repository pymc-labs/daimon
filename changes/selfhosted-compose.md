- **Run the self-hosted harness from Compose.** Add `OPENROUTER_API_KEY` and a
  generated `DAIMON_SELFHOSTED__HARNESS_TOKEN_PRIMARY` to `.env`, start the
  `harness` profile and run `daimon selfhosted init` once. The profile runs a
  pool manager that starts one container per conversation through the Docker
  socket; conversations have no network except a proxy for public addresses on
  ports 80 and 443, and provider keys stay in the manager. The manager
  refuses a Docker socket owned by group 0. The harness image is also
  published as `ghcr.io/pymc-labs/daimon-harness`. Upgrade: an install that
  ran the earlier single-container harness runs `daimon selfhosted init` again.
