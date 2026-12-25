- **Run the self-hosted harness from Compose.** Add `OPENROUTER_API_KEY` and a
  generated `DAIMON_SELFHOSTED__HARNESS_TOKEN_PRIMARY` to `.env`, start the
  `harness` profile and run `daimon selfhosted init` once. The profile runs a
  pool manager that starts one container per conversation through the Docker
  socket and refuses a socket owned by group 0. A container has no network
  except a proxy for public addresses on ports 80 and 443, and provider keys
  stay in the manager. It may call only the models its turns named, with at most
  16 model requests and 64 proxy connections open. One still busy 15 minutes
  past its turns' deadlines counts as idle, and the manager replaces containers
  of an older image after a restart. The image is published as
  `ghcr.io/pymc-labs/daimon-harness`.
