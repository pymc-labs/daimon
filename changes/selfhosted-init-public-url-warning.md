- **`daimon selfhosted init` warns about a public URL a harness cannot use.**
  When `DAIMON_MCP__PUBLIC_URL` is a loopback address, only a harness outside
  Docker on the same host can reach it; plain http to any other host is refused,
  so every self-hosted turn would fail. Setup still works and prints one warning.
