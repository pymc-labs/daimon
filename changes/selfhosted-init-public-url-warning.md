- **`daimon selfhosted init` warns about a public URL a harness cannot reach.**
  When `DAIMON_MCP__PUBLIC_URL` is plain http or a loopback address, only a
  harness outside Docker on the same host can reach it. Setup still works and
  prints one warning.
