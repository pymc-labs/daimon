- **Self-hosted approvals wait through a harness restart.** A reply that asked
  for approval continues after a restart with its MCP tools, which use the
  reply's own short-lived credential, and still hides its keys file and
  repository tokens from tool output.
- **Approving a self-hosted call works after other conversations took its place.**
  With several conversations at once, a reply waiting on an approval could answer
  "its working files are gone" once approved. It now carries on, and waits for a
  free place when every other one is in use.
