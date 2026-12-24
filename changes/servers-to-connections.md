- **Outside servers on agents become connections.** After the upgrade, Daimon moves each
  one by itself: the people who could ask the agent keep it, under its old name, with its
  key and their sign-ins, and an admin picks where nobody can tell who they are. Tools
  found in the first 7 days are approved as they are. `attach_mcp_server`,
  `detach_mcp_server`, `request_mcp_token`, `request_mcp_oauth` and
  `request_watch_credential` are gone. Run `daimon connections move --dry-run` first to
  see who gets what, and `--undo` before going back to an older version
  ([Self-hosting](docs/self-hosting.md#move-agents-servers-to-connections)).
