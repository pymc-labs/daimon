- **Outside servers on agents become connections.** After the upgrade, Daimon moves each
  one by itself, once it can tell who could ask the agent: those people keep it, under its
  old name, with its key and their sign-ins. Where nobody can tell for 7 days, an admin
  picks. Tools found in those days are approved as they are. A workflow goes on for the
  person who published it. A run someone else starts by a mention needs that person's own
  yes, so their first run is refused and then they get a question. `attach_mcp_server`,
  `detach_mcp_server`, `request_mcp_token`, `request_mcp_oauth` and
  `request_watch_credential` are gone. To see who gets what first, stop
  Daimon, migrate, run `daimon connections move --dry-run` and start it again. Run it with
  `--undo` before going back to an older version
  ([Self-hosting](docs/self-hosting.md#move-agents-servers-to-connections)).
