- **Outside servers on agents become connections.** After the upgrade, Daimon moves each
  outside server in an agent's definition to a connection. The people who could ask that
  agent may use it; where nobody can tell who they are, an admin picks. The agent goes on
  using the server under its old name, with its key and people's sign-ins, and a tool does
  no more than it did. Admins get one message that lists what went where; on Teams they look
  in the web app. Tools found in the first 7 days are approved as they are; later ones wait
  for an admin. Daimon asks a person to sign in again where it holds no copy of their
  sign-in. A tool that changes something goes on in routines and workflows where
  `unattended_writes` or an admin's grant let it. The `agents` list of a signed server with
  `connection` only says who the move shares it with. Servers are only added as connections
  now: `attach_mcp_server`, `detach_mcp_server`, `request_mcp_token`, `request_mcp_oauth` and
  `request_watch_credential` are gone, and a card or form from before says that it expired. Run
  `daimon connections move --dry-run` first to see who gets what, and
  `daimon connections move --undo` before going back to an older version
  ([Self-hosting](docs/self-hosting.md#move-agents-servers-to-connections)).
