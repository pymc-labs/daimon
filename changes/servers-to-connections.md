- **Outside servers on agents become connections.** After the upgrade, Daimon moves each
  outside server in an agent's definition to a connection. The people who could ask that
  agent may use it; where nobody can tell who they are, an admin picks. The agent goes on
  using the server under its old name, with its key and people's sign-ins, and a tool does
  no more than it did. Admins get one message that lists what went where; on Teams they look
  in the web app. Tools found in the first 7 days are approved as they are; later ones wait
  for an admin. Daimon asks a person to sign in again where it holds no copy of their
  sign-in. With `unattended_writes` set to `*`, a tool that changes something asks first
  after the move: give it full access where a routine needs it. The `agents` list of a
  signed server with `connection` only says who the move shares it with. Run
  `daimon connections move --dry-run` first to see who gets what, and
  `daimon connections move --undo` before going back to an older version
  ([Self-hosting](docs/self-hosting.md#move-agents-servers-to-connections)).
