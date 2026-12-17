# Connections

A connection is an outside server that people in a workspace reach through Daimon. It carries tools, skills and knowledge. Daimon keeps each connection's address, how people sign in to it, and what it lists. This page is for admins.

## Turn Connections on

Connections is off by default and works in Discord. A workspace admin turns it on for the workspace, or an operator for the whole deployment:

```bash
daimon features set connections on --tier workspace
```

While it is off, Daimon offers nobody a connection and registers no connection tools.

## What Daimon keeps

- **Sign-in.** A connection needs no sign-in, a key, a person's own sign-in, a signed identity or a door entry. Only an admin adds a signed or door connection.
- **Changes.** A connection allows reads only until an admin lets it ask first or make changes freely.
- **Sharing.** A share names who reaches a connection: everyone, one person or a Space. It waits for an admin's approval.
- **Review.** Each tool and skill a server lists waits for review. A tool or skill whose description changes waits again.
- **Pause.** A paused connection reaches nobody.

When a person leaves, Daimon deletes the shares made to them and their open requests. The connections they added stay with the workspace.
