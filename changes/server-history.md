- **Server history: the agent reads a Discord server's saved days, only those the person asking may read.**
  It is Off until a server admin turns it on, and offered once
  `DAIMON_DATA_STORE__URL` names the data store's login; the MCP server refuses
  a login that reaches another database. In a Discord room the agent is shown
  what everyone in the room may read, in a person's own DM what they may read,
  and nothing anywhere else; a public thread reads as its room and a private one
  reads nothing. A record held by a group of the workspace file, or by a
  person's account at an outside tool, counts in a room only when everyone there
  holds it. The agent reaches for it when asked about past messages, a date or a
  period, and a conversation already open gets it with its next message. It can
  search for words, other forms of a word included, within a period, and rename
  a saved day, which only the person who asked can undo, once, within 30 days.
  Each answer follows room permissions, channel rules, deleted messages and
  Server history turned off, checked once more just before the agent gets it; a
  read runs at most 15 seconds and a change 25. When it can't answer, the agent
  says why and who can fix it, and when part of what a person may read is still
  being copied or not readable, it says so. Each call leaves a read receipt
  before it shares anything, kept for `DAIMON_RETENTION__SECURITY_AUDIT_DAYS`,
  and a call whose receipt cannot be written shares nothing. An error it does
  not expect tells the agent "Server history could not answer this time. Try
  again in a minute." and nothing of the error. The upgrade adds the data
  store's tables and views, a column recording who started each turn, and the
  table of changes and their undo.
