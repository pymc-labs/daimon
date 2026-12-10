- **Server history: search finds other forms of a word, and keeps to a period.** A search
  for "deploy" also finds "deployed", and the agent can search from a first day to a
  last day. `daimon sources word-handling plain --guild <server id>` makes a server
  match only words as written. A long request is searched by its first part, and the
  answer says so. Every search reads the copy through one protected view, so no
  step of it runs on a day the person may not read, and it is by words alone, even
  where an upgrade stopped before its last step. The upgrade rewrites the stored
  chunks once.
