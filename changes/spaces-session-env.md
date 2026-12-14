- **With Spaces On, a conversation's saved keys file holds the keys its place reaches.**
  The file an agent's scripts read saved keys from holds the keys saved in the
  Spaces its room or private chat reaches. These are the same keys Daimon's own
  calls read there. A key added to or removed from a reached Space reaches the
  file before the next message, and the conversation goes on. Where a model
  backend can't change a running sandbox's file, Daimon carries the conversation
  into a fresh sandbox. A conversation started before Spaces was turned On gets
  its place's file at its next message in the same way. A sandbox that holds a
  key out of reach is never run again, even to pack up its work: its fresh
  start carries the conversation. When a saved key of the agent's own Space is
  out of reach, the agent is told, in the same notice as its missing tools. If
  Daimon can't read the Spaces setting, an open conversation keeps its file. A
  new one starts without saved keys, and the agent is told so.
