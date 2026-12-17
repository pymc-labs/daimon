- **Every signed MCP server gets the claims for calls nobody is typing.** A signed
  server in `DAIMON_MCP_IDENTITY__SERVERS` always receives `routine`, `wake`, the
  owner's DM claims and `chat` where they apply, so `routine_claims`, `wake_claims`,
  `dm_routine_claims` and `agent_chat_claims` are gone. A server that ignores claims it
  does not know needs no change, and bearer servers get the same calls as before. Update
  a server that refuses unknown claims first. Check how it reads a routine with no `sub`,
  an owner reading through their DM, a signed-in person with no message, and `wake: turn`
  on a person's own calls. Then upgrade every Daimon process and delete the four keys.
  This release ignores them with a `settings.removed_variable_ignored` warning, and
  0.5.0 refuses them. Keep each rollback image with its own configuration: an older
  release reads a file without the keys as all four off, and setting the keys on this
  release cannot send fewer claims.
