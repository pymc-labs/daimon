- **Every signed MCP server gets the same claims for a call.** `routine_claims`,
  `wake_claims`, `dm_routine_claims` and `agent_chat_claims` are gone: a signed server in
  `DAIMON_MCP_IDENTITY__SERVERS` always receives `routine`, `wake`, the owner's DM
  claims and `chat` where Daimon's checks establish them. On a server that had them off,
  calls it already reads change too: a queued turn in its own thread no longer names its
  requester as `sub`, and an agent chat a signed-in person drives names them as `sub`.
  Before you upgrade Daimon, check how your server treats each changed call for reads,
  writes and tool listings
  ([Upgrade a signed server](docs/unattended.md#upgrade-a-signed-server)). Then upgrade
  every Daimon process and delete the four keys. This release ignores them with a
  `settings.removed_variable_ignored` warning, and 0.5.0 refuses them. Keep each
  rollback image with its own configuration: an older release reads a file without the
  keys as all four off. Bearer servers get the same calls as before.
