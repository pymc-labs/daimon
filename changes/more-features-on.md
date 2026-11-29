- **Six more features are on by default.** Status reactions, the working card
  timer, completion pings, `/new` in threads Daimon started, waiting for
  destinations the bot cannot reach, and direct messages are now on wherever no
  deployment, workspace or agent sets them. Direct messages already were on for
  Teams. An admin can still turn each off, and places that already turned them
  off keep them off. The deprecated `DAIMON_COMPLETION_PINGS` map still wins for
  a workspace it lists. A direct message now waits three seconds for more before it starts a turn,
  so a burst of messages gets one reply; set the direct message wait to 0 to
  answer each at once.
