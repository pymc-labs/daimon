- **Discord can tell people when a message got no answer.** With
  `DAIMON_FEATURES__DISCORD_MESSAGE_LIFECYCLE=on`, Daimon tries to send one
  short notice for a mention that a restart, a crash or a failed reply left
  without an answer, asking the person to send it again. It is off by default
  and being tried out. Set it only once every process that shares the
  environment runs this release: an older one refuses to start with it.
