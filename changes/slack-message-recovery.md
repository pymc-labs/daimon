- **Slack can tell people when a message got no answer.** With
  `DAIMON_FEATURES__SLACK_MESSAGE_LIFECYCLE=on`, Daimon stores each channel
  mention until its progress card is up. When a restart, a crash or an error
  ends one before that, Daimon tries to ask the person to send it again. The
  notice can appear twice. It is off by default and being tried out. Set it only
  once every process that shares the environment runs this release: an older one
  refuses to start with it. See
  [Recover Slack messages after a restart](docs/slack-restarts.md).
