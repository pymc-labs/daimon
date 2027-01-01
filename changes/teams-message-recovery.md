- **Daimon in Teams can now try to follow up on messages that got no answer.**
  When a reply in a channel or group chat fails, or Daimon restarts, it tries to
  run waiting messages again or to ask their senders to send them again, where it
  has a usable address and may still post. Such a notice can come twice. It is
  off by default;
  `DAIMON_FEATURES__TEAMS_MESSAGE_LIFECYCLE=on` turns it on at the next restart.
  [Teams restarts](docs/teams-restarts.md#message-recovery) says what it does not
  cover and how to go back to an older release.
