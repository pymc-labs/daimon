- **Slack keeps answering after a restart.** When Daimon restarted while it was
  answering in Slack, the clean-up after the start could close the connection the
  whole Slack bot uses. It then answered nobody until the next restart.
