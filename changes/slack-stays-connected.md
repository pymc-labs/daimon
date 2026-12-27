- **A restart no longer breaks a Slack call that is under way.** When Daimon
  restarted while it was answering in Slack, the clean-up after the start closed
  the connection the Slack bot shares. A call running at that moment failed.
