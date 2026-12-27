- **Self-hosted agents answer sooner.** The harness keeps one container started
  for the next new conversation (`HARNESS_POOL_SPARE`, 0 turns it off), so a first
  answer does not wait for one to start. A model that can skip thinking does so
  unless you chose an effort for it. Answers also reach the chat as soon as the
  model writes them. The `turn.selfhosted_timing` log line shows where a reply's
  time goes.
