- **Self-hosted threads no longer get stuck after a late cost.** When a provider
  left a reply's cost out, Daimon billed an estimate and replaced it once the
  real cost was known. That could make the agent refuse every later message in
  the thread. Threads already stuck this way work again.
