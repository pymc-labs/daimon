- **A Claude agent on a self-hosted model keeps its follow-ups.** Its
  follow-ups, finished-job wakes, timers and watch reports run on its
  self-hosted model, and its first reply in a new conversation is guarded like
  every later one, so no side call reaches Anthropic. A conversation's own
  model pick counts before its first reply too. A follow-up Anthropic refuses
  ends once and tells the person instead of being retried unseen; a refused
  timer or watch report ends once too.
