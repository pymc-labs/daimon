- **Turn history recovers from brief database lock contention.** Daimon retries
  saving a turn result once after a lock timeout. A repeated save leaves the
  original result and conversation activity time intact.
