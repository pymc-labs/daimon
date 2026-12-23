- **Concurrent turns share one connector refresh.** A refresh can finish
  saving its replacement credential after the requesting turn is cancelled.
  If a refresh fails, the connector returns a readable error.
