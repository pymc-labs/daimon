- **Concurrent turns share one connector refresh.** Daimon gives a refresh a
  short window to save its replacement credential if the requesting turn is
  cancelled. If a refresh fails, the connector returns a readable error.
