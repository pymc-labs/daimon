- **Timers and watch reports wait for the agent server.** One that came due while
  a self-hosted agent's server was away or full was dropped without a word. It now
  runs once the server can take it. After waiting a day, for that server or for a busy
  model provider, it is dropped and recorded as a failure.
