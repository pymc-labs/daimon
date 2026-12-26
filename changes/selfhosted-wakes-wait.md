- **Timers and watch reports wait for the agent server.** One that came due while
  a self-hosted agent's server was away or full was dropped without a word. It now
  runs once the server can take it. If that server or a busy model provider still
  refuses it a day after its first try, it is dropped and recorded as a failure.
