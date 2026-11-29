- **A new conversation gets a signed-identity server's tools for the person asking.**
  A Managed Agents session lists a server's tools as soon as it starts, before its
  turn is set up, and could keep a list signed for nobody, so the agent said a shared
  tool did not exist. Daimon now holds a session's handshake and tool listing until
  its turn starts, up to 10 seconds, and answers 503 past that instead of a list for
  nobody. Tool calls are relayed at once, as before.
