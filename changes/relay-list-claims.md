- **A new conversation gets a signed-identity server's tools for the person asking.**
  A Managed Agents session lists a server's tools as soon as it starts, before its
  turn is set up, and kept a list signed for nobody, so the agent could say a shared
  tool did not exist. Daimon now holds such a request until the turn starts, up to
  10 seconds, and past that answers 503 so the session connects again on its next
  message.
