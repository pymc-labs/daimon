- **Switching a helper's model no longer moves the conversation to it.** Making copies
  of an agent as its helpers and then moving them to another provider handed the
  conversation to whichever helper switched last, so the next message reached that
  helper instead of the agent that made them. A copy on the agent's helper list now
  keeps working alongside it, and the conversation stays with the agent.
