- **Room answers follow the room's current Space.** When a room moves to
  another Space, loses its Space or gains its first one, an answer in progress
  stops and the next message starts a clean session. The old conversation,
  files, hand-off summary and queued hand-off work stay behind, and the agent is told so
  that it can ask. Earlier messages that the room's readers can open may still
  be given to it. Daimon keeps the conversation when it cannot read the room's
  facts. Room reads are checked again before the agent uses them.
