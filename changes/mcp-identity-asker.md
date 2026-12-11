- **Signed MCP calls mark a live internal asker.** While Daimon answers a
  person's Discord message, it signs `asker: internal` if the current member
  list shows an internal role and the room facts are usable. The claim does not
  depend on **Rooms with outside people** or the server's claim settings. Agent
  chats carry it when `agent_chat_claims` is on and an internal person drives
  the chat. Routines, workflow steps, wakes, reports and helpers omit it.
  Servers that ignore unknown claims see no change.
