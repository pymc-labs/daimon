- **With Spaces On, a conversation holds only the tool keys its place reaches.**
  The keys an agent's tools use directly are the ones its room or private chat
  reaches, the same ones Daimon sends on its own calls. A key added to or
  removed from a Space applies from the next message, and from a workflow's
  next step. When a conversation's place reaches other keys than before (Spaces
  turned On in a workspace that names them, or a room closed to it), its next
  message starts it fresh once. Its working files come along, at the cost of
  one extra billed step, unless a key it held is no longer in reach there; then
  only the conversation comes, at no extra cost. Private chats and the web app
  do this even where no Space is named, because a person's own sign-ins count
  there. A running workflow, an agent chat or a `daimon run` in that case stops
  before anything is sent and asks to be started again. If Daimon can't read
  the Spaces setting, an open conversation keeps going without shared keys on
  Daimon's own calls. When a tool's key is kept in a Space the place can't
  reach, the agent is told and can say where to ask.
