- **Long self-hosted conversations keep their speed.** Each reply reads the
  conversation's history back only to the end of the previous reply, instead of
  from its first message, so a busy thread does not slow down with every turn or
  stop answering once its history grows very long. Earlier messages are summarized
  once they fill half of what the model can read. If they cannot be, the reply is
  made without them. A message that is too long says so, and the next one works.
