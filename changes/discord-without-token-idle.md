- **No Discord restart loop without a Discord token.** A deployment that does
  not use Discord no longer sees its `discord` container restart for ever; it
  stays up, idle, and says in its log that Discord is disabled.
