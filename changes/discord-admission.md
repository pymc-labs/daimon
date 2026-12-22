- **Discord access checks share recent results.** Room and personal reads can
  reuse the same server check across Daimon processes. Permission changes
  discard the saved result, and the shared request limit leaves room for other
  Discord operations when many people request access at once.
