- **Daimon retries turn outcome writes and bounds session retirement.** It
  retries saving a turn result once after a lock timeout. If retirement fails
  after a turn times out, Daimon still reports the timeout and may reuse the
  session, where a running provider session can ignore the next message.
