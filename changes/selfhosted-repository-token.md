- **A self-hosted agent's commands cannot read its repository tokens.** The
  harness keeps each token and adds it to git's requests for the granted
  repositories only, through a local forwarder, on every loop, in a session
  pool or not, and after an approval or a restart.
