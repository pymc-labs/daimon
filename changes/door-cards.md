- **A signed receiver declares the approval card for each of its writes.** The
  reviewed file and the `door` entry take `cards`, with a question, a button and
  a label for each argument. A write without a public card is no longer offered
  to an agent, and `daimon mcp identity-check-tools` reports the cards that
  differ. Nothing posts these cards to a chat yet.
