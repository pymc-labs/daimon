- **A failed agent chat turn on a non-Claude agent shows a fixed line.** An
  unexpected error no longer puts its raw text (a query, an address) in the
  conversation; it says "Something went wrong. Send your message again." and the
  detail goes to the log. A failure Daimon explains in words, such as an ended
  conversation, still shows its own sentence.
