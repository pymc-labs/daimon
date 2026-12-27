- **A self-hosted reply that cannot finish says why.** A harness restart
  mid-reply shows the usual notice that Daimon's AI service failed. A reply
  stopped at its time limit says "This took too long, so Daimon stopped
  waiting." A reply whose working files are gone says "This reply couldn't
  continue: its working files are gone."; before its first model call nothing is
  billed. If the files go while an approval waits, the card closes, the chat,
  the web page and agent chat say so, and the next message starts a fresh reply
  in the same conversation. A harness with no room for another conversation, or
  one that cannot be reached, has one notice each, the same in a new and an old
  thread, on the web page, over MCP and in the CLI, and each says to try again in
  a minute. A server certificate that cannot be verified is named, with a tip to
  ask whoever runs Daimon. A model request the
  provider refuses for a moment is sent again, twice at most. If the provider is
  still limiting requests, the reply says Daimon's AI service is busy. If the
  provider account is out of credit or its key is refused, the reply says so and
  to ask whoever runs Daimon. An answer cut short by the model's output limit
  stays, and says "Daimon reached its length limit before it finished." with a
  tip to ask it to carry on. A press on a stale approval card says it is not
  waiting, and the files stay.
