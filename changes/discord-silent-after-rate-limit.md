- **A rate limit no longer leaves Daimon silent in Discord.** When Discord asked
  the whole bot to pause and Daimon gave up on that request during the pause,
  everything it wanted to send next could be stuck until it was restarted. It is
  now free to go out once the pause is over.
