- **A copy that suspects deleted days hides them and waits for an operator to approve removing them.**
  A day gone from Discord is hidden at once. The copy removes such days by itself
  up to a limit: 10% of the server's largest stored size, at least 200 days and at most half.
  Beyond it `daimon sources review` lists them and `daimon sources approve-delete` removes
  them, each after one more read. A day Discord refuses 12 times in a row waits for
  `daimon sources retry`. When Discord refuses the bot's token every copy stops, also after a
  restart, until `daimon sources clear-stop` with the fingerprint `status` prints.
