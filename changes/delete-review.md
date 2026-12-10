- **A copy that suspects deleted days hides them and waits for an operator to approve removing them.**
  A day gone from Discord is hidden at once. The copy removes such days by itself
  up to a limit: 10% of the server's largest stored size, at least 200 days and at most half.
  Beyond it `daimon sources review` lists them and `daimon sources approve-delete` removes
  them, each after one more read in the same run. A removed day Discord shows again is
  copied again by itself. When Discord refuses a read 12 times in a row, the copy asks
  nothing more about that room until `daimon sources retry`. When Discord refuses the bot's
  token every copy stops for good, also after a restart; once a new token is in place,
  `daimon sources clear-stop` clears the stop of the token that was refused.
