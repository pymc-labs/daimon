- **A copy that finds days gone from Discord hides them and keeps them.**
  A day gone from Discord is hidden at once and kept; the copy deletes none of them.
  `daimon sources status` counts them and `daimon sources review` lists them by room;
  `daimon sources approve-delete` refuses, as held days are kept until a later release can
  delete them. To remove a room's history at once, leave the room out with
  `daimon sources start --exclude`. When Discord refuses a read 12 times in a row, the copy
  asks nothing more about that room until `daimon sources retry`. When Discord refuses the
  bot's token every copy stops for good, also after a restart; once a new token is in place,
  `daimon sources clear-stop` clears the stop of the token that was refused.
