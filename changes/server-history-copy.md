- **`daimon-data-worker` and `daimon sources` keep each Discord server's copy for Server history.**
  `daimon sources start --guild <id>`, with `--exclude` to leave a room out,
  starts a copy nobody reads until `daimon sources publish`, and then each room
  once its own copy is done. The worker copies new messages every 15 minutes and
  the last 7 days again once a day, takes turns between servers and kinds of
  work, and follows the deletions the Discord bot notes. A day gone from Discord
  is hidden and kept: `daimon sources review` lists them, and `approve-delete`
  refuses for now. `daimon sources status`, also as `--json`, says where each
  copy stands, what waits and what to run. `retire`, `resume`, `purge
  --confirm`, `retry` and `clear-stop` manage a server's copy, and
  `word-handling plain` makes it match only words as written. `scrub --guild
  <id> --user <Discord user id>` takes a person's name out of every copied day
  and keeps their messages under "name removed". When some stored days do not
  record who they name, or a purge stopped part way, the scrub refuses and
  prints the commands that fix it. Purge, word handling and scrub try a step
  again when the database interrupts it, and continue where they stopped when
  run again. `daimon-data-worker --check` prints `ready` or each problem; the
  worker waits for its database version, frees a server within 45 seconds when
  stopped, and logs a failure by its type alone, never copied words. Preview
  lanes run it with the `data-worker` profile; production and the default
  Compose file do not. The bot's token is sent only to Discord, and the Discord
  bot refuses to start on a data store that fails its check.
