- **Try Server history and add-ons on your own machine.**
  `docker compose -f compose.demo.yml up --build` starts Postgres, an image with
  the made-up notes add-on, and an MCP server answering from a made-up
  workspace, on 127.0.0.1 only, with no chat platform, model key or outside
  call. `docker compose -f compose.demo.yml --profile script run --rm converse`
  then reads, searches, renames a day and undoes it as two people, applies the
  workspace file, binds the add-on and reads back the receipts. With `--profile
  data-worker` a made-up Discord server and the copy worker start too, and `uv
  run python -m daimon.testing.demo prove` checks what each person may read
  while messages are deleted, a room is removed, a role is taken away and the
  worker is stopped mid-copy.
