- **Server history: watch a Discord server's copy work end to end on your own machine.**
  `docker compose -f compose.demo.yml --profile data-worker up --build -d --wait` also
  starts a made-up Discord server and the copy worker that reads it, on 127.0.0.1
  only. `uv run python -m daimon.testing.demo prove` then starts the copy,
  publishes it and checks what each person may read in each room, while messages
  are deleted, a room is removed, a role is taken away and the worker is stopped
  mid-copy. No real Discord server is contacted.
