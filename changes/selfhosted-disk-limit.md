- **A self-hosted conversation cannot fill the host's disk.** Its files stay
  under `HARNESS_DISK_MB` (10 GiB by default), on every loop, in a session pool
  or not. Over it, the agent's commands can only read and delete until it frees
  space, and a command that keeps writing is stopped within seconds. On a disk
  with under 1 GiB free, a command stops when it writes, or when a background
  process of its conversation does; a command that only reads runs on.
  Files that cannot be counted count as over the limit, and the agent is told
  why. A clone that passes the limit is stopped with a setup error, and files
  sent over it are refused. Shared memory (`/dev/shm`) in a pool conversation's
  container is capped at 64 MiB.
