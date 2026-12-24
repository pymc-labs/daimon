- **Self-hosted replacements keep the working files.** When a self-hosted
  agent's environment changes or it is archived, the new session starts with the
  old session's working files at the same paths, up to 20 MiB compressed, read
  from the harness with no model call. Secret files never travel; links and
  special files are named as left behind. Above the limit the agent gets its
  output files and is told the rest were too large to carry.
