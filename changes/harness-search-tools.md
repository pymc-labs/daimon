- **Self-hosted agents can search files and read images.** The harness adds
  `glob` and `grep` tools that search the workspace and skills, and `read`
  returns png, jpeg, gif and webp images (up to 5 MiB) to models that take
  images. Both search tools follow the policy of `read` unless a policy names
  them. The harness image now carries `git` and `ripgrep`, and `/v0/healthz`
  lists the `search_tools` capability.
