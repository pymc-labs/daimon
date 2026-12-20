- **Self-hosted agents search files, read images and learn why a tool failed.**
  The harness has `glob` and `grep` tools that search the workspace and skills,
  following the policy of `read` unless a policy names them, and `read` returns
  png, jpeg, gif and webp images up to 5 MiB to models that take images. Its
  image carries `git` and `ripgrep`, and `/v0/healthz` lists the `search_tools`
  capability. A refused file operation tells the model why, such as edit text
  that occurs more than once or a file that is not UTF-8 text. A command past
  its time limit says it timed out and keeps its output so far, and a read of a
  file over 100,000 characters says where it was cut.
