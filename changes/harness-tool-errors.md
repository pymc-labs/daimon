- **Self-hosted agents learn why a file tool or command failed.** A refused
  file operation tells the model the reason, such as edit text that occurs
  more than once or a file that is not UTF-8 text, instead of a bare tool
  failure, so the agent can correct its next call. A command that runs past
  its time limit says it timed out and keeps its output so far, and a read of
  a file over 100,000 characters says where it was cut.
