- **A workflow Action that fails before its call goes out fails at once.** When the
  server refuses at the start, or is unreachable, the step fails with a plain
  reason instead of waiting for a decision; when an agent has no sign-in of its
  own for a server, the message says an agent step can use the sign-in of the
  person the workflow runs as. An Action that only reads is run again after a
  transient failure or a lost worker, and is never marked "may have gone out".
  Failed private workflow runs say "Private workflow run failed."
  A routine or workflow step refused for a missing setup shows the plain
  explanation, without a leading reason code.
