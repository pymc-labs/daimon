- **A workflow Action that fails before its call goes out fails at once.** When the
  server refuses at the start, or is unreachable, the step fails with a plain
  reason and a next step instead of waiting for a decision; when an agent has no
  sign-in of its own for a server that asks for one, the message says an agent step
  can use the sign-in of the person the workflow runs as. An Action that only reads,
  or is marked idempotent, is run again after a transient failure (a timeout, a
  dropped connection, a busy server) or a lost worker, and is never marked "may have
  gone out". Failed private workflow runs say "Private workflow run failed."
  A routine or workflow step refused for a missing setup shows the plain
  explanation, without a leading reason code.
  An Agent step with personal memory can now read it: the step keeps the file tools
  (read, glob, grep) it needs, and no web tools, where built-in tools in routines
  are allowed.
