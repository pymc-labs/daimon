- **A fanned-out ask shows who it waits on.** A run whose For each items only wait
  on people reads waiting, not running, with how many people are still to answer.
  The run page, its chat card and `get_workflow_run` count answers and timeouts,
  name who answered what and when and who is still asked, and give the next
  timeout. A step's panel shows what its ask said. An item's ask is titled by its
  one-line message, so the inbox reads
  "Sign off on v1.2?" rather than the step key.
