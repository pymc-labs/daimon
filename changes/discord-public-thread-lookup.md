- **Data reads can verify archived public Discord threads.** Daimon checks the
  thread directly when it is missing from the server snapshot and uses the
  parent channel's permissions to decide who can read. The read asks you to
  retry if those facts expire or a Discord change invalidates them before the
  access check finishes.
