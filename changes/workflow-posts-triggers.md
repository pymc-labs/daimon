- **Workflow posts and triggers say what went wrong.** A post or finish attaches
  only files the run's own steps made. A post that cannot go names why on the run
  page, in the inbox and to the owner. A refused trigger delivery keeps its reason,
  shows it in the Deliveries tab and the CLI, and tells the owner once a day; a
  webhook sent to a paused workflow answers 409. A mention trigger can set its own
  daily spend limit (`spend_cap_usd`). Schedules and the daily spend limit use the
  workflow's timezone: a schedule saved before that moves onto it at its next fire,
  keeps its wall-clock time, never fires a day twice or skips it, and tells the
  owner. A refused mention is answered to its author, and an approval nobody can
  answer fails at once.
