- **A routine an update stops runs again, or its owner is told.** A run that had not yet
  reached its agent gives its slot back and runs once the scheduler is back: under `skip`
  within the freshness window (15 minutes by default), under `run-once` at any age. A change
  made to the routine meanwhile wins. A run that had reached its agent is recorded on the
  routine as a failure. Its owner's private message and its Issues entry are each sent once,
  on a best-effort basis. The message says an update stopped it, when it runs next and, with
  the web app, how to run it now. Its room is not told, and still hears of the next real
  failure. A routine already failing or cut short tells its owner nothing more. A message is
  dropped if the owner cannot get DMs then, or the routine was edited, paused or changed owner
  meanwhile.
