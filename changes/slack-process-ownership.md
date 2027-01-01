- **Slack stops when its heartbeat to the database fails.** A Slack process whose
  heartbeat has failed for 140 seconds, or is rejected by the database, now
  stops; before, it kept running. It also no longer starts without a database.
  Under Docker Compose the container restarts it until the database is back. If
  you start Slack by hand, restart it yourself or use a supervisor.
