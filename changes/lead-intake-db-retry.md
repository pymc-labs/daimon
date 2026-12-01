- **Lead intake steps retry brief database hiccups.** When storing a lead intake workflow
  step's decision hits a deadlock, a serialization conflict, a restart, too many connections
  or a full connection pool, the step is asked to call again instead of ending; a database
  error that would fail the same way every time still ends it
  ([Lead intake](docs/lead-intake.md)).
