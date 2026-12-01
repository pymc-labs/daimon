- **A lead intake workflow step tries again when storing its decision hits a brief database
  hiccup.** A deadlock, a serialization conflict, a restart, too many connections or a
  full connection pool now asks the step to call again instead of ending it; a database
  error that would fail the same way every time still ends it
  ([Lead intake](docs/lead-intake.md)).
