- **A lead intake workflow step tries again after a brief database hiccup.** A deadlock,
  a serialization conflict, a restart or too many connections now asks the step to try
  again instead of ending it; a database error that would fail the same way every time
  still ends it ([Lead intake](docs/lead-intake.md)).
