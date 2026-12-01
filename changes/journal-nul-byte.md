- **A NUL character in a turn's events no longer fails the turn.** A tool's output can
  carry a NUL, which Postgres cannot store in text or JSON, so saving the event raised
  an error and the turn or routine ended with a failure notice. The event is stored with
  the replacement character (U+FFFD) where each NUL was.
