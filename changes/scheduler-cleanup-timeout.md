- **Scheduled routines skip times that passed during a successful run.** Daimon
  saves the next run time with the result, so a database lock during cleanup
  cannot start a run for one of those elapsed times.
