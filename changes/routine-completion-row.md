- **Finished routines are recorded as finished.** When two routines finished at
  the same moment soon after a restart, the scheduler could record every later
  finished routine as failed. Cleanup of old records could stop for the same
  reason.
