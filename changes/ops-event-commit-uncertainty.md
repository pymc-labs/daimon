- **Ops event writes recover from a database interruption.** A write retries
  once after a confirmed rollback. If the database cannot confirm a commit,
  Daimon logs the uncertainty and leaves the original write alone.
