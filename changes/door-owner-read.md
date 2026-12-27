- **The door recognizes a job's owner read.** `daimon-door` 0.8.0 reads the `owner_read`
  operation and runs it only on a read tool. It is for a job Daimon has verified can only read
  and report to its owner. Daimon does not send it yet; an older server refuses it.
