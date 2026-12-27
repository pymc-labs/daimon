- **The door recognizes a routine's read as its owner.** `daimon-door` 0.8.0 reads the
  `owner_read` operation and runs it only on a read tool. Daimon does not send it yet. An older
  server refuses it.
