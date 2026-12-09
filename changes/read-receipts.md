- **Demo chat records a read receipt before it shares anything.** Each call of
  Demo chat's tool leaves one receipt: who asked, from which room, and each
  item it released with why that person could read it, never a title or words.
  A read whose receipt cannot be written shares nothing, and the agent says so.
  Receipts are kept for `DAIMON_RETENTION__SECURITY_AUDIT_DAYS`, and deleting a
  person's data clears them from every receipt. The upgrade adds the
  `data.read_receipts` and `data.read_receipt_items` tables.
