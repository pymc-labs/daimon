- **Server history records a read receipt before it shares anything.** Each call of
  Server history's tools (read, rename and undo) leaves one receipt: who asked, from
  which room, and each item it released with why that person could read it,
  never a title or words. A call whose receipt cannot be written shares and
  changes nothing, and the agent says so.
  Receipts are kept for `DAIMON_RETENTION__SECURITY_AUDIT_DAYS`, and deleting a
  person's data clears them from every receipt, including one a call still
  running writes after it. The upgrade adds the `data.read_receipts` and
  `data.read_receipt_items` tables.
