- **Clearer errors when an agent copy fails.** If setup fails before the
  channel save, Daimon tries to remove the unfinished copy. If removal fails,
  the error names the copy and asks an admin to archive it. Daimon keeps a copy
  the channel already uses when a save returns an error.
