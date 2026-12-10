- **Server history reads each copied Discord room as soon as that room is copied.** After
  `daimon sources publish`, people read every room whose own copy has ended, even while
  another room is still being copied or cannot be read; publishing no longer waits for the
  whole server. When part of what a person may read is missing, the agent says so: still
  being copied, not readable by Daimon, hidden for now, or not in the copy. Publishing a
  closed copy is refused with the command that starts a new one.
