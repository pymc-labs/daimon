- **The Discord copy takes turns between its kinds of work.** Changes the chat process
  marks go first, but at most eight in a row while other work waits. The first copy, the
  pass for new messages and the daily re-check then take turns, so a busy server cannot hold
  one of them back for good. Between servers, the one whose last run ended longest ago
  goes next, so one busy server cannot keep another waiting. A first copy still ends only
  once new rooms stop appearing and each room is copied faster than it grows. A change
  Discord refuses twice waits a minute before its next try, doubling to fifteen. Older days
  are read again slowly, with no set time, so a deletion made while no bot ran can still be
  found. `daimon sources status` counts the changes to read now and those waiting, and names
  overdue work with its time in UTC.
