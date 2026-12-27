- **Daimon in your coding tool answers before the tool gives up.** `ask` and
  `await_turn` now return within 50 seconds. A longer job comes back as still
  running, with the handle to wait on. Tools are also labelled, so your app can
  tell a read from a change.
