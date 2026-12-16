- **A For each can ask each item's people.** An Approval runs for each item, with
  its approvers and message read from the item, and each item waits for its own
  answers until its timeout or the run's deadline. Each item's answer, a reject
  or a timeout included, is its output, and the For each lists them in item
  order. A choice inside a For each lists its answers in `options`. Approval
  items may run up to 200 at once. A reply to one of several asks in one
  thread answers the ask it replies to.
