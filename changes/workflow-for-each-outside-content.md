- **A For each over an outside-content action counts as outside content.** A
  step that reads the items' outputs of a For each whose action fetches outside
  content is checked as reading outside content, as it is after the action
  alone. A workflow that writes from such a step shows a warning, and
  publishing approves it.
