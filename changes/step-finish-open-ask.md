- **A workflow step waits for the answer to its question.** With
  `other_tools: ask`, a call outside a step's approved tools is held until
  whoever published the workflow answers. The agent could still finish the step
  in the meantime. The question was asked anyway, and saying yes then changed
  nothing. The step now stays open until the answer, makes the call if it was
  allowed, and then finishes.
