- **A workflow step keeps the Daimon tools its `tools:` list names.** Its session offers
  them directly, on Daimon's own server only. Before, the step reached them only through
  `call_tool`, so a lead intake step, which has no `call_tool`, started with no tools and
  could not read or decide its mail.
