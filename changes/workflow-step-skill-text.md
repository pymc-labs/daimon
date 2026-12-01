- **A workflow step that can't open files gets the text of its skills.** A step with no
  built-in tools that open files receives the text of each skill it loads with its
  instructions, at the version its workflow pinned, up to 40,000 characters in all.
  Before, it saw only each skill's one-line description. Skills past that limit, or one
  that can't be read, stop the step before it starts, with a message that says how to
  fix it. Lead intake's step that decides each mail receives the lead-intake skill's text,
  with no republish. The draft's `enquirer_evidence` and `company_evidence` fields also
  say what to quote ([Workflows](docs/workflows.md)).
