- **A lead intake workflow decides each mail in a step of its own.** The step reads only
  the mail its item names and ends only by calling `lead_intake_decide`, never in its own
  words. It starts fresh for each mail and may search the web to research the sender,
  with no other tools, no memory and no skill but `lead-intake`. An admin approves, once,
  that it reads outside mail ([Lead intake](docs/lead-intake.md)).
