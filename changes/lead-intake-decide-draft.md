- **A lead intake step's decision is no longer refused for naming its mail.**
  `lead_intake_decide` asks for a draft without `source` or `message_id`, since the step
  names its mail. A draft that still carries either is decided as the step's mail, and is
  not refused for their form ([Lead intake](docs/lead-intake.md)).
