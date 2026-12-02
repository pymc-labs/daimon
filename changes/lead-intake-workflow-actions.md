- **A lead intake workflow can read the mailbox and deliver decided mail as steps.** Two
  workflow Actions, `daimon-actions/lead_intake_scan` and `daimon-actions/lead_intake_apply`,
  run inside Daimon as the workflow's owner with the same checks as the chat path; a
  failed read or delivery fails its step, so the run's failure card tells the owners
  ([Lead intake](docs/lead-intake.md)).
