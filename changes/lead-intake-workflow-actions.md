- **A lead intake workflow can read the mailbox and deliver decided mail as steps.** Two
  workflow Actions, `daimon-actions/lead_intake_scan` and `daimon-actions/lead_intake_apply`,
  run inside Daimon as the workflow's owner with the same checks as the chat path; a
  failed read or delivery fails its step, so the owners are told after two failed runs
  ([Lead intake](docs/lead-intake.md)).
