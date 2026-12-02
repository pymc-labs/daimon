- **Lead intake can run as a workflow.** `defaults/workflows/lead_intake.yaml` reads the
  mailbox hourly, decides each mail in a step of its own, looks up each new lead's company
  and delivers what was decided; a mail that could not be decided waits for the next run
  and never holds back the rest ([Lead intake](docs/lead-intake.md)).
