- **Workflow webhooks, code steps and scoped writes are on by default.**
  Workflows can now start from a webhook, run code steps and make writes inside
  a stated scope without an admin turning those on first. An admin can still
  turn any of them off for a deployment or workspace, and places that already
  turned them off keep them off. The riskier settings, such as an unsigned
  webhook or code with network access, still need an admin's approval for each
  workflow.
