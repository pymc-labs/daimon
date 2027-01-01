- **The audit log keeps no made-up tool name from a workflow step that decides a mail.**
  The step's agent could put words from the mail in the name of a tool that does not
  exist, and the audit log kept that name. It now records `unlisted_tool` instead.
  The step's own check refuses such a call as denied, with the reason `closed_step_tool`;
  a rule that refuses it earlier keeps its own reason.
  Entries recorded before this release are not changed.
