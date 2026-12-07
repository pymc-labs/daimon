- **An operator can name the OpenAI project the deployment key belongs to.** Set
  `DAIMON_CHANNEL_OPENAI_PROJECT` and side calls and the GPT turns of workspaces
  without a runtime file row name that project, so a key from another project is
  refused; each such workspace gets a new environment there on its next GPT turn.
  An open GPT thread continues in a fresh session in the new project, with the
  thread's messages carried over but not the old session's files. Unset, nothing
  changes.
