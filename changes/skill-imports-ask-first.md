- **Importing, editing and refreshing skills from chat asks first.** Importing
  skills from GitHub, saving a skill's files and refreshing an agent's repo
  skills used to run with no approval card. The agent now previews what it would
  add and replace, and you approve that exact preview on a card. If the
  repository changes between the preview and your approval, nothing is imported.
  Routines and other runs nobody watches are refused, and so are direct
  connections such as Claude Code, which cannot show a card: the preview says
  where to make the change instead. The web app, the command line and the
  automatic sync of a connected repository are unchanged.
