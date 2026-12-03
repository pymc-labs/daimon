- **Publishing a report no longer stops anyone updating the agent's skills.** A published
  report is answered by a copy of its agent named `<agent>-reader` that holds the same
  skills, and adding a new version of one of them was refused as "also attached to another
  agent". The agent's own reader copy now gets the new version too; any other agent that
  holds the skill still blocks it. While `<agent>` exists, `<agent>-reader` can't be taken
  as a new name by creating, copying or renaming an agent, and a reader copy can't be
  converted to another model provider or back.
