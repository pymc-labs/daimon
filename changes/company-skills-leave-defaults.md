- **New installs no longer get PyMC Labs' house style or timesheet skills.**
  `pymc-artifact-style`, `toggl-edits` and the optional `time-editor` agent left
  the defaults, and `marimo_notebooks`, `eda-storytelling` and
  `exploratory-data-analysis` no longer refer to that style. Nothing is deleted
  at upgrade: Claude, OpenAI and Gemini agents that hold either skill keep it,
  and a self-hosted agent that names one replies without it and the thread is
  told. OpenAI and Gemini conversations start fresh, with their history carried
  over, for the default agent and any agent that holds one of the three reworded
  skills, perhaps more than once while old and new processes run together. So do
  Claude conversations of the default agent where skills are set to Dynamic. A
  provider runtime file that pins the version of the default agent or of one of
  the three skills needs the new version after the upgrade. To keep
  `time-editor`, keep both its agent file and the `toggl-edits` skill folder in
  your defaults tree. An agent file of your own that names `pymc-artifact-style`
  needs that folder too.
