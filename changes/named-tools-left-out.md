- **An agent keeps its Daimon tools when it names one that isn't there.** On
  OpenAI, Gemini and self-hosted models, one allowed tool name the server did
  not list (a tool that is gone, or one only admins or another platform see)
  took all of Daimon's tools from the agent. Such a name is now left out, as on
  Claude, and the log names it. A routine's run there no longer gets
  `read_window` when its agent turned it off. It now gets
  `report_routine_problem` when its agent turns it on by name.
