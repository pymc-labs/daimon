- **Workflow Agent steps set each write tool to allow, ask or refuse.** A tool a
  step does not name is refused. An ask pauses the step until a person answers,
  in a DM, the step's thread or the inbox, and the agent then hears what was sent
  and carries on. The editor shows one row per write tool and who answers; the
  workflow-authoring skill covers the same settings in chat. The agent's own tool
  rules, its channel's included, still apply when a write is sent: a tool they
  refuse is refused, and one they ask about is asked of the step's approvers.
  Actions follow them too, with a bound approval answering an ask. A test run's
  tester answers every ask. A step with personal memory asks only the person it
  runs as, by DM. An approved write is sent at most once: one that failed before
  it went out is reported as not sent, and if a restart cut its sending off, the
  agent hears it may have been sent.
