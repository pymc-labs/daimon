- **Publish catches more mistakes before a run does, and shows them everywhere.**
  Validate, the draft view, Ask Daimon, publish and its requests run one list of
  checks. They refuse optional inputs, saved state and optional output fields
  (those a `required` or `output_required` list leaves out) read without a guard, a `when` that is not
  true or false, a field no earlier step gives, a `bind` the approval cannot
  resolve, `until` that is not a time, a For each with no output or budget,
  approvals with no one who can answer, limits above the deployment's, a bad cron or
  time zone, names an expression cannot read, functions that do not exist, and an
  Action on a Daimon built-in or a tool the agent's rules refuse. They also
  refuse features off at the home channel, a provider or step model the step
  can't use, called workflows that can't run, unknown cloud computers, webhooks
  with no secret, places Daimon can't post to, and forms, choices and buttons
  the platform can't show. A channel Daimon has not seen yet is a warning. Manual runs
  count as untrusted input in the Rule of Two. Business-day waits and deadlines
  are checked as runs read them. It warns about steps that never fire, files
  nothing makes, state that grows or races, and runs nobody starts. Every
  starter workflow publishes with no warning. A Publish press on a Discord or Teams
  card, and a Teams Move to a workflow press, shows the result on the card, or beside it
  when publishing is refused, however long the checks take.
