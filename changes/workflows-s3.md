- **Workflow expressions treat JSON numbers as one type and say what went wrong.**
  Whole and decimal numbers mix in comparisons and arithmetic (`3 > 2.5`,
  `n + 1.5`), equal values of different types are simply not equal, a decimal,
  list or map result is accepted, and `string()` gives JSON text. A failing
  expression names the field, the function and the value, without a dump.
  Publish now refuses names an expression cannot read (a misspelled `inputs`, a
  For each name used outside its loop) and functions that do not exist or take
  other values.
- **Publish catches more mistakes before a run does.** It refuses optional
  inputs and saved state read without a guard, a `when` that is not true or
  false, a field no earlier step gives, a `bind` the approval cannot resolve,
  `until` that is not a time, a For each with no output or budget, approvals
  with no one who can answer, limits above the deployment's, a bad cron or
  time zone, and an Action on a Daimon built-in, on a tool the agent's rules
  refuse or ask about without an approval, or on a server attached twice. Calls
  are checked against the called workflow's inputs, outputs, concurrency and
  call depth. It warns about steps that never fire, files nothing makes, state
  that grows or races, and runs nobody starts.
- **Output fields can nest and be optional.** A field may hold `properties` and
  `items`; `required` lists which are mandatory. Without it every field is
  required, as before. Whole numbers may arrive as `3.0`.
- **Manual runs count as untrusted input** in the Rule of Two, so every workflow
  that sends untrusted input to an unbound write is refused at publish, not
  only those with a webhook, event or mention trigger. A waiver on a For each's
  inner agent is honoured the same way in the validator and at run time.
- **A mention trigger can set its own daily spend limit** (`spend_cap_usd`).
