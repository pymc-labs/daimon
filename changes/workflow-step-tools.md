- **Publishing a workflow approves its tools.** An Agent step runs each listed
  tool that its `writes` allows without asking again, also one set to Ask first.
  No access, a paused connection or lost access still stops it. The new
  `other_tools` setting, Other tools on the web, says what a call to any other
  tool does: refuse it, as before, stop the step, or ask whoever published the
  workflow by direct message and in the web inbox, with the exact call. They can
  allow it once, refuse it, or always allow it, which adds the tool to that step
  and publishes only that. Without an answer in a day the call is refused and
  the step goes on. The run page lists what each tool call sent, how it went and
  who approved it, and the web shows the next dates of a schedule that runs
  every few weeks.
