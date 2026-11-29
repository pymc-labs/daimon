- **Workflows catch more mistakes before they run.** Template agent steps on
  Gemini and OpenAI finish again, Code steps keep their output files, and Discord
  ask cards update in place. Publishing now refuses placeholder channel ids,
  called workflows that are not here, Actions whose agent lacks the tool's
  connector and steps their channel's provider cannot run, and warns on budgets
  below a step's usual cost. Owners see why a run failed unless a private step
  failed. The CLI gains `workflows pause` and `resume`, `--tenant` on either side
  of the subcommand, and `-` for stdin.
