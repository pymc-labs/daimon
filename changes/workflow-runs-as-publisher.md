- **A workflow runs as whoever published it, and publishing needs no admin.** Every live run
  uses the publisher's connections, memory and allowance, also when someone else starts it by
  hand; `to: run_as` still answers the person who started it. Anyone who can edit a workflow
  can publish it, and publishing approves what it needs under their name. An editor who changes
  only a schedule's times and `with` values or the inputs' defaults keeps the publisher and
  their approvals; any other change makes the workflow run as the editor. Outside input that
  reaches a write is a warning that publishing approves, and such a write then goes out
  instead of waiting for a person. A run finishes on the version it started with.
  Upgrading: existing workflows run as whoever published their live version, so anyone who
  can run one uses that person's access. Check who may run each workflow; publishing now
  warns when others can. `daimon workflows publish --request` is gone: publish `--as` the
  person whose access the runs should use.
