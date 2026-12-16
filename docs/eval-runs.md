# Eval runs

How to run, score and review the cases of an [eval](evals.md) suite.

## Runs

A run plays each case against each arm, `repeats` times. Each item gets a fresh
session, the fake world and a simulated chat: the case's script plays the people,
pressing buttons, reacting and replying. Where the case lets the simulator answer, it
answers any agent reply that ends in a question mark, so the agent can steer it.

```bash
daimon evals runs estimate draft.json        # low, expected and high cost in USD
daimon evals runs start draft.json --cap 10  # start, spending at most 10 USD
daimon evals runs show RUN_ID
daimon evals runs cancel RUN_ID
daimon evals runs approve RUN_ID --cap 40    # the operator, past the limits below
```

Every run needs a spending cap, and the operator pays for it. A cap above
[`DAIMON_EVALS__ADMIN_APPROVAL_USD`](configuration.md#daimon_evals__admin_approval_usd),
or one that takes a workspace's open runs past
[`DAIMON_EVALS__WORKSPACE_CAP_USD`](configuration.md#daimon_evals__workspace_cap_usd),
waits for the operator. An item starts only while its estimate fits under the cap, so a
run that reaches it stops early as `partial` and keeps the items already done. An item
also stops at its turn and time limits. Arms need a model with a known price. An
agent can start a run only on the person's card in chat.

Eval workers run the queued items. Each item runs a copy of the arm's agent in
its own sandbox. Set the sandbox settings,
[`DAIMON_EVALS__WORLD_URL`](configuration.md#daimon_evals__world_url) and
[`DAIMON_EVALS__ENVIRONMENT_KEY`](configuration.md#daimon_evals__environment_key),
then start one or more:

```bash
daimon evals worker
```

## Live targets

A target is an MCP server the workspace's agents already connect, reached over HTTPS. Only admins
change a suite's targets. Admins add each profile's login with
`PUT /api/evals/suites/{id}/targets/{target}/logins/{profile}`; it is stored encrypted and never
returned. Admins and the suite's owner start runs whose cases call a
target. A run reaches a live target only through its safety policy, set per run with `safety` in
the draft or `--safety` on `runs start`:

- `read_only` (the default) refuses any call to a tool that lacks `readOnlyHint: true`.
- `draft_then_cancel` also allows writes to tools marked `destructiveHint: false`. It refuses a
  call that sets the target's `confirm` argument to anything but empty, `false`, `0` or `no`. A
  target without a `confirm` argument cannot run it, and only admins start such a run.

A refused call returns an error result to the agent and is logged as denied with its reason.
The relay passes only `initialize`, `ping`, `tools/list`, `tools/call` and their notifications.
Cases that use a target run only on probe and CLI arms.

A probe arm has no model and costs nothing. It sends `initialize` and `tools/list`, then the
case's scripted `probe` calls, each made as a named participant. Use it in CI against a test
server.

A CLI arm runs Claude Code or Codex CLI in a sandbox with its own home directory. Its MCP
configuration points at the target through the gateway, so the same wire log and policy apply.
Set [`DAIMON_EVALS__CLI_IMAGE`](configuration.md#daimon_evals__cli_image) and the provider keys in
[`DAIMON_EVALS__CLI_CONFIG`](configuration.md#daimon_evals__cli_config). The gateway adds the
arm's key to its calls to the provider, so the CLI never holds it. A CLI arm costs like a live
arm, including a turn stopped by its time limit or the run's cap.

A suite's context profiles place files in the workspace before an item runs, such as a bare
workspace against one with local scripts the agent could use instead of the target. An arm picks
one by `context_profile`.

Personas map case participants to a target's profiles. A target may name a `reset` tool and the
profile that calls it. Before each item, under a lock per server, Daimon calls it with the item id
and the profiles of `removed` personas, so the server can restore its data and revoke them. A
call a removed persona makes that succeeds is a failure.

## Scoring

Deterministic checks (call and effect matching in `strict`, `unordered`, `subset` or
`superset` mode, output text checks, limits) score each finished item with no model.
Model judges add rubric, pairwise and reference-guided scores. A pairwise judge sees
both orders; a verdict that flips with position counts as a tie. Judges write critique
first and may answer unknown.

```bash
daimon evals runs judge RUN_ID                # estimate only
daimon evals runs judge RUN_ID --approve 5    # run, spending at most 5 USD
daimon evals runs compare RUN_ID --blind
```

Judging is paid. It never runs without an approved spending ceiling and never spends
past it. A ceiling above
[`DAIMON_EVALS__ADMIN_APPROVAL_USD`](configuration.md#daimon_evals__admin_approval_usd)
needs an admin. Agents over MCP can only ask for the estimate. The run keeps the spend
and who approved it. Running again replaces the same scores.

Name the judge models, or set a default panel in
[`DAIMON_EVALS__JUDGE_MODELS`](configuration.md#daimon_evals__judge_models). A judge
must have a known price and share no model or provider with an arm it judges.

`GET /api/evals/runs/{id}/summary` and `daimon evals runs summary` give pass rate, rubric score,
cost, pass@k and pass^k per arm. Each arm also gets item latency and, for live targets, call latency (p50 and p95), failure label counts and
the writes, confirms and refusals of its calls.

Arms are compared on the same cases with a bootstrap interval that
resamples whole source threads and a non-inferiority check. Fewer than 10 threads give
no verdict. The exact McNemar test runs only when no two cases share a thread.
A recorded baseline has one answer per case, so its variance is unknown. Judges are
checked against human scores with Cohen's kappa; below
[`DAIMON_EVALS__KAPPA_WARN`](configuration.md#daimon_evals__kappa_warn) they are flagged.

### Failure labels

Deterministic labels flag how an item went wrong. Each is a failing `label/<name>` score that
fails the item. A suite turns labels off in `defaults.labels.off`, and sets the thresholds below.

- `off_mcp`: a shell or file call that bypasses the target, by `commands_deny` and
  `commands_allow` patterns.
- `wrong_tool`: a target call that matches no expected call.
- `unauthorized_write`: a write or confirm the policy refused, or that no expected call allows.
- `retry_loop`: `retry_errors` errors in a row from one tool, or `retry_pages` paged calls.
- `payload_overflow`: a reply over `payload_share` of `payload_cap_bytes`.
- `auth_leak`: a secret in the reply, transcript, tool arguments or wire log.
- `incomplete_answer`: no final reply, or a timeout or cap error. Probe arms are exempt.
- `removed_access`: a call by a `removed` persona succeeded.

A suite adds its own labels with `custom` rules: call patterns, a text pattern, or both.

### Contract check

The summary compares each target's live `tools/list` with the copy saved in the suite's
`targets`. It reports tools added, removed or changed (schema or annotations), tools the saved
copy marks read-only but the target does not, and tools with no read-only annotation, which a
`read_only` run refuses. It also returns the live listing to paste in as the saved copy.

## Review

A review queue hands people or agents one task at a time: one item, or the same case
from several arms side by side. A task is reserved for its reviewer for 30 minutes.
A queue can ask for several reviewers per item. Editors adjudicate disagreements with
a score that supersedes the earlier ones. Comments attach to an item, a case or a
passage of a transcript.

Columns are named A, B and so on by place. A blind queue hides model names, model
reactions, usage, times and world origins. It orders the columns randomly per reviewer
and task, and serves only repeats every arm has. The server does this on every surface.
Reviewers always see runs, items and comparisons blind, and get comments with each task.
A task can't be skipped: one left alone comes back when its reservation ends.

```bash
daimon evals review queues
daimon evals review next RUN_ID~QUEUE_ID
daimon evals review submit TASK_ID scores.json
```

A blind export hands the items to a reader outside the deployment. Owners and admins export it
with the key kept apart:

```bash
daimon evals runs blind-export RUN_ID --out items.zip --key key.json
```

The export holds each finished item and its case with no arm, model, cost or wire log. Of a
target's calls it keeps only tool calls, not the protocol messages around them. The key
names each label's arm and each opaque id's item, and is recomputed on request, so nothing new is
stored.
<!-- knowledge: web -->
The web app downloads both from a run's page.
<!-- /knowledge -->
