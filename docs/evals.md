# Evals

Evals check how well an agent handles real work. A suite holds cases: a
conversation, the world the agent can reach, and what a good answer does.
Suites and their results travel between deployments as bundles.

## Suites and cases

A suite has an id, a name and the cases it pins. Each change to a suite saves
a new version, so results always name the version they ran.

A case is one JSON document in the bundle format. Saving a case again adds a
revision; saving the suite pins it in a new version. Its hash covers every field, so
any edit shows. Files a case uses come into the suite with a bundle import.

Check a case before you save it:

```bash
daimon evals cases validate case.json
```

## Who can do what

| Person | Can |
| --- | --- |
| Workspace owner or admin | Everything, on every suite |
| Suite owner | Everything on their suite, including sharing it |
| Editor | Change cases and export scrubbed bundles |
| Reviewer | See the suite and review results |
| Viewer | See the suite |
| Visitor | Nothing |

Members create suites and own what they create. Owners share a suite with people
or groups. Group membership is checked live. When the platform cannot say, access is denied.

Shares reach only scrubbed suites, cases and runs. Content that is not scrubbed is
for owners and admins, even on a shared suite.

## Bundles

A bundle is a zip with a `bundle.json` manifest, suites, runs and blobs. The
manifest lists every file with its sha256, so accidental damage shows. Only a
signature from a trusted key proves who wrote a bundle.

Validate a bundle folder, zip or encrypted file. This works offline, with no
database:

```bash
daimon evals bundle validate path/to/bundle.zip
```

It prints a JSON report and exits with 1 on any problem. Set
`DAIMON_EVAL_PASSPHRASE` or pass `--passphrase` for an encrypted bundle.

Export and import from the command line:

```bash
daimon evals bundle export --suite support-basics --out support.zip
daimon evals bundle import support.zip
```

Import also takes a bundle folder. Export replaces people with neutral labels.
Only an admin can keep identities. Only an owner or an admin can export content
that is not scrubbed. Import refuses a bundle that is not scrubbed unless an owner
or an admin accepts it with `--accept-unscrubbed`.

Imported runs are records: unfinished ones arrive cancelled and never run here.
File contents live in the [artifact store](configuration.md#daimon_artifacts__backend)
when one is set up, otherwise in the database.

### Signatures and encryption

Set [`DAIMON_EVALS__SIGNING_KEY`](configuration.md#daimon_evals__signing_key) to sign
exported bundles. With
[`DAIMON_EVALS__TRUSTED_KEYS`](configuration.md#daimon_evals__trusted_keys) set,
import takes only bundles signed by those keys or this deployment's key. A bad
signature from a trusted key is always refused.

A passphrase encrypts the bundle with AES-256-GCM and a scrypt key. Share the
passphrase another way than the file. Export and import encrypted bundles from the
command line.
<!-- knowledge: web -->
The web app can do both too.
<!-- /knowledge -->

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

Judging is paid from the workspace's credits, under the person who starts it, and
it counts against their allowance. It never runs without a spending ceiling and never
spends past it. Amounts are what the workspace is billed, markup included. Judging
does not start once the credits or the allowance are used up. The run keeps the spend
and the ceiling. Running again replaces the same scores.

Name the judge models, or set a default panel in
[`DAIMON_EVALS__JUDGE_MODELS`](configuration.md#daimon_evals__judge_models). A judge
must have a known price and share no model or provider with an arm it judges.

`GET /api/evals/runs/{id}/summary` gives pass rate, rubric score, cost, pass@k and
pass^k per arm. Arms are compared on the same cases with a bootstrap interval that
resamples whole source threads and a non-inferiority check. Fewer than 10 threads give
no verdict. The exact McNemar test runs only when no two cases share a thread.
A recorded baseline has one answer per case, so its variance is unknown. Judges are
checked against human scores with Cohen's kappa; below
[`DAIMON_EVALS__KAPPA_WARN`](configuration.md#daimon_evals__kappa_warn) they are flagged.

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

## Where to use it

Evals live in the evals section of the [web app](web.md) and in the operator
`daimon evals` commands. Chat does not offer them. The same rules apply on both:

<!-- knowledge: web -->
- The web app, under `/api/evals`. The section is on by default. A workspace
  admin can hide it under **Admin** > **Settings**, and a deployment that sets
  [`DAIMON_WEB__MODULES`](configuration.md#daimon_web__modules) has to list
  `evals` to keep it.
<!-- /knowledge -->
- The `daimon evals` commands.
