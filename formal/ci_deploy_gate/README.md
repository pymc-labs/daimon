# CI deploy gate

Question: can a failed or still-running main build, or a deploy that never
went live, acquire the canonical full-SHA tag that `promote.yml` accepts?

| Model action | Workflow boundary |
| --- | --- |
| `PassTests` / `FailTests` | The tests resolve: every job `scripts/ci/promotable.py` lists, plus `changes`, `conventions` and `tests-ran`. A failed, cancelled or missing job, or one skipped although `changes` selected it, is a fail. On main, `tests-ran` may stand on a pull request's run of the same tree; the model does not tell the two apart. |
| `StartDeploy` | `ci.yml` `deploy-staging` starts at the merge with no `needs`; `deploy.yml` builds the image itself. |
| `Supersede` | `deploy.yml` finds main past the commit and skips every later step; the job ends green with `superseded=true` and no images. |
| `FinishDeploy` / `FailDeploy` | `deploy.yml` migrations, hand-over, health, smoke, settle and defaults gates finish or fail. |
| `TagCanonical` | `ci.yml` `mark-promotable` runs `promotable.py`, then `scripts/ci/mark_promotable.sh` writes the three full-SHA tags, daimon last. `promote.yml` resolves all three. |

The invariant requires a promotable tag only after passed tests and a deploy
that went live.

| Config | Verdict | Distinct states | Meaning |
| --- | --- | ---: | --- |
| `CiDeployGateSafe` | clean | 16 | The deploy runs while tests are pending; the tag waits for both. |
| `CiDeployGateTagBeforeTests` | violates `PromotableOnlyAfterStagingPass` | 16 | Tag after a live deploy without waiting for tests: pending or failed tests still get a tag. |
| `CiDeployGateTagAfterSuperseded` | violates `PromotableOnlyAfterStagingPass` | 14 | Tag after a superseded deploy, which ends green but deployed nothing: the commit is tagged although it never went live. |

The deploy no longer waits for the tests, so a merge whose tests fail still
reaches staging. The former guarantee `NoDeployAfterTestFailure` is gone by
design; the tag is what stays behind the tests. Failed and skipped test jobs
both map to `failed`. A superseded deploy ends green, so two checks keep it
from the tag: the `mark-promotable` `if` skips the job, and `promotable.py`
refuses a deploy that returned no images (a superseded one pins none). The
job runs under `always()` so that `promotable.py` names each need instead of
relying on GitHub's skip rule. `tests/test_ci_workflow_contract.py` checks the
dependencies and the order of the steps.

The model has one test verdict and one deploy verdict. It does not model
per-job timing, registry consistency, or the digest of a rerun (see
`staging_tag/`). An old canonical tag from a previous successful run remains
valid even if a rerun fails.
The model is provisional until a main run replays its transitions.
