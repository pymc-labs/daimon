# Routine scheduler model

The model follows a routine across two occurrences. Two scheduler processes contend for one
advisory lock. A claim advances the schedule. A dispatch counts once even if its finish is lost.

A dispatched fire holds an execution grant. A committed ordinary result, interruption,
recovery, slot return or fallback retires the grant in the same transaction. An acknowledged
write and a committed write whose answer was lost have the same durable effect.

A cancellation can arrive after an ordinary result committed. The result survives. Settlement
advances elapsed occurrences while the same claim still owns its schedule. A changed owner,
revision, claim or returned slot defeats that advance.

A failed settlement can leave an execution grant live. A separate deletion can retire it
without writing a completion or changing the routine. If that deletion also fails, the grant
can survive until expiry. Process death can leave a missing completion or a live grant.

The focused model permits one competing change, including an edit, erasure, owner change,
claim replacement, slot return or completion. It also checks the unstarted path. Both committed
fallback successors must be enabled after an unsuccessful return. Only an acknowledged
matching fallback offers a notice.

The model treats each transaction as atomic. It abstracts the execution identity to one grant
per modeled occurrence. It excludes SQL isolation, driver cancellation, expiry timing, actual
tool calls, notice delivery, multiple simultaneous competitors and outbox leases. Ordinary
confirmed settlement retains its existing ownership assumptions.

Progress assumes fair scheduling and recurring opportunities to repair a NULL schedule.
It establishes no real-time bound.

## Source

- [Claim and schedule storage](../../packages/core/daimon/core/stores/routines.py)
- [Dispatch and settlement](../../packages/core/daimon/core/scheduler.py)
- [Turn guard](../../packages/core/daimon/core/fire/run.py)
- [Failure recording](../../packages/core/daimon/core/fire/failure.py)
- [Execution grants](../../packages/core/daimon/core/stores/lead_intake.py)
- [Scheduler recovery tests](../../packages/adapters/scheduler/tests/test_recovery_matrix.py)
- [Routine tool tests](../../packages/adapters/mcp/tests/tools/test_routine_run.py)

## TLC results

Use the verified TLA+ tools release in the [formal instructions](../README.md).

```sh
FORMAL_CHECK_FILTER=scheduler/ TLC_JOBS=1 bash formal/check.sh
```

| Configuration | Expected verdict | Distinct states |
| --- | --- | ---: |
| RoutineScheduler | clean | 7204 |
| RoutineSchedulerProgress | clean | 7204 |
| InterruptedRecovery | clean | 11427 |
| InterruptedBefore | MissingCompletionRecovered | 450 |
| InterruptedOverwrite | NoDuplicateCompletion | 450 |
| InterruptedSkip | WinningSchedulePreserved | 564 |
| InterruptedFirstGrant | FirstCommitRetiresGrant | 82 |
| InterruptedRecoveryGrant | SettlementRetiresGrant | 618 |
| InterruptedNormalGrant | NormalCommitRetiresGrant | 29 |
| InterruptedLateOverwrite | LateCancellationPreservesResult | 72 |
| InterruptedLateSkip | ElapsedScheduleAdvanced | 245 |
| InterruptedCleanupGrant | CleanupRetiresGrant | 1671 |

The named invariants are the expected first violations in deliberately unsafe configurations.

## Counterexamples to retain

- Missing recovery leaves an interrupted claim unfinished after a successful settlement.
- Removing the completion guards lets recovery overwrite a committed first write.
- Removing the recovery schedule fence consumes an elapsed slot under a changed owner.
- Omitting retirement from a first write, recovery or ordinary result leaves its grant live.
- A late cancellation without the completion guard replaces a committed success.
- Suppressing settlement after a preserved success leaves an elapsed slot due.
- After both completion writes fail, a successful grant-only transaction that omits its
  deletion leaves a live grant.
