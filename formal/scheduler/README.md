# Routine scheduler model

The model follows a routine across two occurrences. Two scheduler processes contend for one
advisory lock. A claim advances the schedule. A dispatch counts once even if its finish is lost.

A dispatched fire holds an execution grant. A committed ordinary result, interruption,
recovery, slot return or fallback retires the grant in the same transaction. An acknowledged
write and a committed write whose answer was lost have the same durable effect.

An unfinished claim can receive its completion after an edit or pause. Its old content,
error and notices remain subject to their own checks. A returned occurrence or a different
claim cannot receive that completion.

Before dispatch, an admission failure can finish the claim. Shutdown attempts to return
an unstarted occurrence. A successful return keeps it runnable. If an edit or pause
prevents the return, the same transaction records completion and preserves the edit.

An ordinary failure can lose its write or just its commit acknowledgement. Recovery finishes
the same open claim without rewriting its content or offering another notice. It checks the
captured configuration and claim before advancing elapsed slots. A configuration lookup
failure before dispatch uses the same completion guard without advancing the schedule.

The focused ordinary model starts after a claim. It covers admission with a grant, feature
gates without a grant, a dispatched failure and a failed batch configuration check. It lets
one competitor act before the first write or between that write and settlement. It checks
both missing and partial finish markers, a lost commit answer, settlement rollback and
cancellation while joining settlement. Feature-read slot returns remain a separate path.

An ordinary result survives a later cancellation. The dispatcher joins bounded settlement,
including when another shutdown arrives during the grant deletion or schedule update.
A matching success advances occurrences elapsed through its finish in the result transaction.
A committing settlement advances later eligible occurrences. Recovery and rejected
interruption writes also check the captured claim before advancing. An unavailable database
or process death can prevent settlement.

A failed settlement can leave an execution grant live. A separate deletion can retire it
without writing a completion or changing the routine. If that deletion also fails, the grant
can survive until expiry. Process death can leave a missing completion or a live grant.

The focused model permits one competing change, including an edit, erasure, owner change,
claim replacement, slot return or completion. It also checks the unstarted path. Both committed
fallback successors must be enabled after an unsuccessful return. Only an acknowledged
matching fallback offers a notice.

The model treats each transaction as atomic. It abstracts the execution identity to one grant
per modeled occurrence. It excludes SQL isolation, driver cancellation, expiry timing, actual
tool calls, notice delivery, multiple simultaneous competitors and outbox leases.

Every in-flight skip excludes a returned occurrence. Confirmed settlement otherwise retains
its existing ownership assumptions. The focused return model separates the dispatcher's
active snapshot from the tick's locking read. It explores a recorded or missing failure,
first-attempt success, rollback, lost acknowledgement, one retry and a later eligible claim.
It also requires genuine elapsed slots to advance. The inactive tick in this exploration
represents an occurrence eligible under the catch-up policy. Expiry is covered by database
tests.

The successful-completion check fixes the original occurrence at slot 1 and its finish at
slot 2, the first slot that elapsed during the run. The same-time tick represents either
catch-up policy within the freshness window. The PostgreSQL test holds the row lock after
the result commits, then drives cleanup and the next tick.

| Action | Source |
| --- | --- |
| `AttemptAt` | [`record_result` and `complete_claim`](../../packages/core/daimon/core/stores/routines.py) commit the content, finish marker and any elapsed-slot advance under one row lock. A lost acknowledgement leaves the same durable row. |
| `NormalExit` and `Settle` | [`run_one_tick`](../../packages/core/daimon/core/scheduler.py) joins cleanup through shutdown and bounds its attempt. A timeout rolls back cleanup. |
| `TickElapsed` | [`claim_due_fireable`](../../packages/core/daimon/core/stores/routines.py) can dispatch the elapsed slot if it is still due once the old fire leaves the active set. |

Progress assumes fair scheduling and recurring opportunities to repair a NULL schedule.
It establishes no real-time bound.

## Source

- [Claim and schedule storage](../../packages/core/daimon/core/stores/routines.py)
- [Dispatch and settlement](../../packages/core/daimon/core/scheduler.py)
- [Turn guard](../../packages/core/daimon/core/fire/run.py)
- [Failure recording](../../packages/core/daimon/core/fire/failure.py)
- [Execution grants](../../packages/core/daimon/core/stores/execution_grants.py)
- [Scheduler recovery tests](../../packages/adapters/scheduler/tests/test_recovery_matrix.py)
- [Routine tool tests](../../packages/adapters/mcp/tests/tools/test_routine_run.py)

## TLC results

Use the verified TLA+ tools release in the [formal instructions](../README.md).

```sh
FORMAL_CHECK_FILTER=scheduler/ TLC_JOBS=1 bash formal/check.sh
```

| Configuration | Expected verdict | Distinct states |
| --- | --- | ---: |
| RoutineScheduler | clean | 11972 |
| RoutineSchedulerProgress | clean | 11972 |
| InterruptedRecovery | clean | 18465 |
| InterruptedBefore | MissingCompletionRecovered | 1392 |
| InterruptedOverwrite | NoDuplicateCompletion | 1392 |
| InterruptedSkip | WinningSchedulePreserved | 2150 |
| InterruptedFirstGrant | FirstCommitRetiresGrant | 152 |
| InterruptedRecoveryGrant | SettlementRetiresGrant | 2248 |
| InterruptedNormalGrant | NormalCommitRetiresGrant | 31 |
| InterruptedLateOverwrite | LateCancellationPreservesResult | 110 |
| InterruptedLateSkip | ElapsedScheduleAdvanced | 961 |
| InterruptedCleanupGrant | CleanupRetiresGrant | 5082 |
| InterruptedNormalAdvance | NormalAdvance | 219 |
| InterruptedUnstarted | UnstartedCompletion | 864 |
| OrdinaryRecovery | clean | 4770 |
| OrdinaryBefore | FailureCompleted | 4 |
| OrdinarySkip | FailureSchedule | 4 |
| OrdinaryOverwrite | NoDuplicateCompletion | 3 |
| ReturnedRecovery | clean | 98 |
| ReturnedBefore | ReturnPreserved | 5 |
| ConfirmedReturnBefore | WinningSchedulePreserved | 6 |
| SuccessfulCompletion | clean | 16 |
| SuccessfulCompletionBefore | NoExtraElapsedDispatch | 17 |

The named invariants are the expected first violations in deliberately unsafe configurations.

## Counterexamples to retain

- Missing recovery leaves an interrupted claim unfinished after a successful settlement.
- An unconfirmed admission failure can leave an edited claim unfinished after settlement.
- An unfenced ordinary settlement can consume a returned occurrence.
- An active snapshot taken before a successful retry can consume the returned occurrence.
- A confirmed settlement can skip a returned occurrence even without requesting recovery.
- Ignoring the finish markers can finish an ordinary failure twice after a lost commit answer.
- Removing the completion guards lets recovery overwrite a committed first write.
- Removing the recovery schedule fence consumes an elapsed slot under a changed owner.
- Omitting retirement from a first write, recovery or ordinary result leaves its grant live.
- A late cancellation without the completion guard replaces a committed success.
- Suppressing settlement after a preserved success leaves an elapsed slot due.
- After both completion writes fail, a successful grant-only transaction that omits its
  deletion leaves a live grant.
- Cancelling ordinary settlement without joining its writer leaves an elapsed occurrence due
  despite a committed result and an available database.
- Treating a refused return as a successful return leaves an edited claim unfinished.
- With the advance deferred to cleanup, a result can commit at slot 2, then cleanup
  times out and the next tick dispatches slot 2.
