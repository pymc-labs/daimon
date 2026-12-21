# Routine scheduler model

The model follows one routine across two modeled occurrences. Two scheduler processes contend for one advisory lock. `Claim` represents the committed claim and next-slot recomputation. `Send` counts dispatches. `Complete` retains ordinary success, recorded failure and loss of an ordinary error record.

`Interrupt` starts bound-session shutdown. `GrantExit` represents revocation of the execution grant. A failed revoke preserves the interruption. If revocation exhausts the first write's allowance, `FirstWrite` can only take the unavailable outcome. Otherwise the first transaction may commit, lose its acknowledgment or fail. `FirstOffer`, `Settle` and `RecoveryOffer` retain the notice and recovery ordering. Settlement reads the durable row and advances elapsed slots after its conditional write. A rolled-back transaction publishes neither operation.

`Compete` represents one independent change between transactions. A revision-only edit preserves content. A destination-erasing edit clears the error. A newer claim clears both completion fields. A returned slot and a changed owner can independently defeat the recovery skip. Resolver healing changes the agent ID without changing the configured revision.

`Die` can stop the original process after claim, dispatch, interruption, either write or before an offer. A committed row survives. The unfinished occurrence is never dispatched again by recovery. A process can die before saving a finish or offering a notice.

The focused model separates pre-session shutdown, skip, attempted return and uncertain-return fallback. `Unstarted` includes any grant cleanup before session binding. `CommittedFallbackEnabled` requires both committed successors after an unsuccessful return. An acknowledged cut offers one notice. A lost acknowledgment offers none. The model stops before later execution of a returned slot. Grant rows, database waits and deadline scheduling are outside the model.

The unrestricted progress check assumes fair dispatch and advancement, including recurring opportunities to repair a NULL schedule. This is a bounded model of the scheduler. It does not establish real-time progress or successful external delivery.

Transactions are atomic in the model. SQL isolation, lock waits, changes between the two settlement statements, repeated cancellation, multiple competing changes, outbox leases, actual provider requests, billing and notice delivery remain outside it. Ordinary confirmed settlement retains its existing claim-ownership assumptions.

## Source

- Lock acquisition and release use [`_acquire_advisory_lock`](../../packages/adapters/scheduler/daimon/adapters/scheduler/main.py#L227) and [`_release_advisory_lock`](../../packages/adapters/scheduler/daimon/adapters/scheduler/main.py#L284).
- Claim and dispatch use [`claim_due_fireable`](../../packages/core/daimon/core/stores/routines.py#L1340), [`run_one_tick`](../../packages/core/daimon/core/scheduler.py#L442) and [`fire`](../../packages/core/daimon/core/fire/run.py#L113). The guarded fire closes the execution grant held by [`routine_execution`](../../packages/core/daimon/core/stores/lead_intake.py#L1145), whose [`_grant`](../../packages/core/daimon/core/stores/lead_intake.py#L1113) performs the DELETE.
- The first failure write and notice use [`record_fire_error`](../../packages/core/daimon/core/fire/failure.py#L27). Settlement uses [`recover_interrupted_completion`](../../packages/core/daimon/core/stores/routines.py#L1470) and [`skip_slots_during_fire`](../../packages/core/daimon/core/stores/routines.py#L1565).
- Unstarted settlement uses [`release_claimed_slot`](../../packages/core/daimon/core/stores/routines.py#L1417) and [`record_cut_unless_given_back`](../../packages/core/daimon/core/stores/routines.py#L1462).

## TLC results

Measured on 2026-12-21 with TLC 2.19, from the SHA-256-verified TLA+ tools v1.7.4 release. Set `TLA2TOOLS_JAR` as described in the [formal README](../README.md#running-the-current-models), then run from the repository root.

```sh
FORMAL_CHECK_FILTER=scheduler/ TLC_JOBS=1 bash formal/check.sh
```

| Configuration | Expected verdict | Measured verdict | Measured distinct states |
| --- | --- | --- | ---: |
| `RoutineScheduler` | `clean` | `clean` | 3632 |
| `RoutineSchedulerProgress` | `clean` | `clean` | 3632 |
| `InterruptedRecovery` | `clean` | `clean` | 6695 |
| `InterruptedBefore` | `violates:MissingCompletionRecovered` | `violates:MissingCompletionRecovered` | 222 |
| `InterruptedOverwrite` | `violates:NoDuplicateCompletion` | `violates:NoDuplicateCompletion` | 222 |
| `InterruptedSkip` | `violates:WinningSchedulePreserved` | `violates:WinningSchedulePreserved` | 331 |

### Observed counterexamples

- `InterruptedBefore`. A scheduler acquires the lock, claims the occurrence and dispatches. The run is interrupted and its first write fails before commit. The first notice step offers nothing. Settlement commits without recovery, leaving both completion fields empty.
- `InterruptedOverwrite`. A scheduler acquires the lock, claims the occurrence and dispatches. The interruption write commits and its acknowledgment is lost. The first notice step offers nothing. Settlement overwrites the original finish and brings the committed-write count to two.
- `InterruptedSkip`. A scheduler acquires the lock, claims the occurrence with a recomputed next slot and dispatches. The interruption write fails before commit and the first notice step offers nothing. A competing writer changes the owner. Settlement cannot repair the completion, but its unfenced skip consumes the elapsed slot under the changed owner.
