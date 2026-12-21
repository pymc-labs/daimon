# Discord gateway handover

The handover model checks that two overlapping processes do not handle the gateway
at once and that, during graceful deployment, the replacement has finished building
its runtime when the last connection closes. The latter is a property of deployment
order. It gives no elapsed-time startup bound.

The existing lease and the modeled worker phases have separate configurations.
Process 1 starts connected. Process 2 is the replacement. The three-process
configurations allow a further handover. There is at most one owner connection loss
and one forced process kill in a run.

## Implementation boundaries

| Model action | Code |
| --- | --- |
| `Build`, `Probe`, `GiveUp`, `Exit` | [Owner connection and supervision](../../packages/adapters/discord/daimon/adapters/discord/runtime.py#L85) |
| `PollLock`, `ReadLease`, `Recheck`, `Take` | [Gateway acquisition](../../packages/core/daimon/core/stores/discord_gateway_lease.py#L70) |
| `AcquireOwner`, `AdvanceAcquisition`, `Retake`, `Revalidate`, `Recover` | [Owner reconnect](../../packages/adapters/discord/daimon/adapters/discord/runtime.py#L105) and [lease revalidation](../../packages/core/daimon/core/stores/discord_gateway_lease.py#L157) |
| `Connect`, `Term`, `HardExit` | [Entrypoint lifecycle](../../packages/adapters/discord/daimon/adapters/discord/__main__.py#L37) |
| `DrainDone`, `CloseGw` | [Ordinary drain](../../packages/adapters/discord/daimon/adapters/discord/bot.py#L1290) |
| `WriteReleased`, `Unlock` | [Lease release](../../packages/core/daimon/core/stores/discord_gateway_lease.py#L190) |
| `Bind`, `FirstReport`, `Launch`, `LaunchFailure` | [Producer startup](../../packages/adapters/discord/daimon/adapters/discord/signed_gateway.py#L98) and [worker launch](../../packages/adapters/discord/daimon/adapters/discord/signed_worker.py#L460) |
| `InstallSocket`, `AssignSocket`, `Ready`, `DelayedReady` | [SDK hooks](../../packages/adapters/discord/daimon/adapters/discord/signed_events.py#L229) and [bot dispatch](../../packages/adapters/discord/daimon/adapters/discord/bot.py#L2425) |
| `BeginWriter`, `FinishWriter`, `ReplaceOrdinary` | [Audience synchronization](../../packages/adapters/discord/daimon/adapters/discord/audience_sync.py#L793) and [member synchronization](../../packages/adapters/discord/daimon/adapters/discord/member_sync.py#L78) |
| `Submit`, `CommitPositive`, `SelectWithdrawal`, `CommitWithdrawal` | [Worker persistence](../../packages/adapters/discord/daimon/adapters/discord/signed_proof.py#L1315) and [evidence store](../../packages/core/daimon/core/stores/discord_signed_evidence.py#L122) |
| `Confirm` | [Independent evidence confirmation](../../packages/core/daimon/core/stores/discord_signed_evidence.py#L377) |

The lease poll checks all live owners from before the lease. That includes histories
with an empty row, a released row or a row naming the acquiring process. A recorded
unreleased holder also has to be checked when it names another process. Lease-aware
standbys use the gateway lock.

On reconnect, the replacement owner connection commits the acquisition advance before
retaking the gateway lock. The process restores its local verification only after
lease revalidation and the owner connection checks complete.

## Bounds and assumptions

- Heartbeat grace must outlast the fail-stop path, including its scheduling margin.
  The short-grace configuration shows what can happen when grace expires first.
- The readiness wait in the graceful deployment configurations keeps the runtime
  build outside the gap. The model omits gateway handshake latency, rate limits
  and the interval between a release and the next lease poll.
- The worker extension uses two socket epochs, two acquisitions and two positive
  certifications per process, one tenant and one representative writer per process.
  Time advances in discrete samples. Proof age, scan age and ordinary freshness
  each affect confirmation.
- The store sees the database acquisition and proof row. The producer sees local
  acknowledgements. Server lock loss, client disposal and worker exit have separate
  actions. Progress assumes fair ordinary protocol steps and eventual server
  detection of terminated connections. There is no fairness requirement for
  withdrawal, worker service or thread exit.

## Counterexamples

| Configuration | History |
| --- | --- |
| `GatewayStopFirst`, `GatewayNoWaitReady` | The old process closes the gateway before the replacement has built its runtime. |
| `GatewayUnlockBeforeClose` | The successor takes the released lease and connects while the draining predecessor still handles its socket. |
| `GatewayTrustLockOnly` | An owner connection disappears. The successor takes its lock while the predecessor still handles the gateway. |
| `GatewayShortGrace` | The predecessor keeps handling after its heartbeat grace expires. The successor passes the liveness check and connects. |
| `GatewayStaleRelease` | The second process takes a released row without clearing its release. After it loses the lock, a third process relies on the stale release and connects. |
| `GatewayBootstrapNoWait` | The lease-aware process connects while the legacy owner is alive and handling the gateway. |

The negated witness properties check reachability of loss, kill, recovery and waiting.
[The registry](../expected.tsv) contains measured distinct-state counts and the
expected named invariant for each registered counterexample.

The recovery witness requires Old's own second acquisition, successful
revalidation and observed recovery while it still handles the gateway.
A loss on New after Old releases can leave Old's owner connection open.
That history remains reachable. It does not establish recovery by Old.
Fresh evidence confirmation requires the matching lease and both advisory
locks on one database backend, as checked by the
[evidence store](../../packages/core/daimon/core/stores/discord_signed_evidence.py#L40).

### Worker guard removals

| Configuration | Trigger and production boundary |
| --- | --- |
| `WorkerBugFirstReport` | New builds and takes the released lease. `FirstReport` sends the ordinary acquired change as the first bound notice at the producer's inbox offer. |
| `WorkerBugPreBindLoss` | After lease acquisition, `LoseBeforeBind` records loss and `Bind` accepts the same prefix at producer entry. |
| `WorkerBugRetiredBind` | After acquisition, `DirectDrain` retires the standby and `Bind` admits it at producer entry. |
| `WorkerBugSocketEpoch` | `InstallSocket` and `AssignSocket` install the second socket, and `DelayedReady` emits a connected observation using the first socket's ready event. |
| `WorkerBugRetiredChange` | `BeginRetirement` interrupts positive admission. `GatewayChanged` then presents a positive SDK sample to the retired producer. |
| `WorkerBugLossAdmission` | `LoseAfterBind` breaks local continuity. `TakePositive` still admits a ticket against an outstanding worker offer. |
| `WorkerBugVerifiedSubmission` | A ticket and ordinary publication are available. `TransportProbeFailure` clears verification and `ApplyReport` delivers that observation. `Submit` uses the preceding eligible view. |
| `WorkerBugStopBeforeFence` | `BeginRetirement` leaves the proof current. `RequestStop` detaches the listener before any effective database fence. |
| `WorkerBugDiscardStop` | `Discard` reports local disposal. `RequestStop` treats it as an acknowledgement without a successful release, owner unlock or fallback. |
| `WorkerBugRetiredReceipt` | After `BeginRetirement`, `ReceiveRevocation` drops an observed event before the functioning worker can withdraw. |
| `WorkerBugReadAcquisition` | `ConnectionLoss` and `ProbeWorker` trigger owner reconnection. `Advance` commits a new acquisition and the process retakes the gateway lock. `Confirm` accepts the exact old row. |
| `WorkerBugWithdrawalOrder` | Old selects a withdrawal before the successor takes and connects. New installs a socket, reports readiness and submits a higher proof. Old's `CommitWithdrawal` clears it. |
| `WorkerBugGrantOrder` | One acquisition submits two operations against the same ordinary publication. Both statements become eligible. The higher one commits and the lower `CommitPositive` overwrites it. |
| `WorkerBugOrdinaryDependency` | `DirectDrain` asks the connected process to drain. `StallWorker` then disables an ordinary operation whose own prerequisites are satisfied. |

### Worker witnesses

| Configuration | Reachable history |
| --- | --- |
| `WorkerRollbackOverlap` | `LegacyConnect` enters ordinary service with the modern predecessor still connected. |
| `WorkerWitnessStartup` | New takes the lease, binds, reports and reaches `Launch` before the ordinary connection. |
| `WorkerWitnessLaunchFailure` | `LaunchFailure` ends optional startup. `ConnectWorker` still connects. |
| `WorkerWitnessDrainReceipt` | `DirectDrain` retires the installation. `ReceiveRevocation` still reaches the worker during drain. |
| `WorkerWitnessLateExit` | Old drains, closes and unlocks. `ConnectWorker` brings New online before Old's `ThreadExit`. |
| `WorkerWitnessConnectFailure` | `ConnectFailure` retires the installation. `EndScheduling` detaches its periodic work. |
| `WorkerWitnessReacquisition` | `Advance` commits after `ProbeWorker` and `AcquireOwner`, before `RecoverWorker`. |
| `WorkerWitnessFallback` | `FallbackBegin`, `FallbackCommit` and `FallbackSwap` precede `RequestStop`. |
| `WorkerWitnessCrash` | `CrashWorker` leaves a positive row. The next fresh `Confirm` succeeds on that row. |
| `WorkerWitnessPreBindRetirement` | `DirectDrain` retires an eligible standby. `SkipStartup` declines its binding opportunity. |
| `WorkerWitnessUncertainDiscard` | `Discard` succeeds while server locks remain and the worker has received no stop request. |
| `WorkerWitnessUnobservedLoss` | `ConnectionLoss` removes server locks before `ProbeWorker` changes local verification. |
| `WorkerRevocationInterval` | `ReceiveRevocation` and `SelectWithdrawal` precede a fresh `Confirm` while `CommitWithdrawal` is still pending. |

The focused discard trace removes the server locks before local retirement and
disposal. `RequestStop` still violates `NoUnobservedStop` when it treats disposal
as acknowledgement. The focused startup trace also shows that making connection
depend on worker responsiveness violates `OrdinaryProgressIndependent` at
`LaunchFailure`. In the revocation sensitivity run, committing the withdrawal as
part of its selection removes the independent confirmation trace.

### Focused handover bounds

`WorkerThree` and its two certification-order guard removals share
`HandoverSpec`. The submission history keeps the full worker transition
relation. The handover history begins with Old's proof and allows delayed
withdrawal, New's first ready socket and up to two grants, independent
writer completion and a further ordinary handover. The third process
acquires, binds, launches and connects. It has no additional certification
pipeline. The focused history omits renewal, repeated sampling, independent
retirement and New's own withdrawal.

`WorkerWitnessLateExit` uses two processes without an initial proof.
It isolates connection after Old's voluntary stop request while Old's
process remains alive. The thread may exit on either side of New's
connection. The sensitivity run delays connection until thread exit.

`WorkerSafe` retains the full two-process safety histories.
`GatewayThree` retains the independent three-process lease check.
These bounds do not exhaust all combinations of three active certification
pipelines, multiple failures and arbitrary worker delays.

### Measurements

`GatewayWitnessRecovery` reaches `Recover(Old)` at 69 distinct states.
Removing only `Recover(p)` exhausts 1,134 states cleanly.

`WorkerThree` exhausts 966,377 distinct states with all sixteen invariants.
`WorkerWitnessLateExit` reaches New's connection while Old's thread is alive
at 86 distinct states. Requiring Old's thread to exit before New connects
exhausts 157 states cleanly. The complementary witness reaches
`ConnectWorker(New)` after `ThreadExit(Old)` at 89 distinct states.

## Replay status

The gateway lease is implemented. Its local acquisition and release tests are in
[test_gateway_lease.py](../../packages/adapters/discord/tests/test_gateway_lease.py).
The worker model includes intended startup and fallback transitions. Playback through
production startup is pending. The [blocked withdrawal test](../../packages/adapters/discord/tests/test_signed_proof.py#L3432)
checks the store interval on independent transactions. The production variant and
staging comparison are pending.
