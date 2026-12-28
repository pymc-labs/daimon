# Discord gateway handover

The handover model checks that two overlapping processes do not handle the gateway
at once and that, during graceful deployment, the replacement has finished building
its runtime when the last connection closes. The latter is a property of deployment
order. It gives no elapsed-time startup bound.

Process 1 starts connected. Process 2 is the replacement. The three-process
configurations allow a further handover. There is at most one owner connection loss
and one forced process kill in a run.

## Implementation boundaries

| Model action | Code |
| --- | --- |
| `Build`, `Probe`, `GiveUp`, `Exit` | [Owner connection and supervision](../../packages/adapters/discord/daimon/adapters/discord/runtime.py#L63) |
| `PollLock`, `ReadLease`, `Recheck`, `Take` | [Gateway acquisition](../../packages/core/daimon/core/stores/discord_gateway_lease.py#L70) |
| `AcquireOwner`, `AdvanceAcquisition`, `Retake`, `Revalidate`, `Recover` | [Owner reconnect](../../packages/adapters/discord/daimon/adapters/discord/runtime.py#L96) and [lease revalidation](../../packages/core/daimon/core/stores/discord_gateway_lease.py#L157) |
| `Connect`, `Term`, `HardExit` | [Gateway entry](../../packages/adapters/discord/daimon/adapters/discord/__main__.py#L75) and [owner loss](../../packages/adapters/discord/daimon/adapters/discord/__main__.py#L37) |
| `DrainDone`, `CloseGw` | [Ordinary drain](../../packages/adapters/discord/daimon/adapters/discord/bot.py#L1300) |
| `WriteReleased`, `Unlock` | [Lease release](../../packages/core/daimon/core/stores/discord_gateway_lease.py#L190) |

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
  build outside the gap. The hosted deploy has no such wait: the replacement has
  loaded its code but builds its runtime only after the old process has exited, so
  the gap holds that build (a few seconds), as in `GatewayNoWaitReady` without the
  import time. At most one handler still holds, since the lock and lease are
  unchanged. The model omits gateway handshake latency, rate limits and the
  interval between a release and the next lease poll.
- When a process exits or is killed, the model drops its database connection and its
  locks in the same step. It does not cover the time the server takes to notice a
  dead connection. Progress assumes fair protocol steps.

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

### Measurements

`GatewayWitnessRecovery` reaches `Recover(Old)` at 69 distinct states.
Removing only `Recover(p)` exhausts 1,134 states cleanly.

## Replay status

The gateway lease is implemented. Its local acquisition and release tests are in
[test_gateway_lease.py](../../packages/adapters/discord/tests/test_gateway_lease.py).
