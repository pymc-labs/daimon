# Adapter active-turn recovery

Run from the repository root with a JRE and TLA+ tools jar:

```sh
set -eu
: "${TLA2TOOLS_JAR:?Set TLA2TOOLS_JAR to the path of tla2tools.jar}"
MODEL_DIR="${TMPDIR:-/tmp}/daimon-adapter-recovery-tlc"
mkdir -p "$MODEL_DIR/discord-unsafe" "$MODEL_DIR/slack-unsafe" "$MODEL_DIR/fixed"
# Both expected invariant failures return 12 and print a counterexample trace.
java -jar "$TLA2TOOLS_JAR" -metadir "$MODEL_DIR/discord-unsafe" -config formal/adapter_recovery/DiscordUnsafe.cfg formal/adapter_recovery/AdapterRecovery.tla || test "$?" -eq 12
java -jar "$TLA2TOOLS_JAR" -metadir "$MODEL_DIR/slack-unsafe" -config formal/adapter_recovery/SlackUnsafe.cfg formal/adapter_recovery/AdapterRecovery.tla || test "$?" -eq 12
java -jar "$TLA2TOOLS_JAR" -metadir "$MODEL_DIR/fixed" -config formal/adapter_recovery/AdapterRecovery.cfg formal/adapter_recovery/AdapterRecovery.tla
```

The model checks the durable per-thread active-card marker against an old
process's boot snapshot. `TakeSnapshot` reads the marker row. `StartTurn`
registers a fresh status card and makes it live. `ClearSnapshot` retires the
old card and conditionally clears the marker. `FinishTurn` is normal terminal
cleanup. The finite domain contains one pre-existing marker and one new turn.

| Model item | Implementation |
| --- | --- |
| `TakeSnapshot`, `ClearSnapshot` | Discord `_retire_orphaned_turns_once` in [`bot.py`](../../packages/adapters/discord/daimon/adapters/discord/bot.py:598); Slack `retire_orphaned_turns` in [`boot_sweep.py`](../../packages/adapters/slack/daimon/adapters/slack/boot_sweep.py:217) |
| `UseCAS` | Discord's `clear_active_turn_if_message_id` compare-and-clear; Slack already used that store operation |
| `StartTurn`, `FinishTurn` | Adapter status-card lifecycle and active marker writes/cleanup; Discord wizard submissions also mark and clear in [`wizard_submit.py`](../../packages/adapters/discord/daimon/adapters/discord/wizard_submit.py:341) |
| `AllowTurnBeforeRecovery` | Slack mention and continuation admission in [`app.py`](../../packages/adapters/slack/daimon/adapters/slack/app.py:807), Discord `_orchestrate` and continuation dispatch in [`bot.py`](../../packages/adapters/discord/daimon/adapters/discord/bot.py:1343) |

## Bounds and assumptions

- One thread, one stale marker, one newly admitted turn, and one recovery pass
  suffice to expose stale-snapshot deletion. Platform message IDs are distinct
  (`OldMarker` vs `NewMarker`); database writes and remote edits are atomic
  model actions.
- `LiveTurnHasMarker` is the checked safety condition. No fairness or progress
  claim is made: platform calls and recovery can fail or hang.
- The model abstracts the first status post and marker write into `StartTurn`.
  It does not model process death or an ambiguous platform response.
- A passing TLC run validates only this finite transition abstraction, not the
  Python implementations, database isolation, or platform APIs.

## Findings and traces

Both unsafe configurations violate `LiveTurnHasMarker`. Discord's previous
unconditional clear admits this trace: start the new turn, snapshot its new
marker as if orphaned, then clear it unconditionally. Slack's existing CAS
alone is not sufficient: if a turn writes its marker before the boot snapshot,
the snapshot records the new marker and the CAS still matches. The executable
fix is to keep turn admission behind recovery completion in both adapters;
the Slack entrypoint starts recovery before connecting, and turn/continuation
handlers await that task. Discord serializes reconnect recovery with turn
admission and uses compare-and-clear so a marker changed after the snapshot
survives. The fixed configuration has no reachable live-turn marker loss.

Core now exposes a durable intent store for initial status cards. Safe use
requires the caller to commit the prepared row before making the platform
request; `flush()` alone is not durable. The row is idempotently keyed by
`(tenant_id, turn_token)` and stores platform, thread, and optional channel as
an immutable address checked on retries. It moves from `prepared` (no message
ID) to `posted` when the platform response is stored. Boot listing includes
both active states, so a committed intent survives a process restart.

[`InitialCardIntent.tla`](InitialCardIntent.tla) models the intended persistence
protocol: a card post requires a committed intent, a posted row has a message
ID, and boot listing includes active prepared and posted rows.
`InitialCardIntentPreWiring.cfg` adds the pre-wiring action that permits a post
with no committed intent and retains its `PostedCardHasCommittedIntent`
counterexample. Both adapters now commit an intent before each initial card
request. The safe config maps
`CommitPreparedIntent` to `create_turn_card_intent()` plus the caller's
transaction commit, `PostInitialCard` to the adapter platform request,
`PersistMessageId` to `record_turn_card_message()`, and `BootListIntents` to
`list_recoverable_turn_card_intents()`. It does not model platform-history
search, attachment of the UUID to platform metadata, ambiguous post responses,
or the policy for an intent whose message ID remains NULL. Both adapters have
executable tests for those actions within their lookup bounds. Finding a
prepared intent does not by itself prove whether the remote post happened.

Slack's [`app.py`](../../packages/adapters/slack/daimon/adapters/slack/app.py)
commits the intent before `chat.postMessage` and commits its response timestamp
before starting turn work. Its boot admission gate snapshots unresolved intents
after the existing orphan sweep; [`boot_sweep.py`](../../packages/adapters/slack/daimon/adapters/slack/boot_sweep.py)
then reconciles that snapshot in a background task. A six-minute process budget
and three attempts per row bound the task. The lookup reads at most three
15-message pages, waits at least 60 seconds between Slack reads, and reports
truncation or API failure as indeterminate. It searches the intent's creation
window for NULL-ID rows or a known timestamp window for posted rows. A matching
Cancel UUID authorizes an interruption edit; all matching duplicates must be
edited before retirement. Failed edits retain the row. A NULL-ID row retires
only after two complete no-match scans at least 60 seconds apart. The
[`Slack regressions`](../../packages/adapters/slack/tests/test_card_intent_recovery.py)
exercise accepted posts with lost responses, duplicates, terminal cards,
incomplete reads, failed edits, and the nonblocking boot snapshot. A complete
bounded scan cannot prove that a platform post never happened; the chosen
availability policy accepts a rare duplicate card after retirement. This
runtime is calibrated by tests, not proven by `InitialCardIntent.tla`.

The store rejects empty message IDs and the database CHECK enforces the same
rule. `delete_retired_turn_card_intents()` removes only retired or
unrecoverable rows older than a caller-supplied cutoff, in bounded batches.
Discord marks an aged intent unrecoverable only after a definite recovery
failure; transient failures and cancellation leave it active. Its periodic
pass revisits aged intents outside boot. The scheduler removes up to 500
terminal rows per tick after seven days, preserving a short forensic window
while active recovery intents remain available.

The platform lookups are used by boot recovery. Discord scans a caller-supplied
time window and at most 1,000 messages per lookup; reaching the message budget
or failing mid-scan is indeterminate, even if an earlier page matched.
Slack scans from 60 seconds before intent creation to at most five minutes
after it for NULL-ID rows, or around the known timestamp for posted rows, up
to three 15-message pages with at least 60 seconds between page requests. A
remaining cursor, timeout, or API error is indeterminate; a 429
preserves `Retry-After` for the reconciler. Complete absence means absence
within that bounded window, not proof that a platform never accepted a delayed
post. A duplicate outside the scanned window can also remain live after a
different matching card is edited and the row retires.

TLC 2.19 explores 11 states in the protocol configuration and checks `TypeOK`,
`PostedCardHasCommittedIntent`, `PostedStateHasMessageId`, and
`BootListsEveryActiveIntent`. The pre-wiring configuration explores 4 states
before violating `PostedCardHasCommittedIntent` in the one-step post-before-
commit trace. No fairness or delivery-progress claim is made.

`retire_turn_card_intent()` compare-and-retires only the row whose message ID
still matches the caller's snapshot. Callers may also target a prepared row
with expected message ID NULL, but deciding when that is safe remains an
adapter recovery policy. Recovery also assumes a single adapter process;
overlapping old and new instances can misclassify the sibling's marker as an
orphan.

[`InitialCardReconcile.tla`](InitialCardReconcile.tla) bounds the next recovery
step to two intents (one from the dead process and one admitted after boot) and
three cards (including a duplicate delivery for the old intent). It models a
committed prepared row, platform post, response-ID persistence, a one-time boot
snapshot, a terminal render that removes Cancel, keyed history lookup, keyed
edit, and conditional retirement. `BootSnapshot` maps to the adapters' boot
orphan gate plus `list_recoverable_turn_card_intents()`; `EditLiveCard` requires
the Cancel UUID still be present. The source post paths are
[`bot.py`](../../packages/adapters/discord/daimon/adapters/discord/bot.py),
[`wizard_submit.py`](../../packages/adapters/discord/daimon/adapters/discord/wizard_submit.py),
and [`app.py`](../../packages/adapters/slack/daimon/adapters/slack/app.py).
The store actions map to
[`turn_card_intents.py`](../../packages/core/daimon/core/stores/turn_card_intents.py).
Discord snapshots inside `_retire_orphaned_turns_once()` before admitting new
turns, then runs up to four background workers from
[`bot.py`](../../packages/adapters/discord/daimon/adapters/discord/bot.py).
[`turn_card_recovery.py`](../../packages/adapters/discord/daimon/adapters/discord/turn_card_recovery.py)
scans at most 1,000 messages per lookup, fetches matching and known IDs,
edits only cards that still carry their own Cancel UUID, and retains a row
when a fetch or edit fails. A prepared NULL-ID row retires after two complete
no-match scans at least 60 seconds apart on a monotonic clock. The
[`Discord regressions`](../../packages/adapters/discord/tests/test_turn_card_recovery.py)
exercise known-ID duplicates, failed edits and fetches, terminal cards,
monotonic retry spacing, and bounded worker fanout. Slack's corresponding
runtime and tests are in
[`boot_sweep.py`](../../packages/adapters/slack/daimon/adapters/slack/boot_sweep.py)
and [`test_card_intent_recovery.py`](../../packages/adapters/slack/tests/test_card_intent_recovery.py).
These code paths match the modeled guards within their stated bounds; the
model does not prove the adapters correct.

TLC checks 209 distinct states for `PostedHasResponseId`,
`SnapshotExcludesNewIntent`, and `NoTerminalCardEdited`. Two guard mutations
remain registered: editing after the terminal render violates
`NoTerminalCardEdited` in 100 states, and refreshing the boot snapshot to
include a new-process intent violates `SnapshotExcludesNewIntent` in 24.
`InitialCardReconcileLossyHistory.cfg` intentionally allows two complete but
false-negative reads; its eight-step trace retires a prepared row while the
card remains live (88 distinct states). This is the accepted duplicate/stranded
card risk under the availability policy, not a property that the implementation
can eliminate.

The model makes each database transaction, platform visibility change, and
card edit one atomic action. It abstracts timestamps, retry delays, API
failures, cursor completeness, and compare-and-set SQL details; two
`CompleteNoMatch` actions represent two complete scans whose required spacing
must be checked in executable tests. It assumes one adapter process during
recovery and a platform Cancel key that is visible in history until terminal
render. There is no fairness or delivery-progress claim. An incomplete scan
must not count as `CompleteNoMatch`; a delayed post outside the bounded search
window may still produce the retained lossy-history trace.

The uniqueness key is `(tenant_id, turn_token)`, so retries with a reused token
cannot create a second row on another thread or platform; address mismatches
raise `TurnCardIntentConflictError`. This table does not enforce one active
intent per thread. Separate turn tokens can both be active for the same tenant,
platform, and thread; boot listing returns both. Retirement is fenced by row
UUID and expected message ID, so a stale recovery of one turn cannot clear a
different turn's row. The core PostgreSQL test exercises two active rows and
that stale-ID case. The TLA model below is bounded to one intent and does not
assert per-thread cardinality.

## TLC evidence

Checked with TLC 2.19 and Java 21. Discord and Slack unsafe configs each
generate 8 states / 8 distinct states before the expected
`LiveTurnHasMarker` violation. The trace is `StartTurn` → `TakeSnapshot`
(`NewMarker`) → `ClearSnapshot` (marker becomes `NoMarker` while the turn is
live). The fixed config generates 5 states / 4 distinct states and passes
`TypeOK` and `LiveTurnHasMarker`.

## Adapter restart, overlapping processes and the MA session (`AdapterOverlap.tla`)

`AdapterRecovery.tla` above stops at one marker and one process.
`AdapterOverlap.tla` adds the pieces its bounds leave out: an old and a new
adapter process, thread_sessions rows with their markers, each row's MA session
status (idle / running / dead), the bind lock released before the marker is
written, dead-session recovery outside that lock (before #238) or under it,
and the Discord wizard turn
that skips `_processing`.

```sh
set -eu
: "${TLA2TOOLS_JAR:?Set TLA2TOOLS_JAR to the path of tla2tools.jar}"
cd formal/adapter_recovery
run() { java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 1 -metadir "${TMPDIR:-/tmp}/daimon-adapter-overlap-tlc/$1" -config "$1.cfg" AdapterOverlap.tla; }
for c in OverlapCASNoStale OverlapGated OrphanSweepInterrupts OrphanInterruptFailedDetached OrphanSendWaits WizardBypassRowsLocked SingleProcessRecovery SharedRowEarlierEndsFirst; do run $c; done
for c in OverlapPreCAS OverlapCASOnly OrphanedTurnReuse OrphanInterruptFailedUnsafe RollingOverlap WizardBypassMessage WizardBypassRows SharedRowEarlierEndsFirstBlindClear SharedRowLaterEndsFirst; do run $c || test $? -eq 12; done
```

| Model item | Implementation |
| --- | --- |
| `OldDies`, `StartNew` | container stop after the drain window (Slack 50 s, Discord 60 s; neither interrupts MA) or a crash; the replacement container boots |
| `SweepSnap`, `SweepClear` | Slack `retire_orphaned_turns`, Discord `_retire_orphaned_turns_once`, Teams `retire_orphaned_turns` (list marked rows, retire the card, compare-and-clear, interrupt MA) |
| `SweepInterruptSucceeds`, `DetachOnFailedInterrupt` | `core/turn/bookkeeping.py:recover_orphan_marker` (Slack), `discord/bot.py:_retire_orphaned_turns_once`, and `teams/boot_sweep.py:retire_orphaned_turns` mark the mapping dead after an unconfirmed interrupt; `core/stores/thread_sessions.py:mark_dead` excludes it from the next bind. |
| `Admit` | per-thread `_processing` and the recovery gate; `WizardBypass` is Discord's `wizard_submit` (documented to skip `_processing`) |
| `Bind` | `prepare_session_for_turn` under `pg_advisory_xact_lock`; a plain reuse reads neither the marker nor MA's session status |
| `Mark` | `core/turn/bookkeeping.py:write_turn_marker`, after bind returns: one marker per row, so it replaces another turn's |
| `Send`, `Observe` | driver opens the stream and sends `user.message`; MA answers 200 to a `user.*` event sent into a running session and ignores it ([`driver.py`](../../packages/core/daimon/core/turn/driver.py), measured 2026-08-26) |
| `Rec1`–`Rec3` | [`run.py`](../../packages/core/daimon/core/turn/run.py) `mark_dead` → `create_fresh_session` → `link_replacement`; outside the bind lock before #238, and since #238 (`_replace_dead_session`) under it, adopting the thread's live row when another turn already replaced the session (`RecoveryUnderLock`, `RecoveryAdopts`) |
| `Finish`, `ReleaseMatches` | `core/turn/bookkeeping.py:release_turn_marker`: compare-and-clear by the turn's own message on every row it marked. `FALSE` is the release before it, an unconditional `clear_active_turn` on the turn's own row |

`OrphanInterruptFailedUnsafe` keeps the MA session running after the marker is
cleared; the next message binds that live mapping and violates
`NoMessageIntoRunning` in 135 distinct states. `OrphanInterruptFailedDetached`
marks that mapping dead and checks clean in 205 states. Both use one old and one
new process, two turns, three mapping slots, and one sweep; the interrupt
outcome is fixed per config. `SweepClear` treats the database CAS and failure
detach as one commit; the MA call happens before that commit. The model does
not cover a turn admitted while that transaction awaits MA. The boot admission
gate excludes that interleaving. The counterexample is replayed by
`test_orphan_interrupt_controls_session_reuse` and
`test_failed_orphan_interrupt_detaches_busy_session_and_retires_card`; no
upstream contract or production trace replay was run. The clean verdict is
provisional within these bounds.

Invariants: `AtMostOneLiveRow` (≤1 live thread_sessions row for the thread),
`NoMessageIntoRunning` (no `user.message` into a session still running a turn),
`NoStolenClear` (a marker is cleared only by the turn that set it, or once that
turn's process is gone), and `NoStaleClear` (the sweep never clears a live
turn's marker written after the sweep's own snapshot). `NoStaleClear` is the
narrower property: compare-and-clear alone guarantees it, but not
`NoStolenClear`, because a live marker written before the snapshot still
matches. `RunningTurnHasMarker` (the row a turn runs on names a marker, its own
or another turn's) is checked by the three configs of the next section.

### Two turns on one row

A Discord form turn and a mention turn may run on one row. Each writes its marker
there, and the row keeps the later one.

| Config | Release | Ends first | Verdict |
| --- | --- | --- | --- |
| `SharedRowEarlierEndsFirst` | by message | the earlier writer | clean |
| `SharedRowEarlierEndsFirstBlindClear` | unconditional | the earlier writer | violates `RunningTurnHasMarker` |
| `SharedRowLaterEndsFirst` | by message | the later writer | expected violation of `RunningTurnHasMarker`: the limit of one marker slot per row |

The two violating traces are 11 states each. Blind clear: the mention marks the
row and sends → the form marks the same row → the mention ends and clears the
form's marker. Later writer first: the mention marks the row → the form marks it
over that → the form ends and releases its own marker, and the mention runs on
unmarked. A restart then does not find that session. Both orders are replayed on
real rows by `test_a_running_turns_record_names_a_marker_when_another_turn_there_ends`
([`test_bookkeeping.py`](../../packages/core/tests/turn/test_bookkeeping.py)),
which expects the second to fail.

The other configs keep `ReleaseMatches = FALSE`, the release at the commits they
calibrate. With `TRUE` each has the same verdict; only the state counts of
`SingleProcessRecovery` and `WizardBypassRowsLocked` change.

`Rec3` writes the recovered turn's marker on the replacement. The code moves it
(`transfer_active_turn`) and leaves another turn's marker there in place, so the
same limit applies after a recovery. That case is not modelled;
[`test_turn_marker_ownership.py`](../../tests/parity/test_turn_marker_ownership.py)
covers it.

### Can adapter processes overlap in the hosted deploy?

Not as deployed. Two containers overlap during a deploy
([`refresh_workers.sh`](../../scripts/ci/refresh_workers.sh)), but a service in the
new one waits for the file lock that the same service in the old one holds until
its process ends ([`services.py`](../../docker/services.py)). Self-hosted
[`docker-compose.yml`](../../docker-compose.yml) runs one container per adapter.
The worker compose file itself lives in the operator's private repository, so
its stop timeout cannot be checked here; the code assumes one
process per platform ([`thread_sessions.py`](../../packages/core/daimon/core/stores/thread_sessions.py)
`list_orphaned_turns`, Slack `boot_sweep.py`). The `mcp` service is on Cloud Run
and can run several instances, but it runs OAuth callbacks and MCP tools, not
thread turns.

So `Overlap = FALSE` is the modelled deployment. `RollingOverlap` records what
breaks if that assumption changes (a start-first rollout, a second replica, or
an operator starting a second container): the new process's sweep clears the
sibling's live marker even with compare-and-clear, the recovery gate and the
MA interrupt. An owner id on the marker is needed before scaling out.

What does overlap without a second process:

1. **The MA session outlives the process.** A turn longer than the drain window
   keeps running on MA after its container stops.
2. **Discord wizard turns skip `_processing`** in the same process.

### Calibration

| Fix | Config | Verdict |
| --- | --- | --- |
| `287b719` base marker, unconditional sweep clear, turns admitted before the sweep (Slack until `2d3a002`, Discord until `c923083`) | `OverlapPreCAS` | violates `NoStaleClear` |
| `0bc1b14`/`2d3a002` compare-and-clear | `OverlapCASNoStale` | clean (`NoStaleClear`), by construction |
| compare-and-clear alone, still admitted before the sweep (Slack from `2d3a002` until `c923083`; Discord's nearest state is `c923083` until #232, with the `is_ready()`-only gate) | `OverlapCASOnly` | violates `NoStolenClear` |
| turn admission waits for orphan recovery: `c923083` for Slack; for Discord `c923083` gated only once the gateway was ready, and the full gate is pymc-labs/daimon#232 (sweep armed in `setup_hook`, every turn entry point awaits it) | `OverlapGated` | clean (`NoStolenClear`, `AtMostOneLiveRow`) |

The two violating traces differ. `OverlapPreCAS` (11 steps, the race
`2d3a002`'s docstring describes): the old process marks a turn and dies → the
new process starts and its sweep snapshots the orphan's marker → a mention is
admitted before recovery, reuses the row and writes its own marker → the sweep
clears unconditionally and wipes the live marker. With `SweepCAS = TRUE` the
same configuration is clean (`OverlapCASNoStale`). That row is clean by
construction: with `SweepCAS = TRUE`, `SweepClear` clears a row only when its
marker equals the snapshot, and `staleClear` needs a cleared row whose marker
differs from it, so `NoStaleClear` holds at any bound. It checks that the
model's compare-and-clear is one, not that the code's is sufficient; the
load-bearing row of the pair is `OverlapPreCAS`. `OverlapCASOnly` (8 steps,
the case `c923083`'s README gives for Slack): the new process admits a turn and
writes its marker before the sweep's snapshot, so the snapshot holds the live
marker and the compare-and-clear still matches.

`8282714` (retry a failed sweep) is a liveness repair; this safety model does not
cover it.

### Regression rows (fixed on main) and accepted limitation

- **A message sent after a restart was ignored by the still-running orphan**
  (`OrphanedTurnReuse`, violates `NoMessageIntoRunning`; fixed on main by
  pymc-labs/daimon#232). Trace before #232: the old process
  starts a turn → the container stops (MA keeps running the turn) → the new
  process boots → its sweep retires the card as interrupted and clears the
  marker, without interrupting MA → a new mention is admitted, reuses the row and
  sends `user.message` into the running session. MA ignores it, the new turn
  renders the orphan's remaining output as its reply, and the orphan keeps
  billing. Interrupting the orphan's session in the sweep (`OrphanSweepInterrupts`)
  or never sending into a running session (`OrphanSendWaits`) is clean. The model
  treats the interrupt as immediate; in the code a mention in the seconds before
  MA reaches idle can still meet a running session, and main's interrupt is
  best-effort with a 10 s timeout. `OrphanSweepInterrupts` matches main after
  #232.
- **Two live session rows after a session death beside a wizard turn**
  (`WizardBypassRows`, violates `AtMostOneLiveRow`; fixed on main by
  pymc-labs/daimon#238). Before #238, if the session died while a wizard turn
  and a mention turn were both in flight, one turn's lock-free recovery marked
  the row dead while the other bound and created a row, then the first created
  another, which left two live rows (reads pick the newest; the other MA session
  is orphaned). `WizardBypassRowsLocked` is #238's shape: recovery takes the
  per-thread bind lock, marks the row dead, and adopts the thread's live row if
  another turn already made one, otherwise creates and links the replacement,
  all in one critical section. It is clean and matches main.
- **Discord wizard turn and mention turn on one session** (`WizardBypassMessage`,
  violates `NoMessageIntoRunning`; accepted limitation): the second
  `user.message` is ignored rather than run concurrently. `wizard_submit.py`
  documents the bypass as an accepted limitation, and #238 does not change it.
- `SingleProcessRecovery` (one process, one session death, sweep interrupt) is
  clean: without overlap or the wizard bypass, the in-process guard makes
  lock-free recovery safe.

### Bounds

Two processes (the old one can only die, the new one can only start), two
turns, up to four rows, at most one session death. DB transactions and MA calls
are atomic steps; platform card edits, cancel registration and reconnects are
omitted.

## Initial card posted before its durable marker

`InitialCardCrash.tla` models the historical gap between a remote initial-card
post and the database commit that records its message ID. It checks two failure outcomes:
the restart sweep leaves the unmarked card frozen, and a later turn posts a
second initial card beside it.

```sh
set -eu
: "${TLA2TOOLS_JAR:?Set TLA2TOOLS_JAR to the path of tla2tools.jar}"
MODEL_DIR="${TMPDIR:-/tmp}/daimon-initial-card-crash-tlc"
mkdir -p "$MODEL_DIR/frozen" "$MODEL_DIR/duplicate" "$MODEL_DIR/intent" "$MODEL_DIR/pre-wiring"
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 1 -metadir "$MODEL_DIR/frozen" -config formal/adapter_recovery/InitialCardCrash.cfg formal/adapter_recovery/InitialCardCrash.tla || test "$?" -eq 12
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 1 -metadir "$MODEL_DIR/duplicate" -config formal/adapter_recovery/InitialCardDuplicate.cfg formal/adapter_recovery/InitialCardCrash.tla || test "$?" -eq 12
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 1 -metadir "$MODEL_DIR/intent" -config formal/adapter_recovery/InitialCardIntent.cfg formal/adapter_recovery/InitialCardIntent.tla
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 1 -metadir "$MODEL_DIR/pre-wiring" -config formal/adapter_recovery/InitialCardIntentPreWiring.cfg formal/adapter_recovery/InitialCardIntent.tla || test "$?" -eq 12
```

The configs disable deadlock checking because this finite crash abstraction
has terminal states outside the two counterexample traces.

| Model action | Implementation |
| --- | --- |
| `PostInitialCard` | Discord `DiscordTurnLifecycle.post_initial()` called in [`bot.py`](../../packages/adapters/discord/daimon/adapters/discord/bot.py) before `bind_session()`; Slack `SlackTurnLifecycle.post_initial()` called in [`app.py`](../../packages/adapters/slack/daimon/adapters/slack/app.py) before `bind_session()` |
| `PersistActiveMarker` | Discord and Slack `mark_turn_active()` plus transaction commit after the post response and `bind_session()` in those same turn entrypoints |
| `ProcessDies` | Abrupt adapter process exit after the platform accepted the post and before the marker transaction commits |
| `BootSweep` | Discord `_retire_orphaned_turns_once()` and Slack `retire_orphaned_turns()` enumerate only rows with a persisted active message ID |
| `PostNextInitialCard` | A later mention posts the next turn's initial card through the same lifecycle methods |

`NoFrozenCardAfterRecovery` fails on `PostInitialCard` → `ProcessDies` →
`BootSweep`: the database still has `NoMarker`, so the sweep has no remote
message ID to edit. `NoDuplicateVisibleCards` fails when the next turn posts
beside that first card. The adapter tests in
[`test_orphaned_turns.py`](../../packages/adapters/discord/tests/test_orphaned_turns.py)
and [`test_orphaned_turns.py`](../../packages/adapters/slack/tests/test_orphaned_turns.py)
exercise the same ordering through each real lifecycle and boot-sweep path.

Before the durable intent, Slack's pre-response Cancel key was process-local.
It routed clicks before `chat.postMessage` returned but gave a restarted
process no way to find the card. Both adapters now commit a stable UUID before
the post, put it in the Cancel control, and search thread history at boot as
described above. This historical model makes no fairness or
progress claim. It bounds the trace to one mapping, one initial card, one
process death, one restart sweep, and one subsequent card post; it abstracts
remote edits and database commits as atomic model actions.

The model has no card state. A turn the ending process cuts after the provider finished
it and the person has the outcome releases its marker (`turn_finished`); `OldDies` keeps
every marker, as for a turn cut earlier.
