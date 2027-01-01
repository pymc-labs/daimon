# How an admitted chat message ends

Question: across every interleaving of arrival, duplicate delivery, queue drain, offers to a running reply, the card, release, shutdown, crash, the periodic pass, and old and new releases taking turns: is each admitted message handed to a reply or its author told, never answered twice, and never both answered and told of a failure, outside the stated leftovers?

`MessageLifecycle.tla` models one platform thread under one rule: a message's database row says who must act on it next; ending a message takes three recorded steps (decide with one conditional write, act, confirm); a periodic pass finishes whichever step is missing; a follow-up offered to a running reply is marked on its row before it is offered. `MC.tla` only names the release orders the configs use.

**Status: a design model.** The adapters have yet to adopt this design. The store of its transitions is `packages/core/daimon/core/stores/message_endings.py`, and each platform will use it behind a switch that is off at first. In the actions table, "Code today" cites main at a fixed commit and "In the design" says what each action will be. Status-card recovery is an approximation of today's (`MainCard`). The flags `cardplan`, `intentdecide` and `waitdelivering` belong to later, unverified work on the card's own lifecycle and are off in every config. Nothing here has been replayed against code yet: see [Replay status](#replay-status).

Run it from the repository root, with `TLA2TOOLS_JAR` set as [`../README.md`](../README.md#running-the-current-models) says:

```sh
TLC_JOBS=2 FORMAL_CHECK_FILTER=message_lifecycle formal/check.sh
```

That runs every config and hides the traces of the expected violations. To see one trace, run one config from `formal/message_lifecycle`:

```sh
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 1 -config no_confirm.cfg MC.tla
```

TLC leaves a `states/` directory there; delete it afterwards.

## What is checked

| Property | Says |
|---|---|
| `NoDoubleAnswer` | no message is answered twice |
| `NoRerun` | at most one reply starts on a message: a turn began with it, or a reply's backend took it |
| `NoAnswerAndFail` | no message has both an answer and a failure notice, except while a failure told live has no record (see `NeverBlindThenAnswer`) |
| `NoAnswerAndNotice` | the same for a notice of either kind, "failed" or "may not have been handled", with the same exemption and one more: while the record of a taken message is missing, a "may not have been handled" notice does not count (see `NeverMissThenUnknown`). `jmiss` never exempts a failure notice |
| `NeverMissThenUnknown` | no message has both an answer and a "may not have been handled" notice while the record that a reply took it is missing. Pinned as violated in one config |
| `MissRecorded` | when the design has no step left to take, no record of a taken message is still missing. Checked only in `record_miss_repeated`, with one process that never stops; a process that stops first loses the record, which is the leftover `record_miss_residue` pins |
| `NeverBlindThenAnswer` | no message has both an answer and a notice that was told live and has no record. "Told live" means sent by the failing turn's own process before anything is recorded. Pinned as violated in three configs |
| `NeverFailThenAnswer` | no message has both a failure notice and an answer, with no exemption. Checked in two Teams configs |
| `NoticeOnce` | a message gets at most one notice of either kind, plus one for each lost confirmation. A notice told live counts as a lost confirmation until it is recorded |
| `EndingTruthA` | a row that ends as `taken` names the card whose reply's backend consumed the message; a row marked shown had at least one notice. The first half is exercised only in configs where the running reply accepts offers; in the others no row ends as `taken` |
| `TokenTruth` | while a process of this design runs, its token count for a message equals the number of handlers, queue containers, unfinished notices and retry entries that have the message |
| `Healthy` | with no fault, crash, shutdown or lost lock, no message gets a notice and no card linked to it ends as failed or interrupted |
| `HandedOrTold` | when the design has no step left to take, every message it answers for was handed to a reply (its row is decided `card` or `taken`) or its author was told something (an answer or a notice). It answers for a message that has a row and that no old or dark release ever held, while a process of this design is available and no old release runs |
| `LiveA` | every message with a row is eventually handed to a reply or its author told, under weak fairness of the design's steps taken together. Checked in the `live_*` configs and in `no_confirm_live` |
| `NewNoHarm` | whatever old releases did, the processes of this design never answer a message twice, never send a failure notice after their own answer, never answer after a failure notice that has its record, and send at most one notice plus one for each lost confirmation. An answer after a failure told without a record is allowed |
| `NoFailAfterAnswer` | `NewNoHarm` without the limit on notices |
| `MixedOneNotice` | where nothing replays (Slack, Discord with replay off), old and new releases together send at most one notice per message, plus one for each lost confirmation |
| `NoStranded` | where messages are replayed (Teams, Discord with startup replay), when the design has no step left to take, a process of this design is available and no old release runs, no row stays waiting under a dead owner, whichever release owned it. On Discord, for a row that no writer owned, this covers only the messages that startup replay reaches after their owner counts as dead (A9) |
| `ReaderLeavesOldRows` | once a reader has started and before any writer has, no notice of this design has been sent and no row has an ending, an offer mark or a confirmation of this design: an old release's messages are left to the way they are handled today |

"New" is a release with this design and its switch on (a writer), "dark" the same code with the switch off (a reader), "old" a release from before this design. `NoDoubleAnswer`, `NoRerun`, `NoAnswerAndFail`, `NoAnswerAndNotice`, `NeverFailThenAnswer`, `NoticeOnce` and `HandedOrTold` skip a message that an old or dark release ever took in or took over: that code keeps today's faults. The properties that name two things test that both happened, not which came first; only `NewNoHarm` and `NoFailAfterAnswer` look at the order.

**A config lists only invariants that are exercised there.** An invariant of the form "if this, then that" passes without checking anything when "this" never happens. So for each clean config every such condition was run as a probe: TLC explored the whole state space and reported whether the condition occurs. For an invariant that forbids two things together, each of the two was probed on its own. An invariant whose condition never occurs was taken out of that `.cfg`. For example, in the `mixed_*_od` configs every message was held by an old or dark release, so the properties that skip such messages are not listed there. Repeat the probe when you add a config or an invariant.

"Handed to a reply" does not mean that the author saw an ending. The hand-over commits before the card is posted, so a process can stop between the two, and on Teams and Slack card recovery then retires the card and shows nothing. The design does **not** claim what a status card shows after its process dies, and no config checks it. The model allows today's card faults (a card never posted on Teams and Slack, a card left "working", an answer repainted "interrupted"); they belong to later work on the card's own lifecycle.

## Actions and the code they stand for

Every line number on this page, here and under [Assumptions](#assumptions), is main at `a93f0d89fc` (2026-12-31), except those of `stores/message_endings.py` and `stores/worker_ownership.py` and those in A9, which are main at `683c252ae2`. Short names are these files: `thread_queue.py`, `steering.py`, `hosted_io.py`, `driver.py`, `run.py` and `orphan_card.py` in `packages/core/daimon/core/turn/`; `stores/...` in `packages/core/daimon/core/stores/`; Discord, Slack and Teams files in `packages/adapters/<platform>/daimon/adapters/<platform>/`; `pi_adapter.py` in `apps/harness/src/daimon_harness/`; `wire.py` and `events.py` in `packages/mux/mux/drivers/selfhosted/`. Names such as `decide_at_card` in the last column are functions of `stores/message_endings.py`.

| Action | Code today | In the design |
|---|---|---|
| `Arrive`, `Redeliver`, `Claim` | Discord `bot.py:4035-4047`, Slack `app.py:1913-1920`, Teams `app.py:888-931` | the handler takes a token before it awaits the claim |
| `Enqueue` | `ThreadQueue.enqueue`, `thread_queue.py:123-125` | during shutdown the row is left waiting |
| `Select`, `Compose` | `thread_queue.py:146-166` (pops, then awaits) | one in-flight batch, no await between |
| `Look`, `AskFail` | `steering.took` and `take_processed`, `steering.py:358-371` | a read-only question, then `record_taken` or `clear_offer`; an undecided offer leaves the row marked |
| `CommitCard` | the intent's commit: Discord `turn_card_recovery.py:95-108`, Slack `app.py:2867-2876`, Teams `app.py:1867-1876` | `decide_at_card` in that transaction: all keys or none |
| `PostCard`, `PostFail` | `post_initial`: Discord `turn_card_recovery.py:128-130`, Slack `app.py:2923`, Teams `app.py:1930` | unchanged |
| `RecordPost` | recording the card id, `stores/turn_card_intents.py:66-97`, called at Discord `turn_card_recovery.py:117-126`, Slack `app.py:2928-2937`, Teams `app.py:1933-1939` | unchanged. The model is stricter than the code: it also requires that the process does not count as dead, and it has no case for the same id recorded twice, which the code accepts |
| `LiveTell`, `Reconcile`, `UnsureCommit` | the turn's own error path: Slack `app.py:2121-2127, 2441-2456`, Teams `app.py:1730-1743`, Discord `bot.py:4220-4223` (to `4419-4444`) and `_render_turn_error` `bot.py:4691-4758` | the person is told first, where the code tells today; then the record call, `live_failure` (`stores/message_endings.py:472-506`: `card_not_posted`, then `decide` on what is still waiting), and, when the person was told, `confirm` (`stores/message_endings.py:356-366`) **in the same transaction**; repeated from the retry list until it answers: see [The turn that fails between its hand-over and its card](#the-turn-that-fails-between-its-hand-over-and-its-card) |
| `PostTimeout` | the same post timing out | treated as failed, as today; a card that did land stays as it is |
| `Reserve` | an unused hook, `Reply.reserve`, `steering.py:94, 144-151` | `reserve_offer` before the offer is sent |
| `Offer`, `BackendTake` | `steering.offer` `steering.py:332-347`, harness `pi_adapter.py:865-873` | unchanged |
| `Journal` | `HostedTurnIO.accept_record`, `hosted_io.py:514-531`, journals non-preview events before returning their frames; `SelfHostedTurnIO._record_event`, `hosted_io.py:1098-1122`, then calls `Reply.confirm`, `steering.py:227-237` | `record_taken` from that call's `on_taken` hook |
| `JournalMiss` | the event is journaled first, and an error there fails the turn; `Reply.confirm` then calls the `on_taken` hook, and only that hook's error is logged and swallowed, `steering.py:233-237` | the hook's write fails: the answer can proceed and the failed attempt leaves the row unchanged (waiting and marked). While the owner stays live, the drain (`Look`) or the periodic pass (`PassOffered`) can retry |
| `AnswerDecide`, `AnswerSend`, `AnswerDone`, `FailTurn` | the turn's end: `driver.py:2544-2563` renders and calls the terminal hook, `run.py:612-662` wraps that hook and may hold a failure back; Teams answer and retirement `lifecycle.py:686-709` | unchanged (winning the intent before the final act is later work, behind `intentdecide`) |
| `Error`, `Shutdown`, `Cancel`, `SettleOne`, `SettleFail` | release paths: Discord `bot.py:4403-4417`, Slack `app.py:2467-2477` and `_notify_undrained_mentions` `app.py:2509-2536`, Teams `app.py:1671-1681, 1711-1715` | the queue hands over what is left once; a token is released whatever the write did |
| `Send`, `Confirm` and their failures | notices today have no record | `confirm` sets `shown_at` |
| `PassWaiting`, `PassOffered`, `PassOwed` | Teams `_reclaim` `app.py:715-743` and its loop `app.py:765-775`; Discord startup replay `bot.py:3158`; Slack: none | the periodic pass: `take_over`, `fail_dead`, `decide`, `record_taken`, `clear_offer`, `uncertain`, `adopt`. On Discord a dead non-writer's waiting row is left to startup replay, which `PassWaiting` also stands for (A9) |
| `MainCard` | card recovery, approximated: Discord `turn_card_recovery.py:474-562`, Slack `boot_sweep.py:461-479`, Teams `boot_sweep.py:38-45, 80-93`. See the differences below | unchanged. `PassCard`, a card recovery under the same rule, is in the file behind `cardplan` and off in every config |
| `LoseLock` | Teams `runtime.py:118-144` (logs, relocks, carries on) | judged dead by lock and heartbeat grace; the process knows by its own clock, starts nothing new and winds down |
| `OArrive`, `OTake`, `OEnd` | an old release, abstracted: it may answer, notify or lose a message, with or without closing the row. A dark release takes in and runs messages the same way | unchanged code |
| `ORetire` | an old release's card recovery: Teams `boot_sweep.py:80-93` and Slack `boot_sweep.py:461-479` retire an unposted card and leave its rows; Discord `release_unposted_messages` (`stores/discord_message_admissions.py:232-245`) sets them waiting | unchanged code |
| every `Pass*` action, for a dark process | none | the reader: it runs the same pass with the switch off, and fails a writer's waiting row with a notice instead of running it |

Teams runs this design in channels and group chats with `teams_message_lifecycle` on. There the actions are these methods, of `TeamsApp` unless another class is named:

- `Claim`, `Enqueue` and `Offer`: `_claim_row` and `_queue_row`, which hands the message to `MessageQueue`.
- `Select`, `Compose`, `CommitCard` and `PostCard`: `_run_rows`, `_run_row_turn` and `_hand_to_card`.
- `LiveTell`, `Reconcile` and `UnsureCommit`: `_card_failed`, which calls `start_live_failure`.
- `Error`, `Shutdown` and `Cancel`: `_end_row`, `_hold_row` and `_drain_writer`.
- `Pass*`: `_run_pass` and `TeamsMessages`, the pass's platform. What a reader or an older release left waiting comes back through `_reclaim_rows`.

**`MainCard` is an approximation of today's card recovery.**

- On Discord the model reopens the messages of every dead owner's intent whose card id was never recorded, in one step. The code searches the thread first: a card that did land is recorded and edited (`turn_card_recovery.py:474-525`), and only two complete misses a minute apart reopen the messages (`turn_card_recovery.py:546-562`).
- On Teams the model does nothing for a card whose id was never recorded. The code looks for it by its Cancel key (`app.py:696, 1454-1466`) and interrupts it when found (`boot_sweep.py:80-93`).

These configs say nothing about the steps the model leaves out.

### The turn that fails between its hand-over and its card

In this design, a turn that fails between its hand-over and its card has one rule:

| Action | Says |
|---|---|
| `UnsureCommit` | the hand-over's commit raises; it did commit, or it did not; the handler cannot know (one fault) |
| `LiveTell` | the person is told first, where the code tells today, or that telling fails (one fault); the keys and their tokens go to the retry list (`rt`). A process that may already be judged dead, and on Teams a hand-over whose commit raised, say "may not have been handled" instead of "failed" |
| `Reconcile` | the record call, right after the telling and then once per pass round: the process's own `card` rows (`card_not_posted`, not fenced) and its own waiting unmarked rows (`decide`, fenced) become `failed`, recorded as shown when the person was told, and left to the ordinary notice when not; a row that is someone else's is let go. In the store this one step is `live_failure` plus `confirm` in one transaction |
| `ConfirmLate` | not part of the design: the second transaction of a caller that confirms separately. Only `no_sametx` enables it |

**What the caller must do.** No single store call is `Reconcile`. `live_failure` always leaves `shown_at` empty (`stores/message_endings.py:443` for a `card` row, `:492` for a waiting one) and returns the messages it decided. A caller that has told the person must pass those to `confirm` before it commits. `confirm` is not fenced, so a process judged dead can still do this. If the caller commits first and confirms afterwards, a process that stops between the two leaves a recorded failure that looks untold, and the next process tells the person again: `no_sametx` pins that. If the telling failed, the caller does not confirm, and the periodic pass sends the notice.

A notice told live is marked `blind` in the ledger, and `norec` until `Reconcile` records it. For a live telling, the exemption in `NoAnswerAndFail` and `NoAnswerAndNotice` lasts only while `norec` is true. `jmiss` (a failed record of a taken message) never exempts a failure notice; it exempts only an uncertainty notice beside an answer, and only while the record is missing. `NewNoHarm` still counts second answers, failure notices after an answer and excess notices for such a message; its narrower exception is in its row under [What is checked](#what-is-checked). `NeverBlindThenAnswer` says that such a message never has an answer as well, and three configs pin that it can, which is the stated leftover. In all three the process can stop before recording, by a crash or by an ordinary shutdown. The counterexamples that TLC prints with one worker are:

- `unrecorded_tell_residue` (Discord, startup replay on): the hand-over commits, the card's post fails, the person is told, the process crashes, card recovery reopens the message and replay answers it. `UnsureCommit` is switched off in this config.
- `unrecorded_tell_rollback_residue` (Discord, startup replay on): the hand-over's commit raises without having committed, the person is told, the process crashes and replay answers the message. The config also allows an ordinary failed post.
- `unrecorded_tell_teams_residue` (Teams): the same steps as the previous one, with the uncertain wording.

`unrecorded_tell_recorded` has one Slack process that never stops, and is clean. It verifies that the author gets no second notice without a lost confirmation (`NoticeOnce`) and that no message is left silent (`HandedOrTold`). It says nothing about an answer after the telling, and does not list `NeverBlindThenAnswer`: on Slack nothing sets the message waiting again, so one process has no way to answer it. `witness_reconciled` and `witness_reconciled_rollback` show that a failure told live can end recorded as shown; the second one does so for a row that no hand-over reached.

**A process that may already be judged dead does not assert failure.** In `LiveTell` such a process (`lockLost`) says "may not have been handled" (`unk`), not "failed". `unrecorded_tell_stale` (Discord with startup replay on, a live predecessor beside its successor) is clean with `NoFailAfterAnswer`; `no_staleword` removes the rule and gets a failure notice after the successor's answer. On Teams the same wording covers a hand-over whose commit raised: `unsure_teams_wording` is clean with `NeverFailThenAnswer`, and `no_unsureword` gets a message with both a failure notice and an answer.

Still outside the model:

- Clocks and deletion. A notice that cannot be sent for the whole notice window is closed with nothing sent (`expire`); no config covers that silence.
- The call's deadline. A call that hangs is the call failing.
- Row locks. Each model action is one atomic step, and the store locks its rows before each write to come close to that. The two-connection tests in [`test_message_endings.py`](../../packages/core/tests/stores/test_message_endings.py) exercise lock waits between two writers; they do not prove that every action is atomic.
- A lost answer of the record call itself.

## Bounds

| Constant | Values used | Production |
|---|---|---|
| `Msgs` | 1 to 3 | unbounded |
| `Order` | up to 3 process generations | unbounded |
| `MaxCards` | 6 (a message can be replayed more than once, and a replay does not spend a fault; at six cards the model blocks further hand-overs, while its other steps can still run; the design has no such bound) | unbounded |
| `MaxCrash` | 0 or 1 | unbounded |
| `MaxFault` | 0 to 2 failed writes, sends, asks, cancelled handlers, escaped errors (one shared budget) | unbounded |
| `MaxDup` | 0 or 1 duplicate delivery | unbounded |

Checked within these bounds, not proved beyond them.

## Assumptions

| # | Assumption | Source |
|---|---|---|
| A1 | The pump journals the event first. Then the `on_taken` hook attempts `record_taken` once, before anything later in the stream is returned. If the hook that writes the record fails, the answer can proceed. The failed attempt leaves the row unchanged. While the owner stays live, the drain or the periodic pass can retry | read: `hosted_io.py:514-531` for the live stream; the reconnect path `replay()` records through the same method (`hosted_io.py:510-512, 666-667`), and the self-hosted one calls the `on_taken` hook right after (`hosted_io.py:1098-1122`). `Reply.confirm` logs a failed hook call and goes on (`steering.py:227-237`). Nothing sets that hook yet. The failure is modelled (`JournalMiss`). Its leftover, when the process stops before the record is repeated, is pinned in `record_miss_residue`; `record_miss_repeated` has one process that never stops, and shows that the record is always written in the end (`MissRecorded`). An uncertainty notice beside the answer cannot occur there, because only another process sends one for an offered message, so that config does not list `NeverMissThenUnknown` |
| A2 | A reply that accepts offers is never finished by another process: orphan recovery reads Managed Agents sessions only, and only self-hosted replies accept offers | read: `orphan_card.py:54-94`; only `SelfHostedTurnIO` opens a reply to offers, `hosted_io.py:1162-1163` |
| A3 | Delivered-input events exist only when the backend reports `open_events`; the design offers only then | read: `wire.py:760-762`, `events.py:785` |
| A4 | After the owner's turn has ended, a status ask says definitely whether an offered input was processed | **unsupported**. Where it is false, such rows stay undecided and end as `unknown` at the time limit |
| A5 | A process judged dead stops within the grace | conditional: it holds only while the process gets scheduled in time. The 180 s grace adds probe, retry and hard-exit times and a 40 s scheduling margin (`stores/worker_ownership.py:28-42`). The `stalled_*` configs drop the "notices and winds down" half and keep only the fence |
| A6 | Card recovery acts on a dead owner's intents | read on Discord (owner key on intents, `turn_card_recovery.py:96-104`). On Teams and Slack the code runs it once at start for every open intent (Teams `app.py:691-698`, Slack `app.py:1093-1100`), which the model's `MainCard` covers by acting only when the owner is judged dead; that is the same only while one process per adapter runs at a time. This design does not change it |
| A7 | A process judged dead may keep running for a while (`LoseLock`); one that is stopped is stopped | an assumption, not checked against any deployment |
| A8 | A delivery that is not acknowledged is delivered again | an assumption. Teams and Slack are taken to retry a bounded number of times; Discord has no redelivery and relies on its replay scans. Before admission, a message is outside this model's claim either way |
| A9 | On Discord, startup replay reaches every waiting message that a dead non-writer (an old or dark release) left, after that owner counts as dead | an assumption, not a guarantee of the code: the model keeps the takeover enabled for every such row. Replay runs once per process start (`bot.py:2905-2907`) and reads only messages newer than its history cutoff, within limits on channels and on messages per channel (`bot.py:3161-3177, 3189-3198`). It skips a message whose owner still counts as alive (`stores/discord_message_admissions.py:74-75`). The periodic pass does not help: `fail_dead` refuses a row whose owner is not a writer (`stores/message_endings.py:286-293`) |

## Not modelled

A caller that records a live failure and never confirms it; `no_sametx` covers the one that confirms too late.

A message that Discord's startup replay never reaches, for example one older than the history cutoff. If an old or dark release left it waiting and died, it stays waiting under a dead owner, and no config shows that (A9).

A reader still running beside an old release: in the `mixed_*_od` configs the old release has stopped before the reader starts. On Slack an old release's row is closed when it is admitted, so the reader's pass has nothing to pick up in `mixed_slack_od`. On Discord without startup replay an old release's waiting row stays waiting, as today, and no property says otherwise.

The row's clock (`pass_seen_at`, stamped by the pass and cleared by every transition but adoption), `decided_at`, the notice window and `expired` (so also: an ask that stays undecided for a live owner; the model's asks answer once the reply has ended); pruning; a clean stop's cleared heartbeat; the Teams body and its address; admission refusals between the queue and the card intent; Discord's replay scans as separate tasks; the searches for a landed card in Discord's and Teams' card recovery, and Discord's two-miss rule before reopening; the three-state posting permission and `refused`; more than one thread; the DM burst and the picker; today's card faults themselves (the model allows them and these properties do not judge them).

## Results

Pinned in [`../expected.tsv`](../expected.tsv), with the distinct-state count of each. A `witness_*` config must be violated: that shows its state can be reached.

| Config | Verdict | States | Shows |
| --- | --- | ---: | --- |
| `design_discord` | clean | 22720 | design: crash, one fault, restart |
| `design_slack` | clean | 16054 | design: crash, one fault, restart |
| `design_teams` | clean | 13968 | design: crash, one fault, restart |
| `design_discord_2faults` | clean | 1007 | design: one message, two faults and a crash |
| `design_slack_2faults` | clean | 803 | design: one message, two faults and a crash |
| `design_teams_2faults` | clean | 1134 | design: one message, two faults and a crash |
| `design_discord_replay` | clean | 44861 | design, Discord startup replay on |
| `unrecorded_tell_residue` | violates `NeverBlindThenAnswer` | 1659 | KNOWN LEFTOVER (Discord, startup replay on): the card cannot be posted, the person is told of a failure, the process can stop before recording it, and replay then answers the message |
| `unrecorded_tell_rollback_residue` | violates `NeverBlindThenAnswer` | 1828 | KNOWN LEFTOVER: the same configuration when the commit of the hand-over may also raise; in the counterexample it raises without having committed |
| `unrecorded_tell_teams_residue` | violates `NeverBlindThenAnswer` | 1104 | KNOWN LEFTOVER (Teams): an answer beside a notice told without a record; in the counterexample the commit of the hand-over raises without having committed, the person is told 'may not have been handled', and the next process replays the message |
| `unrecorded_tell_stale` | clean | 3355 | a process that may be judged dead says 'may not have been handled': it never sends a failure notice after its successor's answer |
| `unsure_teams_wording` | clean | 479 | on Teams no message has both a failure notice and an answer: a hand-over in doubt is told with the uncertain wording |
| `no_unsureword` | violates `NeverFailThenAnswer` | 446 | the same told as a failure; in the counterexample the hand-over had not committed, the process stops, the next one replays and answers after the failure notice |
| `no_staleword` | violates `NoFailAfterAnswer` | 2577 | that process saying 'failed' instead: a failure notice after the successor's answer |
| `unrecorded_tell_recorded` | clean | 59 | one Slack process that never stops: no second notice without a lost confirmation, and no message left silent |
| `design_discord_dup` | clean | 16770 | design with a duplicate delivery |
| `design_slack_dup` | clean | 13098 | design with a duplicate delivery |
| `design_teams_dup` | clean | 6636 | design with a duplicate delivery; no fault, so no notice is ever sent here |
| `design_slack_3msg` | clean | 6974 | design, three messages, one process |
| `design_teams_3msg` | clean | 8781 | design, three messages, one process |
| `live_discord` | clean | 22720 | every admitted message is eventually handed to a reply or its author told (no livelock) |
| `live_slack` | clean | 16054 | every admitted message is eventually handed to a reply or its author told (no livelock) |
| `live_teams` | clean | 13968 | every admitted message is eventually handed to a reply or its author told (no livelock) |
| `live_discord_replay` | clean | 44861 | the same with Discord startup replay on |
| `live_slack_dup` | clean | 13098 | the same with a duplicate delivery |
| `steer_discord` | clean | 25854 | design + offers to the running reply |
| `steer_slack` | clean | 18984 | design + offers to the running reply |
| `steer_teams` | clean | 18224 | design + offers to the running reply |
| `steer_teams_3msg` | clean | 19374 | design + offers, three messages |
| `live_steer_slack` | clean | 18984 | with offers: every admitted message is eventually handed to a reply or its author told |
| `record_miss_residue` | violates `NeverMissThenUnknown` | 13478 | KNOWN LEFTOVER: the record of a taken message fails, the answer is shown, the process dies before the record is repeated: the author gets the answer and a 'may not have been handled' notice |
| `record_miss_repeated` | clean | 2680 | one process that never stops, two faults: the drain or the pass repeats the failed record until it is written |
| `overlap_teams` | clean | 4032 | design, live predecessor beside its successor: no double answer, one reply per message, and every message handed to a reply or its author told. No notice is ever sent here, so the invariants about notices are not listed |
| `overlap_teams_steer` | clean | 6200 | the same with offers, and at most one uncertainty notice. Without `NoAnswerAndNotice`: the next row pins that leftover |
| `overlap_teams_steer_residue` | violates `NoAnswerAndNotice` | 4855 | KNOWN LEFTOVER: a process judged dead mid-reply still delivers its answer; a follow-up offered to that reply gets the answer and the 'may not have been handled' notice |
| `overlap_slack_notice_residue` | violates `NoticeOnce` | 1421 | KNOWN LEFTOVER: wrongly judged dead while a notice is owed; both processes send it |
| `stalled_teams` | clean | 7474 | a process judged dead that does not notice (a stall): no double answer, and every message handed to a reply or its author told |
| `stalled_teams_steer` | clean | 11514 | the same with offers to its reply, and at most one uncertainty notice; without `NoAnswerAndNotice` |
| `stalled_slack` | clean | 6530 | a stalled process on Slack (the `design_*` invariants except `Healthy`) |
| `overlap_slack` | clean | 23480 | overlap on Slack: never two answers, never an answer plus a recorded failure notice, and every message handed to a reply or its author told |
| `no_confirm` | violates `HandedOrTold` | 74 | no retry or takeover of unconfirmed notices: when the send fails, nobody is left to retry it and the author is told nothing |
| `no_reserve` | violates `NoRerun` | 2255 | offer without a reservation: the reply's backend took it, the process died, and the successor runs it again |
| `no_journal` | violates `NoAnswerAndNotice` | 3894 | taken not recorded before the answer: the message gets an answer and a notice |
| `no_takenretry` | violates `MissRecorded` | 786 | a failed record of a taken message is never repeated: the row stays waiting after the answer |
| `no_allornone` | violates `NoDoubleAnswer` | 8545 | one surviving key authorizes the whole composed turn: answered twice (stalled process, fence off) |
| `no_tokens` | violates `Healthy` | 65 | held keys as a bare set: a duplicate delivery evicts the holder |
| `no_release` | violates `HandedOrTold` | 20 | token not released after a failed write: the pass skips the message and nobody is told |
| `no_passself` | violates `HandedOrTold` | 6 | pass ignores its own unheld rows: after a cancelled handler nobody is told |
| `no_recover` | violates `HandedOrTold` | 25 | no dead-owner pass: after a crash nobody is told |
| `no_fence` | violates `HandedOrTold` | 325693 | a stalled process may still decide (`deathrule` is off too): the run can stop with a message neither handed to a reply nor told; in the counterexample the stalled process hands it over six times, its successor reopens it each time, and no card is left when the successor takes it |
| `no_confirm_live` | violates `LiveA` | 366 | the temporal property also fails with no retry or takeover of unconfirmed notices, so it is not vacuous |
| `no_sametx` | violates `NoticeOnce` | 412 | a live failure recorded in one transaction and confirmed in a second: the process stops between the two and the next one tells the person again |
| `no_workers` | violates `MixedOneNotice` | 83 | pass treats an old release's row as its own: a second notice for one message |
| `no_workers_dark` | violates `ReaderLeavesOldRows` | 33 | the reader treats an old release's row as a writer's: it records a failure and owes a notice of this design |
| `no_readold` | violates `NoStranded` | 21 | the reader passes over an old release's waiting row: it stays waiting under a dead owner |
| `no_void` | violates `NoStranded` | 11428 | an offer mark kept after an old release took the row: the row stays waiting under a dead owner |
| `mixed_discord_od` | clean | 863 | releases in this order: old > dark: the reader writes nothing of this design |
| `mixed_discord_dn` | clean | 3110 | releases in this order: dark > new |
| `mixed_discord_on` | clean | 3110 | releases in this order: old > new |
| `mixed_discord_odn` | clean | 7875 | releases in this order: old > dark > new |
| `mixed_discord_nd` | clean | 16972 | releases in this order: new > dark |
| `mixed_discord_ndn` | clean | 143960 | releases in this order: new > dark > new |
| `mixed_discord_dnd` | clean | 34981 | releases in this order: dark > new > dark |
| `mixed_discord_replay_od` | clean | 1727 | releases in this order: old > dark: the reader writes nothing of this design, and no old row that startup replay reaches stays waiting under a dead owner (assumption A9) |
| `mixed_discord_replay_dn` | clean | 22946 | releases in this order: dark > new |
| `mixed_discord_replay_on` | clean | 22946 | releases in this order: old > new |
| `mixed_discord_replay_odn` | clean | 103155 | releases in this order: old > dark > new |
| `mixed_discord_replay_nd` | clean | 17567 | releases in this order: new > dark |
| `mixed_discord_replay_ndn` | clean | 310557 | releases in this order: new > dark > new |
| `mixed_discord_replay_dnd` | clean | 362624 | releases in this order: dark > new > dark |
| `mixed_slack_od` | clean | 467 | releases in this order: old > dark: the reader writes nothing of this design |
| `mixed_slack_dn` | clean | 3110 | releases in this order: dark > new |
| `mixed_slack_on` | clean | 3110 | releases in this order: old > new |
| `mixed_slack_odn` | clean | 4635 | releases in this order: old > dark > new |
| `mixed_slack_nd` | clean | 11554 | releases in this order: new > dark |
| `mixed_slack_ndn` | clean | 70944 | releases in this order: new > dark > new |
| `mixed_slack_dnd` | clean | 22693 | releases in this order: dark > new > dark |
| `mixed_teams_od` | clean | 1727 | releases in this order: old > dark: the reader writes nothing of this design, and no old row stays waiting under a dead owner |
| `mixed_teams_dn` | clean | 34838 | releases in this order: dark > new |
| `mixed_teams_on` | clean | 34838 | releases in this order: old > new |
| `mixed_teams_odn` | clean | 151939 | releases in this order: old > dark > new |
| `mixed_teams_nd` | clean | 13478 | releases in this order: new > dark |
| `mixed_teams_ndn` | clean | 149941 | releases in this order: new > dark > new |
| `mixed_teams_dnd` | clean | 288214 | releases in this order: dark > new > dark |
| `mixed_teams_overlap_on` | clean | 39686 | old Teams still running beside new |
| `mixed_teams_overlap_nd` | clean | 4662 | switch turned off while the writer still runs beside the reader |
| `rollback_past_plan_slack` | clean | 36951 | code rolled back to a release from before this design, then forward: every message that no old release held is handed to a reply or its author told |
| `rollback_past_plan_teams` | clean | 108759 | code rolled back to a release from before this design, then forward: every message that no old release held is handed to a reply or its author told |
| `rollback_past_plan_discord` | clean | 49001 | the same on Discord, where an old release's card recovery may set messages waiting again |
| `rollback_past_plan_teams_marks` | clean | 23368 | an old Teams release may take over offered rows: no row stays waiting under a dead owner, and the new releases do no harm (`NoStranded`, `NewNoHarm`) |
| `witness_taken` | violates `WitnessTaken` | 105 | a row ends as taken |
| `witness_miss_repeated` | violates `WitnessMissRepeated` | 786 | the record of a taken message fails once, and its row still ends as taken |
| `witness_unknown` | violates `WitnessUnknown` | 2460 | the 'may not have been handled' notice is reachable |
| `witness_reopened` | violates `WitnessReopened` | 222 | a card is retired and the message is answered; in the counterexample the card was never posted and startup replay ran the message |
| `witness_adopted` | violates `WitnessAdopted` | 112 | a successor adopts a notice its predecessor decided, and the notice ends recorded as shown |
| `witness_all_answered` | violates `WitnessAllAnswered` | 578 | three messages, each answered once |
| `witness_repeat` | violates `WitnessRepeat` | 223 | a failure notice is sent twice; in the counterexample the confirming write failed (the accepted residue) |
| `witness_reconciled` | violates `WitnessReconciled` | 41 | a failure told before its record is later recorded as shown |
| `witness_reconciled_rollback` | violates `WitnessReconciledWaiting` | 48 | the same for a row that no hand-over reached: the waiting row is closed as shown |

## Known leftovers, in plain words

Six configs marked KNOWN LEFTOVER pin items 1, 2, 4 and 5; a witness shows item 3.

1. **An answer and also "may not have been handled"** (`overlap_teams_steer_residue`). A process is judged dead mid-reply but is still running. The design does not gate the card yet, so it delivers its answer. A follow-up it was offered and had not yet recorded as taken is declared uncertain by the successor. A proposed fix is to give the status card the same decide, act, confirm rule, so that the reply must win a write before it delivers. That fix is unverified: all configs switch off its three flags (`cardplan`, `intentdecide`, `waitdelivering`).
2. **A notice sent twice** (`overlap_slack_notice_residue`). A process decides a message failed and sends the notice. Its lock connection drops before it has confirmed that. The successor sees a decided, unconfirmed notice of a dead owner, adopts it and sends it again.
3. **A notice repeated after a lost confirmation** (`witness_repeat`). The notice goes out, then the process stops or the confirming write fails. The pass sends it again, once for each lost confirmation.
4. **An answer after a notice that has no record** (`unrecorded_tell_residue`, `unrecorded_tell_rollback_residue`, `unrecorded_tell_teams_residue`). A turn fails before its card is up and the person is told. The process can stop before recording that, and where messages are replayed the next process answers the message.
5. **An answer and "may not have been handled", after a failed record** (`record_miss_residue`). A running reply takes a follow-up, and the one attempt to record that fails. The answer is shown. The process dies before the drain or the pass repeats the record, so the next process finds an offered message with no record and tells the author that it may not have been handled. An ordinary shutdown at that moment gives the same result in the model, because the model's shutdown does not ask again about an offered message. The design also retries the record during a clean shutdown; this model leaves that retry out, so it is stricter than the design there.

## What each broken variant shows

The last column follows the counterexample that TLC prints with one worker. Other paths to the same violation may exist.

| Config | Removed | Result |
|---|---|---|
| `no_confirm` | the retry and the takeover of unconfirmed notices (a sent notice is still confirmed) | a notice is decided, its send fails, and nobody is left to retry it: the author is told nothing |
| `no_confirm_live` | the same, checked with `LiveA` | the same: the temporal property fails too, so it is not vacuous |
| `no_reserve` | marking the row before the offer is sent | the reply's backend took the follow-up, the process died, and the successor, seeing an unmarked row, ran it again (`NoRerun`) |
| `no_journal` | `record_taken` at the pump | answer, crash: the successor sends a notice for an answered message (`NoAnswerAndNotice`) |
| `no_allornone` | deciding every key of a composed turn or none (run with the fence and `deathrule` off: it is the second line of defence when a stalled process is not stopped) | one surviving key authorizes the whole composed turn: a message is answered twice |
| `no_tokens` | counted tokens (a bare set) | a duplicate delivery's exit evicts the holder; the pass fails a healthy queued message |
| `no_release` | release in `finally` | a failed deciding write leaves the token; the pass skips the row and nobody is told |
| `no_passself` | the pass covers its own unheld rows | a cancelled handler after the claim: nobody is told |
| `no_recover` | the dead-owner pass | a crash with a waiting row: nobody is told |
| `no_workers` | the writer check in the pass's scan and in `fail_dead` (`stores/message_endings.py:289`): a dead process that is not a writer is treated as one. A missing registration alone cannot do this, because `fail_dead` then refuses the row | the pass treats an old release's row as its own: a second notice for one message |
| `no_void` | "a mark under a non-writer is void" | an old Teams release took an offered row and died; the row stays waiting under a dead owner |
| `no_staleword` | the uncertain wording for a process that may be judged dead | a process judged dead whose hand-over is in doubt says "failed" after its successor answered (`NoFailAfterAnswer`) |
| `no_sametx` | `confirm` in the same transaction as the record of a live failure; it follows in a second one | 1. A turn takes a message, and the commit of its hand-over raises, although it did commit. 2. The person is told that the message failed. 3. The process records the failure, not yet as shown. 4. It stops before the second transaction. 5. The next process finds a failure that nobody seems to have been told about, and tells the person again. The first telling already had its record, so nothing excuses a second one (`NoticeOnce`) |
| `no_takenretry` | repeating the failed record of a taken message, in the drain and in the pass | 1. A running reply takes a follow-up. 2. The one attempt to record that fails. 3. The answer is shown. 4. The drain looks the follow-up up and does not record it. No step is left, and the row still says waiting (`MissRecorded`) |
| `no_workers_dark` | the same writer check as in `no_workers`, with a reader as the successor (Discord, replay on) | 1. An old release admits a message and stops. 2. The reader takes the waiting row for a writer's and records it as failed, which owes a notice of this design, instead of running it the way today's code does (`ReaderLeavesOldRows`) |
| `no_readold` | the reader's replay of an old release's waiting rows (Discord, replay on) | 1. An old release admits a message and stops. 2. The reader starts and passes the row by. No step is left, and the message waits under a dead owner (`NoStranded`) |
| `no_unsureword` | the uncertain wording for a Teams hand-over in doubt | told "failed", the process stops, the next one replays and answers (`NeverFailThenAnswer`) |
| `no_fence` | the fence, by which a process judged dead decides nothing, and `deathrule`, by which it winds down (Discord, replay on) | a process hands a message over, then loses its lock and does not notice. Its successor's card recovery reopens the message each time, and the stalled process takes it back and hands it over again, six hand-overs in all. After the sixth, the successor takes the message, but the model's six cards are used up, so it cannot hand it over. The stalled process then exits, no step is left, and the message is neither handed to a reply nor told (`HandedOrTold`). No fault is spent. The check covers that finite run; it does not show that this would go on forever |

## Replay status

Provisional. No counterexample has been replayed against code: the adapters do not call the design yet. Each broken variant above becomes a test in the change that builds the part, and each platform's change replays its configs against that platform before its switch is turned on.
