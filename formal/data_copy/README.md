# Discord copy: the lease, the marks, the walk and the read fence

Six models of the copy of a Discord server into the data store:

- `CopyLease.tla`: copying one server with pending work per source, a fenced lease, day marks,
  three positions, a deleted thread's mark, the archived listing, a deadline and two workers.
- `MarkFlush.tla`: an abstraction of the chat process's buffer for one room of one server: the
  waiting and in-flight batches counted apart, the day-count collapse, failed flushes, a crash,
  shutdown, and that an observed delete is kept; publication is the debt-checking
  `publish(complete=True)`. Not modelled, and carried by tests in
  `packages/adapters/discord/tests/test_data_changes.py` and `packages/data/tests/test_marks.py`:
  the shared pool, several rooms or servers, whole-room and deleted-thread keys, task
  cancellation, the gateway's close and the entrypoint's tasks. The model keeps an edit and a
  delete of one day apart until collapse where the code keeps the delete alone, so it bounds
  day counts, not the exact keys held.
- `RoomWalk.tla`: whole-room marks and the walk that clears them, for a room without threads.
  A whole-room delete also hides the room's threads, so its walk's end leaves it while a
  thread holds a stored day and asks Discord for the room (`Store.walk_end`); that is carried
  by tests in `packages/data/tests/test_room_readiness.py` and `test_discord_copy.py`.
- `ReadFence.tla`: a read after main withdraws or closes a server's facts, or lets them lapse,
  Demo chat turned on and off (when main counts), and the source's publication in the read's
  own check. The read opens, reads its rows, then checks once more before release; the
  clock is read after each check's statement. A loss of access that Daimon recorded before
  the last check of a read is honoured. One recorded while that last check runs, or after it,
  does not recall that one answer (`ReadFenceRelease`). What the copy holds (a message
  deleted, a day hidden, a room the copy can no longer read) is as of the statement that read
  it. The model does not carry main's
  per-room rule (`channel_rules` and the rest of main's access policy), which `read_for` reads
  at the open and again at the release; tests carry it.
- `CopyDebt.tla`: what a source owes after a refusal, and when it may say "up to date": the
  archived listing per parent room (two parents, one dropped and back, one first seen late), a
  refused re-check day, a listing that cannot page forward, a restart. Copy first, publish
  later: the source starts unreadable, copies and takes the chat
  process's marks; `publish` is a check and a commit under the work row's lock, racing the
  marks' transactions. Every `publish` of `CopyDebt` (and `PubCheck`, `PublishedAtBoundary`,
  `CanPublish`) is `publish(complete=True)`, which checks what is owed; ordinary publication
  after room readiness checks no debt and is `ReadReady`'s: `daimon sources publish` skips the
  debt check unless given `--complete`. `CopyDebt` is not a proof of the order of work
  (`choose`): its results below are about outcomes, what is owed and when a publication may
  happen, not about which unit goes next or how soon.
- `ReadReady.tla`: the reader's contract with readiness per room: a room reads when its own
  copy reached its end (`data.open_rooms`), a thread through its parent, a forum post through
  the forum's own access fact; publication keeps its lifecycle guard and its lock against mark
  writers and does not wait for the source's debts; the notice speaks only of the audience,
  and to every reader while the source's first copy is open (`StillCopying`, the code's
  `data.still_copying`: no inventory yet, a room still scanning, or the forum's first listing
  able to go on by itself). A post is found by a slice of the forum's listing before its own
  scan records a position, and no audience holds a post's own key: what the notice says of a
  post reaches a reader through its forum, and a post found and not yet recorded tells nothing
  by itself. A listing waiting out a refused whole-room delete is asked again and keeps the
  first copy open. One held (a refusal, stuck paging, no access) or in a room paused for an
  operator may never complete: it is told by its cause and does not, until a slice Discord
  answers lifts the hold. A post found once the forum was listed in full is catch-up, which
  is not told.
  Not modelled: search ranking, chunk text, more than two days, a server-wide refusal, the
  Demo chat check (modelled in `ReadFence`), the kinds of mark (the policy hides every kind
  but the ones it names), an unconfirmed no-access answer (`Refuse` confirms at once),
  access returning part way through a listing (`ForumSlice` needs access, while the code's
  slice also clears a no-access answer), or first-copy scheduling. `Retire`, `Purge` and `Resume` are the
  operator's commands (`../data_lifecycle/`): a retired source is never published again.

Run them all, or one (from the repo root):

```sh
FORMAL_CHECK_FILTER=data_copy TLA2TOOLS_JAR=~/.cache/daimon/tla/tla2tools.jar bash formal/check.sh
FORMAL_CHECK_FILTER=data_copy/RoomWalkCommitted TLA2TOOLS_JAR=... bash formal/check.sh
```

A change to a file the table below names re-checks them: `scripts/ci/plan.py formal` reads
this table, and the workflow's data copy job runs its models only then (it reports success
otherwise). Name the file of any code you map to an action here.

## What can go wrong for a person

1. A worker past its lease writes an old copy of a day over a newer one.
2. An edit made while a day is first read is never copied.
3. A new message, or a re-archived thread's new day, is never copied.
4. An archived thread is found and forgotten, or a refused listing is taken as complete.
5. A thread's days are deleted because a listing did not show it.
6. A deleted message stays readable: its mark was lost in a failed write, a collapse dropped
   "delete", a walk cleared a whole-room mark without reading every stored day or while a
   thread under the room still held one, or a refused check showed a deleted thread again.
7. The rewalk or a walk never ends.
8. A person removed from a room still reads its stored days, also across Demo chat turned off
   and on.
9. A source is published while it still owes: a delete on a day copied while unreadable shows
   its words, a mark that committed just before the publication is missed, a room refused
   part-way through the first copy, or one that left the listing or was emptied while it was
   scanned, is published without its later days or with words it no longer holds, or a daily re-check
   that fell due while the publication waited is skipped. A room Discord refused because the
   bot had just lost the whole server is published as one the bot may not read, or an empty
   copy of a server whose channels the bot cannot see is published. Or a started source is
   never copied, or a found thread the bot cannot read holds it, so it can never be published.

## Action to code

| Model action | Code |
| --- | --- |
| `Take`, `Expire` | `Store.take` (`packages/data/daimon/data/copy/lease.py`): the lease's times on the database clock, read when the statement runs |
| `Commit`, `ListCommit` (fence first) | `Store.commit_day`, `Store.listed` (`packages/data/daimon/data/copy/outcomes.py`): `Store.fence` (`packages/data/daimon/data/copy/lease.py`) first in every write |
| `NextVal` | `Store.next_seq` (`packages/data/daimon/data/copy/store.py`) before each page |
| `Observe` | `DiscordRun.inventory` lists `last_message_id` (`packages/data/daimon/data/connectors/discord**`); the last day's commit writes it (`DayWrite.head`, `packages/data/daimon/data/copy/state.py`) |
| `Respond` -2 / -3 | 10003 then `Store.delete_room`; a refusal keeps the mark (`Store.refused_mark`) and holds (`packages/data/daimon/data/copy/outcomes.py`, `packages/data/daimon/data/copy/days.py`) |
| `ListRespond` -3, `listHeld` | a refused parent or a page that cannot advance (`DiscordRun._list_parent`, `packages/data/daimon/data/connectors/discord**`); that parent's row in `data.parent_listings` owes its listing (`Store.hold_parent`, `packages/data/daimon/data/copy/outcomes.py`) |
| `ThreadNewDay`, `FoundT` | a known thread whose `last_message_id` moved is queued again (`DiscordRun._add_pending`, `packages/data/daimon/data/connectors/discord**`) |
| `Deadline`, `Crash` | `Deadline.at_boundary`, `ContinueAt` (`packages/data/daimon/data/copy/deadline.py`); a test's kill at a `PausePoint` (`packages/data/daimon/data/copy/worker.py`) |
| `MarkFlush.Change`, `StartFlush`, `FlushOK`, `FlushFails` | the chat process's `DataChanges.observe` and one server's `_attempt` (`packages/adapters/discord/daimon/adapters/discord/data_changes.py`) |
| `MarkFlush.Collapse` (`CountInFlight`) | `DataChanges._bound` and `Keys.collapse`: past `limit` day keys, waiting and being written, the waiting ones go to `room_delete` / `room_edit` (`packages/adapters/discord/daimon/adapters/discord/data_changes.py`) |
| `MarkFlush.Close`, `Exit` | `DataChanges.close`, after the gateway has closed: no more keys, the write in flight first, then what waits, until nothing is held or `close_s` (past it, a `Crash`) (`packages/adapters/discord/daimon/adapters/discord/data_changes.py`) |
| `RoomWalk.Plan` (walk start, end), `Commit` | `Store.walk_restart`, `Store.next_stored_day`, `Store.commit_day` with `walk`, `Store.walk_end` (`packages/data/daimon/data/copy/outcomes.py`, `packages/data/daimon/data/copy/next_work.py`): `walk_seq`, `walked_through`, `DELETE ... seq < walk_seq` |
| `ReadFence.MainPublish`, `HandleInPlace`, `Renew` | `AudienceSync._publish` (`packages/adapters/discord/daimon/adapters/discord/audience_sync.py`), counted read before the mark; `close_rooms(count=)` and `count_change` (`packages/core/daimon/core/stores/audience_facts.py`) on main's counter `discord_audience_state.changes` (`packages/core/alembic/versions/*_discord_audience_changes.py`) |
| `StartCounting`, `TurnOff`, `DirWrite` | the directory hook (`DirectoryHook`, `MainPublication`, `packages/adapters/discord/daimon/adapters/discord/audience_directory.py`) and `StoreDirectory`, which implements it (`packages/adapters/discord/daimon/adapters/discord/directory_store.py`): counting, once started, goes on; the switch is read in the write's transaction (`publish_discord_directory`, `packages/core/daimon/core/directory/discord.py`) |
| `ReadBuild`, `ReadOpen`, `ReadRows`, `ReleaseFetch`, `ReadRelease` | `build_audience` (`packages/core/daimon/core/directory/audience.py`); `read_for`: `main_set`, the rows, `check_release` (`packages/data/daimon/data/store/read.py`); every statement under `data.ctx_row()` (`packages/core/alembic/versions/*_directory_fence.py`) |
| `CopyDebt.StartRun` (rows), `Tick` | `Store.parent_rows` (a row per parent in the inventory, `packages/data/daimon/data/copy/outcomes.py`); `Tick` is the clock passing `rewalk_due_at`, which `debts` reads (`packages/data/daimon/data/copy/publication.py`) |
| `CopyDebt.Plan` StartDaily | `Store.start_daily` (`packages/data/daimon/data/copy/outcomes.py`): `due` on every row and the re-check under way, in one fenced write |
| `CopyDebt.Plan` list, `Respond`, `Commit` found / stuck / refused | `DiscordRun._list_parent` (`packages/data/daimon/data/connectors/discord**`): `Store.db_now` just before the first request; found threads written page by page (`Store.add_pending`), then the parent's row (`Store.listed`; threads before the mark, as `CopyLease`'s `MarkFirst` requires); `Store.hold_parent` (`packages/data/daimon/data/copy/outcomes.py`) |
| `CopyDebt.Plan` check | `DiscordRun._check_parent`: `GET /channels/{id}` for an owed parent missing from the inventory (`packages/data/daimon/data/connectors/discord**`) |
| `CopyDebt.Commit` refused re-check day | `Store.commit_day` with `refused` (`days.write_day`, `packages/data/daimon/data/copy/days.py`): the day's mark and nothing else, in the transaction whose stamp moves the re-check past the day (`Store._stamp`, `packages/data/daimon/data/copy/lease.py`) |
| `CopyDebt.ServerRefused`, `Stop`, `Confirm`, `StartRun` (r recorded, `rLH`), `EndRun`, `RDone`, `Reached` | Discord's 50001 or 50013 to a server-wide question (`DiscordRun._server`: the inventory, and the bot's own member just before the first copy's end): `Store.cannot_read_server`, the source stopped (`server_cannot_read`) and each `unconfirmed` room or thread `scanning` again; answered, `Store.inventory` lifts the stop, confirms every `cannot_read` end, records the server's count of channels that hold messages and each room of the inventory `scanning` while the first copy runs; while a room holds an `unconfirmed` answer the order of work asks the bot's own member first, then `Store.confirm` confirms every `cannot_read` end (`packages/data/daimon/data/copy/outcomes.py`); the source is still copying while a room is `scanning` or `unconfirmed` (`data.still_copying`); the order of work scans every `scanning` room by its record, listed or not, and the pass for new messages each `scanned` room short of its listed head (`choose`, `packages/data/daimon/data/copy/order.py`), for both runners |
| `CopyDebt.RespondRoom`, `CommitRoom`, `RecHead` | `DiscordRun._scan` in order (`packages/data/daimon/data/connectors/discord**`); `Store.refused_mark` before anything moves; `Store.commit_day`, whose scan step with the room's last day records it `scanned` with the newest message it proves (`DayWrite.head`: after this run's inventory and read to the room's end, the greater of the listed head and the newest read); Discord's 50001 or 50013 for a room or thread (`DiscordRun._cannot_read`, from every read of it): `Store.cannot_read`, `cannot_read` with its reason, `unconfirmed` when it changed into it, its refused `room_edit` mark, its `scanned_head` kept (`packages/data/daimon/data/copy/outcomes.py`) |
| `CopyDebt.RowsOwe` (a cannot room's marks, `rUnc`, `tUnc`), `RScanNow` after the first copy | `read_marks` and `debts` (`packages/data/daimon/data/copy/publication.py`): a `cannot_read` room's marks are in neither a run's work nor `debts`, and `data.due_sources` (`packages/core/alembic/versions/*_copy_work.py`) does not count them; an `unconfirmed` row is owed; `Store.next_daily` skips the room; the pass for new messages reads a listed room the bot could not read, or one short of its listed head, once a pass (`Store.new_pass`) |
| `CopyDebt.PendNow`, `RetryNow`, `Commit` (a thread's no-access, a listing's found set) | `PENDING` (`packages/data/daimon/data/copy/publication.py`): a pending thread that is `cannot_read` is not owed, and `data.due_sources` does not count it; the runner reads it again after the found threads, and a listing finds it again (`packages/data/daimon/data/connectors/discord**`); a thread's no-access answer to the daily re-check writes its pending row in the transaction whose stamp moves the re-check past the day (`Store.cannot_read` with `again`, `packages/data/daimon/data/copy/outcomes.py`); only a pending thread's scan, at its last day, consumes the pending row and records the thread `scanned` with its head, never a mark's day or the re-check's (`days.write_day`, `packages/data/daimon/data/copy/days.py`) |
| `CopyDebt.Plan` (its order), `NextRecheck` | `choose` (`packages/data/daimon/data/copy/order.py`), for both runners: due marks first, at most `MARK_CAP` in a row, then by turns the first copy's list (its rooms, each owing parent's listing, the check of one missing from the inventory, found threads), the pass for new messages and the daily re-check with the slow sweep; `Store.next_daily` (`packages/data/daimon/data/copy/next_work.py`) skips a room or thread that is `cannot_read` |
| `CopyDebt.UpToDate`, `Owes`, `rcDue`, `RowsOwe` | `debts` (`packages/data/daimon/data/copy/publication.py`), the one read of what is owed, by `Store.owed`, `daimon sources status` (`state_of`, `packages/data/daimon/data/sources/status.py`) and `publish`; a rewalk under way (`rewalk_room` set), or due and not started (`rewalk_due_at` passed), is owed; so is a stopped source (`server_cannot_read`) |
| `CopyDebt.PubCheck` (`NoneRead`, `chan`, `tSc`) | `Debts.publishable` (`packages/data/daimon/data/copy/state.py`): no publication once the first copy ended while the last inventory counted a channel that holds messages (`server_channels`, the model's `chan`) and no room's or thread's position is `scanned` (`rst`, `tSc`); `Debts.stop_line` says why |
| `CopyDebt.StartRun` with `ScheduleOnlyPublished` FALSE | `data.due_sources` (`packages/core/alembic/versions/*_copy_work.py`): started and published sources |
| `CopyDebt.ChatEvent`, `MarkStart`, `MarkCommit` | the chat process's `write_marks` (`packages/data/daimon/data/marks.py`): `hold_work` holds the work rows FOR KEY SHARE in the statement that finds the sources, the marks are inserted in key order and committed, each lock waiting at most `lock_wait_ms` (2 s) |
| `CopyDebt.PubCheck`, `PubCommit`, `Free` | `publish(complete=True)` (`packages/data/daimon/data/copy/publication.py`): the work row FOR UPDATE, `debts`, the UPDATE of `publication`, in one read committed transaction; the worker's writes start with `Store.fence`'s UPDATE of the same row (`packages/data/daimon/data/copy/lease.py`) |
| `CopyDebt.PubBegin`, `ClockAtStart` | `debts` (`packages/data/daimon/data/copy/publication.py`) compares the re-check's due time with `clock_timestamp()`, read once `publish` holds the work row, not the transaction's start |
| `MarkFlush.Publish`, `DropUnpublished` | `publish(complete=True)` (`packages/data/daimon/data/copy/publication.py`), published only when no mark is owed; ordinary `publish` is `ReadReady.Publish`. Marks are written for started and published sources alike |
| `ReadFence.Publish`, `ReadOpen` (`pub`) | `publish` (`packages/data/daimon/data/copy/publication.py`); `data.ctx_acls()` (`packages/core/alembic/versions/*_data_store.py`) hides an unpublished source inside the read's own transaction |
| `ReadReady.Read` (both readers), `Complete`, `Shown` | the `records` and `chunks` policies, `data.open_rooms`, `data.room_state`, `data.parent_state` (`packages/core/alembic/versions/*_room_readiness.py`) and `data.coverage()`, whose `copying` is `data.still_copying` alone (`packages/core/alembic/versions/*_first_copy_notice.py`); `read_demo` asks `coverage` before and after the content (`packages/data/daimon/data/read_tool.py`); the tool puts the notice after the records (`packages/adapters/mcp/daimon/adapters/mcp/tools/demo_workspace.py`) |
| `ReadReady.Publish` | `publish` (`packages/data/daimon/data/copy/publication.py`): the work row FOR UPDATE, then `published` only from `started`; no read of `debts` unless `complete` |
| `ReadReady.ForumRefuse`, `ForumFail`, `ForumOk` | `Store.hold_parent` with `no_access`, kept by every other failure, and `Store.listed`, which alone clears it (`packages/data/daimon/data/copy/outcomes.py`), from `DiscordRun._list_parent` and `_check_parent` (`packages/data/daimon/data/connectors/discord**`) |
| `ReadReady.Inventory`, `ForumSlice`, `ForumHold`, `ForumDue`, `ForumPause`, `DeleteWaited`, `ListingRuns`, `StillCopying` | the inventory's `parent_rows` and `new_due_at`; `Store.add_pending` and `Store.list_slice` (`packages/data/daimon/data/copy/outcomes.py`); `Store.hold_parent` without a no-access answer; a listing owed again (`due`); a mark paused for an operator (`data.room_paused`) and a refused whole-room delete's wait; `data.listing_hold`, which `copy_more` and `data.due_sources` ask, and `data.still_copying` (`packages/core/alembic/versions/*_first_copy_notice.py`) |
| `CopyDebt` `Margin` | `LISTING_MARGIN` (`packages/data/daimon/data/copy/state.py`): a listing from the mark asks from the mark less the margin |
| `DeleteReview.Stage` | `review.stage` (`packages/data/daimon/data/copy/review.py`), from every removal Discord's answer implies, in that removal's fenced write: `days.write_day` and `days.forget_room` (`packages/data/daimon/data/copy/days.py`); a candidate with a fresh staging number, a `review` mark through `hold_for_review` (`packages/data/daimon/data/marks.py`), and the baseline (`source_work.high_water`, `packages/core/alembic/versions/*_delete_review.py`) raised to the stored count once |
| `DeleteReview.Restore` | `review.restore` inside `days._put_day` (`packages/data/daimon/data/copy/days.py`): a day a read finds is written under the scrub gate, and its candidate, approvals and `review` mark go in that transaction |
| `DeleteReview.PlanSettle`, `CommitSettle` | the `review_settle` step (`choose`, `packages/data/daimon/data/copy/order.py`), offered once nothing else is due and while `data.deletable_days` names a day (`Store.next_review`, `packages/data/daimon/data/copy/next_work.py`); `Store.review_settle` (`packages/data/daimon/data/copy/outcomes.py`): fenced and retried, `review.settle` takes the work row FOR UPDATE, which holds back the chat process's mark writer, then picks a batch of at most `SETTLE_BATCH` and removes it in one statement, so the days no approval names and no mark waits on, and the limit over every unapproved held day (`data.within_limit`), are decided where they are removed |
| `DeleteReview` `DeleteOn` | `HELD_DELETION` (`packages/data/daimon/data/copy/review.py`), read through `deletion_on` first by `settle`, `settle_due` and `approve_delete`; this release ships it off, so the steps it guards below do not run |
| `DeleteReview.Review`, `Approve` | `review_set` and `approve_delete` (`packages/data/daimon/data/copy/review.py`), from `daimon sources review` and `approve-delete` (`packages/data/daimon/data/sources/review.py`): the work row FOR UPDATE, the source's state read on its own, the digest of every (record, staging number) pair recomputed |
| `DeleteReview.ReRead` | the `review_read` step, one approved day a unit (`review.to_confirm`, `DiscordRun._read_held`, `packages/data/daimon/data/connectors/discord**`), for a day no other mark is on and not yet read in this lease: found, written back by `Store.commit_day`; gone, `Store.review_gone` confirms the approval for this lease (`confirmed_in`); refused, `Store.review_refused` counts it on the day's `review` mark |
| `DeleteReview.DeleteApproved` | the same statement of `review.settle` (`packages/data/daimon/data/copy/review.py`): the days `data.deletable_days` names as confirmed in this lease with no mark since, with the days the limit takes, removed in id order, and the baseline lowered by the approved ones; `Store.review_gone` (`packages/data/daimon/data/copy/outcomes.py`) runs it in the write that confirms a day, so a confirmed day goes in its own read's unit |
| `DeleteReview.Reappear`, `MarkGone`, `Take`'s change | the chat process's mark on a day (`write_marks`, `packages/data/daimon/data/marks.py`), read before the held days' units; a day shown again between runs is read again because the new lease has no confirmation |
| `DeleteReview.Take` (`ReviewIsOrdinaryMark` FALSE) | `read_marks` sets `review` aside (`HELD_KINDS`, `packages/data/daimon/data/copy/publication.py`); only `review.restore`, `review.remove_days` and a purge's last step (`lifecycle.purge`, which retires the whole copy and is not modelled) delete a `review` mark |

## Constants and scaling

| Constant | Model | Production |
| --- | --- | --- |
| Rooms | a channel and one archived thread (CopyLease); two parents with a thread each, and a channel of two days in the publish configs (CopyDebt); one room (the others) | thousands |
| Days | 2 (CopyLease, MarkFlush), 3 (RoomWalk) | years |
| Workers | 1 or 2 (CopyLease), 1 (RoomWalk) | any |
| Units a run may do | 1-2 | `RUN_BUDGET` 600 s |
| Events | 1-3 | unbounded |
| Crashes, deadlines, expiries, refusals, failed flushes | 0-2 each | unbounded |
| Changes to the first copy's room or server (listing, access, a new day, emptied, its newest message deleted), or to a thread's access | 0-2 (CopyDebt) | unbounded |

## Properties

| Name | Meaning |
| --- | --- |
| `LostLeaseCommitsNothing` | no commit by a run whose lease number is no longer current |
| `ConsumedMarkerHeld` | a consumed day mark's day was read again after the mark |
| `NoHistorySkipped` | with nothing pending, held or due (including the daily listing after a re-archive), every stored day equals Discord |
| `ThreadNeverLost` | a listed archived thread is pending or scanned |
| `NoDeleteWithoutEvidence` | nothing alive in Discord is deleted |
| `DeletedThreadHidden` | a deleted thread's mark, once written, hides its days until 10003 removes them |
| `DeleteKept` (MarkFlush) | an observed delete is in memory or committed as a hiding mark until the day is read again |
| `BoundedMemory` (MarkFlush) | at most `Limit` day keys waiting and being written together, besides one whole-room key |
| `CleanExitLosesNothing` (MarkFlush) | a delete the process observed is not lost at a clean exit, only at a crash or past the shutdown deadline |
| `DeleteHidden` (RoomWalk) | a stored day older than a marked delete is hidden by its own or the room's delete mark |
| `NoReadAfterMainHandled` | a read whose check runs after main's commit is not authorised |
| `NoReleaseAfterLapse` (ReadFence) | no read releases rows when a statement of it found main's facts lapsed |
| `PublishedAtBoundary` (CopyDebt) | when the publication commits, the first copy is complete (each of its rooms stored as Discord holds it through the head the run that ended it listed, or ended by Discord's no-access answer to that room, not the bot's loss of the server, with its stored days hidden), some room was read if the server has a channel, no thread ended by the server's loss is taken as the thread's own, the source is not stopped, nothing committed before it is owed, no re-check was owed at its check's instant, and every change whose mark write had started is read or marked |
| `ShownDeleteKept` (MarkFlush) | while the source is readable, an observed delete is hidden by a mark or still in memory |
| `HeadProven` (CopyDebt) | every day of a `scanned` room up to the head it recorded is stored |
| `CanPublish` (CopyDebt) | liveness: a started source copies until it could be published, or a debt waits on a parent the bot cannot read, or the bot cannot see the server |
| `Heals` (CopyDebt) | liveness: a thread the bot cannot read, once it may read it for good, is read again, but one held only by a mark (see "Not modelled") |
| `FirstReadWaitsForMain` (ReadFence) | witness: an authorised read comes from a main publish after the publication |
| `RewalkFinishes`, `RoomMarkCleared` | liveness, under the assumptions below |
| `LimitSurvivesContinuation` (DeleteReview) | across runs, restarts and lease owners, the days gone from the store without an operator never pass the limit measured from the source's size |
| `ApprovalOnlyWhatShown` (DeleteReview) | every day removed on an approval was named by one, with the staging number it carried |
| `WrongDeletesBounded` (DeleteReview) | an approval never adds to the days Discord still has that wrong evidence can remove |
| `ApprovalDeletesOnlyGone` (DeleteReview) | a day removed on an approval is one Discord no longer has: each is read again in the lease that removes it, with no mark since |
| `KeptWhileOff` (DeleteReview) | with deletion off, the store keeps every day it ever stored |
| `SettleSkipsApproved` (DeleteReview) | the limit never removes a day an approval names |
| `StagedIsHidden`, `ReviewNeverReopens` (DeleteReview) | a held day is hidden, and shows again only when a fresh read finds it |

## Results (TLC 1.7.4, `-workers 1`)

| Config | Verdict | Distinct states | Shows |
| --- | --- | --- | --- |
| `CopyLeaseTwoWorkers` | clean | 10,401,932 | the design: 2 workers, 1 event, a crash, an expiry, a refusal |
| `CopyLeaseOneWorker` | clean | 2,676,284 | the design: 2 events, a crash, a deadline, a refusal |
| `CopyLeaseProgress` | clean | 46,335 | the rewalk finishes across continuations |
| `CopyLeaseNoFence` | violates `LostLeaseCommitsNothing` | 1,314 | a write that does not check the lease number |
| `CopyLeaseStaleOverwrite` | violates `ConsumedMarkerHeld` | 11,117 | the same, as an old day over a newer one |
| `CopyLeaseDropUnstored` | violates `NoHistorySkipped` | 4,309 | marks dropped for days not yet stored |
| `CopyLeaseConsumeAll` | violates `ConsumedMarkerHeld` | 431 | a commit that consumes every mark of its day |
| `CopyLeaseEarlyHead` | violates `NoHistorySkipped` | 2,500 | the room head written before its days |
| `CopyLeaseMarkFirst` | violates `ThreadNeverLost` | 72 | the listing mark before found threads |
| `CopyLeaseAbsenceDeletes` | violates `NoDeleteWithoutEvidence` | 129 | absence from a listing taken as deletion |
| `CopyLeaseRestartRewalk` | violates (liveness) | 16,823 | a rewalk that restarts at each take |
| `CopyLeaseOverlapWitness` | violates `NoOverlap` | 89 | witness: a slow run and the next overlap |
| `CopyLeaseGoneRefused` | violates `DeletedThreadHidden` | 6,834 | a 403 on a deleted thread clears its mark |
| `CopyLeaseListRefused` | violates `ThreadNeverLost` | 1,124 | a refused listing moves the mark |
| `CopyLeaseKnownSkipped` | violates `NoHistorySkipped` | 19,572 | a known thread whose head moved is skipped |
| `MarkFlush` | clean | 210,830 | the buffer of one room: failed flushes, overflow, a crash, shutdown, `publish(complete=True)` at any point; not the entrypoint, the pool or many rooms |
| `MarkFlushDropFailed` | violates `DeleteKept` | 144 | a failed batch dropped |
| `MarkFlushCollapseEdit` | violates `DeleteKept` | 18 | overflow collapses to an edit |
| `MarkFlushPendingOnlyLimit` | violates `BoundedMemory` | 93 | the limit counts only what waits, not the batch in flight |
| `MarkFlushExitDropsInFlight` | violates `CleanExitLosesNothing` | 549 | shutdown exits once nothing waits, dropping the batch in flight |
| `MarkFlushWindow` | violates `HiddenFromEvent` | 5 | witness: hiding starts at the mark's commit |
| `MarkFlushCrash` | violates `NoCrashLoss` | 32 | witness: a delete lost with the process |
| `MarkFlushDropUnpublished` | violates `ShownDeleteKept` | 481 | marks dropped while the source is unreadable |
| `RoomWalk` | clean | 168,452 | the design: out-of-order days, continuations, a second mark |
| `RoomWalkProgress` | clean | 1,172 | the walk finishes across continuations |
| `RoomWalkCommitted` | violates `DeleteHidden` | 12,796 | a walk up to the scan position only |
| `RoomWalkAnySeq` | violates `DeleteHidden` | 47,508 | the walk's end clears a newer mark |
| `RoomWalkNoReset` | violates `DeleteHidden` | 66,646 | a restarted walk resumes where it got to |
| `RoomWalkInMemory` | violates (liveness) | 1,066 | the walk's position in the run's memory |
| `ReadFence` | clean | 4,840,102 | the design: open, rows and release, a lapse, counting on and off, publication |
| `ReadFenceFromPublish` | clean | 1,630,520 | the alternative: counting starts at publication; `FirstReadWaitsForMain` holds |
| `ReadFenceFirstRead` | violates `FirstReadWaitsForMain` | 5,355 | witness: the design's first read after publish uses the directory already live |
| `ReadFenceNone` | violates `NoReadAfterMainHandled` | 17,781 | the slice's directory check alone |
| `ReadFenceMainToday` | violates `NoReadAfterMainHandled` | 15,255 | main before the counter: a close in place writes nothing |
| `ReadFencePublishFirst` | violates `NoReadAfterMainHandled` | 12,517 | publishing from a main read made before counting |
| `ReadFenceStopCounting` | violates `NoReadAfterMainHandled` | 40,010 | counting stops when Demo chat is turned off |
| `ReadFenceNoRelease` | violates `NoReleaseAfterLapse` | 88,825 | a direct entry with main bound: no check after the rows |
| `ReadFenceSampleFirst` | violates `NoReleaseAfterLapse` | 381,669 | the release's time taken before its statement |
| `ReadFenceRelease` | violates `NoReleaseAfterMainHandled` | 190,571 | witness: main's commit between the release's statement and its return |
| `ReadFenceBoundary` | violates `NoReadAfterDiscord` | 89,086 | witness: Discord's event to main's commit |
| `CopyDebt` | clean | 7,100,793 | the design: 2 parents, 1 event, 3 moves, a refusal, a stuck listing, a crash, a tick, Discord's clock 2 behind, margin 2, publish at any point |
| `CopyDebtDelete` | clean | 9,250,501 | the same with a deleted parent, 2 moves, 2 refusals and no stuck listing |
| `CopyDebtPublish` | clean | 929,557 | publish against 2 of the chat process's marks, a move, a refusal, a crash, a tick at any moment, and the first copy's room |
| `CopyDebtPublishRoom` | clean | 2,637,258 | the same with one mark and one change: the room out of the listing, its access or the server's lost, a new day, emptied, or its newest message deleted |
| `CopyDebtRoomBack` | clean | 3,510,646 | one mark, a move, a crash and two changes: the room out of the listing and back, its access or the server's lost and back, a new day |
| `CopyDebtRoomBackRefused` | clean | 1,191,541 | the same with a refusal in place of the move |
| `CopyDebtProgress` | clean | 645,936 | every debt on a readable parent is paid (`Settles`), with a stuck listing |
| `CopyDebtProgressDelete` | clean | 1,071,395 | the same with a deleted parent and no stuck listing |
| `CopyDebtPublishProgress` | clean | 672,053 | `Settles` and `CanPublish` with a mark from the chat process, a move and a change to the first copy's room |
| `CopyDebtPublishProgressMoves` | clean | 180,680 | the same with two moves and no change to the room |
| `CopyDebtGlobalMark` | violates `ThreadNeverLost` | 630 | one listing mark for the source, complete over the current inventory |
| `CopyDebtNewFromMark` | violates `UpToDateIsTrue` | 189 | a parent first seen late taken as listed through now |
| `CopyDebtRefusedDay` | violates `UpToDateIsTrue` | 2,075 | a refused re-check day passed with no mark |
| `CopyDebtHeldBit` | violates `UpToDateOwesNothing` | 57 | status from the last run's stored result |
| `CopyDebtNoMargin` | violates `ThreadNeverLost` | 1,033 | the listing asks from the mark with no margin for Discord's clock |
| `CopyDebtPublishUnlocked` | violates `PublishedAtBoundary` | 46 | publish's check holds no lock against the mark writer |
| `CopyDebtDropUnpublished` | violates `PublishedAtBoundary` | 40 | marks dropped while the source is unreadable |
| `CopyDebtShadowIdle` | violates `CanPublish` | 1 | the worker schedules only published sources |
| `CopyDebtPublishClockAtStart` | violates `PublishedAtBoundary` | 101 | publish's check reads the re-check's due time by its transaction's start |
| `CopyDebtFirstCopyRefused` | violates `PublishedAtBoundary` | 67 | the first copy ends with a refused room not scanned to its head |
| `CopyDebtInferFromInventory` | violates `PublishedAtBoundary` | 157 | the first copy ends over the inventory as it now is, after a room it started left it |
| `CopyDebtInferEmpty` | violates `PublishedAtBoundary` | 197 | a room with a position and no newest message taken as scanned |
| `CopyDebtCannotReadAny` | violates `PublishedAtBoundary` | 43 | any refusal, not only Discord's no-access answer, ends a room as cannot-read |
| `CopyDebtScannedAnyHead` | violates `PublishedAtBoundary` | 21,439 | a scanned room counts as done whatever head the run's inventory lists |
| `CopyDebtNoneRead` | violates `PublishedAtBoundary` | 571 | an empty inventory of a server with channels publishes: only the rooms recorded count |
| `CopyDebtServerEndsRooms` | violates `PublishedAtBoundary` | 1,047 | a server-wide no-access answer ends every room as cannot-read |
| `CopyDebtNoServerCheck` | violates `PublishedAtBoundary` | 8,752 | the first copy ends with no server-wide question just before |
| `CopyDebtCheckNoRevert` | violates `PublishedAtBoundary` | 14,523 | a refused question stops the source and leaves the no-access ends as they are |
| `CopyDebtRevertSameRun` | violates `PublishedAtBoundary` | 16,835 | only the refused run's no-access ends go back |
| `CopyDebtServerBackAnyTime` | violates `PublishedAtBoundary` | 8,880 | witness: the bot leaves and returns between two server-wide questions |
| `CopyDebtThreadCannot` | clean | 7,064 | a found thread the bot loses and gets back: `Settles`, `CanPublish`, `Heals` |
| `CopyDebtThreadPendingOwed` | violates `CanPublish` | ~6,420 | a found thread the bot cannot read keeps its row owed |
| `CopyDebtThreadNeverRetried` | violates `Heals` | ~6,327 | a found thread the bot cannot read is never read again |
| `CopyDebtRecheckNoPending` | violates `Heals` | ~6,976 | a thread the daily re-check cannot read gets no found row and is never read again |
| `CopyDebtHeadNotEnd` | violates `HeadProven` | 5 | a page short of the room's end records the listed head |
| `CopyDebtHeadAfter` | violates `HeadProven` | 84 | the head is the pointer read after the scan's last page |
| `CopyDebtHeadRead` | violates `CanPublish` | ~347 | the head is the newest message read; Discord's pointer stays on a deleted one |
| `ReadReady` | clean | 1,250,708 | the design: each room by its own position, a forum post by the forum's fact, publish under its guard and lock, two readers, two audiences |
| `ReadReadyOpenWaits` | clean | 1,068,168 | the alternative: a room opens only with no mark writer of it in flight (`OpenOrdered` holds) |
| `ReadReadySourceFlag` | clean | 1,250,708 | readiness from the source-wide first-copy flag: safe |
| `ReadReadyHealthyOpens` | clean | 584 | liveness: a finished room opens beside one refused for ever |
| `ReadReadyPostOpens` | clean | 2,864 | liveness: a forum post opens from the forum's own fact |
| `ReadReadyOpenWindow` | violates `OpenOrdered` | 9,238 | witness: a room opening after publication with a mark writer in flight |
| `ReadReadyEarlyScanned` | violates `NoReadBeforeEnd` | 1,030 | `scanned` written before the room's last day |
| `ReadReadyMissingOnReader` | violates `NoReadBeforeEnd` | 32 | the rule missing on one reader |
| `ReadReadyNoParent` | violates `NoChildOfUnreadable` | 29,386 | a thread ready without its parent's state |
| `ReadReadyForumClearedByFailure` | violates `NoChildOfUnreadable` | 51,630 | an ordinary failure of the forum's listing clears its no-access fact |
| `ReadReadyPublishAnyState` | violates `NeverOpenedWhenClosed` | 56 | publish without the lifecycle guard |
| `ReadReadyNoResumeReset` | violates `NoUnmarkedSeen` | 74,511 | a resume that keeps the old positions |
| `ReadReadyPublishUnlocked` | violates `PublishOrdered` | 7,984 | publish without the work row's lock overtakes a mark writer |
| `ReadReadyAskerNotice` | violates `NoticeWithinAudience` | 10 | a notice scoped to the asker names a room of nobody else's |
| `ReadReadyRecordsNotice` | violates `NoticeHonest` | 630 | a notice from the records misses a room never found |
| `ReadReadyNoFirstCopyNotice` | violates `NoticeWhileFirstCopy` | 334 | a notice from the audience's rooms alone: silent to a complete audience while the first copy is open |
| `ReadReadyListingNotFirstCopy` | violates `NoticeWhileListing` | 2,671 | a forum's first listing left out of the first copy: the recorded channel is scanned, a post the listing found has no position, and a reader of the forum is told nothing |
| `ReadReadySourceFlagStuck` | violates `HealthyOpens` | ~584 | readiness from the source flag: a finished room never opens beside a stuck one |
| `ReadReadyPostNeedsParent` | violates `PostOpens` | ~2,864 | a post waits for a scan position its forum never has |
| `DeleteReviewOff` | clean | 4,007 | what this release ships, deletion off: every day held is kept, nothing is removed or approved (2 takes, 1 staging, a day shown again once) |
| `DeleteReviewOffDirect` | violates `KeptWhileOff` | 13 | deletion off, but evidence deletes at once |
| `DeleteReview` | clean | 1,164,723 | later release, deletion on: the rule over runs, restarts and lease owners (2 takes, 1 staging, a day shown again once) |
| `DeleteReviewRestage` | clean | 3,634,808 | later release, deletion on: an approval of one staging never covers the next (1 take, 2 stagings) |
| `DeleteReviewDirect` | violates `LimitSurvivesContinuation` | 37 | later release, deletion on: evidence deletes at once |
| `DeleteReviewPerRun` | violates `LimitSurvivesContinuation` | 21,688 | later release, deletion on: the baseline taken at each run: two runs empty the source |
| `DeleteReviewQuietResets` | violates `LimitSurvivesContinuation` | 16,679 | later release, deletion on: the baseline taken again after a quiet window: each window halves the copy |
| `DeleteReviewOrdinaryMark` | violates `ReviewNeverReopens` | 87 | later release, deletion on: a hold consumed at a run start like an edit mark: a deleted room reads again |
| `DeleteReviewByCount` | violates `ApprovalOnlyWhatShown` | 6,385 | later release, deletion on: an approval by count covers days staged after the operator looked |
| `DeleteReviewByDay` | violates `ApprovalOnlyWhatShown` | 24,693 | later release, deletion on: a day restored and staged again goes under the old approval |
| `DeleteReviewNoReconfirm` | violates `WrongDeletesBounded` | 1,531 | later release, deletion on: no fresh read before the delete removes days Discord still has |
| `DeleteReviewBigCap` | violates `LimitSurvivesContinuation` | 484 | later release, deletion on: "200 or a tenth" alone: a source under 200 days loses everything |
| `DeleteReviewNoFence` | violates `LimitSurvivesContinuation` | 21,289 | later release, deletion on: a stale worker's plan commits after a lease change |
| `DeleteReviewStaleConfirm` | violates `ApprovalDeletesOnlyGone` | 12,992 | later release, deletion on: a confirmation that outlives its lease and later marks: a day Discord shows again is deleted |
| `CopyLeaseLarge` | no violation; stopped at 1,500 s, before the refusal actions were added | over 56,000,000 at depth 41 | not exhaustive, not registered |

The configs split their bounds so that each runs in under about 5 minutes on one worker. No
config has two of the chat process's marks with a change to the first copy's room, a move and
a refusal together with two changes to the room, two refusals with a stuck listing, or three
moves with two refusals; no liveness config has a stuck listing and a deleted parent together.

## Counterexamples in plain words

### The lease and the marks

- NoFence, StaleOverwrite: a worker past its lease commits an old day over a newer one.
  Forced: every write starts with the fenced lease update.
- DropUnstored: an edit during a day's first read is dropped. Forced: marks kept unstored.
- ConsumeAll: a commit consumes a mark newer than its read. Forced: consume by sequence.
- EarlyHead: the head written first; a new message is never copied. Forced: head with the
  last day.
- MarkFirst: the listing mark moves before found threads. Forced: threads first.
- AbsenceDeletes: a listing that omits a thread deletes it. Forced: only 10003 deletes.
- RestartRewalk: the rewalk restarts at each take. Forced: its own position.

### Refusals, the walk and the read fence

Each counterexample, and the change it forced:

- The first CopyLease design with refusals broke, in both design configs: a copied thread
  gains a day and is re-archived; the next daily listing is refused; the rewalk finishes
  without it; the source looks up to date and the day is never copied. Forced: an incomplete
  listing is held work (`listHeld`), retried by the next run, and the source is not up to date
  while it is held.
- The first ReadFence on/off design broke: a read is built while on; the feature goes off; the
  directory is withdrawn and counting stops; main closes bob's room in place and writes
  nothing; the read's check compares equal marks and passes. Forced: the check includes the
  directory's own generation (the slice's `open_read` already checks it; the model lacked it).
  With it, a fence on the directory's recorded mark is equivalent to the fence on the
  audience's, so an earlier `ReadFenceOnDirectory` is dropped.
- With strict refusal the directory has no withdrawal of its own, and counting never stops
  once started: StopCounting shows why (off, a change closed in place moves no mark, on
  again, and the read passes on the directory's old set). NoRelease and SampleFirst show
  the release's two parts: a read that lapses after its open, and a release that judges
  freshness on a time taken before its statement.
- GoneRefused: a 403 when confirming a deleted thread clears its mark. Forced: 403 keeps it.
- ListRefused: a refused first listing moves the mark; the thread is never found. Forced: the
  mark moves only after a complete listing.
- KnownSkipped: a known, re-archived thread's new day is never read. Forced: queue it again
  when its last message id moved.
- DropFailed: a failed flush drops an old delete for good. Forced: keep and merge.
- CollapseEdit: overflow keeps only "edit"; a delete never hides. Forced: delete wins.
- RoomWalkCommitted: a day mark stores day 3 before the scan reaches it; a room_delete walk
  covers days up to the scan position, clears, and stale day 3 shows. Forced: every stored day.
- AnySeq, NoReset: a second mark during a walk is cleared, or the restart skips walked days.
  Forced: clear by sequence; a restart reads from the first day.
- InMemory: one unit a run never finishes the walk. Forced: `walked_through` persisted.
- PublishFirst, StopFirst: an in-place change while not counting leaves equal marks. Forced:
  count before the first publication; withdraw before counting stops.

### What a source owes

A refusal leaves a durable debt for the exact thing refused, and a source is up to date only
when it owes nothing. The design passed at its first check; each
older design fails for its own reason:

- GlobalMark: during the first copy, parent p2 drops out of the inventory after p1's listing
  starts; p1's listing then completes the pass over the inventory as it now is, and the one mark
  for the source moves past p2's thread, which no listing ever found. A refused parent that
  drops out, then returns, is the same mechanism. Forced: a row per
  parent; only that parent's complete listing or 10003 clears its debt.
- NewFromMark: p2 is first readable after the first copy and starts as listed through now; the
  source shows up to date and p2's archived thread is never copied. Forced: a new parent owes a
  full listing.
- RefusedDay: an edit made while the chat process was down; the daily re-check of its day
  answers 403 and moves on with no mark; the source shows up to date with the old words.
  Forced: the refused day is marked in the transaction that moves the re-check past it.
- HeldBit: the daily tick lands during a run, after that run listed p1; the run ends with no
  refusal and stores "done"; the source shows up to date while p1's daily listing is owed. A
  stored result cannot see a debt that arises during its run. Forced: status is worked out
  from what is owed.

Then the code broke the model's first design. The model had one clock; the code compares the
listing's mark, from the database's clock, with Discord's `archive_timestamp`. With Discord's
clock behind, a thread re-archived after the first copy carries a timestamp before the old mark,
and the next listing from the mark never asks for it (`CopyDebtNoMargin`: Discord 2 behind, no
margin). Forced: two clocks in the model, and a listing asks from the mark less a margin at least
the clocks' difference. Re-found threads are requeued only when their head moved.

Then the model caught the code: `UpToDate` needs no daily re-check under way, but the first
`owed` and `status` ignored a running rewalk, so a source read "up to date" halfway through it.
Fixed: a rewalk under way is owed; the rewalk continuation test asserts the status at each step
and fails without the fix.

### Copy first, publish later

Each older design fails:

- DropUnpublished (CopyDebt and MarkFlush): a started source copies a day; Discord deletes a
  message on it; the chat process writes no mark because the source is not published; nothing
  is owed, so `publish` succeeds and the deleted words are readable. In CopyDebt the day is
  outside every re-check that follows. Forced: marks for every source that copies.
- PublishUnlocked: the first copy is done; the chat process starts its mark write; `publish`
  checks and sees no mark; the mark commits; the publication commits. The source is published
  owing a mark committed before it. Forced: every debt writer holds the work row, and
  `publish` takes it FOR UPDATE before it reads what is owed. The worker's writes already
  did, through the fence's UPDATE; the chat process's write takes FOR KEY SHARE.
- ShadowIdle: a started source is never scheduled, so it never copies and never becomes
  publishable. Forced: `data.due_sources` takes started sources.
- PublishClockAtStart: the copy is done and owes nothing; `publish`'s transaction starts and
  waits for the work row; the daily re-check falls due; `publish` gets the row and compares
  the due time with its transaction's start, sees nothing owed, and commits. The source is
  published owing the re-check. The first model let the tick happen only while nobody held the
  work row, and the tick itself set every parent's listing due, so it could not see this: time
  does not wait for a lock. Forced: the tick only makes the re-check due; the worker's start of
  it is a fenced write; and `debts` reads `clock_timestamp()` after the lock. The lease's take
  and fence read the clock the same way.
- FirstCopyRefused: the first copy's room is refused on its first day, which gets its mark;
  the run ends and the first copy is taken as done. Discord answers again; a run reads the
  marked day and nothing else, since the first copy is over. Nothing is owed, so `publish`
  succeeds with the room's second day never copied. Forced: the first copy ends only once
  every room the inventory listed is scanned to its head (`Store.end_first_copy`).
- InferFromInventory: the first copy's room is recorded and its scan starts; the room then
  leaves the inventory (its listing changed, or the bot lost sight of it) and the first copy
  ends over the inventory as it now is. `publish` succeeds with the room's days never copied.
  Forced: each room the first copy starts is recorded with its state, and the first copy ends
  only when no recorded room is `scanning`; absence from a listing discharges nothing.
- InferEmpty: day 1 is copied, then every message of the room is deleted with no mark. The
  next run sees a position and no newest message, takes the room as scanned and ends the
  first copy; day 1's old words are published. Forced: only the scan's step that reaches the
  newest message, an empty room's included, records the room `scanned`.
- CannotReadAny: a refusal that is not Discord's "no access" (an error, a timeout) ends the
  room as cannot-read on its first day; the first copy ends and `publish` succeeds with the
  room's history missing. Forced: only Discord's no-access answer ends a room as cannot-read;
  every other refusal keeps the first copy owed.
- ScannedAnyHead: the room is scanned to day 2 and the run crashes before the first copy
  ends; a message brings day 3; the next run's inventory lists it, yet the room counts as
  scanned, the first copy ends and day 3 is never copied. Forced: the first copy's end
  compares each scanned room's head with the one the run's inventory lists, and the runner
  scans it again.
- NoneRead: the room leaves the listing before the first run (the bot cannot see it); the
  inventory is empty, the first copy ends with no room, and an empty copy is published. The
  older rule, no publication while some room is cannot-read and none is scanned, looked only at
  the rooms the copy recorded. Forced: the inventory reports the server's count of channels
  that hold messages, readable or not; with one and no room scanned, nothing is published, and
  the status says the bot can read no room.
- ServerEndsRooms: the bot loses the server before the first run; the run ends every room as
  cannot-read and goes on with the rest. With no channel list nothing counted the server's
  channels, so the first copy ends and an empty copy is published without the room's history.
  Forced: a server-wide no-access answer stops
  the source (`Store.cannot_read_server`); nothing is discharged or published until a run's
  server-wide questions are answered.
- NoServerCheck: a thread's read is answered "no access" because the bot has just lost the
  whole server; the run ends the first copy without asking anything of the server, and the
  copy is published without the thread. Forced: the runner asks the bot's own member just
  before `Store.end_first_copy`; refused, the source stops.
- CheckNoRevert: the room's read is answered "no access" by the server's loss and the run
  crashes; the next run's question is refused and the source stops, but the room stays
  cannot-read; the bot returns, the inventory answers and the copy is published without the
  room. Forced: a refused server-wide question puts every unconfirmed cannot-read end back to
  scanning.
- RevertSameRun: only the ends of the run whose question is refused go back. After the first
  copy, the server's loss answers a thread "no access" in one run and nothing is owed for it,
  so a publication between runs leaves the thread out. Forced: a cannot-read end stays
  unconfirmed, and owed, across runs until a server-wide question is answered.
- ServerBackAnyTime is a witness: the bot leaves the server and returns between two
  server-wide questions, and the answer between them is confirmed as the room's own. The
  design assumes the bot returns only after a refused question recorded the stop (see the
  assumptions).
- ThreadPendingOwed: Discord says the bot has no access to a found thread; its pending row
  stays owed, so the source never publishes while the bot cannot read it. Forced: the row of
  a cannot-read thread is neither owed nor due.
- ThreadNeverRetried: the row waits but nothing reads it again; once the bot may read the
  thread, its days are never copied. Forced: a run reads each waiting thread again after the
  found threads, and a listing finds a cannot-read thread again.
- RecheckNoPending: a copied thread answers the daily re-check with no access; the re-check
  skips it from then on and no listing finds it, since it is not archived again. Once the bot
  may read it, nothing does. Forced: that answer writes the thread's pending row.
- HeadNotEnd: a page that does not reach the room's end records the listed head; the run
  crashes and the room counts as scanned with its later days never stored. Forced: only a
  scan that read to the room's end records a head.
- HeadAfter: the head is the pointer read after the scan's last page: a message arrives in
  between, the head names it, and the pass for new messages never reads it. Forced: the
  listed head is the run's inventory, taken before the scan began.
- HeadRead: Discord's pointer to the newest message stays on one that was deleted; a scan
  that records only the newest message it read is always short of the listed head, so the
  first copy never ends. Forced: a scan that began after the run's inventory and read to the
  room's end records the greater of the listed head and the newest it read.

The cannot-read end itself: Discord's no-access answer ends the room, a refused whole-room
mark hides every stored day, the room's marks wait for it, and the first copy may end. Once
the room is listed and readable again, the pass for new messages reads it, whatever head it
recorded; its step that reaches the newest message records it `scanned`, its marks are owed
again, and the walk reads its stored days. A found thread the bot cannot read keeps its
pending row, owed by nobody, and is read again by each run after the found threads. A room the first copy never recorded is the pass for new messages' work, not
owed: the property says so through the history `rFirst`. Emptying a room between a step's
read and its commit is after that read, as `MissedEdit` is, and is not modelled there; days
emptied behind the scan's resume day are, likewise, the daily re-check's (`rLost`). A scan
that reaches the room's head short of the head listed (emptied since) leaves the room for the
next run's inventory.
- FirstRead is a witness, not a failure: in the design the first read after publish uses the
  directory published while the source was started, and the fence is the same as for any
  read. `ReadFenceFromPublish`, counting only from publication, is also safe; its first read
  waits for main's next publish.

The design passed at its first check. With the chat process's marks a change can now land
between a read's answer and its commit, so the model consumes a mark only when no change came
after the answer: the code's sequence rule, which CopyLease checks (`ConsumeAll`).

Checked by witnesses, not registered: the design config reaches a parent owing its listing
while out of the inventory, a refused day's mark, a late parent listed in full and copied, and
a parent dropped and back after a refusal and a restart, copied current.

## Liveness: what the configs show, and no more

`Settles` (CopyDebt) is checked with one worker, one event, two moves, one refusal and one
tick, no crash, and either one stuck listing (`CopyDebtProgress`) or one deletion
(`CopyDebtProgressDelete`), never both: every debt on a readable parent is paid; a debt on
a parent the bot cannot read, or a source whose server it cannot see, stays owed, by design. `CanPublish` adds one mark from the chat
process and the first copy's room (no event, no stuck listing, no deletion): a started source copies until nothing is
owed, or a debt waits on a parent the bot cannot read. Nothing says a source with marks
arriving without end is ever publishable. `CopyDebtPublishProgress` has one move and one
change of the first copy's room or server: out of the listing, the bot's access to the room or
the server lost or back, a new day, the room emptied or its newest message deleted.
`CopyDebtPublishProgressMoves` has two moves and no change. No config has two moves and a
change together: each config is kept under about 5 minutes on one worker. `RewalkFinishes` is checked with one worker, at most one event, one deadline and one refusal,
no crash and no expiry. `RoomMarkCleared` is checked with one run at a time, one unit a run,
one event and no deadline. Both hold only because a model step reads a whole day atomically
and every wait ends: a day is finite and Discord's waits subside. Neither says anything about
sustained arrivals, a refusal that never ends, or a day that outgrows every run. `NoHistorySkipped`
is conditional on quiescence; a real worker may never become quiescent.

The state count of a liveness counterexample depends on when TLC checks the property, which it
does on a timer. `CopyLeaseRestartRewalk` gives 16,823 alone (its registered count) and gave
15,421 once under four parallel runs; `formal/check.sh` then reports a mismatch,
and a run of that config alone passes.

## Assumptions (unsupported until the preview matrix shows them)

- Discord answers a message page with every message that existed before its response.
- A 10003 on `GET /channels/{id}` means the channel is gone for good.
- `last_message_id` moves on every new message, and not on an edit or a delete: it stays on a
  deleted message.
- A bot that loses the server answers "no access" to every read and server-wide question
  until it returns, and it returns only after a server-wide question was refused and the stop
  recorded (`ServerBack`). Comparing the bot member's `joined_at` with the time of the room's
  no-access answer would drop this assumption.
- An archived listing's order is stable under paging; where more than a page shares one
  timestamp, the listing stops without claiming completion.

## Not modelled

- Partial days: a day larger than a run is read in the first unit under a lease renewed each
  page and a total bound on its waits; the model's unit is a whole day.
- Two sources, and the budget's waits and 429s.
- DeleteReview has one source of three days and a constant limit (the formula has its own
  test, `test_the_limit_is_the_smaller_of_half_and_the_larger_of_200_or_a_tenth`). It has an
  epoch, not time: the lease's wall-clock expiry is not modelled, nor the credential stop (one
  durable row per credential, never lifted; tests cover it across a restart), nor the pause of
  a day Discord refused too often. A day Discord shows again with no mark while one run holds
  the lease, between its read and its delete, is not modelled: the code has the same window.
- Main's own fold, compute and lock steps (`HandleInPlace` is one atomic write).
- The bounded retry of a refused read, and the audience's freshness clock.
- The walk with two live runs (CopyLease's fence covers every write; RoomWalk has one run).
- More than a page of threads archived at one instant: CopyDebt has it as a listing that cannot
  page forward a bounded number of times (`MaxStuck`), as a debt with its own reason. What
  Discord returns, and whether it ever pages forward, waits for the preview run.
- The listing's clock: CopyDebt's mark is the database's, read just before the listing's first
  request, against Discord's clock behind it by a bounded `Skew`. A worker clock that runs ahead
  is tested in code (`test_the_listing_mark_uses_database_time_at_listing_start`); a skew larger
  than the margin is assumed away.
- CopyDebt and CopyLease are separate models: CopyDebt has two parents and one worker,
  CopyLease one parent and two workers. Together they are not one exhaustive check.
- Room keys: a thread's events name the thread, so its marks are the thread's own; a channel's
  `thread_gone` also hides its threads' days. The model has one room per key.
- The bot's own id (`/users/@me`), asked outside the budget once per worker and once per `start`.
- Publication against events not yet written: a change the chat process holds in memory, or
  has not received, when the publication commits is after the boundary; it hides its day from
  its mark's commit, as for any published source (`MarkFlushWindow`).
- Retiring, purging and replacing a source (the next batch): publication only goes from
  started to published here.
- Due times on two clocks: the worker writes the re-check's due time by the schedule's clock
  (`Store.now`, the database's unless a test injects one), and `publish` and `status` compare it
  with the database's, read once `publish` holds the work row. A re-check that falls due after
  that instant is after the boundary: owed by a published source, as any other day's.
- A bot removed from the server and added back between two server-wide questions, with no
  refusal recorded between them (`CopyDebtServerBackAnyTime`): see the assumptions.
- An archived thread that turns cannot-read on a mark's read has no pending row: a listing
  from the parent's mark finds only threads archived since, so nothing reads it again until it
  is archived again. On the daily re-check its no-access answer writes the pending row, and
  `Heals` covers that path.
- A room the inventory lists after the first copy has ended: the pass for new messages copies
  it, and it is not owed. During the first copy every room it recorded is owed until its scan
  reaches its head or Discord says the bot has no access to it, also one listed late or one
  since missing from the listing.
