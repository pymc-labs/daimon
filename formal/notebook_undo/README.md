# Notebook undo: take back one publication

The question: can Daimon undo a notebook
published read-only so that the undone publication is never served again, nothing else
at the same name is removed, and every word Daimon says about it is true? The sandbox
uploads after Daimon makes the link, so the protocol spans Daimon, the sandbox and the
notebook host.

The design checked: every publication has a generation (an upload link's `jti`, or an
admin route's own id). The host records the live generation of each name. Undo is "take
back generation G", decided under the slug lock that every publication of the name
holds. The host keeps each take-back's result (removed, stopped before it was published,
or already gone) until Daimon acknowledges it. A data file link is bound to its
publication's generation. A notebook published for editing has no Undo.

Run from the repository root with the pinned TLC jar (`formal/README.md`), at most four
configurations at a time:

```sh
FORMAL_CHECK_FILTER=notebook_undo TLA2TOOLS_JAR=<path to tla2tools.jar> TLC_JOBS=4 formal/check.sh
```

The host side is in `apps/notebook-host/src/notebook_host/`: `admin.py`,
`generations_store.py`, `process_lock.py` and `lazy_spawn.py`. Daimon's side (the journal
row, the claim before the host call, the redrive and the acknowledgement) is modelled
here but not yet built.

## Actions and the code they model

| Action | Code |
| --- | --- |
| `Admit(t)` | `admin.py` `upload`: `verify_token`, `burn_jti`, `generations_store.admit`, with no await between |
| `CommitReject(t)` | the slug lock, then `still_admitted` false (taken back), validation 422, or the body timeout (`_read_body`, 408); `finish(refused)` |
| `CommitStart(t)` | `_begin_publish`: commit marker with the source and the record (`_begin_commit`); then `_start_new`: write the source, validate, kill, spawn |
| `CommitSwap(t)` | an editor is ready: `_start_new` drops the earlier read-only record |
| `CommitEnd(t)` | `_commit`: read-only, `_register_read_only` with the generation; an upload link, `finish(committed)`; then the marker is removed |
| `CommitFail(t)` | any failure or cancellation before the commit point, 504 and 503 included, before or after an editor is ready: `_roll_back` stops and untracks the new process, puts back the record, then the source, then removes the marker |
| `AdminPublish`, `AdminDelete` | `PUT /admin/notebooks/{slug}`, `PUT /admin/blogs/{slug}` (`_admin_generation`), `DELETE /admin/notebooks/{slug}` |
| `SweepExpire`, `SweepIdle`, `LazyStart` | `lazy_spawn.sweep_once`; `ensure_running`, which starts only a record `_startable` allows (unexpired, its generation not taken back), and `_start`, which keeps the record's generation |
| `Restart` | a new process over the same files, then `boot_recover` (`recover_commits`, `finish_take_backs`, `mark_lost`) |
| `DataAdmit`, `DataWrite` | `upload` with `op = data`; under the slug lock `generations_store.data_refused`, then the write |
| `Expire`, `Age`, `DExpire`, `Forget` | link expiry (300 s, Daimon's `notebooks/upload.py`), `HISTORY_SECONDS`, `generations_store._prune` |
| `HostTakeBack` | `POST /admin/notebooks/{slug}/take-back` (`_take_back_now`, then `_remove_registered`) |
| `HostTakeBackCut` | a crash after `_take_back_now` kept a live generation's result and before `_remove_registered`; the restart's `finish_take_backs` removes it |
| `HostAck` | `POST /admin/notebooks/{slug}/generations/{g}/ack` (`generations_store.acknowledge`) |
| `Settle` | `GET /admin/notebooks/{slug}/generations/{g}` (`_generation_state` under the lock: record, process, link and clock), then Daimon writes the row |
| `QueryRead`, `QueryEnd` | the rejected split query: a sync route in a worker thread, clock read last |
| `Press`, `TakeBack`, `TakeBackCut`, `Record`, `Ack`, `Retry`, `DaimonCrash` | Daimon's journal: the press, its claim, the settle, the acknowledgement and the redrive |

One name, two upload links (`G1` the journaled read-only one, `G2` another publication
with no journal row, read-only or an editor), an admin publication `A`, a data link `D`
bound to `G1`, two presses. Each host action that holds the slug lock is one step:
nothing else that takes the lock can interleave inside it. The state query is one step
because it runs on the event loop with nothing awaited inside it, the same loop that
admits uploads.

## Properties

| Property | Meaning |
| --- | --- |
| `NoServeAfterUndo` | after the host removed or stopped G1, G1 is never served |
| `NoForeignRemoval` | a take-back never removes another generation that was served |
| `NoFalseFailed` | "not published" only for a G1 that never committed and is not served |
| `JournalTrue` | what the journal and each press say is true of the host |
| `UndoAnswerTrue` | removed means this undo removed G1; stopped, that it stopped G1 before it was published; gone, that no undo took anything back |
| `OneResult` | every press that got an answer got the same one |
| `SourceIsRecorded` | outside a commit, the source on disk is the live record's |
| `FailKeepsEarlier` | a failed or crashed re-publish keeps the earlier record, read-only to editor included |
| `NoDataAfterUndo` | no data file of G1 lands after G1 was taken back |
| `KeptNeverServed` | while G1 has a kept removed or stopped result, G1 is never served, a visit's cold start and a crash inside the take-back included |
| `PubSettles`, `UndoSettles`, `AckSettles` | the publication row settles, a claimed undo settles, a settled result is acknowledged |

Liveness assumes the redrive of a claimed undo, the settle step and the acknowledgement
are weakly fair. Nobody has to press Undo: a fair unconditional press would settle the
publication row from the take-back's answer and hide a row that never settles on its own.

## Results

`expected.tsv` pins every verdict and state count. Each safe configuration is clean:
`UndoSafe` (3,245,112 states, admin routes on), `UndoSafeData` (4,040,214),
`UndoSafeEditor` (491,356) and `UndoSafeLive` (487,912). The two liveness
counterexamples, `UnsafeNoBootLost` and `UnsafeNoRedrive`, run with `-lncheck final`:
TLC's default checks liveness at timed intervals, so the state count at which it finds
the violation varies between runs. Each unsafe one fails for its own reason:

1. `UnsafeByName`: an admin publishes A. G1's undo deletes by name, and A is gone.
2. `UnsafeLateCommit`: G1's upload is admitted. The undo marks it. The commit ignores
   the mark, and G1 is served after the undo.
3. `UnsafePruneAtExpiry`: G1's link expires while its upload is committing. Its record is
   pruned, and the settle writes "not published" for a notebook being served.
4. `UnsafeHistoryFirst`: G1 is live past its kept history. A settle that reads the link's
   history first writes "not published".
5. `UnsafeKeepSource`: G1's re-publish times out. Its source stays under the old record,
   so the next visit serves G1, which reads as never published.
6. `UnsafeForgetOnTakeBack`: the kept result of a live G1's take-back says only "taken
   back". It reads as stopped before upload, and the row says "not published".
7. `UnsafeNoBootLost`: a restart cuts G1's upload. Without the boot step it reads as
   uploading for ever.
8. `UnsafeNoRedrive`: Daimon crashes after the host took G1 back. Later presses do not
   ask the host again, and the undo stays claimed for ever.
9. `UnsafeSplitQuery`: the state query reads no record and no link. G1's upload is let
   in and starts committing, the link expires, and the query reads the clock: "not
   published", for a notebook about to be served.
10. `UnsafeNoAck`: a take-back stops G1; its answer never reaches the journal. G1's
    history passes its horizon and is pruned. The redrive hears "gone" and the receipt
    says nothing was taken down.
11. `UnsafeDataUnchecked`, `UnsafeDataClockSkew`, `UnsafeDataClockLegacy`: D is let in,
    G1 is taken back, D's body arrives. Unchecked, with a mint time that a skewed clock
    reads as later than the mark, or with no mint time at all, D lands after the undo.
12. `UnsafeEditorEarly`: G1 is live. An editor G2 drops G1's record before it is ready,
    then times out: nothing is served at the name.
13. `UnsafeMarkerNoRecord`: the editor is ready and has dropped G1's record; the host
    crashes before the commit point. The marker restores the source but not the record.
14. `UnsafeStartIgnoresBack`: a take-back of a live G1 keeps "removed", and the host
    crashes before the removal. Start-up keeps G1's record, and a visit starts G1 before
    Daimon asks again. Start-up finishing the removal (`BootFinishesTakeBack`) closes it on
    its own: `UndoSafe` with only that fix is clean at the same count. A visit refusing
    the record (`StartChecksBack`) alone keeps G1 unserved but is not enough: an admin
    publication replaces the left record, and the redrive says "removed" for a removal
    the undo did not make (`UndoAnswerTrue`). The host has both. The safe configurations
    reach the visit's refusal only as a second line of defence: start-up has already
    removed the record.

The four `Witness` configurations show the safe runs reach: an undo that stops an
admitted upload while a newer publication stays; an undo of a live notebook whose
history was pruned; a lost answer redriven after the history horizon that still settles
"removed"; an undo of G1 after an editor replaced it, which removes nothing.

## Replay

- Every host counterexample above (all but 8) is a test in
  `apps/notebook-host/tests/test_take_back.py` that passes on the host. 8 is Daimon's
  side. 1, 5, 9, 10, 11 (unchecked), 12 and 14 were each run with only their fix
  reverted, and their tests fail. The clock rules of 11 were never built, so only the model shows
  them.
- `trace_check.py` replays real runs through `TraceCheck.tla`. Traces are produced with
  one process, and the file names every run the test module defines; the replay refuses
  a file whose run ids differ from that set or repeat:

  ```sh
  NOTEBOOK_UNDO_TRACES=/tmp/undo-traces.json uv run pytest apps/notebook-host/tests/test_take_back.py -n 0
  python3 -I formal/notebook_undo/trace_check.py /tmp/undo-traces.json "$TLA2TOOLS_JAR"
  ```

  It accepts 292 of 292 runs: 22 named tests and 270 orderings of two uploads and one
  undo, with restarts, crashes inside a commit or a take-back and timed-out commits, in
  three groups of constants (data link, editor). `-n 2` with traces fails at once.

## Not modelled

- Several host processes sharing the files. The host takes a lock on its data directory
  at start and a second process refuses to start (`process_lock.py`).
- A second host crash, one inside start-up's repair included. `recover_commits` puts
  back the record, then the source, and removes the marker last, so it is safe to
  repeat; `test_generations.py` checks it, the model does not.
- A failed write inside rollback, removal or recovery; host tests cover each
  (`test_generations.py` fails every write on those paths in turn). One that leaves a
  commit marker it cannot read holds the name: nothing is served there and the undo
  routes answer 503 until its operator looks.
- Saves in the editor: an editor has no Undo, so nothing follows them.
- Data that arrived before an upload was stopped stays in the name's folder.
- Power loss: the stores do not fsync. A wall clock that steps backwards.

## Assumptions

- An upload's body arrives within `upload_body_timeout_seconds` (300 s), or the upload
  is refused (`PubSettles` relies on it).
- A data link is made before its publication's undo is claimed, and lives 300 s; a
  take-back result is kept 7 days after the take-back. So a result is never pruned while
  a data link bound to it can still write (`Forget`'s guard).
- Daimon settles open rows and sends lost acknowledgements, or a person presses again
  (`UndoSettles`, `AckSettles`).

Checked within these bounds; not proved for production numbers.
