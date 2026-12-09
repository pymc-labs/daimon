----------------------------- MODULE NotebookUndo -----------------------------
(* Undo of a published notebook: "take back generation G1 of this name".     *)
(* One name (slug) on the notebook host. Two upload links, G1 (the change    *)
(* Daimon journaled, published read-only, which a person may undo) and G2    *)
(* (another publication of the same name, read-only or for editing, with no  *)
(* Undo). An admin route may publish A or delete by name. A data file link D *)
(* is bound to G1. Two presses of Undo for G1. Every host action that holds  *)
(* the slug lock is one step, as in admin.py: nothing else that takes the    *)
(* lock can interleave inside it. One host process (its data-folder lock).   *)
EXTENDS Naturals, TLC

CONSTANTS
    TakeBackByName,   \* unsafe: take-back removes whatever is live at the name
    CommitChecksBack, \* safe TRUE: a commit refuses an upload taken back after admission
    PruneAtExpiry,    \* unsafe: history pruned once the link expires, any state
    DecideFromHistory,\* unsafe: settle reads link history first; none after expiry = never
    RestoreOnFail,    \* safe TRUE: a failed commit, or a crash inside one, restores the source
    BootMarksLost,    \* safe TRUE: a restart turns admitted uploads into lost ones
    Redrive,          \* safe TRUE: a press that finds the undo claimed calls the host again
    WithAdmin,        \* the admin routes publish A and delete by name
    RecordOnTakeBack, \* safe TRUE: the kept result says a live G1 was removed, not stopped
    AtomicQuery,      \* safe TRUE: the state query reads record, history and clock in one step
    KeepUntilAck,     \* safe TRUE: a take-back's result is kept until Daimon acknowledges it
    WithData,         \* the data file link D, bound to G1, exists
    DataRule,         \* "generation" (safe), "clock" (iat against the mark), "none" (today)
    DataIat,          \* D's mint time read on the host's clock: "before" or "after" the
                      \* take-back mark (a skewed clock), or "none" (a link made before this change)
    EditorG2,         \* G2 is published for editing
    UnregisterEarly,  \* unsafe: the editor's commit drops the earlier record before it is ready
    MarkerKeepsRecord,\* safe TRUE: the commit marker keeps the earlier record; boot restores it
    BootFinishesTakeBack, \* safe TRUE: boot removes a record whose generation was kept removed
    StartChecksBack   \* safe TRUE: a visit never starts a record whose generation has a kept
                      \* removed or stopped result

None == "none"
Toks == {"G1", "G2"}
Gens == Toks \cup {"A"}
Presses == {"p1", "p2"}
Results == {"removed", "stopped", "gone"}
Marks == Results \cup {None}
Mode(t) == IF t = "G2" /\ EditorG2 THEN "edit" ELSE "ro"

VARIABLES
    \* host, durable: the registry record's generation, the source on disk, the
    \* commit marker with the source and the record it saved, per-link history
    \* (st), each link's kept take-back result (back), G1's acknowledgement.
    rec, src, marker, saved, savedRec, st, back, acked,
    \* host, memory: the running process, the slug lock's holder, each upload,
    \* a state query between its reads (split query only), D's upload.
    proc, lock, up, qs, dup,
    \* time per link: fresh (before exp), expired, old (past the history kept).
    age, dage,
    \* Daimon's journal (durable) and each press (memory).
    pubRow, undoRow, pph, pans, told,
    \* bounds and history.
    adminPub, adminDel, hcrash, dcrash, committed1, removedG1, stoppedG1,
    foreignGone, prunedLive, lostEarlier, dlate, lostAnswer, lateSettle

durable == <<rec, src, marker, saved, savedRec, st, back, acked>>
memory == <<proc, lock, up, qs, dup>>
clock == <<age, dage>>
daimon == <<pubRow, undoRow, pph, pans, told>>
ghosts == <<adminPub, adminDel, hcrash, dcrash, committed1, removedG1, stoppedG1,
            foreignGone, prunedLive, lostEarlier, dlate, lostAnswer, lateSettle>>
host == <<durable, memory, clock>>
vars == <<durable, memory, clock, daimon, ghosts>>

(* A registered notebook a visit may start: ensure_running refuses one whose *)
(* generation has a kept removed or stopped result, as if it were gone.      *)
TakenBack == {"removed", "stopped"}
Startable ==
    /\ rec # None /\ src # None
    /\ ~(StartChecksBack /\ rec \in Toks /\ back[rec] \in TakenBack)

(* What a visitor can be served now or on the next visit: the running       *)
(* process, or a registered notebook's source started on the visit. While a *)
(* commit holds the lock a visit that must start the notebook waits for it. *)
Visible ==
    (IF proc # None THEN {proc} ELSE {})
    \cup (IF lock = None /\ Startable THEN {src} ELSE {})

Init ==
    /\ rec = None /\ src = None /\ marker = FALSE /\ saved = None /\ savedRec = None
    /\ st = [t \in Toks |-> "none"] /\ back = [t \in Toks |-> None] /\ acked = FALSE
    /\ proc = None /\ lock = None /\ up = [t \in Toks |-> "idle"] /\ qs = <<>>
    /\ dup = "idle"
    /\ age = [t \in Toks |-> "fresh"] /\ dage = "fresh"
    /\ pubRow = "pending" /\ undoRow = "none"
    /\ pph = [p \in Presses |-> "idle"] /\ pans = [p \in Presses |-> "-"]
    /\ told = [p \in Presses |-> "-"]
    /\ adminPub = FALSE /\ adminDel = FALSE /\ hcrash = FALSE /\ dcrash = FALSE
    /\ committed1 = FALSE /\ removedG1 = FALSE /\ stoppedG1 = FALSE
    /\ foreignGone = FALSE /\ prunedLive = FALSE /\ lostEarlier = FALSE
    /\ dlate = FALSE /\ lostAnswer = FALSE /\ lateSettle = FALSE

---------------------------------------------------------------------------
(* The upload route, admin.py `upload`.                                     *)

\* verify_token, burn_jti, generations_store.admit, no await between.
\* Expired: 403. Used or taken back: 409.
Admit(t) ==
    /\ up[t] = "idle"
    /\ IF age[t] = "fresh" /\ st[t] = "none" /\ back[t] = None
          THEN /\ up' = [up EXCEPT ![t] = "admitted"]
               /\ st' = [st EXCEPT ![t] = "admitted"]
          ELSE /\ up' = [up EXCEPT ![t] = "rejected"]
               /\ UNCHANGED st
    /\ UNCHANGED <<rec, src, marker, saved, savedRec, back, acked, proc, lock, qs, dup>>
    /\ UNCHANGED <<clock, daimon, ghosts>>

\* After the body, the slug lock. Refused under it: validation fails, or
\* the admission no longer stands (taken back).
CommitReject(t) ==
    /\ up[t] = "admitted" /\ lock = None
    /\ up' = [up EXCEPT ![t] = "refused"]
    /\ st' = [st EXCEPT ![t] = IF st[t] = "admitted" THEN "refused" ELSE st[t]]
    /\ UNCHANGED <<rec, src, marker, saved, savedRec, back, acked, proc, lock, qs, dup>>
    /\ UNCHANGED <<clock, daimon, ghosts>>

\* _spawn_tracked up to the readiness wait: the commit marker saves the source
\* and the record, the source is written, the old process killed, the new one
\* spawned. Today the editor's commit also drops the earlier record here.
CommitStart(t) ==
    /\ up[t] = "admitted" /\ lock = None
    /\ ~(CommitChecksBack /\ (back[t] # None \/ st[t] # "admitted"))
    /\ lock' = t
    /\ marker' = TRUE /\ saved' = src /\ savedRec' = rec
    /\ src' = t /\ proc' = t
    /\ rec' = IF Mode(t) = "edit" /\ UnregisterEarly THEN None ELSE rec
    /\ up' = [up EXCEPT ![t] = "committing"]
    /\ UNCHANGED <<st, back, acked, qs, dup, clock, daimon, ghosts>>

\* The editor is ready: only now is the earlier read-only record dropped (an
\* editor is never registered). A crash from here to CommitEnd leaves the
\* marker, and the boot step puts the earlier record back.
CommitSwap(t) ==
    /\ up[t] = "committing" /\ lock = t /\ Mode(t) = "edit"
    /\ rec' = None
    /\ up' = [up EXCEPT ![t] = "swapped"]
    /\ UNCHANGED <<src, marker, saved, savedRec, st, back, acked, proc, lock, qs, dup>>
    /\ UNCHANGED <<clock, daimon, ghosts>>

\* The commit point: a read-only notebook's record names its generation; an
\* editor's link history says committed. Then the marker is removed.
CommitEnd(t) ==
    /\ lock = t
    /\ IF Mode(t) = "edit"
          THEN up[t] = "swapped" /\ rec' = None
          ELSE up[t] = "committing" /\ rec' = t
    /\ st' = [st EXCEPT ![t] = "committed"]
    /\ lock' = None /\ marker' = FALSE /\ saved' = None /\ savedRec' = None
    /\ up' = [up EXCEPT ![t] = "done"]
    /\ committed1' = (committed1 \/ t = "G1")
    /\ UNCHANGED <<src, back, acked, proc, qs, dup, clock, daimon>>
    /\ UNCHANGED <<adminPub, adminDel, hcrash, dcrash, removedG1, stoppedG1, foreignGone,
                   prunedLive, lostEarlier, dlate, lostAnswer, lateSettle>>

\* Any failure before the commit point (504, 503, a cancelled request, a
\* failed write): the new process is killed and untracked, and the saved
\* source put back. After an editor was ready, the record it dropped too.
CommitFail(t) ==
    /\ up[t] \in {"committing", "swapped"} /\ lock = t
    /\ proc' = None
    /\ src' = IF RestoreOnFail THEN saved ELSE src
    /\ rec' = IF RestoreOnFail /\ up[t] = "swapped" THEN savedRec ELSE rec
    /\ lostEarlier' = (lostEarlier \/ rec' # savedRec)
    /\ lock' = None /\ marker' = FALSE /\ saved' = None /\ savedRec' = None
    /\ st' = [st EXCEPT ![t] = "refused"]
    /\ up' = [up EXCEPT ![t] = "refused"]
    /\ UNCHANGED <<back, acked, qs, dup, clock, daimon>>
    /\ UNCHANGED <<adminPub, adminDel, hcrash, dcrash, committed1, removedG1, stoppedG1,
                   foreignGone, prunedLive, dlate, lostAnswer, lateSettle>>

---------------------------------------------------------------------------
(* Other writers of the name, each under the slug lock.                    *)

\* PUT /admin/notebooks/{slug} or /admin/blogs/{slug}: its own generation.
AdminPublish ==
    /\ WithAdmin /\ ~adminPub /\ lock = None
    /\ rec' = "A" /\ src' = "A" /\ proc' = "A"
    /\ adminPub' = TRUE
    /\ UNCHANGED <<marker, saved, savedRec, st, back, acked, lock, up, qs, dup, clock, daimon>>
    /\ UNCHANGED <<adminDel, hcrash, dcrash, committed1, removedG1, stoppedG1, foreignGone,
                   prunedLive, lostEarlier, dlate, lostAnswer, lateSettle>>

\* DELETE /admin/notebooks/{slug}, what delete_notebook calls: removes
\* whatever is at the name. Not an undo.
AdminDelete ==
    /\ WithAdmin /\ ~adminDel /\ lock = None
    /\ rec' = None /\ src' = None /\ proc' = None
    /\ adminDel' = TRUE
    /\ UNCHANGED <<marker, saved, savedRec, st, back, acked, lock, up, qs, dup, clock, daimon>>
    /\ UNCHANGED <<adminPub, hcrash, dcrash, committed1, removedG1, stoppedG1, foreignGone,
                   prunedLive, lostEarlier, dlate, lostAnswer, lateSettle>>

\* sweep_once, expired record (lazy_spawn.py).
SweepExpire ==
    /\ lock = None /\ rec # None
    /\ rec' = None /\ src' = None /\ proc' = None
    /\ UNCHANGED <<marker, saved, savedRec, st, back, acked, lock, up, qs, dup>>
    /\ UNCHANGED <<clock, daimon, ghosts>>

\* sweep_once, idle or dead process; an editor stops at its lifetime.
SweepIdle ==
    /\ lock = None /\ proc # None
    /\ proc' = None
    /\ UNCHANGED <<durable, lock, up, qs, dup, clock, daimon, ghosts>>

\* ensure_running -> _start reads the source on disk.
LazyStart ==
    /\ lock = None /\ proc = None /\ Startable
    /\ proc' = src
    /\ UNCHANGED <<durable, lock, up, qs, dup, clock, daimon, ghosts>>

\* A host restart over the kept results b and link history s: processes,
\* locks and requests in flight are gone; files stay. The boot step restores
\* the source, and the record, a crashed commit replaced; finishes a take-back
\* a crash cut short (the record of a generation kept removed is removed);
\* and marks admitted uploads lost.
Boot(b, s) ==
    /\ hcrash' = TRUE
    /\ proc' = None /\ lock' = None /\ qs' = <<>>
    /\ up' = [t \in Toks |-> IF up[t] \in {"admitted", "committing", "swapped"}
                                THEN "dead" ELSE up[t]]
    /\ dup' = IF dup = "admitted" THEN "dead" ELSE dup
    /\ st' = [t \in Toks |-> IF BootMarksLost /\ s[t] = "admitted" THEN "lost" ELSE s[t]]
    /\ back' = b
    /\ LET r == IF MarkerKeepsRecord /\ marker THEN savedRec ELSE rec
           f == IF RestoreOnFail /\ marker THEN saved ELSE src
           finish == BootFinishesTakeBack /\ r \in Toks /\ b[r] = "removed"
       IN /\ rec' = IF finish THEN None ELSE r
          /\ src' = IF finish THEN None ELSE f
          /\ removedG1' = (removedG1 \/ (finish /\ r = "G1"))
          /\ lostEarlier' = (lostEarlier \/ (marker /\ r # savedRec))
    /\ marker' = FALSE /\ saved' = None /\ savedRec' = None
    /\ UNCHANGED <<acked, clock>>

Restart ==
    /\ ~hcrash
    /\ Boot(back, st)
    /\ UNCHANGED daimon
    /\ UNCHANGED <<adminPub, adminDel, dcrash, committed1, stoppedG1, foreignGone,
                   prunedLive, dlate, lostAnswer, lateSettle>>

---------------------------------------------------------------------------
(* The data file link D, bound to G1's generation (op = data).             *)

DataAdmit ==
    /\ WithData /\ dup = "idle"
    /\ dup' = IF dage = "fresh" THEN "admitted" ELSE "refused"
    /\ UNCHANGED <<durable, proc, lock, up, qs, clock, daimon, ghosts>>

\* Under the slug lock, after the body: the rule decides, then the write.
DataRefused ==
    CASE DataRule = "generation" -> back["G1"] # None
      [] DataRule = "clock" -> back["G1"] # None /\ DataIat = "before"
      [] OTHER -> FALSE

DataWrite ==
    /\ dup = "admitted" /\ lock = None
    /\ IF DataRefused
          THEN dup' = "refused" /\ UNCHANGED dlate
          ELSE dup' = "done" /\ dlate' = (dlate \/ back["G1"] # None)
    /\ UNCHANGED <<durable, proc, lock, up, qs, clock, daimon>>
    /\ UNCHANGED <<adminPub, adminDel, hcrash, dcrash, committed1, removedG1, stoppedG1,
                   foreignGone, prunedLive, lostEarlier, lostAnswer, lateSettle>>

---------------------------------------------------------------------------
(* Time. A link expires 300 s after it is made (upload.py). A link's record *)
(* is kept HISTORY_SECONDS after its expiry, an admitted one until its      *)
(* upload ends, and a take-back result until Daimon acknowledges it (and    *)
(* HISTORY_SECONDS after the take-back).                                    *)

Expire(t) ==
    /\ age[t] = "fresh" /\ age' = [age EXCEPT ![t] = "expired"]
    /\ UNCHANGED <<durable, memory, dage, daimon, ghosts>>

Age(t) ==
    /\ age[t] = "expired" /\ age' = [age EXCEPT ![t] = "old"]
    /\ UNCHANGED <<durable, memory, dage, daimon, ghosts>>

DExpire ==
    /\ WithData /\ dage = "fresh" /\ dage' = "expired"
    /\ UNCHANGED <<durable, memory, age, daimon, ghosts>>

\* A mark outlives D: D is made before the undo is claimed and lives 300 s,
\* its body arrives within the body timeout, and a mark is kept 7 days after
\* its take-back. So a mark is never pruned while D can still write.
Forget(t) ==
    /\ st[t] # "none" \/ back[t] # None
    /\ IF PruneAtExpiry THEN age[t] # "fresh"
                        ELSE age[t] = "old" /\ st[t] # "admitted"
    /\ (KeepUntilAck /\ back[t] # None) => acked
    /\ (WithData /\ back[t] # None) => (dage = "expired" /\ dup # "admitted")
    /\ st' = [st EXCEPT ![t] = "none"] /\ back' = [back EXCEPT ![t] = None]
    /\ prunedLive' = (prunedLive \/ (t = "G1" /\ rec = "G1"))
    /\ UNCHANGED <<rec, src, marker, saved, savedRec, acked, memory, clock, daimon>>
    /\ UNCHANGED <<adminPub, adminDel, hcrash, dcrash, committed1, removedG1, stoppedG1,
                   foreignGone, lostEarlier, dlate, lostAnswer, lateSettle>>

---------------------------------------------------------------------------
(* Daimon: the journal row of G1's publication, and Undo.                  *)

\* What the host says about G1 from a record, a history entry, a kept result
\* and the link's age.
Says(live, s, b, a) ==
    IF DecideFromHistory
       THEN IF s # "none" \/ b # None
               THEN IF live \/ s = "committed" \/ b = "removed" THEN "published"
                    ELSE IF s = "admitted" THEN "pending"
                    ELSE "not_published"
               ELSE IF a = "fresh" THEN "pending" ELSE "not_published"
       ELSE IF live THEN "published"
            ELSE IF s = "committed" \/ b = "removed" THEN "published"
            ELSE IF s \in {"refused", "lost"} THEN "not_published"
            ELSE IF s = "admitted" THEN "pending"
            ELSE IF b = "stopped" THEN "not_published"
            ELSE IF a = "fresh" THEN "pending"
            ELSE IF a = "expired" THEN "not_published"
            ELSE "unknown"

HostSays == Says(rec = "G1", st["G1"], back["G1"], age["G1"])

\* The fix: one section under the slug lock, nothing awaited inside it, on the
\* event loop that also admits uploads. Daimon writes what it says (a row
\* settles once; what the host said stays true once said).
Settle ==
    /\ AtomicQuery /\ lock = None
    /\ pubRow = "pending" /\ HostSays # "pending"
    /\ pubRow' = HostSays
    /\ UNCHANGED <<host, undoRow, pph, pans, told, ghosts>>

\* Today: a handler in a worker thread reads the record and the history,
\* then the clock; an admission and an expiry can come between.
QueryRead ==
    /\ ~AtomicQuery /\ qs = <<>> /\ pubRow = "pending"
    /\ qs' = <<rec = "G1", st["G1"], back["G1"]>>
    /\ UNCHANGED <<durable, proc, lock, up, dup, clock, daimon, ghosts>>

QueryEnd ==
    /\ qs # <<>>
    /\ LET said == Says(qs[1], qs[2], qs[3], age["G1"])
       IN pubRow' = IF pubRow = "pending" /\ said # "pending" THEN said ELSE pubRow
    /\ qs' = <<>>
    /\ UNCHANGED <<durable, proc, lock, up, dup, clock, undoRow, pph, pans, told, ghosts>>

\* A press of Undo. The claim (one undo row per change) commits before the
\* host call. A press that finds the claim calls the host again (Redrive).
Press(p) ==
    /\ pph[p] = "idle"
    /\ CASE undoRow = "none" /\ pubRow = "not_published" ->
              /\ told' = [told EXCEPT ![p] = "never"] /\ pph' = [pph EXCEPT ![p] = "done"]
              /\ UNCHANGED undoRow
         [] undoRow = "none" /\ pubRow # "not_published" ->
              /\ undoRow' = "claimed" /\ pph' = [pph EXCEPT ![p] = "calling"]
              /\ UNCHANGED told
         [] undoRow = "claimed" /\ Redrive ->
              /\ pph' = [pph EXCEPT ![p] = "calling"] /\ UNCHANGED <<undoRow, told>>
         [] undoRow = "claimed" /\ ~Redrive ->
              /\ told' = [told EXCEPT ![p] = "busy"] /\ pph' = [pph EXCEPT ![p] = "done"]
              /\ UNCHANGED undoRow
         [] undoRow \in Results ->
              /\ told' = [told EXCEPT ![p] = undoRow] /\ pph' = [pph EXCEPT ![p] = "done"]
              /\ UNCHANGED undoRow
    /\ UNCHANGED <<host, pubRow, pans, ghosts>>

\* The host's take-back of G1, one step under the slug lock. Live: removed.
\* A kept result: said again. Admitted, or a link not yet used: stopped, so
\* the commit or the admission refuses. Otherwise: gone, nothing touched.
\* Every result is kept, so a lost answer is answered the same on a redrive.
TakeBackLive == IF TakeBackByName THEN rec # None ELSE rec = "G1"
TakeBackAnswer ==
    IF TakeBackLive THEN (IF RecordOnTakeBack THEN "removed" ELSE "stopped")
    ELSE IF back["G1"] # None THEN back["G1"]
    ELSE IF st["G1"] = "admitted" THEN "stopped"
    ELSE IF st["G1"] = "none" /\ age["G1"] = "fresh" THEN "stopped"
    ELSE "gone"

\* The host route alone (POST /admin/notebooks/{slug}/take-back).
HostTakeBack ==
    /\ lock = None
    /\ IF TakeBackLive
          THEN /\ rec' = None /\ src' = None /\ proc' = None
               /\ foreignGone' = (foreignGone \/ (Visible \ {"G1"}) # {})
               /\ removedG1' = (removedG1 \/ rec = "G1")
          ELSE UNCHANGED <<rec, src, proc, foreignGone, removedG1>>
    /\ back' = [back EXCEPT !["G1"] = TakeBackAnswer]
    /\ stoppedG1' = (stoppedG1 \/ (~TakeBackLive /\ back["G1"] = None
                                   /\ TakeBackAnswer = "stopped"))
    /\ st' = IF RecordOnTakeBack /\ rec = "G1" THEN [st EXCEPT !["G1"] = "committed"] ELSE st
    /\ UNCHANGED <<marker, saved, savedRec, acked, lock, up, qs, dup, clock>>

\* A crash inside a take-back of a live notebook: its result is kept and the
\* host dies before the removal. Nothing is awaited between the two, so only
\* a crash comes between them; the restart's boot step runs on what was kept.
\* The press hears nothing and stays calling.
HostTakeBackCut ==
    /\ lock = None /\ ~hcrash /\ TakeBackLive
    /\ Boot([back EXCEPT !["G1"] = TakeBackAnswer],
            IF RecordOnTakeBack /\ rec = "G1" THEN [st EXCEPT !["G1"] = "committed"] ELSE st)
    /\ UNCHANGED <<stoppedG1, foreignGone>>

TakeBackCut(p) ==
    /\ pph[p] = "calling"
    /\ HostTakeBackCut
    /\ UNCHANGED daimon
    /\ UNCHANGED <<adminPub, adminDel, dcrash, committed1, prunedLive, dlate, lostAnswer,
                   lateSettle>>

TakeBack(p) ==
    /\ pph[p] = "calling"
    /\ HostTakeBack
    /\ pans' = [pans EXCEPT ![p] = TakeBackAnswer]
    /\ pph' = [pph EXCEPT ![p] = "returned"]
    /\ UNCHANGED <<pubRow, undoRow, told>>
    /\ UNCHANGED <<adminPub, adminDel, hcrash, dcrash, committed1, prunedLive, lostEarlier,
                   dlate, lostAnswer, lateSettle>>

\* Settle the claim once (UPDATE ... WHERE state = 'claimed'), and the
\* publication row from the same answer: removed means it was published,
\* stopped that it never will be. The press says what the row says.
FromAnswer(a) == CASE a = "removed" -> "published"
                   [] a = "stopped" -> "not_published"
                   [] OTHER -> "pending"
Record(p) ==
    /\ pph[p] = "returned"
    /\ undoRow' = IF undoRow = "claimed" THEN pans[p] ELSE undoRow
    /\ pubRow' = IF undoRow = "claimed" /\ pubRow = "pending" THEN FromAnswer(pans[p])
                 ELSE pubRow
    /\ told' = [told EXCEPT ![p] = undoRow']
    /\ pph' = [pph EXCEPT ![p] = "done"]
    /\ lateSettle' = (lateSettle \/ (undoRow = "claimed" /\ age["G1"] = "old"))
    /\ UNCHANGED <<host, pans>>
    /\ UNCHANGED <<adminPub, adminDel, hcrash, dcrash, committed1, removedG1, stoppedG1,
                   foreignGone, prunedLive, lostEarlier, dlate, lostAnswer>>

\* Once both rows are settled, Daimon acknowledges the result; only then may
\* the host prune it (POST .../generations/{g}/ack).
HostAck ==
    /\ acked' = TRUE
    /\ UNCHANGED <<rec, src, marker, saved, savedRec, st, back, memory, clock, daimon, ghosts>>

Ack ==
    /\ undoRow \in Results /\ pubRow # "pending" /\ ~acked
    /\ HostAck

\* Daimon dies with a press in flight, before or after the host acted.
DaimonCrash ==
    /\ ~dcrash /\ \E p \in Presses : pph[p] \in {"calling", "returned"}
    /\ dcrash' = TRUE
    /\ lostAnswer' = (lostAnswer \/ \E p \in Presses : pph[p] = "returned")
    /\ pph' = [p \in Presses |-> IF pph[p] \in {"calling", "returned"} THEN "dead" ELSE pph[p]]
    /\ UNCHANGED <<host, pubRow, undoRow, pans, told>>
    /\ UNCHANGED <<adminPub, adminDel, hcrash, committed1, removedG1, stoppedG1, foreignGone,
                   prunedLive, lostEarlier, dlate, lateSettle>>

\* Check again on a claimed undo (a person, or Daimon's settle of open rows).
Retry(p) ==
    /\ pph[p] \in {"done", "dead"} /\ undoRow = "claimed"
    /\ pph' = [pph EXCEPT ![p] = "idle"] /\ told' = [told EXCEPT ![p] = "-"]
    /\ pans' = [pans EXCEPT ![p] = "-"]
    /\ UNCHANGED <<host, pubRow, undoRow, ghosts>>

---------------------------------------------------------------------------
Next ==
    \/ \E t \in Toks : Admit(t) \/ CommitReject(t) \/ CommitStart(t) \/ CommitSwap(t)
                       \/ CommitEnd(t) \/ CommitFail(t)
                       \/ Expire(t) \/ Age(t) \/ Forget(t)
    \/ AdminPublish \/ AdminDelete \/ SweepExpire \/ SweepIdle \/ LazyStart \/ Restart
    \/ DataAdmit \/ DataWrite \/ DExpire
    \/ Settle \/ QueryRead \/ QueryEnd \/ Ack \/ DaimonCrash
    \/ \E p \in Presses : Press(p) \/ TakeBack(p) \/ TakeBackCut(p) \/ Record(p) \/ Retry(p)

Spec == Init /\ [][Next]_vars

(* Liveness assumptions. An upload in flight ends (the body arrives within  *)
(* the body timeout, or the request dies); time passes; Daimon settles open *)
(* rows, acknowledges settled results, and a claimed undo is pressed again  *)
(* or swept. Nobody has to press Undo at all: only a claimed undo is driven *)
(* (an unconditional press would settle the publication row from the       *)
(* take-back's answer and hide a row that never settles on its own).       *)
Redriven(p) == undoRow = "claimed" /\ Press(p)
Fair ==
    /\ WF_vars(Settle) /\ WF_vars(QueryRead) /\ WF_vars(QueryEnd) /\ WF_vars(Ack)
    /\ \A t \in Toks : /\ WF_vars(Expire(t)) /\ WF_vars(Age(t))
                       /\ WF_vars(CommitStart(t) \/ CommitReject(t))
                       /\ WF_vars(CommitEnd(t) \/ CommitFail(t) \/ CommitSwap(t))
    /\ \A p \in Presses : /\ WF_vars(Redriven(p)) /\ WF_vars(TakeBack(p))
                          /\ WF_vars(Record(p)) /\ WF_vars(Retry(p))
LiveSpec == Spec /\ Fair

---------------------------------------------------------------------------
TypeOK ==
    /\ rec \in Gens \cup {None} /\ src \in Gens \cup {None} /\ saved \in Gens \cup {None}
    /\ savedRec \in Gens \cup {None}
    /\ proc \in Gens \cup {None} /\ lock \in Toks \cup {None} /\ marker \in BOOLEAN
    /\ st \in [Toks -> {"none", "admitted", "committed", "refused", "lost"}]
    /\ back \in [Toks -> Marks] /\ acked \in BOOLEAN
    /\ up \in [Toks -> {"idle", "admitted", "committing", "swapped", "done", "refused",
                        "rejected", "dead"}]
    /\ dup \in {"idle", "admitted", "done", "refused", "dead"}
    /\ age \in [Toks -> {"fresh", "expired", "old"}] /\ dage \in {"fresh", "expired"}
    /\ pubRow \in {"pending", "published", "not_published", "unknown"}
    /\ undoRow \in {"none", "claimed"} \cup Results
    /\ pph \in [Presses -> {"idle", "calling", "returned", "done", "dead"}]
    /\ pans \in [Presses -> {"-"} \cup Results]
    /\ told \in [Presses -> {"-", "never", "busy"} \cup Results]

\* 1. After the host took G1 back (removed or stopped), G1 is never served.
NoServeAfterUndo == (removedG1 \/ stoppedG1) => "G1" \notin Visible

\* 2. A take-back never removes another generation that was being served.
NoForeignRemoval == ~foreignGone

\* 3. "Not published" is written only for a G1 that never went live, and
\*    nothing serves G1 after it is written.
NoFalseFailed ==
    pubRow = "not_published" => (~committed1 /\ "G1" \notin Visible)

\* 4. What Daimon's journal and the press say is true of the host.
JournalTrue ==
    /\ undoRow \in Results => "G1" \notin Visible
    /\ \A p \in Presses : told[p] \in Results => "G1" \notin Visible
    /\ \A p \in Presses : told[p] = "never" => (~committed1 /\ "G1" \notin Visible)

\* 5. The result names what happened: removed by this undo, stopped before it
\*    was published, or already gone (nothing taken back by any undo).
TrueResult(r) ==
    CASE r = "removed" -> removedG1
      [] r = "stopped" -> stoppedG1 /\ ~committed1
      [] r = "gone" -> ~removedG1 /\ ~stoppedG1
      [] OTHER -> TRUE
UndoAnswerTrue ==
    /\ TrueResult(undoRow)
    /\ \A p \in Presses : TrueResult(told[p])

\* 6. Every press that got an answer got the one result.
OneResult ==
    \A p, q \in Presses :
        (told[p] \in Results /\ told[q] \in Results) => told[p] = told[q]

\* 7. Outside a commit the source on disk is the record's.
SourceIsRecorded == (lock = None /\ rec # None) => src = rec

\* 8. A failed or crashed re-publish leaves the earlier record, also when the
\*    new one is an editor.
FailKeepsEarlier == ~lostEarlier

\* 9. No data file of G1 lands after G1 was taken back.
NoDataAfterUndo == ~dlate

\* 10. A generation with a kept removed or stopped result is never served, a
\*     visit's cold start included, also after a crash cut its take-back short.
KeptNeverServed == back["G1"] \in TakenBack => "G1" \notin Visible

\* Witnesses: states the safe configs must reach, so their clean results are
\* not vacuous. Each is checked as a violated invariant.
\* An undo stopped an admitted upload of G1 and G2 (published after) stays.
NotRacedUpload ==
    ~(undoRow = "stopped" /\ up["G1"] = "refused" /\ rec = "G2")
\* G1's history was pruned while it was live; the undo still removed it and
\* the row says it was published.
NotForgottenLive ==
    ~(prunedLive /\ undoRow = "removed" /\ pubRow = "published" /\ "G1" \notin Visible)
\* The answer of a take-back that removed G1 was lost; the undo settled
\* "removed" after G1's link history had passed its horizon.
NotLateRedrive ==
    ~(lostAnswer /\ lateSettle /\ undoRow = "removed")
\* G1 was replaced by an editor G2; the undo removed nothing and G2 stays.
NotUndoUnderEditor ==
    ~(Mode("G2") = "edit" /\ committed1 /\ undoRow = "gone" /\ up["G2"] = "done"
      /\ "G2" \in Visible)

PubSettles == <>(pubRow # "pending")
UndoSettles == [](undoRow = "claimed" => <>(undoRow \in Results))
AckSettles == [](undoRow \in Results => <>acked)
=============================================================================
