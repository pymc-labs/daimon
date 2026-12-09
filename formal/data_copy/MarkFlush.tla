----------------------------- MODULE MarkFlush -----------------------------
EXTENDS Naturals, FiniteSets, TLC

(***************************************************************************)
(* The chat process's marks for one room of one server. Discord edits or   *)
(* deletes messages on days 1 and 2; the process observes each event as a  *)
(* key (day, kind) in memory; a flush detaches the pending keys as a batch *)
(* and writes them as marks in one transaction, which may fail (nothing    *)
(* written), or fail after its commit (written, reported failed). Past     *)
(* Limit day keys the room's keys collapse to one whole-room key (day 0).  *)
(* The process may die, losing what it holds (the stated boundary).        *)
(*                                                                         *)
(* The copy re-reads a marked day, or (a whole-room mark) every day, as    *)
(* one atomic step: its sequence-number rule is CopyLease's and its walk   *)
(* is RoomWalk's. A day is hidden while a delete mark covers it.           *)
(*                                                                         *)
(* RetainFailed: a failed batch is merged back into pending.               *)
(* Dominant: a collapse to the whole room keeps "delete" if any key of it  *)
(* was a delete (else it is "edit": an earlier collapse to a rewalk).      *)
(*                                                                         *)
(* Copy first, publish later: the source starts                            *)
(* unreadable and is published once nothing committed is owed (no mark).   *)
(* The publication's race with a mark's transaction is CopyDebt's; here    *)
(* both are one step.                                                      *)
(* DropUnpublished: marks for a source not yet published are not written   *)
(* (an earlier `sources_of`).                                              *)
(*                                                                         *)
(* One room of one server: each server has its own keys, batch and         *)
(* failures (`data_changes._Server`), so this model is per server.         *)
(* CountInFlight: the limit counts the day keys being written as well as   *)
(* those waiting. Shutdown closes the intake (Close), then the process     *)
(* exits only once nothing is held (Exit); past its deadline it is a       *)
(* Crash. ExitDropsInFlight: Exit once nothing waits, the batch in flight  *)
(* dropped.                                                                *)
(***************************************************************************)

CONSTANTS Limit, MaxEvents, MaxFails, MaxCrashes, RetainFailed, Dominant, DropUnpublished,
          CountInFlight, ExitDropsInFlight

Days == {1, 2}
Keys == {0} \cup Days          \* 0: the whole room
Kinds == {"edit", "delete"}
Pairs == [d : Keys, k : Kinds]

VARIABLES
    dv,          \* Discord's version of each day (moves on each edit or delete)
    up,          \* the chat process is running
    pend,        \* keys in memory: a set of [d, k]
    batch,       \* the detached batch being written (a set of [d, k])
    mk,          \* marks committed: mk[d] is a set of kinds
    stored,      \* the copy's version of each day
    events, fails, crashes,
    delSeen,     \* per day: the latest delete version the running process observed
    crashLost,   \* per day: a delete was observed and lost with the process
    pub,         \* the source is readable
    closing,     \* shutdown began: the intake is closed
    exitLost     \* per day: a delete was observed and lost at a clean exit

vars == <<dv, up, pend, batch, mk, stored, events, fails, crashes, delSeen, crashLost, pub,
          closing, exitLost>>

Init ==
    /\ dv = [d \in Days |-> 0]
    /\ up = TRUE
    /\ pend = {}
    /\ batch = {}
    /\ mk = [d \in Keys |-> {}]
    /\ stored = [d \in Days |-> 0]
    /\ events = 0 /\ fails = 0 /\ crashes = 0
    /\ delSeen = [d \in Days |-> 0]
    /\ crashLost = [d \in Days |-> FALSE]
    /\ pub = FALSE
    /\ closing = FALSE
    /\ exitLost = [d \in Days |-> FALSE]

DayKeys(S) == {p \in S : p.d # 0}
RoomMode(S) == \E p \in S : p.d = 0

DayCount(S) == Cardinality({p.d : p \in DayKeys(S)})

(* Merge keys: union, and past Limit (or once in room mode) one whole-room  *)
(* key whose kind is "delete" if any merged key was (Dominant). B is the    *)
(* batch in flight, counted when CountInFlight.                             *)
Collapse(S, B) ==
    IF RoomMode(S) \/ DayCount(S) + (IF CountInFlight THEN DayCount(B) ELSE 0) > Limit
    THEN {[d |-> 0, k |-> IF Dominant /\ \E p \in S : p.k = "delete" THEN "delete"
                          ELSE IF ~Dominant /\ \E p \in S : p.d = 0 /\ p.k = "delete"
                               THEN "delete" ELSE "edit"]}
    ELSE S

(* A Discord change; the running process observes it as a key.              *)
Change(d, k) ==
    /\ events < MaxEvents
    /\ dv' = [dv EXCEPT ![d] = @ + 1]
    /\ events' = events + 1
    /\ IF up /\ ~closing
       THEN /\ pend' = Collapse(pend \cup {[d |-> d, k |-> k]}, batch)
            /\ delSeen' = IF k = "delete" THEN [delSeen EXCEPT ![d] = dv[d] + 1] ELSE delSeen
       ELSE UNCHANGED <<pend, delSeen, pub>>
    /\ UNCHANGED <<up, batch, mk, stored, fails, crashes, crashLost, pub, closing, exitLost>>

StartFlush ==
    /\ up /\ batch = {} /\ pend # {}
    /\ batch' = pend /\ pend' = {}
    /\ UNCHANGED <<dv, up, mk, stored, events, fails, crashes, delSeen, crashLost, pub, closing,
                   exitLost>>

Write(S) == IF DropUnpublished /\ ~pub THEN mk
            ELSE [d \in Keys |-> mk[d] \cup {p.k : p \in {q \in S : q.d = d}}]

FlushOK ==
    /\ up /\ batch # {}
    /\ mk' = Write(batch) /\ batch' = {}
    /\ UNCHANGED <<dv, up, pend, stored, events, fails, crashes, delSeen, crashLost, pub, closing,
                   exitLost>>

(* Nothing written; the batch is retained and merged with newer keys.       *)
FlushFails ==
    /\ up /\ batch # {} /\ fails < MaxFails
    /\ pend' = IF RetainFailed THEN Collapse(pend \cup batch, {}) ELSE pend
    /\ batch' = {} /\ fails' = fails + 1
    /\ UNCHANGED <<dv, up, mk, stored, events, crashes, delSeen, crashLost, pub, closing,
                   exitLost>>

(* Written, but the commit's answer was lost: retained and written again.   *)
FlushFailsAfterCommit ==
    /\ up /\ batch # {} /\ fails < MaxFails
    /\ mk' = Write(batch)
    /\ pend' = IF RetainFailed THEN Collapse(pend \cup batch, {}) ELSE pend
    /\ batch' = {} /\ fails' = fails + 1
    /\ UNCHANGED <<dv, up, stored, events, crashes, delSeen, crashLost, pub, closing, exitLost>>

HiddenDay(d) == "delete" \in mk[d] \/ "delete" \in mk[0]
Stale(d) == stored[d] < delSeen[d]
InMemory(d) == \E p \in pend \cup batch : p.k = "delete" /\ p.d \in {0, d}

(* The process dies: what it holds is gone (an unpersisted event).          *)
Crash ==
    /\ up /\ crashes < MaxCrashes
    /\ up' = FALSE /\ pend' = {} /\ batch' = {}
    /\ crashLost' = [d \in Days |-> crashLost[d] \/ (Stale(d) /\ ~HiddenDay(d))]
    /\ delSeen' = [d \in Days |-> IF Stale(d) /\ ~HiddenDay(d) THEN 0 ELSE delSeen[d]]
    /\ crashes' = crashes + 1
    /\ closing' = FALSE
    /\ UNCHANGED <<dv, mk, stored, events, fails, pub, exitLost>>

(* Shutdown, once the gateway has closed: no more events are observed.      *)
Close ==
    /\ up /\ ~closing
    /\ closing' = TRUE
    /\ UNCHANGED <<dv, up, pend, batch, mk, stored, events, fails, crashes, delSeen, crashLost,
                   pub, exitLost>>

(* A clean exit: nothing is held (or, unsafe, nothing waits).               *)
Exit ==
    /\ up /\ closing /\ pend = {}
    /\ ExitDropsInFlight \/ batch = {}
    /\ up' = FALSE /\ closing' = FALSE /\ batch' = {}
    /\ exitLost' = [d \in Days |-> exitLost[d] \/ (Stale(d) /\ ~HiddenDay(d))]
    /\ delSeen' = [d \in Days |-> IF Stale(d) /\ ~HiddenDay(d) THEN 0 ELSE delSeen[d]]
    /\ UNCHANGED <<dv, pend, mk, stored, events, fails, crashes, crashLost, pub>>

Restart ==
    /\ ~up
    /\ up' = TRUE
    /\ UNCHANGED <<dv, pend, batch, mk, stored, events, fails, crashes, delSeen, crashLost, pub,
                   closing, exitLost>>

(* The copy re-reads a marked day, consuming its marks (atomic here).       *)
Reread(d) ==
    /\ mk[d] # {}
    /\ stored' = [stored EXCEPT ![d] = dv[d]]
    /\ mk' = [mk EXCEPT ![d] = {}]
    /\ UNCHANGED <<dv, up, pend, batch, events, fails, crashes, delSeen, crashLost, pub,
                   closing, exitLost>>

(* A whole-room mark: every day is read again, then the mark goes.          *)
Walk ==
    /\ mk[0] # {}
    /\ stored' = dv
    /\ mk' = [mk EXCEPT ![0] = {}]
    /\ UNCHANGED <<dv, up, pend, batch, events, fails, crashes, delSeen, crashLost, pub,
                   closing, exitLost>>

(* publish: nothing committed is owed.                                       *)
Publish ==
    /\ ~pub /\ \A d \in Keys : mk[d] = {}
    /\ pub' = TRUE
    /\ UNCHANGED <<dv, up, pend, batch, mk, stored, events, fails, crashes, delSeen, crashLost,
                   closing, exitLost>>

Next ==
    \/ Publish
    \/ \E d \in Days, k \in Kinds : Change(d, k)
    \/ StartFlush \/ FlushOK \/ FlushFails \/ FlushFailsAfterCommit
    \/ Crash \/ Restart \/ Close \/ Exit
    \/ \E d \in Days : Reread(d)
    \/ Walk

Spec == Init /\ [][Next]_vars

TypeOK == /\ pend \subseteq Pairs /\ batch \subseteq Pairs

(* A delete the running process observed is, until the copy has read the    *)
(* day again, in memory or committed as a mark that hides the day.          *)
DeleteKept == \A d \in Days : Stale(d) => HiddenDay(d) \/ InMemory(d)

(* While the source is readable, a delete the running process observed is   *)
(* hidden by a mark or still in memory (the window HiddenFromEvent shows).  *)
ShownDeleteKept == pub => \A d \in Days : Stale(d) => HiddenDay(d) \/ InMemory(d)

(* Memory is bounded: at most Limit day keys waiting and being written       *)
(* together, besides one room key.                                          *)
BoundedMemory == DayCount(pend) + DayCount(batch) <= Limit

(* Witness: hiding starts at the mark's commit, not at Discord's event.     *)
HiddenFromEvent == \A d \in Days : Stale(d) => HiddenDay(d)

(* A clean exit loses no delete the process observed: it is hidden by a     *)
(* committed mark (or read again). Only a crash or the deadline loses one.  *)
CleanExitLosesNothing == \A d \in Days : ~exitLost[d]

(* Witness: a delete observed and lost with the process (the boundary the   *)
(* daily re-check covers within its window only).                           *)
NoCrashLoss == \A d \in Days : ~crashLost[d]
=============================================================================
