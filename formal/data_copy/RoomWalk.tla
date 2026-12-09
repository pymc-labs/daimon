----------------------------- MODULE RoomWalk -----------------------------
EXTENDS Integers, FiniteSets, TLC

(***************************************************************************)
(* Whole-room marks and their walk, for one room with days 1..3, copied by *)
(* one run at a time (CopyLease shows that every write is fenced, so a run *)
(* that lost its lease writes nothing; this model has one live run).       *)
(*                                                                         *)
(* The first copy scans days in order (`committed`). A day mark is read    *)
(* again by itself, so a day after `committed` can be stored out of order. *)
(* Overflow in the chat process turns an event into a whole-room mark      *)
(* (`room_edit`, or `room_delete` if any event was a delete). A walk takes *)
(* `walk_seq` (every mark that exists then is older), reads the days its   *)
(* coverage names one unit at a time, persisting `walked_through`, and at  *)
(* its end deletes the room mark only if the mark is older than walk_seq;  *)
(* else it starts again from the first day.                                *)
(*                                                                         *)
(* Cover = "stored": every day stored for the room (the design).           *)
(* Cover = "committed": days up to the ordered scan position.              *)
(* ClearBySeq = FALSE deletes the mark at the end whatever its number.     *)
(* ResetOnRestart = FALSE starts again from where the walk got to.         *)
(* WalkPersisted = FALSE keeps the walk's position in the run's memory.    *)
(***************************************************************************)

CONSTANTS MaxEvents, MaxDeadlines, Budget, Cover, ClearBySeq, ResetOnRestart,
          WalkPersisted

Days == 1..3
Kinds == {"edit", "delete"}
DayOff == [on |-> FALSE, del |-> FALSE, before |-> FALSE]
RoomOff == [on |-> FALSE, del |-> FALSE, older |-> FALSE]
NoUnit == [k |-> "none", d |-> 0]

VARIABLES
    dv, inflight, events,               \* Discord and the chat process
    stored, committed, dm, rm,          \* the store: days, scan position, marks
    walkOn, walked,                     \* the walk: walk_seq taken, walked_through
    pc, unit, resp, left, deadlines,    \* the run
    markedDel                           \* history: latest delete each day whose mark was written

vars == <<dv, inflight, events, stored, committed, dm, rm, walkOn, walked, pc, unit, resp, left,
          deadlines, markedDel>>

Init ==
    /\ dv = [d \in Days |-> 0]
    /\ inflight = {}
    /\ events = 0
    /\ stored = [d \in Days |-> -1]
    /\ committed = 0
    /\ dm = [d \in Days |-> DayOff]
    /\ rm = RoomOff
    /\ walkOn = FALSE /\ walked = 0
    /\ pc = "idle" /\ unit = NoUnit /\ resp = 0 /\ left = 0 /\ deadlines = 0
    /\ markedDel = [d \in Days |-> 0]

Max(a, b) == IF a >= b THEN a ELSE b

-----------------------------------------------------------------------------
(* Discord and the chat process.                                            *)

Change(d, k) ==
    /\ events < MaxEvents
    /\ dv' = [dv EXCEPT ![d] = @ + 1]
    /\ inflight' = inflight \cup {[d |-> d, k |-> k, n |-> dv[d] + 1]}
    /\ events' = events + 1
    /\ UNCHANGED <<stored, committed, dm, rm, walkOn, walked, pc, unit, resp, left, deadlines,
                   markedDel>>

(* The mark is written with a new number: a day mark, or on overflow the    *)
(* whole room (delete wins).                                                *)
Deliver(e, whole) ==
    /\ e \in inflight
    /\ inflight' = inflight \ {e}
    /\ IF whole
       THEN /\ rm' = [on |-> TRUE, del |-> (rm.on /\ rm.del) \/ e.k = "delete", older |-> FALSE]
            /\ UNCHANGED dm
       ELSE /\ dm' = [dm EXCEPT ![e.d] =
                        [on |-> TRUE, del |-> (@.on /\ @.del) \/ e.k = "delete", before |-> FALSE]]
            /\ UNCHANGED rm
    /\ markedDel' = IF e.k = "delete" THEN [markedDel EXCEPT ![e.d] = Max(@, e.n)] ELSE markedDel
    /\ UNCHANGED <<dv, events, stored, committed, walkOn, walked, pc, unit, resp, left, deadlines>>

-----------------------------------------------------------------------------
(* The run.                                                                 *)

AnyDayMark == \E d \in Days : dm[d].on
HasWork == rm.on \/ AnyDayMark \/ committed < 3

Take ==
    /\ pc = "idle" /\ HasWork
    /\ pc' = "plan" /\ left' = Budget
    /\ walkOn' = IF WalkPersisted THEN walkOn ELSE FALSE
    /\ walked' = IF WalkPersisted THEN walked ELSE 0
    /\ UNCHANGED <<dv, inflight, events, stored, committed, dm, rm, unit, resp, deadlines,
                   markedDel>>

(* A deadline (or a crash) at any await: memory is dropped.                 *)
Deadline ==
    /\ pc # "idle" /\ deadlines < MaxDeadlines
    /\ pc' = "idle" /\ unit' = NoUnit /\ deadlines' = deadlines + 1
    /\ UNCHANGED <<dv, inflight, events, stored, committed, dm, rm, walkOn, walked, resp, left,
                   markedDel>>

Covered == IF Cover = "stored" THEN {d \in Days : stored[d] # -1}
           ELSE {d \in Days : d <= committed}
NextWalkDay == {d \in Covered : d > walked}
Min(S) == CHOOSE d \in S : \A e \in S : d <= e

Go(u) == /\ unit' = u /\ pc' = "nextval"

(* The order of work: room_delete, day marks, room_edit, the first copy.    *)
Plan ==
    /\ pc = "plan"
    /\ IF rm.on /\ (rm.del \/ ~AnyDayMark)
       THEN IF ~walkOn
            THEN \* Take walk_seq: every mark that exists now is older.
                 /\ walkOn' = TRUE
                 /\ walked' = IF ResetOnRestart THEN 0 ELSE walked
                 /\ rm' = [rm EXCEPT !.older = TRUE]
                 /\ UNCHANGED <<pc, unit, stored, committed, dm, left>>
            ELSE IF NextWalkDay # {}
            THEN /\ Go([k |-> "walk", d |-> Min(NextWalkDay)])
                 /\ UNCHANGED <<stored, committed, dm, rm, walkOn, walked, left>>
            ELSE \* The walk's end: delete the mark if older than walk_seq, else again.
                 /\ IF rm.older \/ ~ClearBySeq
                    THEN /\ rm' = RoomOff /\ walkOn' = FALSE /\ walked' = 0
                    ELSE /\ walkOn' = FALSE
                         /\ UNCHANGED <<rm, walked>>
                 /\ UNCHANGED <<pc, unit, stored, committed, dm, left>>
       ELSE IF AnyDayMark
       THEN /\ \E d \in Days : dm[d].on /\ Go([k |-> "mark", d |-> d])
            /\ UNCHANGED <<stored, committed, dm, rm, walkOn, walked, left>>
       ELSE IF committed < 3
       THEN /\ Go([k |-> "scan", d |-> committed + 1])
            /\ UNCHANGED <<stored, committed, dm, rm, walkOn, walked, left>>
       ELSE /\ pc' = "idle"
            /\ UNCHANGED <<unit, stored, committed, dm, rm, walkOn, walked, left>>
    /\ UNCHANGED <<dv, inflight, events, resp, deadlines, markedDel>>

(* nextval before the request: every day mark that exists now is older.    *)
NextVal ==
    /\ pc = "nextval"
    /\ dm' = [d \in Days |-> IF dm[d].on THEN [dm[d] EXCEPT !.before = TRUE] ELSE dm[d]]
    /\ pc' = "request"
    /\ UNCHANGED <<dv, inflight, events, stored, committed, rm, walkOn, walked, unit, resp, left,
                   deadlines, markedDel>>

Respond ==
    /\ pc = "request"
    /\ resp' = dv[unit.d]
    /\ pc' = "commit"
    /\ UNCHANGED <<dv, inflight, events, stored, committed, dm, rm, walkOn, walked, unit, left,
                   deadlines, markedDel>>

(* One transaction: the day, its position or walk position, its day mark.   *)
Commit ==
    /\ pc = "commit"
    /\ LET d == unit.d IN
       /\ stored' = [stored EXCEPT ![d] = resp]
       /\ committed' = IF unit.k = "scan" THEN Max(committed, d) ELSE committed
       /\ walked' = IF unit.k = "walk" THEN d ELSE walked
       /\ dm' = IF unit.k = "mark" /\ dm[d].before THEN [dm EXCEPT ![d] = DayOff] ELSE dm
    /\ left' = left - 1
    /\ pc' = IF left - 1 = 0 THEN "idle" ELSE "plan"
    /\ unit' = NoUnit
    /\ UNCHANGED <<dv, inflight, events, rm, walkOn, resp, deadlines, markedDel>>

Next ==
    \/ \E d \in Days, k \in Kinds : Change(d, k)
    \/ \E e \in inflight, whole \in BOOLEAN : Deliver(e, whole)
    \/ Take \/ Deadline \/ Plan \/ NextVal \/ Respond \/ Commit

Spec == Init /\ [][Next]_vars
Fair == /\ WF_vars(Take \/ Plan \/ NextVal \/ Respond \/ Commit)
        /\ \A e \in [d : Days, k : Kinds, n : 1..MaxEvents] : WF_vars(\E w \in BOOLEAN : Deliver(e, w))
FairSpec == Spec /\ Fair

-----------------------------------------------------------------------------

(* A stored day older than a delete whose mark was written is hidden: by a  *)
(* standing room_delete mark or by its own delete mark.                     *)
DeleteHidden ==
    \A d \in Days : stored[d] # -1 /\ stored[d] < markedDel[d] =>
        (rm.on /\ rm.del) \/ (dm[d].on /\ dm[d].del)

Quiescent == pc = "idle" /\ inflight = {} /\ ~rm.on /\ ~AnyDayMark /\ committed = 3

NoHistorySkipped == Quiescent => \A d \in Days : stored[d] = dv[d]

RoomMarkCleared == rm.on ~> ~rm.on
=============================================================================
