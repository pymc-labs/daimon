----------------------------- MODULE CopyLease -----------------------------
EXTENDS Naturals, Integers, FiniteSets, TLC

(***************************************************************************)
(* The copy of one Discord source by workers that loop over the store's    *)
(* own tables (no job queue). One channel R and one archived thread T that *)
(* only a listing finds; days 1 (closed) and 2 (today: the only day that   *)
(* gets new messages; the rewalk's window).                                *)
(*                                                                         *)
(* Store: pending work per source (firstCopy, newDue, rewalkDue with its   *)
(* own position rwPos, pendT for a found thread, markers per day and one  *)
(* for a deleted thread), a lease whose number rises at each take          *)
(* (`valid` abstracts "my number is the current one"), and three distinct  *)
(* positions: committed (last day committed in order), shead (the room     *)
(* head fully scanned) and rwPos (where the rewalk has got to).            *)
(*                                                                         *)
(* A marker's sequence number is abstracted by `before`: the workers whose *)
(* current read took its sequence number after the marker was written.     *)
(* Consuming needs the reading worker in `before`.                         *)
(*                                                                         *)
(* Action boundaries are the real code's: each store transaction, the      *)
(* nextval before a request, the HTTP response, a crash, a deadline, the   *)
(* lease running out under a live worker, Discord's changes and the chat   *)
(* process writing a marker. See README.md for the action-to-code table.   *)
(***************************************************************************)

CONSTANTS w1, w2, Workers, Budget, MaxEvents, MaxCrashes, MaxDeadlines, MaxExpiries,
          Fence, MarkUnstored, ConsumeBySeq, HeadAtCommit, ThreadsBeforeMark,
          RewalkPosition, AbsenceDeletes, GoneRefusedKeeps, ListRefusedHolds, RequeueMoved,
          MaxRefusals

R == "r"
T == "t"
Rooms == {R, T}
Days == {1, 2}
None == "none"
NoUnit == [k |-> "none", x |-> R, d |-> 0]
Off == [on |-> FALSE, n |-> -1, before |-> {}]

VARIABLES
    dv, dhead, alive, inflight, events, rearch,        \* Discord and the gateway
    stored, committed, shead, firstCopy, newDue,       \* the store
    rewalkDue, rwPos, pendT, listed, listHeld, mk, mkGone,
    valid, holder, expired,                            \* the lease
    pc, unit, resp, obs, left, newScan, doneNew,       \* each worker's memory
    skip, lsaw,
    crashes, deadlines, expiries, refusals,            \* bounds
    consumedNeed, staleCommit, deletedAlive,           \* history
    goneMarked, needTick

discord == <<dv, dhead, alive, inflight, events, rearch>>
store == <<stored, committed, shead, firstCopy, newDue, rewalkDue, rwPos, pendT, listed, listHeld, mk, mkGone>>
lease == <<valid, holder, expired>>
local == <<pc, unit, resp, obs, left, newScan, doneNew, skip, lsaw>>
bounds == <<crashes, deadlines, expiries, refusals>>
history == <<consumedNeed, staleCommit, deletedAlive, goneMarked, needTick>>
vars == <<discord, store, lease, local, bounds, history>>

Max(a, b) == IF a >= b THEN a ELSE b

Init ==
    /\ dv = [x \in Rooms |-> [d \in Days |-> IF x = T /\ d = 2 THEN -1 ELSE 0]]
    /\ dhead = [x \in Rooms |-> 0]
    /\ alive = [x \in Rooms |-> TRUE]
    /\ inflight = {}
    /\ events = 0
    /\ rearch = FALSE
    /\ stored = [x \in Rooms |-> [d \in Days |-> -1]]
    /\ committed = [x \in Rooms |-> 0]
    /\ shead = [x \in Rooms |-> -1]
    /\ firstCopy = TRUE
    /\ newDue = FALSE
    /\ rewalkDue = FALSE
    /\ rwPos = 0
    /\ pendT = FALSE
    /\ listed = FALSE
    /\ listHeld = FALSE
    /\ mk = [x \in Rooms |-> [d \in Days |-> Off]]
    /\ mkGone = Off
    /\ valid = [w \in Workers |-> FALSE]
    /\ holder = None
    /\ expired = FALSE
    /\ pc = [w \in Workers |-> "idle"]
    /\ unit = [w \in Workers |-> NoUnit]
    /\ resp = [w \in Workers |-> 0]
    /\ obs = [w \in Workers |-> 0]
    /\ left = [w \in Workers |-> 0]
    /\ newScan = [w \in Workers |-> FALSE]
    /\ doneNew = [w \in Workers |-> FALSE]
    /\ skip = [w \in Workers |-> {}]
    /\ lsaw = [w \in Workers |-> FALSE]
    /\ crashes = 0
    /\ deadlines = 0
    /\ expiries = 0
    /\ refusals = 0
    /\ consumedNeed = [x \in Rooms |-> [d \in Days |-> -1]]
    /\ staleCommit = FALSE
    /\ deletedAlive = FALSE
    /\ goneMarked = FALSE
    /\ needTick = FALSE

-----------------------------------------------------------------------------
(* Discord changes and the chat process's markers.                          *)

Edit(x, d) ==
    /\ alive[x] /\ events < MaxEvents /\ dv[x][d] >= 0
    /\ dv' = [dv EXCEPT ![x][d] = @ + 1]
    /\ inflight' = inflight \cup {[x |-> x, d |-> d, n |-> dv[x][d] + 1]}
    /\ events' = events + 1
    /\ UNCHANGED <<dhead, alive, rearch, store, lease, local, bounds, history>>

NewMessage ==
    /\ events < MaxEvents
    /\ dv' = [dv EXCEPT ![R][2] = @ + 1]
    /\ dhead' = [dhead EXCEPT ![R] = @ + 1]
    /\ events' = events + 1
    /\ UNCHANGED <<alive, inflight, rearch, store, lease, local, bounds, history>>

(* The archived thread gains a message on a new day and is archived again   *)
(* between two inventories: only a listing after the mark can see it.       *)
ThreadNewDay ==
    /\ alive[T] /\ events < MaxEvents
    /\ dv' = [dv EXCEPT ![T][2] = IF @ = -1 THEN 0 ELSE @ + 1]
    /\ dhead' = [dhead EXCEPT ![T] = @ + 1]
    /\ rearch' = TRUE
    /\ events' = events + 1
    /\ needTick' = TRUE
    /\ UNCHANGED <<alive, inflight, store, lease, local, bounds, consumedNeed, staleCommit,
                   deletedAlive, goneMarked>>

DeleteThread ==
    /\ alive[T] /\ events < MaxEvents
    /\ alive' = [alive EXCEPT ![T] = FALSE]
    /\ inflight' = inflight \cup {[x |-> T, d |-> 0, n |-> 0]}
    /\ events' = events + 1
    /\ UNCHANGED <<dv, dhead, rearch, store, lease, local, bounds, history>>

(* The chat process writes the event as a marker with a new sequence number *)
(* (`before` empties). MarkUnstored = FALSE drops an event for a day the    *)
(* store does not hold yet: the first briefs' `defer_rereads`.              *)
Deliver(e) ==
    /\ e \in inflight
    /\ inflight' = inflight \ {e}
    /\ IF e.d = 0
       THEN /\ mkGone' = [on |-> TRUE, n |-> 0, before |-> {}]
            /\ UNCHANGED mk
       ELSE /\ mk' = IF MarkUnstored \/ stored[e.x][e.d] # -1
                     THEN [mk EXCEPT ![e.x][e.d] =
                              [on |-> TRUE, n |-> Max(@.n, e.n), before |-> {}]]
                     ELSE mk
            /\ UNCHANGED mkGone
    /\ goneMarked' = (goneMarked \/ e.d = 0)
    /\ UNCHANGED <<dv, dhead, alive, events, rearch, stored, committed, shead, firstCopy,
                   newDue, rewalkDue, rwPos, pendT, listed, listHeld, lease, local, bounds, consumedNeed,
                   staleCommit, deletedAlive, needTick>>

TickNew ==
    /\ ~newDue
    /\ newDue' = TRUE
    /\ UNCHANGED <<discord, stored, committed, shead, firstCopy, rewalkDue, rwPos,
                   pendT, listed, listHeld, mk, mkGone, lease, local, bounds, history>>

TickDaily ==
    /\ ~rewalkDue
    /\ rewalkDue' = TRUE
    /\ rwPos' = 0
    /\ needTick' = FALSE
    /\ UNCHANGED <<discord, stored, committed, shead, firstCopy, newDue, pendT,
                   listed, listHeld, mk, mkGone, lease, local, bounds, consumedNeed, staleCommit,
                   deletedAlive, goneMarked>>

-----------------------------------------------------------------------------
(* The lease.                                                               *)

AnyMark == \E x \in Rooms, d \in Days : mk[x][d].on
HasWork == firstCopy \/ newDue \/ rewalkDue \/ pendT \/ AnyMark \/ mkGone.on \/ listHeld

Take(w) ==
    /\ pc[w] = "idle"
    /\ holder = None \/ expired
    /\ HasWork
    /\ valid' = [v \in Workers |-> v = w]
    /\ holder' = w
    /\ expired' = FALSE
    /\ pc' = [pc EXCEPT ![w] = "plan"]
    /\ left' = [left EXCEPT ![w] = Budget]
    /\ doneNew' = [doneNew EXCEPT ![w] = FALSE]
    /\ skip' = [skip EXCEPT ![w] = {}]
    \* RewalkPosition = FALSE: a continuation starts the rewalk over.
    /\ rwPos' = IF RewalkPosition THEN rwPos ELSE 0
    /\ UNCHANGED <<discord, stored, committed, shead, firstCopy, newDue, rewalkDue,
                   pendT, listed, listHeld, mk, mkGone, unit, resp, obs, newScan, lsaw, bounds, history>>

(* The lease runs out under a live worker (slow, paused, or a lost lock).   *)
Expire ==
    /\ holder # None /\ ~expired /\ expiries < MaxExpiries
    /\ expired' = TRUE
    /\ expiries' = expiries + 1
    /\ UNCHANGED <<discord, store, valid, holder, local, crashes, deadlines, refusals, history>>

(* Give the lease back, only if it is still ours (a fenced update).         *)
GiveBack(w) ==
    /\ holder' = IF valid[w] THEN None ELSE holder
    /\ expired' = IF valid[w] THEN FALSE ELSE expired
    /\ valid' = [valid EXCEPT ![w] = FALSE]

Release(w) ==
    /\ pc[w] = "release"
    /\ GiveBack(w)
    /\ pc' = [pc EXCEPT ![w] = "idle"]
    /\ unit' = [unit EXCEPT ![w] = NoUnit]
    /\ UNCHANGED <<discord, store, resp, obs, left, newScan, doneNew, skip, lsaw, bounds,
                   history>>

Crash(w) ==
    /\ pc[w] # "idle" /\ crashes < MaxCrashes
    /\ pc' = [pc EXCEPT ![w] = "idle"]
    /\ unit' = [unit EXCEPT ![w] = NoUnit]
    /\ crashes' = crashes + 1
    /\ UNCHANGED <<discord, store, lease, resp, obs, left, newScan, doneNew, skip, lsaw,
                   deadlines, expiries, refusals, history>>

(* The run's deadline at any await: drop what is in memory, continue later. *)
Deadline(w) ==
    /\ pc[w] \notin {"idle", "release"} /\ deadlines < MaxDeadlines
    /\ GiveBack(w)
    /\ pc' = [pc EXCEPT ![w] = "idle"]
    /\ unit' = [unit EXCEPT ![w] = NoUnit]
    /\ deadlines' = deadlines + 1
    /\ UNCHANGED <<discord, store, resp, obs, left, newScan, doneNew, skip, lsaw, crashes,
                   expiries, refusals, history>>

-----------------------------------------------------------------------------
(* A worker's run.                                                          *)

Start(x) == IF committed[x] = 2 THEN 2 ELSE committed[x] + 1

Go(w, u, next) ==
    /\ unit' = [unit EXCEPT ![w] = u]
    /\ pc' = [pc EXCEPT ![w] = next]

(* A fenced write that is not a day: lost lease means stop, else write.     *)
Fenced(w, write) ==
    IF Fence /\ ~valid[w]
    THEN /\ pc' = [pc EXCEPT ![w] = "idle"]
         /\ UNCHANGED <<store, unit, staleCommit>>
    ELSE /\ write
         /\ pc' = [pc EXCEPT ![w] = "plan"]
         /\ staleCommit' = (staleCommit \/ ~valid[w])
         /\ UNCHANGED unit

(* Read the store's pending work and pick the next unit, by priority.       *)
Plan(w) ==
    /\ pc[w] = "plan"
    /\ IF mkGone.on /\ "gone" \notin skip[w]
       THEN /\ Go(w, [k |-> "gone", x |-> T, d |-> 0], "nextval")
            /\ UNCHANGED <<store, newScan, doneNew, staleCommit>>
       ELSE IF AnyMark
       THEN /\ \E x \in Rooms, d \in Days :
                  mk[x][d].on /\ Go(w, [k |-> "mark", x |-> x, d |-> d], "nextval")
            /\ UNCHANGED <<store, newScan, doneNew, staleCommit>>
       ELSE IF firstCopy /\ shead[R] = -1
       THEN /\ Go(w, [k |-> "scan", x |-> R, d |-> 0], "observe")
            /\ newScan' = [newScan EXCEPT ![w] = FALSE]
            /\ UNCHANGED <<store, doneNew, staleCommit>>
       ELSE IF firstCopy /\ ~listed /\ "list" \notin skip[w]
       THEN /\ Go(w, [k |-> "list", x |-> T, d |-> 1], "listreq")
            /\ UNCHANGED <<store, newScan, doneNew, staleCommit>>
       ELSE IF listHeld /\ ~firstCopy /\ "list" \notin skip[w]
       THEN \* A held listing is tried again (incremental from the unmoved mark).
            /\ Go(w, [k |-> "list", x |-> T, d |-> 0], "listreq")
            /\ UNCHANGED <<store, newScan, doneNew, staleCommit>>
       ELSE IF pendT
       THEN /\ Go(w, [k |-> "scan", x |-> T, d |-> 0], "observe")
            /\ newScan' = [newScan EXCEPT ![w] = FALSE]
            /\ UNCHANGED <<store, doneNew, staleCommit>>
       ELSE IF firstCopy
       THEN /\ Fenced(w, /\ firstCopy' = FALSE
                         /\ UNCHANGED <<stored, committed, shead, newDue, rewalkDue,
                                        rwPos, pendT, listed, listHeld, mk, mkGone>>)
            /\ UNCHANGED <<newScan, doneNew>>
       ELSE IF newDue /\ ~doneNew[w]
       THEN /\ Go(w, [k |-> "newcheck", x |-> R, d |-> 0], "newobs")
            /\ doneNew' = [doneNew EXCEPT ![w] = TRUE]
            /\ UNCHANGED <<store, newScan, staleCommit>>
       ELSE IF rewalkDue /\ rwPos = 0
       THEN /\ Go(w, [k |-> "list", x |-> T, d |-> 0], "listreq")
            /\ UNCHANGED <<store, newScan, doneNew, staleCommit>>
       ELSE IF rewalkDue /\ rwPos = 1
       THEN /\ Go(w, [k |-> "rewalk", x |-> R, d |-> 2], "nextval")
            /\ UNCHANGED <<store, newScan, doneNew, staleCommit>>
       ELSE IF rewalkDue /\ rwPos = 2 /\ committed[T] = 2
       THEN /\ Go(w, [k |-> "rewalk", x |-> T, d |-> 2], "nextval")
            /\ UNCHANGED <<store, newScan, doneNew, staleCommit>>
       ELSE IF rewalkDue
       THEN /\ Fenced(w, /\ rewalkDue' = FALSE
                         /\ rwPos' = 0
                         /\ UNCHANGED <<stored, committed, shead, firstCopy, newDue,
                                        pendT, listed, listHeld, mk, mkGone>>)
            /\ UNCHANGED <<newScan, doneNew>>
       ELSE /\ pc' = [pc EXCEPT ![w] = "release"]
            /\ UNCHANGED <<store, unit, newScan, doneNew, staleCommit>>
    /\ UNCHANGED <<discord, lease, resp, obs, left, skip, lsaw, bounds, consumedNeed, deletedAlive,
                   goneMarked, needTick>>

(* The head the scan will set, read before any of its days. HeadAtCommit =  *)
(* FALSE writes it now, before the days are committed.                       *)
WriteHeadEarly(w, x) ==
    IF HeadAtCommit THEN UNCHANGED <<shead, staleCommit>>
    ELSE IF Fence /\ ~valid[w] THEN UNCHANGED <<shead, staleCommit>>
    ELSE /\ shead' = [shead EXCEPT ![x] = dhead[x]]
         /\ staleCommit' = (staleCommit \/ ~valid[w])

Observe(w) ==
    /\ pc[w] = "observe"
    /\ LET x == unit[w].x IN
         /\ obs' = [obs EXCEPT ![w] = dhead[x]]
         /\ unit' = [unit EXCEPT ![w].d = Start(x)]
         /\ WriteHeadEarly(w, x)
    /\ pc' = [pc EXCEPT ![w] = "nextval"]
    /\ UNCHANGED <<discord, stored, committed, firstCopy, newDue, rewalkDue, rwPos,
                   pendT, listed, listHeld, mk, mkGone, lease, resp, left, newScan, doneNew, skip, lsaw,
                   bounds, consumedNeed, deletedAlive, goneMarked, needTick>>

NewObserve(w) ==
    /\ pc[w] = "newobs"
    /\ obs' = [obs EXCEPT ![w] = dhead[R]]
    /\ IF dhead[R] = shead[R]
       THEN /\ pc' = [pc EXCEPT ![w] = "newclear"]
            /\ UNCHANGED <<unit, newScan, shead, staleCommit>>
       ELSE /\ unit' = [unit EXCEPT ![w] = [k |-> "scan", x |-> R, d |-> Start(R)]]
            /\ newScan' = [newScan EXCEPT ![w] = TRUE]
            /\ pc' = [pc EXCEPT ![w] = "nextval"]
            /\ WriteHeadEarly(w, R)
    /\ UNCHANGED <<discord, stored, committed, firstCopy, newDue, rewalkDue, rwPos,
                   pendT, listed, listHeld, mk, mkGone, lease, resp, left, doneNew, skip, lsaw, bounds,
                   consumedNeed, deletedAlive, goneMarked, needTick>>

NewClear(w) ==
    /\ pc[w] = "newclear"
    /\ Fenced(w, /\ newDue' = FALSE
                 /\ UNCHANGED <<stored, committed, shead, firstCopy, rewalkDue, rwPos,
                                pendT, listed, listHeld, mk, mkGone>>)
    /\ UNCHANGED <<discord, lease, resp, obs, left, newScan, doneNew, skip, lsaw, bounds,
                   consumedNeed, deletedAlive, goneMarked, needTick>>

(* nextval before the request: every marker that exists now is older.       *)
NextVal(w) ==
    /\ pc[w] = "nextval"
    /\ mk' = [x \in Rooms |-> [d \in Days |->
                IF mk[x][d].on THEN [mk[x][d] EXCEPT !.before = @ \cup {w}] ELSE mk[x][d]]]
    /\ mkGone' = IF mkGone.on THEN [mkGone EXCEPT !.before = @ \cup {w}] ELSE mkGone
    /\ pc' = [pc EXCEPT ![w] = "request"]
    /\ UNCHANGED <<discord, stored, committed, shead, firstCopy, newDue, rewalkDue,
                   rwPos, pendT, listed, listHeld, lease, unit, resp, obs, left, newScan, doneNew,
                   skip, lsaw, bounds, history>>

(* Discord answers: the day's content, 10003 (-2) for a deleted channel.     *)
(* Confirming a deleted thread may be refused (403), alive or not.          *)
Respond(w) ==
    /\ pc[w] = "request"
    /\ LET u == unit[w]
           plain == IF ~alive[u.x] THEN -2 ELSE IF u.k = "gone" THEN 1 ELSE dv[u.x][u.d]
       IN \/ /\ resp' = [resp EXCEPT ![w] = plain]
             /\ UNCHANGED refusals
          \/ /\ u.k = "gone" /\ refusals < MaxRefusals
             /\ resp' = [resp EXCEPT ![w] = -3]
             /\ refusals' = refusals + 1
    /\ pc' = [pc EXCEPT ![w] = "commit"]
    /\ UNCHANGED <<discord, store, lease, unit, obs, left, newScan, doneNew, skip, lsaw,
                   crashes, deadlines, expiries, history>>

Consumed(w, m) == m.on /\ (~ConsumeBySeq \/ w \in m.before)

(* One transaction: the lease check (an UPDATE of the lease row that also   *)
(* renews it), the day's write, its position and the markers it consumes.   *)
Commit(w) ==
    /\ pc[w] = "commit"
    /\ LET u == unit[w]
           x == u.x
           d == u.d
           r == resp[w]
           lastDay == u.k = "scan" /\ d = 2
           nleft == left[w] - 1
       IN
       IF Fence /\ ~valid[w]
       THEN /\ pc' = [pc EXCEPT ![w] = "idle"]
            /\ UNCHANGED <<store, unit, left, expired, skip, history>>
       ELSE
       /\ staleCommit' = (staleCommit \/ ~valid[w])
       /\ expired' = IF valid[w] THEN FALSE ELSE expired
       /\ left' = [left EXCEPT ![w] = nleft]
       /\ IF r = -2
          THEN \* Discord's positive answer: the channel is gone.
               /\ stored' = [stored EXCEPT ![x] = [dd \in Days |-> -1]]
               /\ committed' = [committed EXCEPT ![x] = 0]
               /\ shead' = [shead EXCEPT ![x] = -1]
               /\ pendT' = IF x = T THEN FALSE ELSE pendT
               /\ mk' = [mk EXCEPT ![x] = [dd \in Days |->
                           IF Consumed(w, mk[x][dd]) THEN Off ELSE mk[x][dd]]]
               /\ mkGone' = IF x = T /\ Consumed(w, mkGone) THEN Off ELSE mkGone
               /\ deletedAlive' = (deletedAlive \/ alive[x])
               /\ rwPos' = IF u.k = "rewalk" THEN rwPos + 1 ELSE rwPos
               /\ UNCHANGED <<firstCopy, newDue, rewalkDue, listed, listHeld, consumedNeed, skip>>
          ELSE IF u.k = "gone" /\ r = -3 /\ GoneRefusedKeeps
          THEN \* Refused: nothing is proven; the mark stays (its days stay hidden), held.
               /\ skip' = [skip EXCEPT ![w] = @ \cup {"gone"}]
               /\ UNCHANGED <<stored, committed, shead, firstCopy, newDue, rewalkDue,
                              rwPos, pendT, listed, listHeld, mk, mkGone, consumedNeed, deletedAlive>>
          ELSE IF u.k = "gone"
          THEN \* The thread is still there (or, unsafe, refused): keep its days.
               /\ mkGone' = IF Consumed(w, mkGone) THEN Off ELSE mkGone
               /\ UNCHANGED <<stored, committed, shead, firstCopy, newDue, rewalkDue,
                              rwPos, pendT, listed, listHeld, mk, consumedNeed, deletedAlive, skip>>
          ELSE
               /\ stored' = [stored EXCEPT ![x][d] = r]   \* -1: the day holds nothing now
               /\ mk' = IF Consumed(w, mk[x][d]) THEN [mk EXCEPT ![x][d] = Off] ELSE mk
               /\ consumedNeed' = IF Consumed(w, mk[x][d])
                                  THEN [consumedNeed EXCEPT ![x][d] = Max(@, mk[x][d].n)]
                                  ELSE consumedNeed
               \* committed_day is the last day with messages committed in order
               /\ committed' = IF u.k = "scan" /\ r # -1
                               THEN [committed EXCEPT ![x] = Max(@, d)] ELSE committed
               /\ shead' = IF lastDay /\ HeadAtCommit
                           THEN [shead EXCEPT ![x] = obs[w]] ELSE shead
               /\ pendT' = IF lastDay /\ x = T THEN FALSE ELSE pendT
               /\ newDue' = IF lastDay /\ newScan[w] THEN FALSE ELSE newDue
               /\ rwPos' = IF u.k = "rewalk" THEN rwPos + 1 ELSE rwPos
               /\ UNCHANGED <<firstCopy, rewalkDue, listed, listHeld, mkGone, deletedAlive, skip>>
       /\ IF nleft = 0
          THEN /\ pc' = [pc EXCEPT ![w] = "release"]
               /\ UNCHANGED unit
          ELSE IF u.k = "scan" /\ d < 2 /\ r # -2
          THEN /\ pc' = [pc EXCEPT ![w] = "nextval"]
               /\ unit' = [unit EXCEPT ![w].d = d + 1]
          ELSE /\ pc' = [pc EXCEPT ![w] = "plan"]
               /\ UNCHANGED unit
    /\ UNCHANGED <<discord, valid, holder, resp, obs, newScan, doneNew, lsaw, bounds, goneMarked,
                   needTick>>

(* A listing: full (d = 1, the first copy) or after the mark (d = 0, the     *)
(* rewalk's daily listing).                                                  *)
(* The listing may be refused (403), or stop where paging cannot advance;    *)
(* either way it is not complete. It carries the thread's last message id.   *)
ListRespond(w) ==
    /\ pc[w] = "listreq"
    /\ \/ /\ resp' = [resp EXCEPT ![w] =
                      IF alive[T] /\ (unit[w].d = 1 \/ ~listed \/ rearch) THEN 1 ELSE 0]
          /\ lsaw' = [lsaw EXCEPT ![w] = rearch]
          /\ UNCHANGED refusals
       \/ /\ refusals < MaxRefusals
          /\ resp' = [resp EXCEPT ![w] = -3]
          /\ lsaw' = [lsaw EXCEPT ![w] = FALSE]
          /\ refusals' = refusals + 1
    /\ obs' = [obs EXCEPT ![w] = dhead[T]]
    /\ pc' = [pc EXCEPT ![w] = "listcommit"]
    /\ UNCHANGED <<discord, store, lease, unit, left, newScan, doneNew, skip, crashes, deadlines,
                   expiries, history>>

FoundT(w) == resp[w] = 1 /\ (shead[T] = -1 \/ (RequeueMoved /\ obs[w] # shead[T]))
Incomplete(w) == resp[w] = -3 /\ ListRefusedHolds

ListCommit(w) ==
    /\ pc[w] = "listcommit"
    /\ IF Fence /\ ~valid[w]
       THEN /\ pc' = [pc EXCEPT ![w] = "idle"]
            /\ UNCHANGED <<store, left, rearch, skip, history>>
       ELSE
       /\ staleCommit' = (staleCommit \/ ~valid[w])
       /\ left' = [left EXCEPT ![w] = @ - 1]
       \* ListRefusedHolds: an incomplete listing does not move the mark, and the
       \* run holds it; the rewalk still goes on.
       /\ listed' = IF Incomplete(w) THEN listed ELSE TRUE
       /\ listHeld' = IF ~ListRefusedHolds THEN FALSE ELSE resp[w] = -3
       /\ rearch' = IF Incomplete(w) \/ ~lsaw[w] THEN rearch ELSE FALSE
       /\ skip' = IF resp[w] = -3 THEN [skip EXCEPT ![w] = @ \cup {"list"}] ELSE skip
       /\ rwPos' = IF unit[w].d = 0 THEN rwPos + 1 ELSE rwPos
       \* ThreadsBeforeMark: the found thread is written in the mark's transaction.
       /\ pendT' = IF ThreadsBeforeMark THEN pendT \/ FoundT(w) ELSE pendT
       \* AbsenceDeletes: an earlier loop, a thread missing from the listing is gone.
       /\ IF AbsenceDeletes /\ resp[w] = 0 /\ \E d \in Days : stored[T][d] # -1
          THEN /\ stored' = [stored EXCEPT ![T] = [d \in Days |-> -1]]
               /\ committed' = [committed EXCEPT ![T] = 0]
               /\ shead' = [shead EXCEPT ![T] = -1]
               /\ deletedAlive' = (deletedAlive \/ alive[T])
          ELSE UNCHANGED <<stored, committed, shead, deletedAlive>>
       /\ pc' = [pc EXCEPT ![w] =
                   IF ~ThreadsBeforeMark THEN "listmid"
                   ELSE IF left[w] - 1 = 0 THEN "release" ELSE "plan"]
       /\ UNCHANGED <<firstCopy, newDue, rewalkDue, mk, mkGone, consumedNeed>>
    /\ UNCHANGED <<dv, dhead, alive, inflight, events, lease, unit, resp, obs, newScan, doneNew,
                   lsaw, bounds, goneMarked, needTick>>

(* ThreadsBeforeMark = FALSE: the found thread is written after the mark.   *)
ListMid(w) ==
    /\ pc[w] = "listmid"
    /\ IF Fence /\ ~valid[w]
       THEN /\ pc' = [pc EXCEPT ![w] = "idle"]
            /\ UNCHANGED <<pendT, staleCommit>>
       ELSE /\ pendT' = (pendT \/ FoundT(w))
            /\ staleCommit' = (staleCommit \/ ~valid[w])
            /\ pc' = [pc EXCEPT ![w] = IF left[w] = 0 THEN "release" ELSE "plan"]
    /\ UNCHANGED <<discord, stored, committed, shead, firstCopy, newDue, rewalkDue,
                   rwPos, listed, listHeld, mk, mkGone, lease, unit, resp, obs, left, newScan,
                   doneNew, skip, lsaw, bounds, consumedNeed, deletedAlive, goneMarked, needTick>>

-----------------------------------------------------------------------------

Worker(w) ==
    \/ Take(w) \/ Plan(w) \/ Observe(w) \/ NewObserve(w) \/ NewClear(w)
    \/ NextVal(w) \/ Respond(w) \/ Commit(w) \/ ListRespond(w) \/ ListCommit(w)
    \/ ListMid(w) \/ Release(w)

Next ==
    \/ \E x \in Rooms, d \in Days : Edit(x, d)
    \/ NewMessage \/ DeleteThread \/ ThreadNewDay
    \/ \E e \in inflight : Deliver(e)
    \/ TickNew \/ TickDaily \/ Expire
    \/ \E w \in Workers : Worker(w) \/ Crash(w) \/ Deadline(w)

Spec == Init /\ [][Next]_vars

Fair == /\ \A w \in Workers : WF_vars(Worker(w))
        /\ \A e \in [x : Rooms, d : {0} \cup Days, n : 0..MaxEvents] : WF_vars(Deliver(e))

FairSpec == Spec /\ Fair

-----------------------------------------------------------------------------
(* Properties.                                                              *)

(* A run that lost its lease commits nothing.                               *)
LostLeaseCommitsNothing == ~staleCommit

(* Once a marker is consumed, the stored day is at least as new as the      *)
(* change the marker announced: the consuming read started after the event. *)
ConsumedMarkerHeld ==
    \A x \in Rooms, d \in Days : alive[x] => stored[x][d] >= consumedNeed[x][d]

Quiescent ==
    /\ \A w \in Workers : pc[w] = "idle"
    /\ inflight = {}
    /\ ~firstCopy /\ ~newDue /\ ~rewalkDue /\ ~pendT /\ ~AnyMark /\ ~mkGone.on
    /\ dhead[R] = shead[R]
    /\ ~needTick   \* a re-archived thread is seen by the next daily listing
    /\ listed /\ ~listHeld   \* an incomplete listing is held work, not done

(* With nothing pending, every message that exists is in a committed day.   *)
NoHistorySkipped ==
    Quiescent => \A x \in Rooms, d \in Days : alive[x] => stored[x][d] = dv[x][d]

(* A thread a listing has passed is pending or fully copied.                *)
ThreadNeverLost == alive[T] /\ listed => pendT \/ shead[T] # -1

(* A deleted thread's mark, once written, keeps its days hidden until       *)
(* Discord's positive answer removes them.                                  *)
DeletedThreadHidden ==
    goneMarked /\ ~alive[T] => mkGone.on \/ \A d \in Days : stored[T][d] = -1

(* Days are deleted only on Discord's positive answer.                      *)
NoDeleteWithoutEvidence == ~deletedAlive

(* Witness: a live worker that lost its lease is still running while the    *)
(* new holder works (the slow-worker case is reachable).                    *)
NoOverlap == ~\E a, b \in Workers :
                a # b /\ pc[a] \notin {"idle"} /\ pc[b] \notin {"idle"}

RewalkFinishes == rewalkDue ~> ~rewalkDue

Perms == Permutations(Workers)
=============================================================================
