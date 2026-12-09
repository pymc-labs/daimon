------------------------------ MODULE CopyDebt ------------------------------
EXTENDS Integers, FiniteSets, Sequences, TLC

(***************************************************************************)
(* What a copied Discord source owes, and when it may say "up to date"     *)
(* (owes nothing). Two parent rooms p1 and p2, each with one archived thread *)
(* (t1 in p1, t2 in p2) that only a listing of its parent finds; each      *)
(* thread has one day. The parents have no days of their own, like a forum *)
(* channel.                                                                *)
(*                                                                         *)
(* The rule: a refusal leaves a durable debt for the exact thing refused,  *)
(* and a source is up to date only when it owes nothing. The store keeps,  *)
(* per parent, whether its full listing completed (`full`), how far it has *)
(* listed (`lt`, the database's clock read just before the listing's first *)
(* request) and whether a listing is due (`due`). A refused day of the     *)
(* daily re-check becomes an ordinary mark before the re-check moves past  *)
(* it. Status is worked out from what is owed.                             *)
(*                                                                         *)
(* One worker: `CopyLease` covers the lease, its fence and two workers.    *)
(* A run's memory (what it skipped, what it got) is lost at a crash or a   *)
(* deadline; the store's rows survive.                                     *)
(*                                                                         *)
(* Older designs, as constants:                                            *)
(*   GlobalMark   one listed-through mark and one hold for the source; a   *)
(*                listing is complete when every parent in the current     *)
(*                inventory listed, and then clears every parent's debt.   *)
(*   NewFromMark  a parent first seen after the first copy starts as if    *)
(*                listed through now (the code lists it back to the mark). *)
(*   MarkRefusedDay = FALSE   a refused re-check day moves the position    *)
(*                with no mark (an earlier `held=True` commit).            *)
(*   HeldBit      status reads a stored "held" result of the last run,    *)
(*                set when a run met a refusal, cleared when it met none.  *)
(*                                                                         *)
(* Two clocks: the listing's mark is the database's, Discord's archive     *)
(* timestamps are Discord's, behind it by up to Skew. A listing from the   *)
(* mark asks for threads archived at or after the mark less Margin.        *)
(* Margin = 0 is the code as first written.                              *)
(*                                                                         *)
(* Copy first, publish later. A source starts unreadable                 *)
(* (`pub` FALSE), copies and takes the chat process's marks. `publish` is  *)
(* two steps, its check and its commit, under the work row's lock          *)
(* (FOR UPDATE); every debt writer holds that row too: the chat process's  *)
(* mark write takes FOR KEY SHARE, the worker's writes start with the      *)
(* fenced UPDATE of the row. Older designs:                                *)
(*   Locked = FALSE        the check reads the debts with no lock held     *)
(*                         against the writers.                            *)
(*   DropUnpublished       marks are written only for published sources.   *)
(*   ScheduleOnlyPublished the worker copies only published sources.      *)
(*   ClockAtStart          the check reads the re-check's due time by the  *)
(*                         clock at the transaction's start, before it     *)
(*                         waited for the lock.                            *)
(*                                                                         *)
(* Time is not locked: the daily tick (the re-check falls due) can come    *)
(* while publish waits for the work row or holds it. The worker's start of *)
(* the re-check (every parent's listing due, the re-check under way) is a  *)
(* fenced write and waits for the lock.                                    *)
(*                                                                         *)
(* The first copy's room (Room): a channel r with two days, scanned in     *)
(* order. A refused page marks the day being read and stops the scan for   *)
(* the run; the mark's read stores that day only. The first copy ends only *)
(* once r's scan has reached its head. Older design:                       *)
(*   FirstCopyAnyEnd       the first copy ends at the end of any run, also *)
(*                         one that skipped a refused room.                *)
(***************************************************************************)

CONSTANTS Initially, GlobalMark, NewFromMark, MarkRefusedDay, HeldBit, Skew, Margin,
          MaxEvents, MaxMoves, MaxRefusals, MaxStuck, MaxCrashes, MaxTicks, MaxDeletes,
          Locked, DropUnpublished, ScheduleOnlyPublished, MaxChat, ClockAtStart, Room,
          FirstCopyAnyEnd

Parents == {"p1", "p2"}
Threads == {"t1", "t2"}
par == [t \in Threads |-> IF t = "t1" THEN "p1" ELSE "p2"]
Order == <<"t1", "t2">>
Idx(t) == IF t = "t1" THEN 1 ELSE 2
Nothing == [k |-> "none", x |-> "none"]
Days == {1, 2}               \* the first copy's room r: its days, oldest first
RKinds == {"rscan", "rmark"}

VARIABLES
    \* Discord
    readable,   \* the parents the bot can read now (what an inventory lists)
    exists,     \* [Parents -> BOOLEAN]: FALSE once deleted (10003)
    dv,         \* [Threads -> Nat]: the thread day's content version
    head,       \* [Threads -> Nat]: its last message id (moves on new messages only)
    archAt,     \* [Threads -> Int]: when it was last archived, by Discord's clock
    archReal,   \* [Threads -> Nat]: the same moment by the database's clock (history)
    clk,        \* the database's clock; an archive moves it
    \* the store
    row,        \* [Parents -> BOOLEAN]: the parent has a listing row
    full,       \* [Parents -> BOOLEAN]: its full listing completed
    lt,         \* [Parents -> Nat]: listed through
    due,        \* [Parents -> BOOLEAN]: its daily listing is due
    gone,       \* [Parents -> BOOLEAN]: Discord said 10003 for it
    sv,         \* [Threads -> Int]: the stored day's version (-1: none)
    sh,         \* [Threads -> Int]: the head the thread was copied at (-1: none)
    pend,       \* found threads waiting for their copy
    mk,         \* ordinary marks: days to read again
    rcDue,      \* the daily re-check is owed: due by the clock, or under way
    rcRun,      \* the worker started it (`rewalk_room` set)
    rcPos,      \* how far it has got (an index into Order)
    rpos,       \* r's days committed in order (2: its scan reached its head)
    rsv,        \* r's stored days
    rmk,        \* r's marked days
    heldBit,    \* HeldBit only: the last run's stored result
    firstDone,  \* HeldBit only: the first run ended (`first_copy` cleared)
    \* the worker's run, in memory
    pc, unit, got, sample, skip, stuck, passOK, passStart,
    \* bounds and history
    events, moves, refusals, stucks, crashes, ticks, deletes,
    needTick,   \* Discord changed since the last daily tick
    \* copy first, publish later
    pub,        \* the source is readable
    pubPc,      \* publish: "idle", "begun" (its transaction started, waiting for the
                \* lock), "checked" (its check passed, not committed), "done"
    pubSeen,    \* ClockAtStart: the re-check was due by the transaction's start
    pubLate,    \* history: a re-check was owed at the check's instant
    plock,      \* "pub" while publish holds the work row FOR UPDATE, else "none"
    chatPend,   \* threads whose event the chat process holds, its mark not yet written
    shares,     \* threads whose mark write is under way (FOR KEY SHARE held)
    delivered,  \* threads whose last change the chat process saw (history)
    pubBad,     \* history: publication committed while something before it was owed
    chats       \* bound

discord == <<readable, exists, dv, head, archAt, archReal, clk>>
store == <<row, full, lt, due, gone, sv, sh, pend, mk, rcDue, rcRun, rcPos, rpos, rsv, rmk,
           heldBit, firstDone>>
local == <<pc, unit, got, sample, skip, stuck, passOK, passStart>>
bounds == <<events, moves, refusals, stucks, crashes, ticks, deletes, needTick>>
pubvars == <<pub, pubPc, pubSeen, pubLate, plock, chatPend, shares, delivered, pubBad, chats>>
vars == <<discord, store, local, bounds, pubvars>>

Init ==
    /\ readable = Initially
    /\ exists = [p \in Parents |-> TRUE]
    /\ dv = [t \in Threads |-> 1]
    /\ head = [t \in Threads |-> 1]
    /\ archAt = [t \in Threads |-> 0]
    /\ archReal = [t \in Threads |-> 0]
    /\ clk = 0
    /\ row = [p \in Parents |-> FALSE]
    /\ full = [p \in Parents |-> FALSE]
    /\ lt = [p \in Parents |-> 0]
    /\ due = [p \in Parents |-> FALSE]
    /\ gone = [p \in Parents |-> FALSE]
    /\ sv = [t \in Threads |-> -1]
    /\ sh = [t \in Threads |-> -1]
    /\ pend = {}
    /\ mk = {}
    /\ rcDue = FALSE
    /\ rcRun = FALSE
    /\ rcPos = 0
    /\ rpos = IF Room THEN 0 ELSE 2
    /\ rsv = IF Room THEN {} ELSE Days
    /\ rmk = {}
    /\ heldBit = FALSE
    /\ firstDone = FALSE
    /\ pc = "idle" /\ unit = Nothing /\ got = Nothing /\ sample = 0
    /\ skip = {} /\ stuck = {} /\ passOK = {} /\ passStart = 0
    /\ events = 0 /\ moves = 0 /\ refusals = 0 /\ stucks = 0
    /\ crashes = 0 /\ ticks = 0 /\ deletes = 0 /\ needTick = FALSE
    /\ pub = FALSE /\ pubPc = "idle" /\ pubSeen = FALSE /\ pubLate = FALSE /\ plock = "none"
    /\ chatPend = {} /\ shares = {} /\ delivered = {} /\ pubBad = FALSE /\ chats = 0

-----------------------------------------------------------------------------
(* What is owed, and status.                                                *)

Owes(p) == row[p] /\ ~gone[p] /\ (~full[p] \/ due[p])
\* What the rows owe; the re-check due by the clock alone is apart.
RowsOwe == \/ \E p \in Parents : Owes(p)
           \/ pend # {} \/ mk # {} \/ rmk # {} \/ rcRun
UpToDate == ~RowsOwe /\ ~rcDue
Shown == IF HeldBit THEN ~heldBit /\ firstDone /\ pend = {} /\ mk = {} /\ rmk = {} /\ ~rcDue
          ELSE UpToDate

-----------------------------------------------------------------------------
(* Discord, and the daily tick.                                             *)

\* The thread gains a message on its day and is archived again.
NewDay(t) ==
    /\ events < MaxEvents /\ exists[par[t]]
    /\ events' = events + 1
    /\ dv' = [dv EXCEPT ![t] = @ + 1]
    /\ head' = [head EXCEPT ![t] = @ + 1]
    /\ clk' = clk + 1
    /\ archAt' = [archAt EXCEPT ![t] = clk + 1 - Skew]
    /\ archReal' = [archReal EXCEPT ![t] = clk + 1]
    /\ needTick' = TRUE
    /\ UNCHANGED <<readable, exists, store, local, moves, refusals, stucks, crashes, ticks, deletes>>

\* An edit of a stored day while the chat process was down: no mark, the
\* head does not move. Only the daily re-check can see it.
MissedEdit(t) ==
    /\ events < MaxEvents /\ exists[par[t]] /\ sv[t] # -1
    /\ events' = events + 1
    /\ dv' = [dv EXCEPT ![t] = @ + 1]
    /\ needTick' = TRUE
    /\ UNCHANGED <<readable, exists, head, archAt, archReal, clk, store, local, moves, refusals,
                   stucks, crashes, ticks, deletes>>

Drop(p) ==
    /\ moves < MaxMoves /\ p \in readable
    /\ moves' = moves + 1
    /\ readable' = readable \ {p}
    /\ UNCHANGED <<exists, dv, head, archAt, archReal, clk, store, local, events, refusals, stucks,
                   crashes, ticks, deletes, needTick>>

\* Readable again, or for the first time.
Return(p) ==
    /\ moves < MaxMoves /\ p \notin readable /\ exists[p]
    /\ moves' = moves + 1
    /\ readable' = readable \cup {p}
    /\ UNCHANGED <<exists, dv, head, archAt, archReal, clk, store, local, events, refusals, stucks,
                   crashes, ticks, deletes, needTick>>

Delete(p) ==
    /\ deletes < MaxDeletes /\ exists[p]
    /\ deletes' = deletes + 1
    /\ exists' = [exists EXCEPT ![p] = FALSE]
    /\ readable' = readable \ {p}
    /\ UNCHANGED <<dv, head, archAt, archReal, clk, store, local, events, moves, refusals, stucks,
                   crashes, ticks, needTick>>

\* The daily tick: time passes and the re-check falls due (`rewalk_due_at`).
\* Nothing is written and no lock is taken, so it can come at any moment,
\* also while publish waits for the work row or holds it. The worker then
\* starts the re-check in a fenced write (Plan, StartDaily).
Tick ==
    /\ ticks < MaxTicks
    /\ ticks' = ticks + 1
    /\ clk' = clk + 1
    /\ rcDue' = TRUE
    /\ needTick' = FALSE
    /\ UNCHANGED <<readable, exists, dv, head, archAt, archReal, row, full, lt, due, gone, sv, sh,
                   pend, mk, rcRun, rcPos, rpos, rsv, rmk, heldBit, firstDone, local, events, moves,
                   refusals, stucks, crashes, deletes>>

-----------------------------------------------------------------------------
(* The worker.                                                              *)

NewRow(p) == p \in readable /\ ~row[p]
HasWork == \/ \E p \in Parents : Owes(p) \/ NewRow(p)
           \/ pend # {} \/ mk # {} \/ rcDue

\* A run starts by reading the inventory: a parent seen for the first time
\* gets its row (owing a full listing; NewFromMark: as if listed through now).
StartRun ==
    /\ pc = "idle"
    /\ LET late(p) == NewFromMark /\ NewRow(p) /\ \E q \in Parents : full[q]
       IN /\ row' = [p \in Parents |-> row[p] \/ p \in readable]
          /\ full' = [p \in Parents |-> full[p] \/ late(p)]
          /\ lt' = [p \in Parents |-> IF late(p) THEN clk ELSE lt[p]]
    /\ pc' = "run" /\ skip' = {} /\ stuck' = {} /\ passOK' = {}
    /\ UNCHANGED <<discord, due, gone, sv, sh, pend, mk, rcDue, rcRun, rcPos, rpos, rsv, rmk,
                   heldBit, firstDone, unit, got, sample, passStart, bounds>>

Busy(x) == x \in skip \cup stuck \cup passOK
ListNow == {p \in Parents : Owes(p) /\ p \in readable /\ ~Busy(p)}
CheckNow == {p \in Parents : Owes(p) /\ p \notin readable /\ ~Busy(p)}
NextRecheck == {i \in 1..2 : i > rcPos /\ sv[Order[i]] # -1}
RMarkNow == IF "r" \in skip THEN {} ELSE rmk
\* The first copy's scan of r goes on until it reaches its head.
RScanNow == ~firstDone /\ rpos < 2 /\ "r" \notin skip
MarksDone == mk \subseteq skip /\ RMarkNow = {}
ScanDone == MarksDone /\ ~RScanNow
Listed == ScanDone /\ pend \subseteq skip /\ ListNow = {} /\ CheckNow = {}

Go(u) == /\ pc' = "wait" /\ unit' = u
         /\ UNCHANGED <<discord, store, got, skip, stuck, passOK, bounds>>

\* Pick the next unit: marks, the first copy's room, found threads, listings,
\* the check of a parent gone from the inventory, then the re-check.
Plan ==
    /\ pc = "run"
    /\ \/ \E t \in mk \ skip : Go([k |-> "read", x |-> t]) /\ UNCHANGED <<sample, passStart>>
       \/ /\ mk \subseteq skip
          /\ \E d \in RMarkNow : Go([k |-> "rmark", x |-> d])
          /\ UNCHANGED <<sample, passStart>>
       \/ /\ MarksDone /\ RScanNow
          /\ Go([k |-> "rscan", x |-> rpos + 1])
          /\ UNCHANGED <<sample, passStart>>
       \/ /\ ScanDone
          /\ \E t \in pend \ skip : Go([k |-> "read", x |-> t])
          /\ UNCHANGED <<sample, passStart>>
       \/ /\ ScanDone /\ pend \subseteq skip
          /\ \E p \in ListNow :
                /\ Go([k |-> "list", x |-> p])
                \* the database's clock, read just before the first request
                /\ sample' = clk
                /\ passStart' = IF passOK = {} THEN clk ELSE passStart
       \/ /\ ScanDone /\ pend \subseteq skip /\ ListNow = {}
          /\ \E p \in CheckNow : Go([k |-> "check", x |-> p])
          /\ UNCHANGED <<sample, passStart>>
       \* StartDaily: one fenced write, every parent's listing due and the
       \* re-check under way.
       \/ /\ Listed /\ rcDue /\ ~rcRun
          /\ due' = [p \in Parents |-> TRUE] /\ rcRun' = TRUE /\ rcPos' = 0
          /\ UNCHANGED <<discord, row, full, lt, gone, sv, sh, pend, mk, rcDue, rpos, rsv, rmk,
                         heldBit, firstDone, local, bounds>>
       \/ /\ Listed /\ rcRun /\ NextRecheck # {}
          /\ Go([k |-> "recheck", x |-> Order[CHOOSE i \in NextRecheck :
                                              \A j \in NextRecheck : i <= j]])
          /\ UNCHANGED <<sample, passStart>>
       \/ /\ Listed /\ rcRun /\ NextRecheck = {}
          /\ rcDue' = FALSE /\ rcRun' = FALSE /\ rcPos' = 0
          /\ UNCHANGED <<discord, row, full, lt, due, gone, sv, sh, pend, mk, rpos, rsv, rmk, heldBit,
                         firstDone, local, bounds>>
       \/ /\ Listed /\ ~rcDue
          /\ pc' = "idle" /\ unit' = Nothing
          /\ heldBit' = (HeldBit /\ skip # {})
          \* the end of the first copy: once r's scan reached its head
          /\ firstDone' = (firstDone \/ FirstCopyAnyEnd \/ rpos = 2)
          /\ UNCHANGED <<discord, row, full, lt, due, gone, sv, sh, pend, mk, rcDue, rcRun, rcPos,
                         rpos, rsv, rmk, got, sample, skip, stuck, passOK, passStart, bounds>>

Refuse == /\ refusals < MaxRefusals /\ refusals' = refusals + 1
          /\ got' = [k |-> "refused", x |-> "none"]

\* Discord answers.
\* Discord answers a page of r: the day, or a refusal.
RespondRoom ==
    /\ pc = "wait" /\ unit.k \in RKinds
    /\ \/ got' = [k |-> "day", v |-> 0, h |-> 0] /\ UNCHANGED <<refusals, stucks>>
       \/ Refuse /\ UNCHANGED stucks
    /\ pc' = "commit"
    /\ UNCHANGED <<discord, store, unit, sample, skip, stuck, passOK, passStart,
                   events, moves, crashes, ticks, deletes, needTick>>

Respond ==
    /\ pc = "wait" /\ unit.k \notin RKinds
    /\ LET x == unit.x
           p == IF unit.k \in {"read", "recheck"} THEN par[x] ELSE x
       IN \/ /\ ~exists[p]
             /\ got' = [k |-> "gone", x |-> "none"]
             /\ UNCHANGED <<refusals, stucks>>
          \/ /\ exists[p] /\ p \notin readable
             /\ got' = [k |-> "refused", x |-> "none"]
             /\ UNCHANGED <<refusals, stucks>>
          \/ /\ exists[p] /\ p \in readable /\ unit.k # "check"
             /\ Refuse /\ UNCHANGED stucks
          \* The parent of a check is readable again: nothing to do here.
          \/ /\ exists[p] /\ p \in readable /\ unit.k = "check"
             /\ got' = [k |-> "here", x |-> "none"]
             /\ UNCHANGED <<refusals, stucks>>
          \/ /\ exists[p] /\ p \in readable /\ unit.k \in {"read", "recheck"}
             /\ got' = [k |-> "day", v |-> dv[x], h |-> head[x]]
             /\ UNCHANGED <<refusals, stucks>>
          \/ /\ exists[p] /\ p \in readable /\ unit.k = "list"
             /\ got' = [k |-> "found",
                        f |-> {[t |-> t, h |-> head[t]] :
                               t \in {t \in Threads : par[t] = p /\
                                       (~full[p] \/ archAt[t] >= lt[p] - Margin)}}]
             /\ UNCHANGED <<refusals, stucks>>
          \* More than a page archived at one instant: paging cannot advance.
          \/ /\ exists[p] /\ p \in readable /\ unit.k = "list" /\ stucks < MaxStuck
             /\ stucks' = stucks + 1
             /\ got' = [k |-> "stuck", x |-> "none"]
             /\ UNCHANGED refusals
    /\ pc' = "commit"
    /\ UNCHANGED <<discord, store, unit, sample, skip, stuck, passOK, passStart,
                   events, moves, crashes, ticks, deletes, needTick>>

DropThreads(p) ==
    /\ sv' = [t \in Threads |-> IF par[t] = p THEN -1 ELSE sv[t]]
    /\ sh' = [t \in Threads |-> IF par[t] = p THEN -1 ELSE sh[t]]
    /\ pend' = {t \in pend : par[t] # p}
    /\ mk' = {t \in mk : par[t] # p}

\* One fenced transaction for the answer.
\* r's day in one fenced transaction: stored, its older marks consumed, and
\* for the scan its position. A refused scan marks the day it was reading.
CommitRoom ==
    /\ pc = "commit" /\ unit.k \in RKinds
    /\ pc' = "run"
    /\ LET d == unit.x IN
       IF got.k = "day"
       THEN /\ rsv' = rsv \cup {d} /\ rmk' = rmk \ {d}
            /\ rpos' = IF unit.k = "rscan" THEN d ELSE rpos
            /\ UNCHANGED skip
       ELSE /\ rmk' = IF unit.k = "rscan" THEN rmk \cup {d} ELSE rmk
            /\ skip' = skip \cup {"r"}
            /\ UNCHANGED <<rsv, rpos>>
    /\ UNCHANGED <<discord, row, full, lt, due, gone, sv, sh, pend, mk, rcDue, rcRun, rcPos,
                   heldBit, firstDone, unit, got, sample, stuck, passOK, passStart, bounds>>

Commit ==
    /\ pc = "commit" /\ unit.k \notin RKinds
    /\ pc' = "run"
    /\ LET x == unit.x IN
       CASE unit.k \in {"read", "recheck"} /\ got.k = "day" ->
              /\ sv' = [sv EXCEPT ![x] = got.v]
              /\ sh' = [sh EXCEPT ![x] = got.h]
              /\ pend' = pend \ {x}
              /\ mk' = IF got.v = dv[x] THEN mk \ {x} ELSE mk
              /\ rcPos' = IF unit.k = "recheck" THEN Idx(x) ELSE rcPos
              /\ UNCHANGED <<row, full, lt, due, gone, rcDue, heldBit, firstDone, skip, stuck, passOK>>
         [] unit.k \in {"read", "recheck"} /\ got.k = "refused" ->
              \* the debt: a mark or a found thread stays; a re-check day is marked
              \* in the transaction that moves the re-check past it
              /\ mk' = IF unit.k = "recheck" /\ MarkRefusedDay THEN mk \cup {x} ELSE mk
              /\ rcPos' = IF unit.k = "recheck" THEN Idx(x) ELSE rcPos
              /\ skip' = skip \cup {x}
              /\ UNCHANGED <<row, full, lt, due, gone, sv, sh, pend, rcDue, heldBit, firstDone, stuck,
                             passOK>>
         [] got.k = "gone" ->
              LET p == IF unit.k \in {"read", "recheck"} THEN par[x] ELSE x IN
              /\ gone' = [gone EXCEPT ![p] = TRUE]
              /\ DropThreads(p)
              /\ UNCHANGED <<row, full, lt, due, rcDue, rcPos, heldBit, firstDone, skip, stuck, passOK>>
         [] unit.k = "list" /\ got.k = "found" ->
              LET found == {f \in got.f : sh[f.t] # f.h}
                  ok == passOK \cup {x}
              IN /\ pend' = pend \cup {f.t : f \in found}
                 /\ passOK' = ok
                 /\ IF GlobalMark
                    THEN IF readable \subseteq ok
                         THEN /\ full' = [p \in Parents |-> TRUE]
                              /\ lt' = [p \in Parents |-> passStart]
                              /\ due' = [p \in Parents |-> FALSE]
                         ELSE UNCHANGED <<full, lt, due>>
                    ELSE /\ full' = [full EXCEPT ![x] = TRUE]
                         /\ lt' = [lt EXCEPT ![x] = sample]
                         /\ due' = [due EXCEPT ![x] = FALSE]
                 /\ UNCHANGED <<row, gone, sv, sh, mk, rcDue, rcPos, heldBit, firstDone, skip, stuck>>
         [] unit.k \in {"list", "check"} /\ got.k = "refused" ->
              /\ skip' = skip \cup {x}
              /\ UNCHANGED <<row, full, lt, due, gone, sv, sh, pend, mk, rcDue, rcPos,
                             heldBit, firstDone, stuck, passOK>>
         [] got.k = "here" ->
              UNCHANGED <<row, full, lt, due, gone, sv, sh, pend, mk, rcDue, rcPos,
                          heldBit, firstDone, skip, stuck, passOK>>
         [] unit.k = "list" /\ got.k = "stuck" ->
              /\ stuck' = stuck \cup {x}
              /\ UNCHANGED <<row, full, lt, due, gone, sv, sh, pend, mk, rcDue, rcPos,
                             heldBit, firstDone, skip, passOK>>
    /\ UNCHANGED <<discord, unit, got, sample, passStart, bounds, rcRun, rpos, rsv, rmk>>

\* A crash or a deadline: the run's memory is lost, the store stays.
Crash ==
    /\ crashes < MaxCrashes /\ pc # "idle"
    /\ crashes' = crashes + 1
    /\ pc' = "idle" /\ unit' = Nothing /\ got' = Nothing
    /\ skip' = {} /\ stuck' = {} /\ passOK' = {}
    /\ UNCHANGED <<discord, store, sample, passStart, events, moves, refusals, stucks,
                   ticks, deletes, needTick>>

-----------------------------------------------------------------------------
(* The chat process's marks, and publication.                              *)

\* No writer gets the work row while publish holds it FOR UPDATE.
Free == Locked => plock = "none"

\* Discord tells the chat process of an edit or a delete on a stored (old) day.
ChatEvent(t) ==
    /\ chats < MaxChat /\ exists[par[t]] /\ sv[t] # -1
    /\ chats' = chats + 1
    /\ dv' = [dv EXCEPT ![t] = @ + 1]
    /\ delivered' = delivered \cup {t}
    /\ chatPend' = chatPend \cup {t}
    /\ UNCHANGED <<readable, exists, head, archAt, archReal, clk, store, local, bounds,
                   pub, pubPc, pubSeen, pubLate, plock, shares, pubBad>>

\* Its write starts: FOR KEY SHARE on the work row (waits while publish holds it).
MarkStart(t) ==
    /\ t \in chatPend /\ Free
    /\ chatPend' = chatPend \ {t} /\ shares' = shares \cup {t}
    /\ UNCHANGED <<discord, store, local, bounds, pub, pubPc, pubSeen, pubLate, plock, delivered,
                   pubBad, chats>>

\* It commits the mark (DropUnpublished: not for a source that is not published).
MarkCommit(t) ==
    /\ t \in shares
    /\ shares' = shares \ {t}
    /\ mk' = IF DropUnpublished /\ ~pub THEN mk ELSE mk \cup {t}
    /\ UNCHANGED <<discord, row, full, lt, due, gone, sv, sh, pend, rcDue, rcRun, rcPos, rpos, rsv,
                   rmk, heldBit, firstDone, local, bounds, pub, pubPc, pubSeen, pubLate, plock,
                   chatPend, delivered, pubBad, chats>>

\* ClockAtStart only: publish's transaction starts and reads the clock; it
\* may then wait for the work row while time passes.
PubBegin ==
    /\ ClockAtStart /\ ~pub /\ pubPc = "idle"
    /\ pubPc' = "begun" /\ pubSeen' = rcDue
    /\ UNCHANGED <<discord, store, local, bounds, pub, pubLate, plock, chatPend, shares, delivered,
                   pubBad, chats>>

\* The re-check due by the clock, as the check sees it: by the clock read
\* once the lock is held, or (ClockAtStart) by the transaction's start.
SeenDue == IF ClockAtStart THEN pubSeen ELSE rcDue

\* publish: lock the work row (waiting for writers that hold it), check that
\* the first copy is complete and nothing is owed. The check's instant is
\* the boundary: the history records whether a re-check was owed then.
PubCheck ==
    /\ \/ pubPc = "begun"
       \/ pubPc = "idle" /\ ~pub /\ ~ClockAtStart
    /\ (Locked => shares = {})
    /\ firstDone /\ ~RowsOwe /\ ~SeenDue
    /\ pubPc' = "checked"
    /\ plock' = IF Locked THEN "pub" ELSE "none"
    /\ pubLate' = rcDue
    /\ UNCHANGED <<discord, store, local, bounds, pub, pubSeen, chatPend, shares, delivered, pubBad,
                   chats>>

\* ... and commit. The history records what was owed: a re-check owed at the
\* check's instant, a debt committed by a writer, a day of the first copy's
\* room not stored, or a delivered change whose mark should have been
\* committed and whose day is still old. A re-check that falls due after the
\* check is after the boundary.
PubCommit ==
    /\ pubPc = "checked"
    /\ pub' = TRUE /\ pubPc' = "done" /\ plock' = "none"
    /\ pubBad' = \/ pubLate
                 \/ ~(/\ firstDone /\ ~RowsOwe /\ rsv = Days
                      /\ \A t \in delivered \ (chatPend \cup shares) : sv[t] = dv[t])
    /\ UNCHANGED <<discord, store, local, bounds, pubSeen, pubLate, chatPend, shares, delivered,
                   chats>>

Worker == StartRun \/ Plan \/ Respond \/ RespondRoom \/ Commit \/ CommitRoom

Next ==
    \/ Free /\ (ScheduleOnlyPublished => pub) /\ StartRun /\ UNCHANGED pubvars
    \/ Free /\ (Plan \/ Respond \/ RespondRoom \/ Commit \/ CommitRoom) /\ UNCHANGED pubvars
    \/ (Crash \/ Tick) /\ UNCHANGED pubvars
    \/ \E t \in Threads :
          \/ (NewDay(t) \/ MissedEdit(t)) /\ delivered' = delivered \ {t}
             /\ UNCHANGED <<pub, pubPc, pubSeen, pubLate, plock, chatPend, shares, pubBad, chats>>
          \/ ChatEvent(t) \/ MarkStart(t) \/ MarkCommit(t)
    \/ \E p \in Parents : (Drop(p) \/ Return(p) \/ Delete(p)) /\ UNCHANGED pubvars
    \/ PubBegin \/ PubCheck \/ PubCommit

Spec == Init /\ [][Next]_vars
WorkerStep == \/ Free /\ (ScheduleOnlyPublished => pub) /\ StartRun /\ UNCHANGED pubvars
              \/ Free /\ (Plan \/ Respond \/ RespondRoom \/ Commit \/ CommitRoom) /\ UNCHANGED pubvars
FairSpec == Spec /\ WF_vars(WorkerStep)
            /\ \A t \in Threads : WF_vars(MarkStart(t)) /\ WF_vars(MarkCommit(t))
            /\ WF_vars(PubCommit)

-----------------------------------------------------------------------------
(* Properties.                                                              *)

InScope(t) == row[par[t]] /\ ~gone[par[t]] /\ exists[par[t]]

\* A thread its parent's listing has passed is found or copied at its head.
ThreadNeverLost ==
    \A t \in Threads :
        (InScope(t) /\ full[par[t]] /\ archReal[t] < lt[par[t]])
            => (t \in pend \/ sh[t] = head[t])

\* "Up to date" after the daily tick has run is true: every day is current.
UpToDateIsTrue ==
    (Shown /\ ~needTick) =>
        \A t \in Threads : (InScope(t) /\ t \notin chatPend \cup shares) => sv[t] = dv[t]

\* "Up to date" is shown only when nothing is owed.
UpToDateOwesNothing == Shown => \A p \in Parents : ~Owes(p)

\* A debt waits only on a parent the bot cannot read; else it is paid.
Blocked == \E p \in Parents :
              /\ row[p] /\ ~gone[p] /\ exists[p] /\ p \notin readable
              /\ (Owes(p) \/ \E t \in pend \cup mk : par[t] = p)
Settles == <>[](UpToDate \/ Blocked)

\* At the moment of publication the first copy is complete (every day of its
\* room stored), and nothing that was owed before it is unpaid: no committed
\* debt, no re-check owed at the check's instant, and no delivered change
\* whose mark should have been committed and whose day is still old.
PublishedAtBoundary == ~pubBad

\* A started source copies until it could be published, or a debt waits on
\* a parent the bot cannot read.
CanPublish == <>(firstDone /\ (UpToDate \/ Blocked))
=============================================================================
