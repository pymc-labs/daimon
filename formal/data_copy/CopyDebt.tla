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
(* The first copy's room (Room): a channel r of two days, scanned in      *)
(* order; a new message may bring a third. Each room the first copy starts *)
(* is recorded with its state (`rst`): scanning, then scanned with the     *)
(* head its scan reached (`rsh`; the step that reaches its head, an empty  *)
(* room's included) or cannot (Discord's no-access answer). The first copy *)
(* ends only once no recorded room is scanning and every scanned room the  *)
(* run's inventory lists reached the head listed (`rLH`); it scans a       *)
(* recorded room whether or not the current inventory lists it. A refused  *)
(* page marks the day being read and stops the scan for the run. Discord   *)
(* may drop r from the inventory, take the bot's access away and give it   *)
(* back, add a day to r, or empty r while its scan runs (no mark: the chat *)
(* process missed it). A no-access answer ends r as cannot: nothing more   *)
(* is read, a whole-room mark hides every stored day (`rroom`), its marks  *)
(* are not owed, and the first copy may end. Once listed and readable      *)
(* again, the pass for new messages reads it; the step that reaches its    *)
(* head makes it scanned, and its marks are owed again. A copy whose rooms *)
(* are all cannot (r, with no thread stored) is not published.             *)
(*                                                                         *)
(* The server (`sAccess`): a run starts with server-wide questions (the    *)
(* inventory, the bot's own member), and the run that would end the first  *)
(* copy asks one more (the bot's own member) just before it does. Without  *)
(* the server every read of a room or a thread answers no access. A        *)
(* no-access answer to a server-wide question stops the source (`sStop`): *)
(* nothing is discharged and nothing is published until a run's questions  *)
(* are answered again. A room or thread ended cannot is unconfirmed        *)
(* (`rUnc`, `tUnc`) until a server-wide question is answered after it: it  *)
(* is owed meanwhile; an answer confirms it; a refusal stops the source    *)
(* and puts every unconfirmed one back to scanning (r) or pending (a       *)
(* thread), since its no-access answer may have been the server's. The    *)
(* bot returns to the server only once the store has recorded the stop     *)
(* (ServerBack = "stopped"); "any" lets it leave and return between two    *)
(* questions, which no question can see.                                   *)
(*                                                                         *)
(* A thread may answer no access too (t1, ThreadCannot): it is cannot      *)
(* (`tCan`), its marks wait for it and its pending row stays but is not    *)
(* owed. The re-check skips it; its no-access answer to the re-check       *)
(* writes the thread's pending row and leaves the re-check where it was.   *)
(* A listing that finds it again queues it, and a run reads each pending   *)
(* cannot thread again after the found threads.                            *)
(*                                                                         *)
(* A thread is read three ways: a mark's day (`read`), the scan of a       *)
(* pending thread (`scan`) and the re-check's day (`recheck`). Each stores *)
(* the day; only the scan records the head it reached (`sh`), records the  *)
(* thread scanned (`tSc`), consumes its pending row and ends its cannot.   *)
(*                                                                         *)
(* The server's channels: a first copy that read no room publishes only    *)
(* when the server has no channel at all, whatever the inventory listed.   *)
(* Publication reads what the store keeps: the last inventory's count of   *)
(* channels (`chan`) and the rooms' scan states (`rst`, `tSc`).            *)
(* The head a scan records (`rsh`) is the newest it proves complete       *)
(* through: reading to the end of r after this run's inventory, the        *)
(* greater of the head that inventory listed and the newest day read, since *)
(* Discord's pointer to r's newest message (`rPtr`) stays on a deleted      *)
(* message; a page that is not the end records no head.                     *)
(*                                                                         *)
(* Older designs:                                                          *)
(*   FirstCopyAnyEnd       the first copy ends at the end of any run, also *)
(*                         one that skipped a refused room.                *)
(*   InferFromInventory    a room missing from the current inventory is   *)
(*                         taken as done.                                  *)
(*   InferEmpty            a room with a position whose head is now none  *)
(*                         is taken as scanned.                            *)
(*   CannotRead = "off"    a no-access answer is a refusal like any other: *)
(*                         the room keeps the first copy owed.             *)
(*   CannotRead = "any"    every refusal of r ends it as cannot.           *)
(*   HeadCheck = FALSE     a scanned room counts as done whatever head the *)
(*                         run's inventory lists for it.                   *)
(*   NoneReadBy = "inventory"  a copy publishes unless every room the    *)
(*                         inventory listed is cannot: an empty inventory  *)
(*                         on a server with channels publishes.            *)
(*   ServerStop = "rooms"  a server-wide no-access answer ends every room  *)
(*                         as cannot, and the run goes on.                 *)
(*   EndCheck = "none"     the first copy ends with no question first, and *)
(*                         its end confirms rooms the server refused.      *)
(*   EndCheck = "keep"     the question, and a stop that puts nothing back.*)
(*   EndCheck = "run"      the stop puts back only rooms ended cannot by   *)
(*                         this lease's run; nothing confirms the others.  *)
(*   PendingWaits = "owed" a cannot thread's pending row stays owed.       *)
(*   PendingWaits = "lost" it is not owed and never read again.            *)
(*   PendingWaits = "found" only a listing's found thread waits: the       *)
(*                         re-check's no-access answer writes no row.      *)
(*   HeadRule = "read"     the head is the newest day read alone.          *)
(*   HeadRule = "notend"   the listed head is recorded by a page that is   *)
(*                         not the end of r.                               *)
(*   HeadRule = "after"    the listed head comes from a listing answered   *)
(*                         after the scan's read (the pointer at commit).  *)
(***************************************************************************)

CONSTANTS Initially, GlobalMark, NewFromMark, MarkRefusedDay, HeldBit, Skew, Margin,
          MaxEvents, MaxMoves, MaxRefusals, MaxStuck, MaxCrashes, MaxTicks, MaxDeletes,
          Locked, DropUnpublished, ScheduleOnlyPublished, MaxChat, ClockAtStart, Room,
          FirstCopyAnyEnd, InferFromInventory, InferEmpty, CannotRead, MaxRoomMoves,
          HeadCheck, NoneReadBy, ServerStop, EndCheck, ServerBack, ThreadCannot,
          PendingWaits, HeadRule

Parents == {"p1", "p2"}
Threads == {"t1", "t2"}
par == [t \in Threads |-> IF t = "t1" THEN "p1" ELSE "p2"]
Order == <<"t1", "t2">>
Idx(t) == IF t = "t1" THEN 1 ELSE 2
Nothing == [k |-> "none", x |-> "none"]
Days == {1, 2}               \* the first copy's room r: its days, oldest first
NewR == 3                    \* the day a new message in r brings
RKinds == {"rscan", "rmark", "rwalk"}
Min(S) == CHOOSE e \in S : \A f \in S : e <= f
Max(S) == CHOOSE e \in S : \A f \in S : e >= f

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
    rpos,       \* r's last day committed in order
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
    chats,      \* bound
    \* the first copy's room r: Discord's side, and the store's record of it
    rDays,      \* the days r holds in Discord
    rPtr,       \* Discord's pointer to r's newest message: a deleted one keeps it
    rLost,      \* history: days of r deleted with no mark after r's scan passed them
    rListed,    \* the inventory lists r
    rAccess,    \* the bot may read r
    roomMoves,  \* bound
    rst,        \* "none" (never recorded), "scanning", "scanned", "cannot"
    rroom,      \* r's whole-room mark, written by the cannot end
    rsh,        \* the head r's scan reached (-1: none)
    rLH,        \* the run's memory: the head its inventory listed for r (-1: not listed)
    sAccess,    \* Discord: the bot may see the server
    sStop,      \* the store: a server-wide question answered no access
    rFirst,     \* history: the first copy recorded r
    rEnd,       \* history: what answer ended r as cannot ("none", "noaccess", "other",
                \* "server")
    rEndH,      \* history: the head the run that ended the first copy listed for r
    rUnc,       \* r's cannot end awaits a server-wide answer (EndCheck # "run")
    rThis,      \* EndCheck = "run": r was ended cannot by this lease's run
    chan,       \* the store: the last inventory counted a channel that holds messages (r,
                \* readable or not; the parents are forums)
    \* threads the bot cannot read
    t1Access,   \* Discord: the bot may read t1 (ThreadCannot)
    tCan,       \* the store: threads ended cannot
    tUnc,       \* those awaiting a server-wide answer
    tThis,      \* EndCheck = "run": those ended cannot by this lease's run
    tSrv,       \* history: those whose no-access answer was the server's
    tSc         \* the store: threads whose position is scanned (a found thread's scan done)

discord == <<readable, exists, dv, head, archAt, archReal, clk>>
store == <<row, full, lt, due, gone, sv, sh, pend, mk, rcDue, rcRun, rcPos, rpos, rsv, rmk,
           heldBit, firstDone, rEndH>>
local == <<pc, unit, got, sample, skip, stuck, passOK, passStart>>
bounds == <<events, moves, refusals, stucks, crashes, ticks, deletes, needTick>>
pubvars == <<pub, pubPc, pubSeen, pubLate, plock, chatPend, shares, delivered, pubBad, chats>>
roomD == <<rDays, rPtr, rLost, rListed, rAccess, sAccess, roomMoves, t1Access>>
roomS == <<rst, rroom, rsh, rLH, sStop, rFirst, rEnd, rUnc, rThis, chan>>
thrS == <<tCan, tUnc, tThis, tSrv, tSc>>
vars == <<discord, store, local, bounds, pubvars, roomD, roomS, thrS>>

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
    /\ rDays = Days /\ rPtr = Max(Days) /\ rLost = {} /\ rListed = TRUE /\ rAccess = TRUE /\ sAccess = TRUE /\ roomMoves = 0
    /\ rst = IF Room THEN "none" ELSE "scanned"
    /\ rsh = (IF Room THEN -1 ELSE 2) /\ rLH = rsh /\ rEndH = rsh /\ sStop = FALSE
    /\ rroom = FALSE /\ rFirst = ~Room /\ rEnd = "none" /\ rUnc = FALSE /\ rThis = FALSE
    /\ chan = FALSE
    /\ t1Access = TRUE /\ tCan = {} /\ tUnc = {} /\ tThis = {} /\ tSrv = {} /\ tSc = {}

-----------------------------------------------------------------------------
(* What is owed, and status.                                                *)

Owes(p) == row[p] /\ ~gone[p] /\ (~full[p] \/ due[p])
\* A cannot thread's pending row is owed only in the older design.
PendNow == IF PendingWaits = "owed" THEN pend ELSE pend \ tCan
\* What the rows owe; the re-check due by the clock alone is apart.
\* A cannot room's or thread's marks wait for it: they are not owed. A
\* stopped source has discharged nothing, and an unconfirmed cannot end is
\* owed until a server-wide question is answered.
RowsOwe == \/ \E p \in Parents : Owes(p)
           \/ PendNow # {} \/ mk \ tCan # {} \/ rcRun
           \/ rst # "cannot" /\ (rmk # {} \/ rroom)
           \/ sStop
           \/ rUnc \/ tUnc # {}
\* What publication reads, as its SQL does: the last inventory's count of
\* channels that hold messages, and no room's position scanned (r not scanned,
\* no thread's scan done). The older design looks only at the rooms it
\* recorded.
NoneRead == IF NoneReadBy = "server" THEN chan /\ rst # "scanned" /\ tSc = {}
            ELSE rst = "cannot" /\ tSc = {}
\* The truth the history checks: the server has a channel (r, or a parent) and
\* no room was read: r not scanned, no thread stored that the bot may read.
Channels == Room \/ \E p \in Parents : exists[p]
NoRoomRead == rst # "scanned" /\ \A t \in Threads : sv[t] = -1 \/ t \in tCan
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
                   pend, mk, rcRun, rcPos, rpos, rsv, rmk, heldBit, firstDone, rEndH, local, events, moves,
                   refusals, stucks, crashes, deletes>>

\* Discord and r: the inventory drops r or lists it again; the bot loses
\* its access to r, or to the server, or gets it back; a new message brings
\* r a day; r is emptied, with no mark, between two steps of its scan.
\* (Emptied between a step's read and its commit, the change is after that
\* read, as `MissedEdit` is: the re-check's work.)
\* The bot loses the server at any moment; it returns only once the store
\* has recorded the stop (ServerBack "any": at any moment). The bot loses
\* its access to t1, or gets it back (ThreadCannot).
RoomMove ==
    /\ roomMoves < MaxRoomMoves
    /\ roomMoves' = roomMoves + 1
    /\ \/ Room /\ rListed' = ~rListed /\ UNCHANGED <<rDays, rPtr, rLost, rAccess, sAccess, t1Access>>
       \/ Room /\ rAccess' = ~rAccess /\ UNCHANGED <<rDays, rPtr, rLost, rListed, sAccess, t1Access>>
       \/ /\ sAccess \/ sStop \/ ServerBack = "any"
          /\ sAccess' = ~sAccess /\ UNCHANGED <<rDays, rPtr, rLost, rListed, rAccess, t1Access>>
       \/ ThreadCannot /\ t1Access' = ~t1Access
          /\ UNCHANGED <<rDays, rPtr, rLost, rListed, rAccess, sAccess>>
       \/ /\ Room /\ rDays # {} /\ NewR \notin rDays
          /\ rDays' = rDays \cup {NewR} /\ rPtr' = NewR
          /\ UNCHANGED <<rLost, rListed, rAccess, sAccess, t1Access>>
       \* r is emptied, or loses its newest day, with no mark while its scan
       \* runs; the pointer stays. The days before the scan's resume day are
       \* not read again: as with `MissedEdit`, they are the daily re-check's.
       \/ /\ Room /\ rst = "scanning" /\ rDays # {} /\ ~(pc = "commit" /\ unit.k \in RKinds)
          /\ \E lost \in {rDays, {Max(rDays)}} :
                /\ rDays' = rDays \ lost
                /\ rLost' = rLost \cup {d \in lost : d < rpos}
          /\ UNCHANGED <<rPtr, rListed, rAccess, sAccess, t1Access>>
    /\ UNCHANGED <<discord, store, local, bounds, pubvars, roomS, thrS>>

-----------------------------------------------------------------------------
(* The worker.                                                              *)

NewRow(p) == p \in readable /\ ~row[p]
\* A server-wide question refused: the source stops, and the cannot ends
\* that may have been the server's go back (EndCheck "since": every
\* unconfirmed one; "run": this run's; "keep": none).
RRevert == CASE EndCheck = "since" -> rUnc [] EndCheck = "run" -> rThis [] OTHER -> FALSE
TRevert == CASE EndCheck = "since" -> tUnc [] EndCheck = "run" -> tThis [] OTHER -> {}
Stop ==
    /\ sStop' = TRUE
    /\ rst' = IF RRevert THEN "scanning" ELSE rst
    /\ rUnc' = (rUnc /\ ~RRevert) /\ rThis' = (rThis /\ ~RRevert)
    /\ tCan' = tCan \ TRevert /\ tUnc' = tUnc \ TRevert /\ tThis' = tThis \ TRevert
    /\ UNCHANGED <<rroom, rsh, rLH, rFirst, rEnd, chan, tSrv, tSc>>

\* A server-wide question answered: every unconfirmed cannot end is the
\* room's own ("run": nothing is confirmed; a new lease is a new run).
Confirm ==
    /\ rUnc' = (rUnc /\ EndCheck = "run") /\ tUnc' = IF EndCheck = "run" THEN tUnc ELSE {}

\* A run starts with the server-wide questions. No access to the server
\* stops the source and ends the run (ServerStop "rooms": ends every room
\* as cannot, and the run goes on).
ServerRefused ==
    /\ pc = "idle" /\ ~sAccess /\ ServerStop = "stop"
    /\ Stop
    /\ UNCHANGED <<discord, store, local, bounds>>

\* Answered, the run reads the inventory: the source's stop is lifted, a
\* parent seen for the first time gets its row (owing a full listing;
\* NewFromMark: as if listed through now), during the first copy a listed
\* room is recorded, scanning, and the run remembers r's listed head.
StartRun ==
    /\ pc = "idle" /\ (sAccess \/ ServerStop = "rooms")
    /\ sStop' = FALSE
    /\ IF sAccess THEN Confirm ELSE UNCHANGED <<rUnc, tUnc>>
    /\ rThis' = FALSE /\ tThis' = {}
    /\ chan' = IF sAccess THEN Room ELSE chan
    /\ UNCHANGED <<tCan, tSrv, tSc>>
    /\ rLH' = IF rListed THEN rPtr ELSE -1
    /\ LET record == ~firstDone /\ rListed /\ rst = "none"
           ended == ~sAccess /\ (record \/ rst \in {"scanning", "scanned"})
       IN /\ rst' = IF ended THEN "cannot" ELSE IF record THEN "scanning" ELSE rst
          /\ rFirst' = (rFirst \/ record)
          /\ rroom' = (rroom \/ ended)
          /\ rEnd' = IF ended THEN "server" ELSE rEnd
          /\ rsh' = IF ended THEN -1 ELSE rsh
    /\ LET late(p) == NewFromMark /\ NewRow(p) /\ \E q \in Parents : full[q]
       IN /\ row' = [p \in Parents |-> row[p] \/ p \in readable]
          /\ full' = [p \in Parents |-> full[p] \/ late(p)]
          /\ lt' = [p \in Parents |-> IF late(p) THEN clk ELSE lt[p]]
    /\ pc' = "run" /\ skip' = {} /\ stuck' = {} /\ passOK' = {}
    /\ UNCHANGED <<discord, due, gone, sv, sh, pend, mk, rcDue, rcRun, rcPos, rpos, rsv, rmk,
                   heldBit, firstDone, rEndH, unit, got, sample, passStart, bounds>>

Busy(x) == x \in skip \cup stuck \cup passOK
ListNow == {p \in Parents : Owes(p) /\ p \in readable /\ ~Busy(p)}
CheckNow == {p \in Parents : Owes(p) /\ p \notin readable /\ ~Busy(p)}
\* The re-check reads each stored thread the bot is not known to be unable to read.
NextRecheck == {i \in 1..2 : i > rcPos /\ sv[Order[i]] # -1 /\ Order[i] \notin tCan}
MkNow == mk \ tCan
RMarkNow == IF "r" \in skip \/ rst = "cannot" THEN {} ELSE rmk
RWalkNow == rroom /\ rst # "cannot" /\ "r" \notin skip
Inferred == \/ InferFromInventory /\ ~rListed
            \/ InferEmpty /\ rpos >= 1 /\ rDays = {}
\* r's scan reached the head this run listed for it (or it is not listed).
Reached == ~HeadCheck \/ rsh >= rLH
\* r no longer keeps the first copy owed: never recorded (not one of its
\* rooms), cannot, or scanned to the head listed.
RDone == \/ rst = "none"
         \/ rst = "cannot"
         \/ rst = "scanned" /\ Reached
         \/ Inferred
\* The first copy scans r by its record until r is done; then the pass for
\* new messages reads a listed room not scanned to the head listed.
RScanNow == /\ "r" \notin skip
            /\ IF firstDone THEN rLH # -1 /\ (rst # "scanned" \/ rsh < rLH) ELSE ~RDone
FirstScan == ~firstDone /\ RScanNow
NewScan == firstDone /\ RScanNow
MarksDone == MkNow \subseteq skip /\ RMarkNow = {} /\ ~RWalkNow
ListFrom == MarksDone /\ ~FirstScan
Found == ListFrom /\ ListNow = {} /\ CheckNow = {} /\ PendNow \subseteq skip
\* After the found threads, each cannot thread still pending is read again.
RetryNow == IF PendingWaits \in {"waits", "found"} THEN (pend \cap tCan) \ skip ELSE {}
Retried == Found /\ RetryNow = {}
Listed == Retried /\ ~NewScan

Go(u) == /\ pc' = "wait" /\ unit' = u
         /\ UNCHANGED <<discord, store, got, skip, stuck, passOK, bounds>>

\* Pick the next unit, in the order of work (`next_step`): marks, the first
\* copy's room, listings, the check of a parent gone from the inventory, found
\* threads, cannot threads still pending, the pass for new messages, then the
\* re-check.
Plan ==
    /\ pc = "run"
    /\ \/ \E t \in MkNow \ skip : Go([k |-> "read", x |-> t]) /\ UNCHANGED <<sample, passStart>>
       \/ /\ MkNow \subseteq skip
          /\ \E d \in RMarkNow : Go([k |-> "rmark", x |-> d])
          /\ UNCHANGED <<sample, passStart>>
       \/ /\ MkNow \subseteq skip /\ RMarkNow = {} /\ RWalkNow
          /\ Go([k |-> "rwalk", x |-> "r"])
          /\ UNCHANGED <<sample, passStart>>
       \/ /\ MarksDone /\ FirstScan
          /\ Go([k |-> "rscan", x |-> "r"])
          /\ UNCHANGED <<sample, passStart>>
       \/ /\ ListFrom
          /\ \E p \in ListNow :
                /\ Go([k |-> "list", x |-> p])
                \* the database's clock, read just before the first request
                /\ sample' = clk
                /\ passStart' = IF passOK = {} THEN clk ELSE passStart
       \/ /\ ListFrom /\ ListNow = {}
          /\ \E p \in CheckNow : Go([k |-> "check", x |-> p])
          /\ UNCHANGED <<sample, passStart>>
       \/ /\ ListFrom /\ ListNow = {} /\ CheckNow = {}
          /\ \E t \in PendNow \ skip : Go([k |-> "scan", x |-> t])
          /\ UNCHANGED <<sample, passStart>>
       \/ /\ Found
          /\ \E t \in RetryNow : Go([k |-> "scan", x |-> t])
          /\ UNCHANGED <<sample, passStart>>
       \/ /\ Retried /\ NewScan
          /\ Go([k |-> "rscan", x |-> "r"])
          /\ UNCHANGED <<sample, passStart>>
       \* StartDaily: one fenced write, every parent's listing due and the
       \* re-check under way.
       \/ /\ Listed /\ rcDue /\ ~rcRun
          /\ due' = [p \in Parents |-> TRUE] /\ rcRun' = TRUE /\ rcPos' = 0
          /\ UNCHANGED <<discord, row, full, lt, gone, sv, sh, pend, mk, rcDue, rpos, rsv, rmk,
                         heldBit, firstDone, rEndH, local, bounds>>
       \/ /\ Listed /\ rcRun /\ NextRecheck # {}
          /\ Go([k |-> "recheck", x |-> Order[CHOOSE i \in NextRecheck :
                                              \A j \in NextRecheck : i <= j]])
          /\ UNCHANGED <<sample, passStart>>
       \/ /\ Listed /\ rcRun /\ NextRecheck = {}
          /\ rcDue' = FALSE /\ rcRun' = FALSE /\ rcPos' = 0
          /\ UNCHANGED <<discord, row, full, lt, due, gone, sv, sh, pend, mk, rpos, rsv, rmk, heldBit,
                         firstDone, rEndH, local, bounds>>

\* The run's end. While the first copy is owed the run asks the bot's own
\* member just before it ends it (EndCheck "none": it does not ask). No
\* access: the source stops. Answered (or not asked), the first copy ends
\* once no recorded room is scanning and each scanned one reached the head
\* this run listed, and that end confirms every unconfirmed cannot end.
EndRun ==
    /\ pc = "run" /\ Listed /\ ~rcDue
    /\ pc' = "idle" /\ unit' = Nothing
    /\ heldBit' = (HeldBit /\ skip # {})
    /\ IF ~firstDone /\ EndCheck # "none" /\ ~sAccess
       THEN /\ Stop /\ UNCHANGED <<firstDone, rEndH>>
       ELSE /\ firstDone' = (firstDone \/ FirstCopyAnyEnd \/ RDone)
            /\ rEndH' = IF ~firstDone /\ firstDone' THEN rLH ELSE rEndH
            /\ IF ~firstDone THEN Confirm ELSE UNCHANGED <<rUnc, tUnc>>
            /\ UNCHANGED <<rst, rroom, rsh, rLH, sStop, rFirst, rEnd, rThis, chan, tCan, tThis,
                           tSrv, tSc>>
    /\ UNCHANGED <<discord, row, full, lt, due, gone, sv, sh, pend, mk, rcDue, rcRun, rcPos,
                   rpos, rsv, rmk, got, sample, skip, stuck, passOK, passStart, bounds>>

Refuse == /\ refusals < MaxRefusals /\ refusals' = refusals + 1
          /\ got' = [k |-> "refused", x |-> "none"]

\* Discord answers.
\* What r holds as a unit reads it: the scan's next day after the resume day
\* (`keep`: the resume day, read again, is still there), or none left; a
\* marked day; every day, for the whole-room mark.
RAnswer ==
    CASE unit.k = "rscan" ->
           LET next == {e \in rDays : e > rpos} IN
           IF next = {} THEN [k |-> "end", keep |-> rpos \in rDays,
                              top |-> IF rpos \in rDays THEN rpos ELSE 0]
           ELSE [k |-> "day", d |-> Min(next), keep |-> rpos \in rDays,
                 last |-> ~\E e \in rDays : e > Min(next)]
      [] unit.k = "rmark" -> [k |-> "mday", here |-> unit.x \in rDays]
      [] unit.k = "rwalk" -> [k |-> "walk", days |-> rDays]

\* Discord answers a page of r: what it holds, another refusal, or no access
\* (the history notes whether it was the server's alone).
RespondRoom ==
    /\ pc = "wait" /\ unit.k \in RKinds
    /\ \/ rAccess /\ sAccess /\ got' = RAnswer /\ UNCHANGED <<refusals, stucks>>
       \/ rAccess /\ sAccess /\ Refuse /\ UNCHANGED stucks
       \/ /\ ~(rAccess /\ sAccess)
          /\ got' = [k |-> "noaccess", x |-> IF rAccess THEN "server" ELSE "none"]
          /\ UNCHANGED <<refusals, stucks>>
    /\ pc' = "commit"
    /\ UNCHANGED <<discord, store, unit, sample, skip, stuck, passOK, passStart,
                   events, moves, crashes, ticks, deletes, needTick>>

\* The units that read a thread's day.
Msg == {"read", "scan", "recheck"}

\* Without the server, a thread's read answers no access and a listing is
\* refused; t1 may answer no access on its own (ThreadCannot). The history
\* notes a no-access answer that was the server's alone.
Respond ==
    /\ pc = "wait" /\ unit.k \notin RKinds
    /\ LET x == unit.x
           msg == unit.k \in Msg
           p == IF msg THEN par[x] ELSE x
           mine == msg /\ x = "t1" /\ ~t1Access
           ok == exists[p] /\ sAccess /\ p \in readable
       IN \/ /\ ~exists[p]
             /\ got' = [k |-> "gone", x |-> "none"]
             /\ UNCHANGED <<refusals, stucks>>
          \/ /\ exists[p] /\ ~msg /\ ~(sAccess /\ p \in readable)
             /\ got' = [k |-> "refused", x |-> "none"]
             /\ UNCHANGED <<refusals, stucks>>
          \/ /\ exists[p] /\ msg /\ sAccess /\ p \notin readable /\ ~mine
             /\ got' = [k |-> "refused", x |-> "none"]
             /\ UNCHANGED <<refusals, stucks>>
          \/ /\ exists[p] /\ msg /\ (~sAccess \/ mine)
             /\ got' = [k |-> "noaccess",
                        x |-> IF ~sAccess /\ ~mine /\ p \in readable THEN "server" ELSE "none"]
             /\ UNCHANGED <<refusals, stucks>>
          \/ /\ ok /\ unit.k # "check" /\ ~mine
             /\ Refuse /\ UNCHANGED stucks
          \* The parent of a check is readable again: nothing to do here.
          \/ /\ ok /\ unit.k = "check"
             /\ got' = [k |-> "here", x |-> "none"]
             /\ UNCHANGED <<refusals, stucks>>
          \/ /\ ok /\ msg /\ ~mine
             /\ got' = [k |-> "day", v |-> dv[x], h |-> head[x]]
             /\ UNCHANGED <<refusals, stucks>>
          \/ /\ ok /\ unit.k = "list"
             /\ got' = [k |-> "found",
                        f |-> {[t |-> t, h |-> head[t]] :
                               t \in {t \in Threads : par[t] = p /\
                                       (~full[p] \/ archAt[t] >= lt[p] - Margin)}}]
             /\ UNCHANGED <<refusals, stucks>>
          \* More than a page archived at one instant: paging cannot advance.
          \/ /\ ok /\ unit.k = "list" /\ stucks < MaxStuck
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
\* r's answer in one fenced transaction. A scan stores its day (the resume
\* day read again, kept or deleted), its older marks consumed, and moves its
\* position; the step that reaches the head, or finds no day left, records r
\* scanned and deletes what lies after. A refused scan marks the day it was
\* reading. A no-access answer (CannotRead "any": every refusal) ends r as
\* cannot with its whole-room mark.
MarkDay == IF rpos < NewR THEN rpos + 1 ELSE NewR
\* The head a scan records with the newest day it read (`top`; 0: none).
RecHead(top) == CASE HeadRule = "read" -> top
                  [] HeadRule = "after" -> Max({rPtr, top})
                  [] OTHER -> Max({rLH, top})
CommitRoom ==
    /\ pc = "commit" /\ unit.k \in RKinds
    /\ pc' = "run"
    /\ LET Kept == {e \in rsv : e < rpos} \cup (IF got.k \in {"day", "end"} /\ got.keep
                                                 THEN {rpos} ELSE {})
           ends == \/ CannotRead = "any" /\ got.k \in {"refused", "noaccess"}
                   \/ CannotRead = "noaccess" /\ got.k = "noaccess"
           atHead == got.last \/ HeadRule = "notend"
       IN CASE got.k = "day" ->
                 /\ rsv' = Kept \cup {got.d} \cup (IF got.last THEN {} ELSE {e \in rsv : e > got.d})
                 /\ rmk' = rmk \ {rpos, got.d}
                 /\ rpos' = got.d
                 /\ rst' = IF atHead THEN "scanned" ELSE IF rst = "none" THEN "scanning" ELSE rst
                 /\ rsh' = IF atHead THEN RecHead(got.d) ELSE rsh
                 /\ skip' = IF atHead /\ HeadCheck /\ RecHead(got.d) < rLH THEN skip \cup {"r"}
                            ELSE skip
                 /\ UNCHANGED <<rroom, rEnd>>
            [] got.k = "end" ->
                 /\ rsv' = Kept /\ rmk' = rmk \ {rpos} /\ rst' = "scanned"
                 /\ rsh' = RecHead(got.top)
                 /\ skip' = IF HeadCheck /\ RecHead(got.top) < rLH THEN skip \cup {"r"} ELSE skip
                 /\ UNCHANGED <<rpos, rroom, rEnd>>
            [] got.k = "mday" ->
                 /\ rsv' = IF got.here THEN rsv \cup {unit.x} ELSE rsv \ {unit.x}
                 /\ rmk' = rmk \ {unit.x}
                 /\ UNCHANGED <<rpos, rst, rsh, skip, rroom, rEnd>>
            [] got.k = "walk" ->
                 /\ rsv' = rsv \cap got.days /\ rroom' = FALSE
                 /\ UNCHANGED <<rpos, rmk, rst, rsh, skip, rEnd>>
            [] ends ->
                 /\ rst' = "cannot" /\ rroom' = TRUE
                 /\ rEnd' = CASE got.k = "noaccess" /\ got.x = "server" -> "server"
                              [] got.k = "noaccess" /\ rEnd # "other" -> "noaccess"
                              [] OTHER -> "other"
                 /\ skip' = skip \cup {"r"}
                 /\ UNCHANGED <<rsv, rpos, rmk, rsh>>
            [] OTHER ->
                 /\ rmk' = IF unit.k = "rscan" THEN rmk \cup {MarkDay} ELSE rmk
                 /\ skip' = skip \cup {"r"}
                 /\ UNCHANGED <<rsv, rpos, rst, rsh, rroom, rEnd>>
    \* A change into cannot awaits a server-wide answer; any cannot end is
    \* this run's (EndCheck "run").
    /\ rUnc' = IF rst' # "cannot" \/ EndCheck = "run" THEN FALSE ELSE rUnc \/ rst # "cannot"
    /\ rThis' = /\ EndCheck = "run" /\ rst' = "cannot"
                /\ \/ rThis
                   \/ got.k = "noaccess" /\ CannotRead # "off"
                   \/ got.k = "refused" /\ CannotRead = "any"
    /\ UNCHANGED <<discord, row, full, lt, due, gone, sv, sh, pend, mk, rcDue, rcRun, rcPos,
                   heldBit, firstDone, rEndH, unit, got, sample, stuck, passOK, passStart, bounds, rFirst,
                   rLH, sStop, chan>>

Commit ==
    /\ pc = "commit" /\ unit.k \notin RKinds
    /\ pc' = "run"
    /\ LET x == unit.x IN
       CASE unit.k \in Msg /\ got.k = "day" ->
              \* only the scan of a pending thread records its head and consumes
              \* its pending row; a mark's day or the re-check's touches neither
              /\ sv' = [sv EXCEPT ![x] = got.v]
              /\ sh' = IF unit.k = "scan" THEN [sh EXCEPT ![x] = got.h] ELSE sh
              /\ pend' = IF unit.k = "scan" THEN pend \ {x} ELSE pend
              /\ mk' = IF got.v = dv[x] THEN mk \ {x} ELSE mk
              /\ rcPos' = IF unit.k = "recheck" THEN Idx(x) ELSE rcPos
              /\ UNCHANGED <<row, full, lt, due, gone, rcDue, heldBit, firstDone, rEndH, skip, stuck, passOK>>
         [] unit.k \in Msg /\ got.k = "refused" ->
              \* the debt: a mark or a found thread stays; a re-check day is marked
              \* in the transaction that moves the re-check past it
              /\ mk' = IF unit.k = "recheck" /\ MarkRefusedDay THEN mk \cup {x} ELSE mk
              /\ rcPos' = IF unit.k = "recheck" THEN Idx(x) ELSE rcPos
              /\ skip' = skip \cup {x}
              /\ UNCHANGED <<row, full, lt, due, gone, sv, sh, pend, rcDue, heldBit, firstDone, rEndH, stuck,
                             passOK>>
         [] unit.k \in Msg /\ got.k = "noaccess" ->
              \* the thread ends cannot: its pending row and marks kept; the
              \* re-check writes its pending row, so it is read again, and stays
              \* where it was (NextRecheck skips a cannot thread)
              /\ pend' = IF unit.k = "recheck" /\ PendingWaits = "waits" THEN pend \cup {x}
                         ELSE pend
              /\ skip' = skip \cup {x}
              /\ UNCHANGED <<row, full, lt, due, gone, sv, sh, mk, rcDue, rcPos, heldBit, firstDone,
                             rEndH, stuck, passOK>>
         [] got.k = "gone" ->
              LET p == IF unit.k \in Msg THEN par[x] ELSE x IN
              /\ gone' = [gone EXCEPT ![p] = TRUE]
              /\ DropThreads(p)
              /\ UNCHANGED <<row, full, lt, due, rcDue, rcPos, heldBit, firstDone, rEndH, skip, stuck, passOK>>
         [] unit.k = "list" /\ got.k = "found" ->
              LET found == {f \in got.f : sh[f.t] # f.h \/ f.t \in tCan}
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
                 /\ UNCHANGED <<row, gone, sv, sh, mk, rcDue, rcPos, heldBit, firstDone, rEndH, skip, stuck>>
         [] unit.k \in {"list", "check"} /\ got.k = "refused" ->
              /\ skip' = skip \cup {x}
              /\ UNCHANGED <<row, full, lt, due, gone, sv, sh, pend, mk, rcDue, rcPos,
                             heldBit, firstDone, rEndH, stuck, passOK>>
         [] got.k = "here" ->
              UNCHANGED <<row, full, lt, due, gone, sv, sh, pend, mk, rcDue, rcPos,
                          heldBit, firstDone, rEndH, skip, stuck, passOK>>
         [] unit.k = "list" /\ got.k = "stuck" ->
              /\ stuck' = stuck \cup {x}
              /\ UNCHANGED <<row, full, lt, due, gone, sv, sh, pend, mk, rcDue, rcPos,
                             heldBit, firstDone, rEndH, skip, passOK>>
    \* A thread read ends it cannot, or its scan makes it readable again; 10003
    \* drops it.
    /\ LET x == unit.x
           gonePar == IF got.k = "gone" THEN {t \in Threads :
                         par[t] = (IF unit.k \in Msg THEN par[x] ELSE x)} ELSE {}
           ended == unit.k \in Msg /\ got.k = "noaccess"
           scanned == unit.k = "scan" /\ got.k = "day"
           out == gonePar \cup (IF scanned THEN {x} ELSE {})
       IN /\ tCan' = (tCan \ out) \cup (IF ended THEN {x} ELSE {})
          /\ tUnc' = (tUnc \ out) \cup (IF ended /\ x \notin tCan /\ EndCheck # "run" THEN {x} ELSE {})
          /\ tThis' = (tThis \ out) \cup (IF ended /\ EndCheck = "run" THEN {x} ELSE {})
          /\ tSrv' = IF ended THEN (IF got.x = "server" THEN tSrv \cup {x} ELSE tSrv \ {x})
                     ELSE tSrv \ out
          \* A found thread's scan to its head records it scanned; cannot or gone
          \* records it no longer.
          /\ tSc' = CASE ended -> tSc \ {x}
                       [] scanned -> tSc \cup {x}
                       [] OTHER -> tSc \ gonePar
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
                   rmk, heldBit, firstDone, rEndH, local, bounds, pub, pubPc, pubSeen, pubLate, plock,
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
    /\ firstDone /\ ~RowsOwe /\ ~SeenDue /\ ~NoneRead
    /\ pubPc' = "checked"
    /\ plock' = IF Locked THEN "pub" ELSE "none"
    /\ pubLate' = rcDue
    /\ UNCHANGED <<discord, store, local, bounds, pub, pubSeen, chatPend, shares, delivered, pubBad,
                   chats>>

\* r as published: not one of the first copy's rooms (a room listed only
\* later is the pass for new messages' work, not owed); stored as Discord
\* holds it, through the head the run that ended the first copy listed (or,
\* not listed then, the head its scan reached), but days deleted with no
\* mark behind the scan (`rLost`); or ended as cannot by
\* Discord's no-access answer to r, with every stored day hidden by its
\* whole-room mark.
RoomCopied == LET bound == IF rEndH = -1 THEN rsh ELSE rEndH IN
              \/ ~rFirst
              \/ rsv \ rLost \subseteq rDays /\ {d \in rDays : d <= bound} \subseteq rsv
              \/ rst = "cannot" /\ rEnd = "noaccess" /\ rroom

\* ... and commit. The history records what was owed: a re-check owed at
\* the check's instant, a debt committed by a writer, the first copy's room
\* not copied (`RoomCopied`), a thread ended cannot by the server's answer,
\* or a delivered change whose mark should have been committed and whose
\* day is still old (a cannot thread's days are hidden); or that the server
\* has a channel and no room was read. A re-check that falls due after the
\* check is after the boundary.
PubCommit ==
    /\ pubPc = "checked"
    /\ pub' = TRUE /\ pubPc' = "done" /\ plock' = "none"
    /\ pubBad' = \/ pubLate
                 \/ Channels /\ NoRoomRead
                 \/ tCan \cap tSrv # {}
                 \/ ~(/\ firstDone /\ ~RowsOwe /\ RoomCopied
                      /\ \A t \in delivered \ (chatPend \cup shares \cup tCan) : sv[t] = dv[t])
    /\ UNCHANGED <<discord, store, local, bounds, pubSeen, pubLate, chatPend, shares, delivered,
                   chats>>

\* The worker's steps. Only ServerRefused, StartRun, CommitRoom and EndRun
\* write r's record; Commit writes the threads' cannot ends too.
WorkerStep ==
    /\ Free
    /\ \/ (ScheduleOnlyPublished => pub) /\ (ServerRefused \/ StartRun)
       \/ (Plan \/ Respond \/ RespondRoom) /\ UNCHANGED <<roomS, thrS>>
       \/ Commit /\ UNCHANGED roomS
       \/ CommitRoom /\ UNCHANGED thrS
       \/ EndRun
    /\ UNCHANGED <<pubvars, roomD>>

Next ==
    \/ WorkerStep
    \/ (Crash \/ Tick) /\ UNCHANGED <<pubvars, roomD, roomS, thrS>>
    \/ \E t \in Threads :
          /\ \/ (NewDay(t) \/ MissedEdit(t)) /\ delivered' = delivered \ {t}
                /\ UNCHANGED <<pub, pubPc, pubSeen, pubLate, plock, chatPend, shares, pubBad, chats>>
             \/ ChatEvent(t) \/ MarkStart(t) \/ MarkCommit(t)
          /\ UNCHANGED <<roomD, roomS, thrS>>
    \/ \E p \in Parents :
          (Drop(p) \/ Return(p) \/ Delete(p)) /\ UNCHANGED <<pubvars, roomD, roomS, thrS>>
    \/ (PubBegin \/ PubCheck \/ PubCommit) /\ UNCHANGED <<roomD, roomS, thrS>>
    \/ RoomMove

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(WorkerStep)
            /\ \A t \in Threads : /\ WF_vars(MarkStart(t) /\ UNCHANGED <<roomD, roomS, thrS>>)
                                  /\ WF_vars(MarkCommit(t) /\ UNCHANGED <<roomD, roomS, thrS>>)
            /\ WF_vars(PubCommit /\ UNCHANGED <<roomD, roomS, thrS>>)

-----------------------------------------------------------------------------
(* Properties.                                                              *)

InScope(t) == row[par[t]] /\ ~gone[par[t]] /\ exists[par[t]]

\* A thread its parent's listing has passed is found or copied at its head.
ThreadNeverLost ==
    \A t \in Threads :
        (InScope(t) /\ full[par[t]] /\ archReal[t] < lt[par[t]])
            => (t \in pend \/ sh[t] = head[t])

\* "Up to date" after the daily tick has run is true: every day the bot may
\* read is current (a cannot thread's days are hidden).
UpToDateIsTrue ==
    (Shown /\ ~needTick) =>
        \A t \in Threads : (InScope(t) /\ t \notin chatPend \cup shares \cup tCan) => sv[t] = dv[t]

\* "Up to date" is shown only when nothing is owed.
UpToDateOwesNothing == Shown => \A p \in Parents : ~Owes(p)

\* A debt waits only on a parent the bot cannot read, or on the server the
\* bot cannot see (the source stopped); else it is paid.
Blocked == \E p \in Parents :
              /\ row[p] /\ ~gone[p] /\ exists[p] /\ p \notin readable
              /\ (Owes(p) \/ \E t \in pend \cup mk : par[t] = p)
Settles == <>[](UpToDate \/ Blocked \/ sStop)

\* At the moment of publication the first copy is complete (its room copied,
\* as `RoomCopied` says), some room was read, the source is not stopped,
\* and nothing that was owed before it is unpaid: no committed
\* debt, no re-check owed at the check's instant, and no delivered change
\* whose mark should have been committed and whose day is still old.
PublishedAtBoundary == ~pubBad

\* A head r records is one its scan proved: every day of r up to it is stored.
HeadProven == rst = "scanned" => {d \in rDays : d <= rsh} \subseteq rsv

\* A started source copies until it could be published, or a debt waits on
\* a parent the bot cannot read, or the bot cannot see the server.
CanPublish == <>((firstDone /\ (UpToDate \/ Blocked)) \/ sStop)

\* A cannot thread is read again once the bot may read it, but one held only
\* by a mark: a mark's read that answered no access writes no pending row.
TReadable(t) == sAccess /\ exists[par[t]] /\ par[t] \in readable /\ (t # "t1" \/ t1Access)
Heals == <>[](\A t \in tCan \ (mk \ pend) : ~TReadable(t))
=============================================================================
