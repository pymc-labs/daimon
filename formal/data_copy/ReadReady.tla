---------------------------- MODULE ReadReady ----------------------------
EXTENDS Naturals, FiniteSets, TLC

(***************************************************************************)
(* The reader's contract when a room of a copied server is readable as     *)
(* soon as its own copy has reached its end, and not when the whole        *)
(* server's copy has.                                                      *)
(*                                                                         *)
(* A reader asks from a conversation. Its audience is the rooms every     *)
(* reader of the place may read. The reader sees a room's stored days only *)
(* when the source is published (the lifecycle's word), the room's own     *)
(* position says its scan reached the end, no hiding mark covers it, and   *)
(* a thread's parent is not refused. Rooms:                                *)
(*   A, X  channels with days;  P  a forum: no days, an access fact and an *)
(*   archived listing;  T  a post (thread) of P;  D  a room in the         *)
(*   directory the copy has never found. The wide audience holds every     *)
(*   room, D among them; the narrow one holds A, T and P, which can all    *)
(*   finish while X is still being copied.                                 *)
(* Copies, marks, refusals, re-reads, retire, purge, resume and publish    *)
(* interleave with a reader that observes at any moment, through two       *)
(* readers (the record view and a search arm) and two audiences.           *)
(*                                                                         *)
(* One-word names of the design are constants; each unsafe variant sets    *)
(* one to the rejected choice (see the configs and the README).            *)
(***************************************************************************)

CONSTANTS
    OpenBy,            \* "room": a room's own position. "source": the source-wide first-copy flag
    ParentRule,        \* "fact": a post needs its parent's access fact. "none". "scannedpos": the parent's scanned position
    Guard2,            \* the second reader applies the same predicate (FALSE: it is missing there)
    PublishGuard,      \* publish only from `started` (the lifecycle guard)
    PublishWaits,      \* publish waits for every mark writer in flight (the work row's lock)
    ResumeResets,      \* resume clears every position before the source can open again
    EarlyScanned,      \* a first scan step already records the room `scanned`
    OpenWaitsForMarks, \* a room opens only when no mark writer of it is in flight
    NoticeScope,       \* "audience": the conversation's audience. "asker": what the asker may read
    NoticeFrom,        \* "directory": the audience's rooms. "records": only rooms the copy found
    NoticeFirstCopy,   \* the notice also shows while the source's first copy is open (`first_copy`)
    XStuck,            \* X is refused for ever with an ordinary refusal (not no access)
    FailClears,        \* an ordinary failure of the forum's listing clears its access fact (unsafe)
    ForumOnly,         \* the only environment event is the forum's refusal (liveness configs)
    MaxEv              \* bound on environment events

VARIABLES
    L,          \* lifecycle: "started", "published", "retired", "purging"
    pos,        \* a channel room's position: "none", "scanning", "scanned", "cannot"
    prog,       \* days read by the current scan: 0..Days
    done,       \* truth: the room's scan reached its end since the last reset
    roomMark,   \* a refused whole-room mark hides the room
    stale,      \* the stored day no longer matches Discord
    chg,        \* the chat process saw a change and has not started its mark
    mw,         \* its mark writer is in flight (holds the work row FOR KEY SHARE)
    delmark,    \* a committed mark hides the changed day
    unmarked,   \* a change made while no mark was collected (retired) and not read since
    noAcc,      \* Discord refuses the bot the room
    access,     \* the forum's access fact: "ok" or "refused" ("wrongok": cleared by a failure, truly refused)
    listed,     \* the forum's archived listing has completed
    firstEnded, \* the source-wide first-copy flag (the old gate)
    ev,         \* environment events used
    h           \* history: what a reader saw and what a notice named

vars == <<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access,
          listed, firstEnded, ev, h>>

Days == 2
Chans == {"A", "X", "T"}
Marked == {"A", "T"}
Live == {"started", "published"}
Aud == {"wide", "narrow"}
KnownC(a) == IF a = "wide" THEN {"A", "X", "T"} ELSE {"A", "T"}   \* channel rooms in the audience
KnownN(a) == IF a = "wide" THEN {"A", "X", "T", "D", "P"} ELSE {"A", "T", "P"}

HInit == [early |-> FALSE, hidden |-> FALSE, child |-> FALSE, unmk |-> FALSE, closed |-> FALSE,
          resurrected |-> FALSE, pubBad |-> FALSE, openBad |-> FALSE,
          told |-> [a \in {"wide", "narrow"} |-> {}],
          honestBad |-> FALSE, firstBad |-> FALSE]

Init ==
    /\ L = "started"
    /\ pos = [r \in Chans |-> "none"]
    /\ prog = [r \in Chans |-> 0]
    /\ done = [r \in Chans |-> FALSE]
    /\ roomMark = [r \in Chans |-> FALSE]
    /\ stale = [r \in Chans |-> FALSE]
    /\ chg = [r \in Chans |-> FALSE]
    /\ mw = [r \in Chans |-> FALSE]
    /\ delmark = [r \in Chans |-> FALSE]
    /\ unmarked = [r \in Chans |-> FALSE]
    /\ noAcc = [r \in Chans |-> FALSE]
    /\ access = "ok"
    /\ listed = FALSE
    /\ firstEnded = FALSE
    /\ ev = 0
    /\ h = HInit

Env == ev < MaxEv
Bump == ev' = ev + 1
Same(xs) == UNCHANGED xs

\* ---- the predicate: one definition, every reader --------------------------

ParentOk(r) ==
    \/ r # "T"
    \/ ParentRule = "none"
    \/ (ParentRule = "fact" /\ access \in {"ok", "wrongok"})
    \/ (ParentRule = "scannedpos" /\ FALSE)    \* a forum has no days: no position ever says scanned

RoomReady(r) ==
    /\ IF OpenBy = "room" THEN pos[r] = "scanned" ELSE firstEnded
    /\ ~roomMark[r]
    /\ ~delmark[r]
    /\ ParentOk(r)

Open(k, r) ==
    /\ L = "published"
    /\ IF k = 2 /\ ~Guard2 THEN TRUE ELSE RoomReady(r)

\* ---- the copy ---------------------------------------------------------------

Discover(r) ==
    /\ L \in Live /\ pos[r] = "none"
    /\ pos' = [pos EXCEPT ![r] = "scanning"]
    /\ Same(<<L, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access, listed,
              firstEnded, ev, h>>)

ScanStep(r) ==
    /\ L \in Live /\ pos[r] = "scanning" /\ ~noAcc[r] /\ ~(r = "X" /\ XStuck)
    /\ IF prog[r] + 1 = Days
       THEN /\ (~OpenWaitsForMarks \/ ~mw[r])
            /\ pos' = [pos EXCEPT ![r] = "scanned"]
            /\ prog' = [prog EXCEPT ![r] = Days]
            /\ done' = [done EXCEPT ![r] = TRUE]
            /\ roomMark' = [roomMark EXCEPT ![r] = FALSE]
            /\ delmark' = [delmark EXCEPT ![r] = FALSE]
            /\ unmarked' = [unmarked EXCEPT ![r] = FALSE]
            \* a mark writer in flight: the change it carries may be newer than this read
            /\ stale' = [stale EXCEPT ![r] = mw[r]]
            /\ h' = [h EXCEPT !.openBad = h.openBad \/ (L = "published" /\ mw[r])]
       ELSE /\ prog' = [prog EXCEPT ![r] = prog[r] + 1]
            /\ pos' = IF EarlyScanned THEN [pos EXCEPT ![r] = "scanned"] ELSE pos
            /\ Same(<<done, roomMark, delmark, unmarked, stale, h>>)
    /\ Same(<<L, chg, mw, noAcc, access, listed, firstEnded, ev>>)

\* Discord answers a read of the room: no access. Ordinary refusals change nothing.
Refuse(r) ==
    /\ L \in Live /\ noAcc[r] /\ pos[r] \in {"scanning", "scanned"}
    /\ pos' = [pos EXCEPT ![r] = "cannot"]
    /\ roomMark' = [roomMark EXCEPT ![r] = TRUE]
    /\ done' = [done EXCEPT ![r] = FALSE]
    /\ Same(<<L, prog, stale, chg, mw, delmark, unmarked, noAcc, access, listed, firstEnded, ev, h>>)

Retry(r) ==
    /\ L \in Live /\ pos[r] = "cannot" /\ ~noAcc[r]
    /\ pos' = [pos EXCEPT ![r] = "scanning"]
    /\ prog' = [prog EXCEPT ![r] = 0]
    /\ Same(<<L, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access, listed,
              firstEnded, ev, h>>)

\* The daily or mark-driven read of a scanned room's stored days again.
Reread(r) ==
    /\ L \in Live /\ pos[r] = "scanned"
    /\ stale' = [stale EXCEPT ![r] = FALSE]
    /\ delmark' = [delmark EXCEPT ![r] = FALSE]
    /\ unmarked' = [unmarked EXCEPT ![r] = FALSE]
    /\ Same(<<L, pos, prog, done, roomMark, chg, mw, noAcc, access, listed, firstEnded, ev, h>>)

\* The source-wide flag: every found room is scanned or refused.
FirstEnd ==
    /\ L \in Live /\ ~firstEnded
    /\ \A r \in Chans : pos[r] \in {"scanned", "cannot"}
    /\ firstEnded' = TRUE
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access,
              listed, ev, h>>)

\* ---- Discord and the chat process -------------------------------------------

Change(r) ==     \* an edit or delete on a stored day
    /\ Env /\ r \in Marked
    /\ Bump
    /\ stale' = [stale EXCEPT ![r] = prog[r] > 0 \/ stale[r]]
    /\ chg' = [chg EXCEPT ![r] = L \in Live]
    /\ unmarked' = [unmarked EXCEPT ![r] = (L \notin Live /\ prog[r] > 0) \/ unmarked[r]]
    /\ Same(<<L, pos, prog, done, roomMark, mw, delmark, noAcc, access, listed, firstEnded, h>>)

MarkStart(r) ==
    /\ L \in Live /\ chg[r] /\ ~mw[r]
    /\ mw' = [mw EXCEPT ![r] = TRUE]
    /\ chg' = [chg EXCEPT ![r] = FALSE]
    /\ Same(<<L, pos, prog, done, roomMark, stale, delmark, unmarked, noAcc, access, listed,
              firstEnded, ev, h>>)

MarkCommit(r) ==
    /\ mw[r]
    /\ mw' = [mw EXCEPT ![r] = FALSE]
    /\ delmark' = [delmark EXCEPT ![r] = TRUE]
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, unmarked, noAcc, access, listed,
              firstEnded, ev, h>>)

Lose(r) ==
    /\ Env /\ r \in Marked /\ ~noAcc[r] /\ Bump
    /\ noAcc' = [noAcc EXCEPT ![r] = TRUE]
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, access, listed,
              firstEnded, h>>)

Regain(r) ==
    /\ Env /\ noAcc[r] /\ Bump
    /\ noAcc' = [noAcc EXCEPT ![r] = FALSE]
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, access, listed,
              firstEnded, h>>)

ForumRefuse ==
    /\ Env /\ access = "ok" /\ Bump
    /\ access' = "refused" /\ listed' = FALSE
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc,
              firstEnded, h>>)

\* An ordinary failure of the forum's listing (not no access) proves nothing about access: the
\* fact stays. Only the unsafe variant lets it clear the fact.
ForumFail ==
    /\ FailClears /\ Env /\ access = "refused" /\ Bump
    /\ access' = "wrongok" /\ listed' = FALSE
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc,
              firstEnded, h>>)

\* A complete listing of the forum's archived posts proves access again.
ForumOk ==
    /\ L \in Live
    /\ \/ access = "refused" \/ ~listed
    /\ access' = "ok" /\ listed' = TRUE
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc,
              firstEnded, ev, h>>)

\* ---- the lifecycle -----------------------------------------------------------

Publish ==
    /\ IF PublishGuard THEN L = "started" ELSE TRUE
    /\ L # "published"
    /\ (~PublishWaits \/ \A r \in Marked : ~mw[r])
    /\ L' = "published"
    /\ h' = [h EXCEPT !.resurrected = h.resurrected \/ L \in {"retired", "purging"},
                      !.pubBad = h.pubBad \/ \E r \in Marked : pos[r] = "scanned" /\ mw[r]]
    /\ Same(<<pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access,
              listed, firstEnded, ev>>)

Retire ==
    /\ Env /\ L \in Live /\ Bump
    /\ L' = "retired"
    /\ Same(<<pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access,
              listed, firstEnded, h>>)

Purge ==
    /\ Env /\ L = "retired" /\ Bump
    /\ L' = "purging"
    /\ Same(<<pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access,
              listed, firstEnded, h>>)

Resume ==
    /\ Env /\ L = "retired" /\ Bump
    /\ L' = "started"
    /\ IF ResumeResets
       THEN /\ pos' = [r \in Chans |-> "none"]
            /\ prog' = [r \in Chans |-> 0]
            /\ done' = [r \in Chans |-> FALSE]
            /\ roomMark' = [r \in Chans |-> FALSE]
            /\ stale' = [r \in Chans |-> FALSE]
            /\ delmark' = [r \in Chans |-> FALSE]
            /\ unmarked' = [r \in Chans |-> FALSE]
            /\ firstEnded' = FALSE
       ELSE Same(<<pos, prog, done, roomMark, stale, delmark, unmarked, firstEnded>>)
    /\ Same(<<chg, mw, noAcc, access, listed, h>>)

\* ---- a reader ------------------------------------------------------------------

\* Whether the notice owes nothing for room r: its own copy reached its end. A forum's is its
\* access fact; its archived listing, like a post it finds and has not read yet, is catch-up,
\* which the notice does not tell (`data.coverage()` asks only `data.still_copying` for it).
Complete(a, r) ==
    IF r = "P" THEN access \in {"ok", "wrongok"}
    ELSE IF r = "D" THEN FALSE
    ELSE Open(1, r)

\* What the notice shows: a bit over the rooms of the notice's scope, or that the published
\* source's first copy is still open, which names no room.
NoticeRooms(aud, asker) == IF NoticeScope = "audience" THEN KnownN(aud) ELSE KnownN(asker)

FirstCopyOpen == L = "published" /\ ~firstEnded

Shown(aud, asker) ==
    \/ NoticeFirstCopy /\ FirstCopyOpen
    \/ IF NoticeFrom = "directory"
       THEN \E r \in NoticeRooms(aud, asker) : ~Complete(aud, r)
       ELSE \E r \in NoticeRooms(aud, asker) \cap Chans : pos[r] # "none" /\ ~Open(1, r)

Read(k, aud, asker) ==
    LET vis == {r \in KnownC(aud) \cap KnownC(asker) : Open(k, r)}
    IN /\ h' = [h EXCEPT
              !.early = h.early \/ \E r \in vis : ~done[r],
              !.hidden = h.hidden \/ \E r \in vis : (stale[r] /\ delmark[r]) \/ roomMark[r],
              !.child = h.child \/ ("T" \in vis /\ access \in {"refused", "wrongok"}),
              !.unmk = h.unmk \/ \E r \in vis : unmarked[r],
              !.closed = h.closed \/ (vis # {} /\ L # "published"),
              !.told = [h.told EXCEPT ![aud] = @ \cup NoticeRooms(aud, asker)],
              !.honestBad = h.honestBad \/
                  ((\E r \in KnownN(aud) : ~Complete(aud, r)) /\ ~Shown(aud, asker)),
              !.firstBad = h.firstBad \/ (FirstCopyOpen /\ ~Shown(aud, asker))]
       /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access,
                 listed, firstEnded, ev>>)

ReadAny ==
    \E k \in {1, 2}, aud \in Aud, asker \in Aud :
        (aud = "narrow" \/ asker = "wide") /\ Read(k, aud, asker)

Work ==
    \/ \E r \in Chans : Discover(r) \/ ScanStep(r) \/ Refuse(r) \/ Retry(r) \/ Reread(r)
    \/ FirstEnd \/ ForumOk \/ Publish
    \/ \E r \in Marked : MarkStart(r) \/ MarkCommit(r)
Environment ==
    \/ ForumRefuse
    \/ ForumFail
    \/ (~ForumOnly /\ (\/ \E r \in Marked : Change(r) \/ Lose(r) \/ Regain(r)
                       \/ Retire \/ Purge \/ Resume))

Next == Work \/ Environment \/ ReadAny

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(Work)

\* ---- what must hold --------------------------------------------------------------

TypeOK ==
    /\ L \in {"started", "published", "retired", "purging"}
    /\ \A r \in Chans : pos[r] \in {"none", "scanning", "scanned", "cannot"}
    /\ access \in {"ok", "refused", "wrongok"}

\* No reader sees a room before its own copy reached its end.
NoReadBeforeEnd == ~h.early
\* No reader sees a day a committed mark hides, or a room a refusal hides.
NoHiddenSeen == ~h.hidden
\* No reader sees a post of a parent the bot cannot read.
NoChildOfUnreadable == ~h.child
\* No reader sees words that changed while no mark was collected (a retired source).
NoUnmarkedSeen == ~h.unmk
\* A retired or purging source is never opened, and never published again from there.
NeverOpenedWhenClosed == ~h.closed /\ ~h.resurrected
\* A notice names only rooms the conversation's audience may read, whoever asks.
NoticeWithinAudience == \A a \in Aud : h.told[a] \subseteq KnownN(a)
\* The notice appears whenever a room of the audience is not complete: not copied to its end,
\* not readable by the bot, hidden, or never found.
NoticeHonest == ~h.honestBad
\* The notice appears to every reader while the published source's first copy is open, even
\* one whose audience is complete (the narrow audience while X is still being copied).
NoticeWhileFirstCopy == ~h.firstBad
\* The retained order: publication waits for a mark writer that began before it.
PublishOrdered == ~h.pubBad
\* The changed promise: a room opening after publication with a mark writer in flight.
OpenOrdered == ~h.openBad

\* Liveness: an open-able healthy room opens, beside a room that is never readable.
HealthyOpens == <>[](Open(1, "A"))
PostOpens == <>[](Open(1, "T"))
=============================================================================
