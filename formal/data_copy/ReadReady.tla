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
(*   archived listing;  T  a post (thread) of P, found by P's listing      *)
(*   before its own scan records it;  D  a room in the                     *)
(*   directory the copy has never found. The wide audience holds every     *)
(*   room, D among them; the narrow one holds A, T and P, which can all    *)
(*   finish while X is still being copied. No audience holds T's own key:  *)
(*   the directory has no room for a post, which reads as its forum, so    *)
(*   what the notice says of T reaches a reader through P.                 *)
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
    ListingFirstCopy,  \* a forum's first listing is part of the first copy (`data.still_copying`)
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
    listing,    \* the forum's archived listing: "first" (its first one runs), "firstheld" (held
                \* before it ever completed), "done", "owed" (complete once, owed again),
                \* "owedheld" (that one held). Held: a reason is written (`held_reason`)
    pause,      \* the forum's room: "none", "wait" (a whole-room delete Discord refused waits
                \* out its retry) or "operator" (a mark refused too often waits for an operator)
    inv,        \* the source has had its first inventory (`new_due_at` is set)
    firstEnded, \* the source-wide first-copy flag (the old gate)
    ev,         \* environment events used
    h           \* history: what a reader saw and what a notice named

vars == <<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access,
          listing, pause, inv, firstEnded, ev, h>>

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
          honestBad |-> FALSE, firstBad |-> FALSE, listingBad |-> FALSE]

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
    /\ listing = "first"
    /\ pause = "none"
    /\ inv = FALSE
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

\* The first inventory: the server's channels and the forum's listing row (`parent_rows`).
Inventory ==
    /\ L \in Live /\ ~inv
    /\ inv' = TRUE
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access,
              listing, pause, firstEnded, ev, h>>)

\* A room's position is recorded: a channel by an inventory, the post once a listing found it.
Discover(r) ==
    /\ L \in Live
    /\ IF r = "T" THEN pos[r] = "found" ELSE inv /\ pos[r] = "none"
    /\ pos' = [pos EXCEPT ![r] = "scanning"]
    /\ Same(<<L, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access, listing, pause, inv,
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
    /\ Same(<<L, chg, mw, noAcc, access, listing, pause, inv, firstEnded, ev>>)

\* Discord answers a read of the room: no access. Ordinary refusals change nothing.
Refuse(r) ==
    /\ L \in Live /\ noAcc[r] /\ pos[r] \in {"scanning", "scanned"}
    /\ pos' = [pos EXCEPT ![r] = "cannot"]
    /\ roomMark' = [roomMark EXCEPT ![r] = TRUE]
    /\ done' = [done EXCEPT ![r] = FALSE]
    /\ Same(<<L, prog, stale, chg, mw, delmark, unmarked, noAcc, access, listing, pause, inv, firstEnded, ev, h>>)

Retry(r) ==
    /\ L \in Live /\ pos[r] = "cannot" /\ ~noAcc[r]
    /\ pos' = [pos EXCEPT ![r] = "scanning"]
    /\ prog' = [prog EXCEPT ![r] = 0]
    /\ Same(<<L, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access, listing, pause, inv,
              firstEnded, ev, h>>)

\* The daily or mark-driven read of a scanned room's stored days again.
Reread(r) ==
    /\ L \in Live /\ pos[r] = "scanned"
    /\ stale' = [stale EXCEPT ![r] = FALSE]
    /\ delmark' = [delmark EXCEPT ![r] = FALSE]
    /\ unmarked' = [unmarked EXCEPT ![r] = FALSE]
    /\ Same(<<L, pos, prog, done, roomMark, chg, mw, noAcc, access, listing, pause, inv, firstEnded, ev, h>>)

\* The source-wide flag: every found room is scanned or refused.
FirstEnd ==
    /\ L \in Live /\ ~firstEnded
    /\ \A r \in Chans : pos[r] \in {"scanned", "cannot"}
    /\ firstEnded' = TRUE
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access,
              listing, pause, inv, ev, h>>)

\* ---- Discord and the chat process -------------------------------------------

Change(r) ==     \* an edit or delete on a stored day
    /\ Env /\ r \in Marked
    /\ Bump
    /\ stale' = [stale EXCEPT ![r] = prog[r] > 0 \/ stale[r]]
    /\ chg' = [chg EXCEPT ![r] = L \in Live]
    /\ unmarked' = [unmarked EXCEPT ![r] = (L \notin Live /\ prog[r] > 0) \/ unmarked[r]]
    /\ Same(<<L, pos, prog, done, roomMark, mw, delmark, noAcc, access, listing, pause, inv, firstEnded, h>>)

MarkStart(r) ==
    /\ L \in Live /\ chg[r] /\ ~mw[r]
    /\ mw' = [mw EXCEPT ![r] = TRUE]
    /\ chg' = [chg EXCEPT ![r] = FALSE]
    /\ Same(<<L, pos, prog, done, roomMark, stale, delmark, unmarked, noAcc, access, listing, pause, inv,
              firstEnded, ev, h>>)

MarkCommit(r) ==
    /\ mw[r]
    /\ mw' = [mw EXCEPT ![r] = FALSE]
    /\ delmark' = [delmark EXCEPT ![r] = TRUE]
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, unmarked, noAcc, access, listing, pause, inv,
              firstEnded, ev, h>>)

Lose(r) ==
    /\ Env /\ r \in Marked /\ ~noAcc[r] /\ Bump
    /\ noAcc' = [noAcc EXCEPT ![r] = TRUE]
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, access, listing, pause, inv,
              firstEnded, h>>)

Regain(r) ==
    /\ Env /\ noAcc[r] /\ Bump
    /\ noAcc' = [noAcc EXCEPT ![r] = FALSE]
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, access, listing, pause, inv,
              firstEnded, h>>)

FullListed == listing \in {"done", "owed", "owedheld"}
Held == listing \in {"firstheld", "owedheld"}
Owed == listing # "done"
\* `held_reason` written: the first listing held, or the next one.
HoldOf(l) == IF l \in {"first", "firstheld"} THEN "firstheld" ELSE "owedheld"
\* The hold lifted by a slice Discord answered (`list_slice`).
Unheld(l) == IF l \in {"first", "firstheld"} THEN "first" ELSE "owed"
\* `data.listing_hold` is NULL: the copy may run the listing now (`copy_more`, `due_sources`).
ListingRuns == pause = "none"
\* The post found by a slice or a complete listing, unless its position is recorded already.
FoundT == pos' = IF pos["T"] = "none" THEN [pos EXCEPT !["T"] = "found"] ELSE pos

\* Discord answers the forum's listing: no access. The fact and the hold are written.
ForumRefuse ==
    /\ Env /\ inv /\ access = "ok" /\ Bump
    /\ access' = "refused" /\ listing' = HoldOf(listing)
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, pause, inv,
              firstEnded, h>>)

\* An ordinary failure of the forum's listing (not no access) proves nothing about access: the
\* fact stays. Only the unsafe variant lets it clear the fact.
ForumFail ==
    /\ FailClears /\ Env /\ access = "refused" /\ Bump
    /\ access' = "wrongok" /\ listing' = HoldOf(listing)
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, pause, inv,
              firstEnded, h>>)

\* An ordinary failure of a listing the bot may make (`hold_parent` without a no-access
\* answer): Discord refused a request, or its paging is stuck. A later run tries it again.
ForumHold ==
    /\ Env /\ inv /\ access = "ok" /\ Owed /\ ListingRuns /\ Bump
    /\ listing' = HoldOf(listing)
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access,
              pause, inv, firstEnded, h>>)

\* A complete listing is owed again (a pass for new messages, a daily re-check).
ForumDue ==
    /\ Env /\ listing = "done" /\ Bump
    /\ listing' = "owed"
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access,
              pause, inv, firstEnded, h>>)

\* A mark of the forum's room is refused too often ("operator"), or Discord refuses a delete
\* of the whole room ("wait"); an operator lets the paused one go (`daimon sources retry`).
ForumPause ==
    /\ Env /\ inv /\ Bump
    /\ pause' \in {"wait", "operator", "none"} \ {pause}
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access,
              listing, inv, firstEnded, h>>)

\* A refused delete's retry wait passes: the copy may ask again.
DeleteWaited ==
    /\ pause = "wait"
    /\ pause' = "none"
    /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access,
              listing, inv, firstEnded, ev, h>>)

\* A slice of a listing the copy may run (`ListingRuns`), held or not: the post it finds is
\* written, with no position yet, the listing goes on from there, and a hold an earlier slice
\* left is lifted (`list_slice`). A no-access answer is not lifted by a slice.
ForumSlice ==
    /\ L \in Live /\ inv /\ access # "refused" /\ Owed /\ ListingRuns
    /\ FoundT
    /\ listing' = Unheld(listing)
    /\ Same(<<L, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access, pause,
              inv, firstEnded, ev, h>>)

\* A complete listing of the forum's archived posts proves access again and clears the hold.
ForumOk ==
    /\ L \in Live /\ inv /\ Owed /\ ListingRuns
    /\ access' = "ok" /\ listing' = "done"
    /\ FoundT
    /\ Same(<<L, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, pause, inv,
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
              listing, pause, inv, firstEnded, ev>>)

Retire ==
    /\ Env /\ L \in Live /\ Bump
    /\ L' = "retired"
    /\ Same(<<pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access,
              listing, pause, inv, firstEnded, h>>)

Purge ==
    /\ Env /\ L = "retired" /\ Bump
    /\ L' = "purging"
    /\ Same(<<pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access,
              listing, pause, inv, firstEnded, h>>)

Resume ==
    /\ Env /\ L = "retired" /\ Bump
    /\ L' = "started"
    /\ IF ResumeResets
       THEN /\ pos' = [r \in Chans |-> IF pos[r] \in {"none", "found"} THEN pos[r] ELSE "scanning"]
            /\ prog' = [r \in Chans |-> 0]
            /\ done' = [r \in Chans |-> FALSE]
            /\ roomMark' = [r \in Chans |-> FALSE]
            /\ stale' = [r \in Chans |-> FALSE]
            /\ delmark' = [r \in Chans |-> FALSE]
            /\ unmarked' = [r \in Chans |-> FALSE]
            /\ firstEnded' = FALSE
            /\ listing' = IF Held THEN "firstheld" ELSE "first"
       ELSE Same(<<pos, prog, done, roomMark, stale, delmark, unmarked, firstEnded, listing>>)
    /\ Same(<<chg, mw, noAcc, access, pause, inv, h>>)

\* ---- a reader ------------------------------------------------------------------

\* `data.still_copying`: no inventory yet, a recorded room still `scanning`, or the forum's
\* first listing running: not complete, not held, no no-access fact, and its room not paused
\* for an operator. One waiting out a refused delete is asked again by itself and counts. One
\* held or paused may never complete and would keep the first copy open for ever, so the
\* notice tells it by its own cause; a slice Discord answers lifts the hold (`ForumSlice`).
\* (Unconfirmed no-access answers are not modelled: `Refuse` confirms at once.)
FirstListing ==
    /\ ~FullListed /\ access # "refused"
    /\ ~Held /\ pause # "operator"
StillCopying ==
    \/ ~inv
    \/ \E r \in Chans : pos[r] = "scanning"
    \/ ListingFirstCopy /\ FirstListing

Hides(r) == roomMark[r] \/ delmark[r]

\* Whether room r's copy is complete, the truth the notice must not hide: a channel or the post
\* scanned to its end, not hidden, and the post's forum readable; the forum listed in full
\* once, not held, and readable.
Complete(r) ==
    CASE r = "P" -> FullListed /\ ~Held /\ access = "ok"
      [] r = "D" -> FALSE
      [] r = "T" -> pos[r] = "scanned" /\ ~Hides(r) /\ access = "ok"
      [] OTHER -> pos[r] = "scanned" /\ ~Hides(r)

\* Catch-up, which the notice does not tell: a post found and not yet recorded once the forum
\* was listed in full (a later listing found it, or the first one ended before its read).
CatchUp(r) == r = "T" /\ pos[r] = "found" /\ FullListed

\* What `data.coverage()` tells of room r beside the source-wide `copying`: `cannot` (its own
\* no-access answer, or its forum's), `hidden` (scanned and hidden), `absent` (no position,
\* the forum's listing held for another reason, or its first listing paused for an operator).
\* A post is told through its forum (its key is never in an audience), and only by a recorded
\* position: a post found and not yet recorded has no row and tells nothing by itself.
Told(r) ==
    CASE r = "D" -> TRUE
      [] r = "T" -> FALSE
      [] r = "P" -> \/ access = "refused" \/ Held \/ (pause = "operator" /\ ~FullListed)
                    \/ pos["T"] = "cannot" \/ (pos["T"] = "scanned" /\ Hides("T"))
      [] OTHER -> \/ pos[r] \in {"none", "cannot"}
                  \/ (pos[r] = "scanned" /\ Hides(r))

\* What the notice shows: the source-wide first copy, which names no room, or a cause over the
\* rooms of the notice's scope.
NoticeRooms(aud, asker) == IF NoticeScope = "audience" THEN KnownN(aud) ELSE KnownN(asker)

FirstCopyOpen == L = "published" /\ StillCopying

Shown(aud, asker) ==
    \/ NoticeFirstCopy /\ FirstCopyOpen
    \/ IF NoticeFrom = "directory"
       THEN \E r \in NoticeRooms(aud, asker) : Told(r)
       ELSE \E r \in NoticeRooms(aud, asker) \cap Chans : pos[r] \notin {"none", "found"} /\ ~Open(1, r)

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
                  (L = "published" /\ (\E r \in KnownN(aud) : ~Complete(r) /\ ~CatchUp(r))
                   /\ ~Shown(aud, asker)),
              !.firstBad = h.firstBad \/ (FirstCopyOpen /\ ~Shown(aud, asker)),
              !.listingBad = h.listingBad \/
                  (L = "published" /\ "P" \in KnownN(aud) /\ pos["T"] = "found" /\ ~FullListed
                   /\ ~Shown(aud, asker))]
       /\ Same(<<L, pos, prog, done, roomMark, stale, chg, mw, delmark, unmarked, noAcc, access,
                 listing, pause, inv, firstEnded, ev>>)

ReadAny ==
    \E k \in {1, 2}, aud \in Aud, asker \in Aud :
        (aud = "narrow" \/ asker = "wide") /\ Read(k, aud, asker)

Work ==
    \/ \E r \in Chans : Discover(r) \/ ScanStep(r) \/ Refuse(r) \/ Retry(r) \/ Reread(r)
    \/ Inventory \/ FirstEnd \/ ForumSlice \/ ForumOk \/ DeleteWaited \/ Publish
    \/ \E r \in Marked : MarkStart(r) \/ MarkCommit(r)
Environment ==
    \/ ForumRefuse
    \/ ForumFail
    \/ (~ForumOnly /\ (\/ \E r \in Marked : Change(r) \/ Lose(r) \/ Regain(r)
                       \/ ForumHold \/ ForumDue \/ ForumPause \/ Retire \/ Purge \/ Resume))

Next == Work \/ Environment \/ ReadAny

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(Work)

\* ---- what must hold --------------------------------------------------------------

TypeOK ==
    /\ L \in {"started", "published", "retired", "purging"}
    /\ \A r \in Chans : pos[r] \in {"none", "found", "scanning", "scanned", "cannot"}
    /\ \A r \in Chans \ {"T"} : pos[r] # "found"
    /\ access \in {"ok", "refused", "wrongok"}
    /\ listing \in {"first", "firstheld", "done", "owed", "owedheld"}
    /\ pause \in {"none", "wait", "operator"}
    /\ inv \in BOOLEAN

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
\* not readable by the bot, hidden, or never found; catch-up is not told (`CatchUp`).
NoticeHonest == ~h.honestBad
\* A reader of the forum is told while a post its first listing found is not yet recorded.
NoticeWhileListing == ~h.listingBad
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
