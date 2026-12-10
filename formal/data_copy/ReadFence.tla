----------------------------- MODULE ReadFence -----------------------------
EXTENDS Naturals, Sequences, TLC

(***************************************************************************)
(* Bob reads the copy of a private room through the directory. Discord     *)
(* removes him; main's Discord process handles the event and writes its    *)
(* durable mark (`discord_audience_state`: generation, and `changes` for a *)
(* change closed in place); the directory is published by a background    *)
(* task from main's read and records main's mark.                          *)
(*                                                                         *)
(* A read builds its audience (one transaction), then OPENS its context    *)
(* (`main_set`: main's row and the directory's record, then the clock),    *)
(* then reads the rows, then RELEASES them after one more statement        *)
(* (`data.ctx_main_fresh_until()`, then the clock). Every statement of the *)
(* read checks main's mark in the database (`data.ctx_row`); the clock is  *)
(* checked only by the reader, with main's helper, at the open and at the  *)
(* release. Main's facts are fresh until `until`; main renews them while   *)
(* its set stands and stops at a change, so they lapse when nothing        *)
(* renews them.                                                            *)
(*                                                                         *)
(* Server history on and off: main counts changes in place only for a workspace *)
(* that is counting. The chat process starts counting when it first sees   *)
(* the feature on and publishes only from a main publish that read its     *)
(* mark while counting (CountFirst). Once started, counting goes on; the   *)
(* directory has no withdrawal of its own, and off only stops its writes   *)
(* (the switch is read in the write's transaction) and every read.         *)
(*                                                                         *)
(* Fence = TRUE: the audience carries the mark it was built from; building *)
(* needs the directory's mark to equal main's now, and the open needs      *)
(* main's mark now to equal the directory's.                               *)
(* FenceOnDirectory = TRUE checks against the directory's current mark.    *)
(* InPlaceWrite = FALSE is main before the counter: a close in place       *)
(* writes nothing. StopCounting = TRUE stops counting when the feature is  *)
(* turned off. ReleaseCheck = FALSE releases with no statement after the   *)
(* rows (a direct entry with main bound). SampleFirst = TRUE takes the     *)
(* release's time before its statement.                                    *)
(*                                                                         *)
(* Copy first, publish later: the source starts unreadable; the read's own *)
(* check also needs it published. CountFromPublish = TRUE is the           *)
(* alternative: counting starts only once the source is published.         *)
(***************************************************************************)

CONSTANTS Fence, FenceOnDirectory, InPlaceWrite, CountFirst, StopCounting, CountFromPublish,
          ReleaseCheck, SampleFirst, MaxGen, MaxTasks, MaxToggles, MaxFails, MaxTime, Fresh

VARIABLES
    bobIn,        \* Discord: bob may read the room
    evt,          \* the removal is on its way to main (not yet handled)
    handled,      \* main has handled the removal and committed what it writes
    gen, complete, chg,      \* main's durable mark
    now, until, renewing,    \* the clock; main fresh while now < until; main renews its set
    seen,         \* what main's last read saw of bob (for its next publish)
    mch, rch,     \* main's in-memory change count, and the count its read started at
    on,           \* Server history is on for the workspace
    counting,     \* main counts changes in place for it
    toggles, fails,
    tasks,        \* directory publications queued: [g, c, bob]
    dirLive, dirGen, dirChg, dirBob,  \* the directory, as committed
    dirVer,       \* the directory's own generation (moved by a publication)
    rpc, audBob, audGen, audChg, audVer, authBob,  \* bob's read
    ctxGen, ctxChg,          \* main's mark the read's context was opened under
    lapsedSeen, relT, relUntil,  \* the read: a statement saw main lapsed; the release's time and row
    leak, late, early, staleRel,  \* history
    pub,          \* the source is published (readable)
    pubGen        \* history: main's generation when the source was published

vars == <<bobIn, evt, handled, gen, complete, chg, now, until, renewing, seen, mch, rch, on,
          counting, toggles, fails, tasks, dirLive, dirGen, dirChg, dirBob, dirVer, rpc, audBob,
          audGen, audChg, audVer, authBob, ctxGen, ctxChg, lapsedSeen, relT, relUntil, leak,
          late, early, staleRel, pub, pubGen>>

main == <<bobIn, evt, handled, gen, complete, chg, until, renewing, seen, mch, rch>>
chat == <<on, counting, toggles, fails, tasks, dirLive, dirGen, dirChg, dirBob, dirVer>>
read == <<rpc, audBob, audGen, audChg, audVer, authBob, ctxGen, ctxChg, lapsedSeen, relT,
          relUntil>>
hist == <<leak, late, early, staleRel>>

Init ==
    /\ bobIn = TRUE /\ evt = FALSE /\ handled = FALSE
    /\ gen = 1 /\ complete = TRUE /\ chg = 0 /\ seen = TRUE /\ mch = 0 /\ rch = 0
    /\ now = 0 /\ until = Fresh /\ renewing = TRUE
    /\ on = FALSE /\ counting = FALSE /\ toggles = 0 /\ fails = 0
    /\ tasks = <<>>
    /\ dirLive = FALSE /\ dirGen = 0 /\ dirChg = 0 /\ dirBob = FALSE /\ dirVer = 0
    /\ rpc = "idle" /\ audBob = FALSE /\ audGen = 0 /\ audChg = 0 /\ audVer = 0
    /\ authBob = FALSE /\ ctxGen = 0 /\ ctxChg = 0
    /\ lapsedSeen = FALSE /\ relT = 0 /\ relUntil = 0
    /\ leak = FALSE /\ late = FALSE /\ early = FALSE /\ staleRel = FALSE
    /\ pub = FALSE /\ pubGen = 0

Fresh_ == complete /\ now < until

-----------------------------------------------------------------------------
(* Discord, main and the clock.                                             *)

Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<main, chat, read, hist, pub, pubGen>>

(* Main renews its set while it stands and is still fresh.                  *)
Renew ==
    /\ renewing /\ Fresh_ /\ now + Fresh > until
    /\ until' = now + Fresh
    /\ UNCHANGED <<bobIn, evt, handled, gen, complete, chg, now, renewing, seen, mch, rch, chat,
                   read, hist, pub, pubGen>>

Remove ==
    /\ bobIn /\ ~evt /\ ~handled
    /\ bobIn' = FALSE /\ evt' = TRUE
    /\ UNCHANGED <<handled, gen, complete, chg, now, until, renewing, seen, mch, rch, chat, read,
                   hist, pub, pubGen>>

(* Main withdraws the server (a durable generation bump).                   *)
HandleWithdraw ==
    /\ evt /\ gen < MaxGen
    /\ gen' = gen + 1 /\ complete' = FALSE /\ renewing' = FALSE
    /\ evt' = FALSE /\ handled' = TRUE /\ mch' = mch + 1
    /\ UNCHANGED <<bobIn, chg, now, until, seen, rch, chat, read, hist, pub, pubGen>>

(* Main closes in place: one write of `changes`, only while counting. It    *)
(* stops renewing until its next publish.                                   *)
HandleInPlace ==
    /\ evt
    /\ chg' = IF InPlaceWrite /\ counting THEN chg + 1 ELSE chg
    /\ evt' = FALSE /\ handled' = TRUE /\ mch' = mch + 1 /\ renewing' = FALSE
    /\ UNCHANGED <<bobIn, gen, complete, now, until, seen, rch, chat, read, hist, pub, pubGen>>

(* The counter write fails: main's existing safe path withdraws the facts.  *)
HandleInPlaceFails ==
    /\ evt /\ InPlaceWrite /\ counting /\ gen < MaxGen /\ fails < MaxFails
    /\ gen' = gen + 1 /\ complete' = FALSE /\ renewing' = FALSE
    /\ evt' = FALSE /\ handled' = TRUE /\ mch' = mch + 1
    /\ fails' = fails + 1
    /\ UNCHANGED <<bobIn, chg, now, until, seen, rch, on, counting, toggles, tasks, dirLive,
                   dirGen, dirChg, dirBob, dirVer, read, hist, pub, pubGen>>

MainRead ==
    /\ seen' = bobIn /\ rch' = mch
    /\ UNCHANGED <<bobIn, evt, handled, gen, complete, chg, now, until, renewing, mch, chat,
                   read, hist, pub, pubGen>>

(* Main's publish always moves its generation. The directory hook queues a  *)
(* publication only if main read its mark while counting (CountFirst).      *)
MainPublish ==
    /\ gen < MaxGen
    /\ ~evt /\ rch = mch
    /\ gen' = gen + 1 /\ complete' = TRUE /\ until' = now + Fresh /\ renewing' = TRUE
    /\ tasks' = IF on /\ (counting \/ ~CountFirst) /\ Len(tasks) < MaxTasks
                THEN Append(tasks, [g |-> gen + 1, c |-> chg, bob |-> seen])
                ELSE tasks
    /\ UNCHANGED <<bobIn, evt, handled, chg, now, seen, mch, rch, on, counting, toggles, fails,
                   dirLive, dirGen, dirChg, dirBob, dirVer, read, hist, pub, pubGen>>

-----------------------------------------------------------------------------
(* The chat process's directory hook and the feature.                       *)

TurnOn ==
    /\ ~on /\ toggles < MaxToggles
    /\ on' = TRUE /\ toggles' = toggles + 1
    /\ UNCHANGED <<main, now, counting, fails, tasks, dirLive, dirGen, dirChg, dirBob, dirVer,
                   read, hist, pub, pubGen>>

(* Off: the directory stays as it is, unread; with StopCounting, counting   *)
(* stops too.                                                               *)
TurnOff ==
    /\ on /\ toggles < MaxToggles
    /\ on' = FALSE /\ toggles' = toggles + 1
    /\ counting' = (counting /\ ~StopCounting)
    /\ UNCHANGED <<main, now, fails, tasks, dirLive, dirGen, dirChg, dirBob, dirVer, read, hist,
                   pub, pubGen>>

(* The hook sees the feature on and starts counting (it does not publish    *)
(* from the main publish that showed it).                                   *)
StartCounting ==
    /\ on /\ ~counting /\ (CountFromPublish => pub)
    /\ counting' = TRUE
    /\ UNCHANGED <<main, now, on, toggles, fails, tasks, dirLive, dirGen, dirChg, dirBob, dirVer,
                   read, hist, pub, pubGen>>

(* The background task writes the directory; the feature is read in the     *)
(* write's transaction, and off writes nothing.                             *)
DirWrite ==
    /\ tasks # <<>>
    /\ IF on
       THEN /\ dirLive' = TRUE
            /\ dirGen' = Head(tasks).g /\ dirChg' = Head(tasks).c /\ dirBob' = Head(tasks).bob
            /\ dirVer' = dirVer + 1
       ELSE UNCHANGED <<dirLive, dirGen, dirChg, dirBob, dirVer>>
    /\ tasks' = Tail(tasks)
    /\ UNCHANGED <<main, now, on, counting, toggles, fails, read, hist, pub, pubGen>>

DirFail ==
    /\ tasks # <<>>
    /\ tasks' = Tail(tasks)
    /\ UNCHANGED <<main, now, on, counting, toggles, fails, dirLive, dirGen, dirChg, dirBob,
                   dirVer, read, hist, pub, pubGen>>

-----------------------------------------------------------------------------
(* Bob's read.                                                              *)

MainMark == complete /\ dirLive /\ gen = dirGen /\ chg = dirChg

(* What every statement of the read checks in the database (`data.ctx_row`):  *)
(* the directory's own generation, main's mark as at the open, the source.  *)
Holds == dirVer = audVer /\ pub /\ (Fence => complete /\ gen = ctxGen /\ chg = ctxChg)

Refused ==
    /\ rpc' = "idle" /\ authBob' = FALSE
    /\ UNCHANGED <<audBob, audGen, audChg, audVer, ctxGen, ctxChg, lapsedSeen, relT, relUntil>>

ReadBuild ==
    /\ rpc = "idle" /\ on
    /\ audBob' = (dirLive /\ dirBob /\ (Fence => MainMark))
    /\ audGen' = dirGen /\ audChg' = dirChg /\ audVer' = dirVer
    /\ rpc' = "built" /\ lapsedSeen' = FALSE /\ relT' = 0 /\ relUntil' = 0
    /\ UNCHANGED <<main, now, chat, authBob, ctxGen, ctxChg, hist, pub, pubGen>>

(* `main_set`: main's row and the directory's record in one statement, then *)
(* the clock for main's freshness; the context keeps main's mark.           *)
ReadOpen ==
    /\ rpc = "built"
    /\ LET ok == /\ dirVer = audVer
                 /\ IF ~Fence THEN TRUE
                    ELSE IF FenceOnDirectory THEN MainMark /\ now < until
                    ELSE complete /\ gen = audGen /\ chg = audChg /\ now < until
                 /\ pub
       IN /\ authBob' = (audBob /\ ok)
          /\ leak' = (leak \/ (audBob /\ ok /\ handled))
          /\ rpc' = IF ok THEN "open" ELSE "idle"
    /\ ctxGen' = gen /\ ctxChg' = chg
    /\ UNCHANGED <<main, now, chat, audBob, audGen, audChg, audVer, lapsedSeen, relT, relUntil,
                   late, early, staleRel, pub, pubGen>>

(* The rows: one statement under the context's checks.                      *)
ReadRows ==
    /\ rpc = "open"
    /\ IF Holds
       THEN /\ rpc' = IF ReleaseCheck THEN "rows" ELSE "fetched"
            /\ lapsedSeen' = (now >= until)
            /\ relT' = IF ReleaseCheck THEN relT ELSE now
            /\ relUntil' = IF ReleaseCheck THEN relUntil ELSE MaxTime + Fresh + 1
            /\ UNCHANGED <<authBob, audBob, audGen, audChg, audVer, ctxGen, ctxChg>>
       ELSE Refused
    /\ UNCHANGED <<main, now, chat, hist, pub, pubGen>>

(* SampleFirst: the release takes its time before its statement.           *)
ReleaseSample ==
    /\ rpc = "rows" /\ ReleaseCheck /\ SampleFirst
    /\ relT' = now /\ rpc' = "sampled"
    /\ UNCHANGED <<main, now, chat, audBob, audGen, audChg, audVer, authBob, ctxGen, ctxChg,
                   lapsedSeen, relUntil, hist, pub, pubGen>>

(* `data.ctx_main_fresh_until()`: the context's checks and main's `until`.  *)
ReleaseFetch ==
    /\ \/ rpc = "rows" /\ ~SampleFirst
       \/ rpc = "sampled"
    /\ IF Holds
       THEN /\ rpc' = "fetched" /\ relUntil' = until
            /\ lapsedSeen' = (lapsedSeen \/ now >= until)
            /\ UNCHANGED <<authBob, audBob, audGen, audChg, audVer, ctxGen, ctxChg, relT>>
       ELSE Refused
    /\ UNCHANGED <<main, now, chat, hist, pub, pubGen>>

(* Then the clock, unless it was taken first, and main's helper; released   *)
(* only while fresh by it.                                                  *)
ReadRelease ==
    /\ rpc = "fetched"
    /\ LET t == IF SampleFirst \/ ~ReleaseCheck THEN relT ELSE now
           ok == t < relUntil
       IN /\ late' = (late \/ (authBob /\ ok /\ handled))
          /\ early' = (early \/ (authBob /\ ok /\ ~bobIn))
          /\ staleRel' = (staleRel \/ (authBob /\ ok /\ lapsedSeen))
    /\ rpc' = "idle" /\ authBob' = FALSE
    /\ UNCHANGED <<main, now, chat, audBob, audGen, audChg, audVer, ctxGen, ctxChg, lapsedSeen,
                   relT, relUntil, leak, pub, pubGen>>

(* `publish`: the source becomes readable (the boundary in CopyDebt).        *)
Publish ==
    /\ ~pub
    /\ pub' = TRUE /\ pubGen' = gen
    /\ UNCHANGED <<main, now, chat, read, hist>>

Next == \/ Publish \/ Tick \/ Renew \/ Remove \/ HandleWithdraw \/ HandleInPlace
        \/ HandleInPlaceFails \/ MainRead \/ MainPublish
        \/ TurnOn \/ TurnOff \/ StartCounting \/ DirWrite \/ DirFail
        \/ ReadBuild \/ ReadOpen \/ ReadRows \/ ReleaseSample \/ ReleaseFetch \/ ReadRelease

Spec == Init /\ [][Next]_vars

(* A read whose open runs after main handled the removal (and committed     *)
(* what it writes) is not authorised to show bob the room.                  *)
NoReadAfterMainHandled == ~leak

(* No read releases rows when a statement of it found main's facts lapsed.  *)
NoReleaseAfterLapse == ~staleRel

(* Witness: a read checked before main's commit may release after it: the   *)
(* commit lands between the release's statement and its return.             *)
(* A loss of permission to read content that Daimon recorded before the     *)
(* last check of an answer begins is honoured. One recorded while that      *)
(* check runs, or after it, does not recall that one answer. Whether a      *)
(* caller may use the tool at all (its key, the agent's tool rules, an      *)
(* approval) is decided when the call starts, as for every tool. An answer  *)
(* is given only if its last check began before the call's deadline: 15     *)
(* seconds for a read or a search, 25 for anything else (neither is         *)
(* modelled here). What the copy holds (a message deleted, a day hidden, a  *)
(* room the copy can no longer read) is as of the statement that read it.   *)
NoReleaseAfterMainHandled == ~late

(* Witness: between Discord's event and main's handling a read can still    *)
(* show it; this is the boundary the fence cannot close.                    *)
NoReadAfterDiscord == ~early

(* Witness: an authorised read comes from a main publish after publication. *)
(* Violated by the pick (the first read after publish uses the directory    *)
(* already live); holds with CountFromPublish (it waits for main).          *)
FirstReadWaitsForMain == authBob => gen > pubGen
=============================================================================
