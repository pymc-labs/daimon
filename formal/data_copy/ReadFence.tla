----------------------------- MODULE ReadFence -----------------------------
EXTENDS Naturals, Sequences, TLC

(***************************************************************************)
(* Bob reads the copy of a private room through the directory. Discord     *)
(* removes him; main's Discord process handles the event and writes its    *)
(* durable mark (`discord_audience_state`: generation, and `changes` for a *)
(* change closed in place); the directory is published by a background    *)
(* task from main's read and records main's mark.                          *)
(*                                                                         *)
(* A read builds its audience (one transaction), then CHECKS main's mark   *)
(* in its own transaction (`open_for`), then RELEASES rows: three steps,   *)
(* since the code awaits between the check and the content query. The     *)
(* promise is the check's: a read whose check runs after main's commit is  *)
(* refused. A read already checked may finish (`late` is reachable).       *)
(*                                                                         *)
(* Demo chat on and off: main counts changes in place only for a workspace *)
(* that is counting. The chat process starts counting when it first sees   *)
(* the feature on and publishes only from a main publish that read its     *)
(* mark while counting (CountFirst); on off it withdraws the directory,    *)
(* voiding queued publications, and stops counting only after that         *)
(* (WithdrawFirst). Main's publish always moves its generation.            *)
(*                                                                         *)
(* Fence = TRUE: the audience carries the mark it was built from; building *)
(* needs the directory's mark to equal main's now, and the check needs     *)
(* main's mark now to equal the audience's.                                *)
(* FenceOnDirectory = TRUE checks against the directory's current mark.    *)
(* InPlaceWrite = FALSE is main today: a close in place writes nothing.    *)
(*                                                                         *)
(* Copy first, publish later: the source starts                            *)
(* unreadable; the read's own check also needs it published. The hook     *)
(* counts and publishes the directory from the feature, before and after   *)
(* publication (the pick). CountFromPublish = TRUE is the alternative: it  *)
(* starts counting only once the source is published.                     *)
(***************************************************************************)

CONSTANTS Fence, FenceOnDirectory, InPlaceWrite, CountFirst, WithdrawFirst, CountFromPublish,
          MaxGen, MaxTasks, MaxToggles, MaxFails

VARIABLES
    bobIn,        \* Discord: bob may read the room
    evt,          \* the removal is on its way to main (not yet handled)
    handled,      \* main has handled the removal and committed what it writes
    gen, complete, chg,      \* main's durable mark
    seen,         \* what main's last read saw of bob (for its next publish)
    mch, rch,     \* main's in-memory change count, and the count its read started at
    on,           \* Demo chat is on for the workspace
    counting,     \* main counts changes in place for it
    toggles, fails,
    tasks,        \* directory publications queued: [g, c, bob]
    dirLive, dirGen, dirChg, dirBob,  \* the directory, as committed
    dirVer,       \* the directory's own generation (moved by a publication or a withdrawal)
    rpc, audBob, audGen, audChg, audVer, authBob,  \* bob's read
    leak, late, early,  \* history
    pub,          \* the source is published (readable)
    pubGen        \* history: main's generation when the source was published

vars == <<bobIn, evt, handled, gen, complete, chg, seen, mch, rch, on, counting, toggles,
          fails, tasks, dirLive, dirGen, dirChg, dirBob, dirVer, rpc, audBob, audGen, audChg,
          audVer, authBob, leak, late, early, pub, pubGen>>

main == <<bobIn, evt, handled, gen, complete, chg, seen, mch, rch>>
chat == <<on, counting, toggles, fails, tasks, dirLive, dirGen, dirChg, dirBob, dirVer>>
read == <<rpc, audBob, audGen, audChg, audVer, authBob>>
hist == <<leak, late, early>>

Init ==
    /\ bobIn = TRUE /\ evt = FALSE /\ handled = FALSE
    /\ gen = 1 /\ complete = TRUE /\ chg = 0 /\ seen = TRUE /\ mch = 0 /\ rch = 0
    /\ on = FALSE /\ counting = FALSE /\ toggles = 0 /\ fails = 0
    /\ tasks = <<>>
    /\ dirLive = FALSE /\ dirGen = 0 /\ dirChg = 0 /\ dirBob = FALSE /\ dirVer = 0
    /\ rpc = "idle" /\ audBob = FALSE /\ audGen = 0 /\ audChg = 0 /\ audVer = 0
    /\ authBob = FALSE
    /\ leak = FALSE /\ late = FALSE /\ early = FALSE
    /\ pub = FALSE /\ pubGen = 0

-----------------------------------------------------------------------------
(* Discord and main.                                                        *)

Remove ==
    /\ bobIn /\ ~evt /\ ~handled
    /\ bobIn' = FALSE /\ evt' = TRUE
    /\ UNCHANGED <<handled, gen, complete, chg, seen, mch, rch, chat, read, hist, pub, pubGen>>

(* Main withdraws the server (a durable generation bump).                   *)
HandleWithdraw ==
    /\ evt /\ gen < MaxGen
    /\ gen' = gen + 1 /\ complete' = FALSE
    /\ evt' = FALSE /\ handled' = TRUE /\ mch' = mch + 1
    /\ UNCHANGED <<bobIn, chg, seen, rch, chat, read, hist, pub, pubGen>>

(* Main closes in place: one write of `changes`, only while counting.       *)
HandleInPlace ==
    /\ evt
    /\ chg' = IF InPlaceWrite /\ counting THEN chg + 1 ELSE chg
    /\ evt' = FALSE /\ handled' = TRUE /\ mch' = mch + 1
    /\ UNCHANGED <<bobIn, gen, complete, seen, rch, chat, read, hist, pub, pubGen>>

(* The counter write fails: main's existing safe path withdraws the facts.  *)
HandleInPlaceFails ==
    /\ evt /\ InPlaceWrite /\ counting /\ gen < MaxGen /\ fails < MaxFails
    /\ gen' = gen + 1 /\ complete' = FALSE
    /\ evt' = FALSE /\ handled' = TRUE /\ mch' = mch + 1
    /\ fails' = fails + 1
    /\ UNCHANGED <<bobIn, chg, seen, rch, on, counting, toggles, tasks, dirLive, dirGen,
                   dirChg, dirBob, dirVer, read, hist, pub, pubGen>>

MainRead ==
    /\ seen' = bobIn /\ rch' = mch
    /\ UNCHANGED <<bobIn, evt, handled, gen, complete, chg, mch, chat, read, hist, pub, pubGen>>

(* Main's publish always moves its generation. The directory hook queues a  *)
(* publication only if main read its mark while counting (CountFirst).      *)
MainPublish ==
    /\ gen < MaxGen
    /\ ~evt /\ rch = mch
    /\ gen' = gen + 1 /\ complete' = TRUE
    /\ tasks' = IF on /\ (counting \/ ~CountFirst) /\ Len(tasks) < MaxTasks
                THEN Append(tasks, [g |-> gen + 1, c |-> chg, bob |-> seen])
                ELSE tasks
    /\ UNCHANGED <<bobIn, evt, handled, chg, seen, mch, rch, on, counting, toggles, fails,
                   dirLive, dirGen, dirChg, dirBob, dirVer, read, hist, pub, pubGen>>

-----------------------------------------------------------------------------
(* The chat process's directory hook and the feature.                       *)

TurnOn ==
    /\ ~on /\ toggles < MaxToggles
    /\ on' = TRUE /\ toggles' = toggles + 1
    /\ UNCHANGED <<main, counting, fails, tasks, dirLive, dirGen, dirChg, dirBob, dirVer, read,
                   hist, pub, pubGen>>

TurnOff ==
    /\ on /\ toggles < MaxToggles
    /\ on' = FALSE /\ toggles' = toggles + 1
    /\ UNCHANGED <<main, counting, fails, tasks, dirLive, dirGen, dirChg, dirBob, dirVer, read,
                   hist, pub, pubGen>>

(* The hook sees the feature on and starts counting (it does not publish    *)
(* from the main publish that showed it).                                   *)
StartCounting ==
    /\ on /\ ~counting /\ (CountFromPublish => pub)
    /\ counting' = TRUE
    /\ UNCHANGED <<main, on, toggles, fails, tasks, dirLive, dirGen, dirChg, dirBob, dirVer, read,
                   hist, pub, pubGen>>

(* Off: withdraw the directory and void queued publications.                *)
Withdraw ==
    /\ ~on /\ (dirLive \/ tasks # <<>>)
    /\ dirLive' = FALSE /\ tasks' = <<>>
    /\ dirVer' = IF dirLive THEN dirVer + 1 ELSE dirVer
    /\ UNCHANGED <<main, on, counting, toggles, fails, dirGen, dirChg, dirBob, read, hist, pub, pubGen>>

StopCounting ==
    /\ ~on /\ counting
    /\ WithdrawFirst => ~dirLive /\ tasks = <<>>
    /\ counting' = FALSE
    /\ UNCHANGED <<main, on, toggles, fails, tasks, dirLive, dirGen, dirChg, dirBob, dirVer, read,
                   hist, pub, pubGen>>

(* The background task writes the directory; the feature is checked in the  *)
(* write's transaction.                                                     *)
DirWrite ==
    /\ tasks # <<>>
    /\ IF on
       THEN /\ dirLive' = TRUE
            /\ dirGen' = Head(tasks).g /\ dirChg' = Head(tasks).c /\ dirBob' = Head(tasks).bob
            /\ dirVer' = dirVer + 1
       ELSE UNCHANGED <<dirLive, dirGen, dirChg, dirBob, dirVer, pub, pubGen>>
    /\ tasks' = Tail(tasks)
    /\ UNCHANGED <<main, on, counting, toggles, fails, read, hist, pub, pubGen>>

DirFail ==
    /\ tasks # <<>>
    /\ tasks' = Tail(tasks)
    /\ UNCHANGED <<main, on, counting, toggles, fails, dirLive, dirGen, dirChg, dirBob, dirVer, read,
                   hist, pub, pubGen>>

-----------------------------------------------------------------------------
(* Bob's read.                                                              *)

MainMark == complete /\ dirLive /\ gen = dirGen /\ chg = dirChg

ReadBuild ==
    /\ rpc = "idle" /\ on
    /\ audBob' = (dirLive /\ dirBob /\ (Fence => MainMark))
    /\ audGen' = dirGen /\ audChg' = dirChg /\ audVer' = dirVer
    /\ rpc' = "built"
    /\ UNCHANGED <<main, chat, authBob, hist, pub, pubGen>>

(* The read's own transaction checks main's mark (`open_for`) and, as the  *)
(* slice's read already does, the directory's own generation (`open_read`). *)
ReadCheck ==
    /\ rpc = "built"
    /\ LET ok == /\ dirVer = audVer
                 /\ IF ~Fence THEN TRUE
                    ELSE IF FenceOnDirectory THEN MainMark
                    ELSE complete /\ gen = audGen /\ chg = audChg
                 /\ pub
       IN /\ authBob' = (audBob /\ ok)
          /\ leak' = (leak \/ (audBob /\ ok /\ handled))
    /\ rpc' = "checked"
    /\ UNCHANGED <<main, chat, audBob, audGen, audChg, audVer, late, early, pub, pubGen>>

(* Then the rows, with no further check.                                    *)
ReadRelease ==
    /\ rpc = "checked"
    /\ late' = (late \/ (authBob /\ handled))
    /\ early' = (early \/ (authBob /\ ~bobIn))
    /\ rpc' = "idle"
    /\ authBob' = FALSE
    /\ UNCHANGED <<main, chat, audBob, audGen, audChg, audVer, leak, pub, pubGen>>

(* `publish`: the source becomes readable (the boundary in CopyDebt).        *)
Publish ==
    /\ ~pub
    /\ pub' = TRUE /\ pubGen' = gen
    /\ UNCHANGED <<main, chat, read, hist>>

Next == \/ Publish \/ Remove \/ HandleWithdraw \/ HandleInPlace \/ HandleInPlaceFails
        \/ MainRead \/ MainPublish
        \/ TurnOn \/ TurnOff \/ StartCounting \/ Withdraw \/ StopCounting
        \/ DirWrite \/ DirFail
        \/ ReadBuild \/ ReadCheck \/ ReadRelease

Spec == Init /\ [][Next]_vars

(* A read whose check runs after main handled the removal (and committed    *)
(* what it writes) is not authorised to show bob the room.                  *)
NoReadAfterMainHandled == ~leak

(* Witness: a read checked before main's commit may release after it.       *)
NoReleaseAfterMainHandled == ~late

(* Witness: between Discord's event and main's handling a read can still    *)
(* show it; this is the boundary the fence cannot close.                    *)
NoReadAfterDiscord == ~early

(* Witness: an authorised read comes from a main publish after publication. *)
(* Violated by the pick (the first read after publish uses the directory    *)
(* already live); holds with CountFromPublish (it waits for main).          *)
FirstReadWaitsForMain == authBob => gen > pubGen
=============================================================================
