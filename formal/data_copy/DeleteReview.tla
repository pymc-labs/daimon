---------------------------- MODULE DeleteReview ----------------------------
EXTENDS Naturals, FiniteSets

(***************************************************************************)
(* Held deletion. A source stores Days (one record per day). The copy's    *)
(* evidence that a day is gone can be wrong (a storm of empty pages, a     *)
(* read of a day Discord still has). Evidence never deletes: it STAGES the *)
(* day (a candidate row with a staging number and a `review` mark that     *)
(* hides it). Physical removal is a separate step: within the limit        *)
(* without an operator (`PlanSettle`, `CommitSettle`, never a day an      *)
(* approval names), beyond it only on an approval of exactly the set       *)
(* shown: each approved day is read again (`ReRead`), and a later step     *)
(* deletes it (`DeleteApproved`) only in the lease that read it and with   *)
(* no newer mark on it. Between the two a worker may crash, the lease pass *)
(* on, and Discord show the day again (`Reappear` with the chat process's  *)
(* mark; without one only between runs, at `Take`).                        *)
(*                                                                         *)
(* The rule (production: min(max(200, a tenth of the baseline), half the   *)
(* baseline); here Lim = min(Cap, baseline div 2)): across runs, restarts  *)
(* and lease owners, the store never falls below hw - Lim(hw) days without *)
(* an operator. The baseline is the source's high-water mark `hw` of       *)
(* stored days, kept on the work row and lowered only by an approval, by   *)
(* what that approval removed. A day a fresh read finds is written again   *)
(* and leaves the hold (`Restore`): the only way a held day shows again.   *)
(*                                                                         *)
(* Two workers; the lease's number rises at each `Take`; every worker      *)
(* write checks it (`Fence`).                                              *)
(*                                                                         *)
(* DeleteOn: whether held days are ever removed. This release ships it     *)
(* FALSE: no removal is planned or committed, no approval is taken, and   *)
(* the store keeps every day (`KeptWhileOff`). The configs with it TRUE   *)
(* check the delete a later release turns on.                             *)
(*                                                                         *)
(* Switches, each an unsafe variant when flipped:                          *)
(*  Staged=FALSE         evidence deletes the day at once                   *)
(*  PerRun               the baseline is taken again at each run start      *)
(*  QuietResets          the baseline is taken again after a quiet window   *)
(*  ReviewIsOrdinaryMark a run start consumes the hold like an edit mark    *)
(*  ByCount              an approval records how many, not which            *)
(*  ByDay                an approval names the day, not the staging number  *)
(*  Reconfirm=FALSE      an approved day is deleted without a fresh read    *)
(*  TiedConfirm=FALSE    a confirmation outlives its lease and later marks  *)
(*  SmallRule=FALSE      the limit is Cap whatever the size (a source under *)
(*                       Cap days can lose everything)                      *)
(*  Fence=FALSE          a stale worker's plan commits                      *)
(***************************************************************************)

CONSTANTS Days, Cap, DeleteOn, Staged, PerRun, QuietResets, ReviewIsOrdinaryMark, ByCount, ByDay,
          Reconfirm, TiedConfirm, SmallRule, Fence, MaxStg, MaxTakes, MaxReal, MaxBack,
          MaxQuiet

Workers == {1, 2}
Min(a, b) == IF a < b THEN a ELSE b
Lim(b) == IF SmallRule THEN Min(Cap, b \div 2) ELSE Cap
\* What the rule is meant to give, whatever the implementation chose.
Meant(b) == Min(Cap, b \div 2)

VARIABLES
    stored,    \* days physically stored
    held,      \* days hidden by a `review` mark
    gone,      \* Discord: the days it no longer has
    hw,        \* the baseline: the source's high-water mark of stored days
    cand,      \* day -> staging number of its candidate row (0: none)
    stages,    \* day -> how many times it was staged
    appr,      \* the operator's approval: a set of <<day, staging number>>
    apprN,     \* ... or only a count (ByCount)
    view,      \* what the operator was shown last (`review` and its digest)
    viewN,
    epoch,     \* the lease's number
    owner,     \* the worker that took it (0: none yet)
    plan,      \* worker -> [epoch, days, cnt] a plan read, not yet committed
    conf,      \* day -> the lease that read it again and found it gone (0: none)
    marked,    \* days with a chat mark newer than the last read
    delPair,   \* history: <<day, staging number>> pairs deleted on an approval
    apprHist,  \* history: every pair an approval ever named
    wrongDel,  \* history: days deleted while Discord still had them
    wrongAppr, \* history: days deleted on an approval while Discord had them
    settledAppr, \* history: approved days the limit removed
    takes, real, back, quiets

vars == <<stored, held, gone, hw, cand, stages, appr, apprN, view, viewN, epoch, owner, plan,
          conf, marked, delPair, apprHist, wrongDel, wrongAppr, settledAppr, takes, real, back,
          quiets>>

\* The fields nothing but the operator and an approval's steps change.
rest == <<conf, marked, wrongAppr, settledAppr, back>>

NONE == [epoch |-> 0, days |-> {}, cnt |-> 0]

Pairs(c) == {<<d, c[d]>> : d \in {x \in Days : c[x] > 0}}
Cands(c) == {d \in Days : c[d] > 0}

Init ==
    /\ stored = Days /\ held = {} /\ gone = {}
    /\ hw = Cardinality(Days)
    /\ cand = [d \in Days |-> 0] /\ stages = [d \in Days |-> 0]
    /\ appr = {} /\ apprN = 0 /\ view = {} /\ viewN = 0
    /\ epoch = 0 /\ owner = 0 /\ plan = [w \in Workers |-> NONE]
    /\ conf = [d \in Days |-> 0] /\ marked = {}
    /\ delPair = {} /\ apprHist = {} /\ wrongDel = {} /\ wrongAppr = {} /\ settledAppr = {}
    /\ takes = 0 /\ real = 0 /\ back = 0 /\ quiets = 0

\* --- Discord and the lease ---------------------------------------------

RealDelete(d) ==
    /\ real < MaxReal /\ d \in stored /\ d \notin gone
    /\ gone' = gone \cup {d} /\ real' = real + 1
    /\ UNCHANGED <<stored, held, hw, cand, stages, appr, apprN, view, viewN, epoch, owner,
                   plan, delPair, apprHist, wrongDel, takes, quiets>>
    /\ UNCHANGED rest

\* Discord shows a day again while a run may be going: the chat process marks it.
Reappear(d) ==
    /\ back < MaxBack /\ d \in gone
    /\ gone' = gone \ {d} /\ marked' = marked \cup {d} /\ back' = back + 1
    /\ UNCHANGED <<stored, held, hw, cand, stages, appr, apprN, view, viewN, epoch, owner,
                   plan, delPair, apprHist, wrongDel, takes, real, quiets, conf, wrongAppr,
                   settledAppr>>

\* A run starts: a new lease number (and a stale worker's plan is now stale). Between runs
\* (the last one crashed or ended) Discord may have shown a day again with no mark.
\* ReviewIsOrdinaryMark: the hold is consumed here like an edit mark.
\* PerRun: the baseline is taken again from what is stored now.
Take(w) ==
    /\ takes < MaxTakes
    /\ epoch' = epoch + 1 /\ owner' = w /\ takes' = takes + 1
    /\ held' = IF ReviewIsOrdinaryMark THEN held \ Cands(cand) ELSE held
    /\ hw' = IF PerRun THEN Cardinality(stored) ELSE hw
    /\ plan' = [plan EXCEPT ![w] = NONE]
    /\ \E b \in SUBSET gone :
         /\ Cardinality(b) <= MaxBack - back
         /\ gone' = gone \ b /\ back' = back + Cardinality(b)
    /\ UNCHANGED <<stored, cand, stages, appr, apprN, view, viewN, delPair,
                   apprHist, wrongDel, real, quiets, conf, marked, wrongAppr, settledAppr>>

\* --- Evidence: stage it (or, unsafe, delete) ------------------------------

\* The worker's read says day d is absent. It may be right or wrong.
Stage(w, d) ==
    /\ owner = w
    /\ d \in stored /\ cand[d] = 0 /\ stages[d] < MaxStg
    /\ IF Staged
         THEN /\ cand' = [cand EXCEPT ![d] = stages[d] + 1]
              /\ stages' = [stages EXCEPT ![d] = stages[d] + 1]
              /\ held' = held \cup {d}
              /\ UNCHANGED <<stored, wrongDel>>
         ELSE /\ stored' = stored \ {d}
              /\ wrongDel' = IF d \in gone THEN wrongDel ELSE wrongDel \cup {d}
              /\ UNCHANGED <<held, cand, stages>>
    /\ UNCHANGED <<gone, hw, appr, apprN, view, viewN, epoch, owner, plan, delPair, apprHist,
                   takes, real, quiets>>
    /\ UNCHANGED rest

\* The worker reads a held day and Discord has it: the fresh copy is written, the
\* candidate (its approvals with it), its confirmation, any mark on it and its hold go. The
\* only way a held day shows again.
Restore(w, d) ==
    /\ owner = w
    /\ cand[d] > 0 /\ d \notin gone
    /\ cand' = [cand EXCEPT ![d] = 0]
    /\ held' = held \ {d}
    /\ conf' = [conf EXCEPT ![d] = 0] /\ marked' = marked \ {d}
    /\ UNCHANGED <<stored, gone, hw, stages, appr, apprN, view, viewN, epoch, owner, plan,
                   delPair, apprHist, wrongDel, takes, real, back, quiets, wrongAppr,
                   settledAppr>>

\* A marked day's read finds it still gone: the mark is answered.
MarkGone(w, d) ==
    /\ owner = w /\ d \in marked /\ d \in gone
    /\ marked' = marked \ {d}
    /\ UNCHANGED <<stored, held, gone, hw, cand, stages, appr, apprN, view, viewN, epoch, owner,
                   plan, conf, delPair, apprHist, wrongDel, wrongAppr, settledAppr, takes, real,
                   back, quiets>>

\* --- Settling: without an operator, within the limit --------------------

InAppr(d) == <<d, cand[d]>> \in appr
Unapproved == {d \in Cands(cand) : ~InAppr(d)}

\* The worker picks a batch of what is held, no approval names and no mark waits on, and
\* reads how much is stored (one step) ...
PlanSettle(w) ==
    /\ DeleteOn /\ owner = w
    /\ \E b \in SUBSET (Unapproved \ marked) :
         /\ b # {}
         /\ plan' = [plan EXCEPT ![w] = [epoch |-> epoch, days |-> b, cnt |-> Cardinality(stored)]]
    /\ UNCHANGED <<stored, held, gone, hw, cand, stages, appr, apprN, view, viewN,
                   epoch, owner, delPair, apprHist, wrongDel, takes, real, quiets>>
    /\ UNCHANGED rest

\* ... then commits. Fence: the lease's number is still its own, and the batch, the marks
\* and the limit are decided again at the commit, over every day no approval names. In the
\* code the transaction takes the work row FOR UPDATE, which holds back the chat process's
\* mark writer and an approval, then decides and removes in one statement.
CommitSettle(w) ==
    LET p == plan[w]
        ds == IF Fence THEN p.days \cap (Unapproved \ marked) ELSE p.days \cap stored
        ok == IF Fence THEN Cardinality(stored \ Unapproved) + Lim(hw) >= hw
                       ELSE p.cnt - Cardinality(p.days) + Lim(hw) >= hw
    IN /\ DeleteOn /\ p.days # {} /\ ok
       /\ (~Fence \/ p.epoch = epoch)
       /\ stored' = stored \ ds
       /\ held' = held \ ds
       /\ cand' = [d \in Days |-> IF d \in ds THEN 0 ELSE cand[d]]
       /\ conf' = [d \in Days |-> IF d \in ds THEN 0 ELSE conf[d]]
       /\ wrongDel' = wrongDel \cup {d \in ds \cap stored : d \notin gone}
       /\ settledAppr' = settledAppr \cup {d \in ds : cand[d] > 0 /\ InAppr(d)}
       /\ plan' = [plan EXCEPT ![w] = NONE]
       /\ UNCHANGED <<gone, hw, stages, appr, apprN, view, viewN, epoch, owner, delPair,
                      apprHist, takes, real, quiets, marked, wrongAppr, back>>

\* --- The operator ------------------------------------------------------------

Review ==
    /\ Cands(cand) # {}
    /\ view' = Pairs(cand) /\ viewN' = Cardinality(Cands(cand))
    /\ UNCHANGED <<stored, held, gone, hw, cand, stages, appr, apprN, epoch, owner, plan,
                   delPair, apprHist, wrongDel, takes, real, quiets>>
    /\ UNCHANGED rest

Approve ==
    /\ DeleteOn /\ view # {}
    /\ appr' = view /\ apprN' = viewN
    /\ apprHist' = apprHist \cup view
    /\ UNCHANGED <<stored, held, gone, hw, cand, stages, view, viewN, epoch, owner, plan,
                   delPair, wrongDel, takes, real, quiets>>
    /\ UNCHANGED rest

\* --- An approval's two steps --------------------------------------------------

\* Whether an approval covers day d. ByCount: any day while the count lasts. ByDay: an
\* approval of the day, whatever its staging number.
Covered(d) ==
    IF ByCount THEN apprN > 0
    ELSE IF ByDay THEN \E k \in 1..MaxStg : <<d, k>> \in appr
    ELSE InAppr(d)

\* A confirmation the delete may act on. TiedConfirm: read in this lease, with no mark since.
Confirmed(d) == IF TiedConfirm THEN conf[d] = epoch /\ d \notin marked ELSE conf[d] > 0

\* The worker reads an approved day again (one with a mark waits for the mark's own read):
\* Discord has it, and it is written (restored); else this lease confirms it.
ReRead(w, d) ==
    /\ Reconfirm /\ owner = w
    /\ cand[d] > 0 /\ Covered(d) /\ d \notin marked /\ ~Confirmed(d)
    /\ IF d \in gone
         THEN /\ conf' = [conf EXCEPT ![d] = epoch]
              /\ UNCHANGED <<cand, held>>
         ELSE /\ cand' = [cand EXCEPT ![d] = 0] /\ held' = held \ {d}
              /\ conf' = [conf EXCEPT ![d] = 0]
    /\ UNCHANGED <<stored, gone, hw, stages, appr, apprN, view, viewN, epoch, owner, plan,
                   marked, delPair, apprHist, wrongDel, wrongAppr, settledAppr, takes, real,
                   back, quiets>>

\* A later step of the worker deletes approved days, each confirmed (Reconfirm = FALSE: no
\* fresh read at all), and the baseline falls by them.
DeleteApproved(w) ==
    /\ DeleteOn /\ owner = w
    /\ \E ds \in SUBSET Cands(cand) :
         /\ ds # {}
         /\ IF ByCount THEN Cardinality(ds) <= apprN ELSE \A d \in ds : Covered(d)
         /\ Reconfirm => \A d \in ds : Confirmed(d)
         /\ stored' = stored \ ds
         /\ held' = held \ ds
         /\ cand' = [d \in Days |-> IF d \in ds THEN 0 ELSE cand[d]]
         /\ conf' = [d \in Days |-> IF d \in ds THEN 0 ELSE conf[d]]
         /\ delPair' = delPair \cup {<<d, cand[d]>> : d \in ds}
         /\ wrongDel' = wrongDel \cup {d \in ds : d \notin gone}
         /\ wrongAppr' = wrongAppr \cup {d \in ds : d \notin gone}
         /\ hw' = hw - Cardinality(ds)
         /\ appr' = {p \in appr : p[1] \notin ds}
         /\ apprN' = IF ByCount THEN apprN - Cardinality(ds) ELSE apprN
    /\ UNCHANGED <<gone, stages, view, viewN, epoch, owner, plan, marked, apprHist,
                   settledAppr, takes, real, back, quiets>>

\* QuietResets only: after a quiet window with nothing held the baseline is taken anew.
Quiet ==
    /\ QuietResets /\ Cands(cand) = {} /\ quiets < MaxQuiet
    /\ hw' = Cardinality(stored) /\ quiets' = quiets + 1
    /\ UNCHANGED <<stored, held, gone, cand, stages, appr, apprN, view, viewN, epoch, owner, plan,
                   delPair, apprHist, wrongDel, takes, real>>
    /\ UNCHANGED rest

Next ==
    \/ \E d \in Days : RealDelete(d) \/ Reappear(d)
    \/ \E w \in Workers : Take(w)
    \/ \E w \in Workers, d \in Days : Stage(w, d) \/ Restore(w, d) \/ MarkGone(w, d)
    \/ \E w \in Workers : PlanSettle(w)
    \/ \E w \in Workers : CommitSettle(w)
    \/ Review \/ Approve
    \/ \E w \in Workers, d \in Days : ReRead(w, d)
    \/ \E w \in Workers : DeleteApproved(w)
    \/ Quiet

Spec == Init /\ [][Next]_vars

\* --- Properties ---------------------------------------------------------------

TypeOK == stored \subseteq Days /\ held \subseteq Days /\ gone \subseteq Days

\* A held day never shows again by itself: a held day that is still stored leaves the hold
\* only when a fresh read finds that Discord has it.
ReviewNeverReopens ==
    [][\A d \in Days : (d \in held /\ d \notin held' /\ d \in stored') => d \notin gone]_vars

\* A staged day is hidden.
StagedIsHidden == \A d \in Cands(cand) : d \in held

\* The limit survives continuation: whatever runs, restarts and lease owners came between,
\* the days gone from the store without an operator never pass the rule's limit measured
\* from the original size (an operator's approvals are the only other way out).
LimitSurvivesContinuation ==
    Cardinality(Days \ stored) <= Meant(Cardinality(Days)) + Cardinality(delPair)

\* An approval applies only to what was shown: every pair deleted on an approval was named
\* by an approval, with the staging number it carried.
ApprovalOnlyWhatShown == delPair \subseteq apprHist

\* A day Discord still has is deleted only within the unapproved allowance: an approval
\* reads each day again and never adds to what wrong evidence can cost.
WrongDeletesBounded == Cardinality(wrongDel) <= Meant(Cardinality(Days))

\* An approval deletes only what Discord no longer has: each day is read again in the lease
\* that deletes it, with no mark since.
ApprovalDeletesOnlyGone == wrongAppr = {}

\* The limit never removes a day an approval names: such a day waits for its fresh read.
SettleSkipsApproved == settledAppr = {}

\* With deletion off the store keeps every day: evidence only holds it.
KeptWhileOff == DeleteOn \/ stored = Days

=============================================================================
