---------------------------- MODULE DeleteReview ----------------------------
EXTENDS Naturals, FiniteSets

(***************************************************************************)
(* Held deletion. A source stores Days (one record per day). The copy's    *)
(* evidence that a day is gone can be wrong (a storm of empty pages, a     *)
(* read of a day Discord still has). Evidence never deletes: it STAGES the *)
(* day (a candidate row with a staging number and a `review` mark that     *)
(* hides it). Physical removal is a separate step: within the limit        *)
(* without an operator (`PlanSettle`, `CommitSettle`), beyond it only on   *)
(* an approval of exactly the set shown, each approved day read again      *)
(* first (`Approved`).                                                     *)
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
(* Switches, each an unsafe variant when flipped:                          *)
(*  Staged=FALSE         evidence deletes the day at once                   *)
(*  PerRun               the baseline is taken again at each run start      *)
(*  QuietResets          the baseline is taken again after a quiet window   *)
(*  ReviewIsOrdinaryMark a run start consumes the hold like an edit mark    *)
(*  ByCount              an approval records how many, not which            *)
(*  ByDay                an approval names the day, not the staging number  *)
(*  Reconfirm=FALSE      an approved day is deleted without a fresh read    *)
(*  SmallRule=FALSE      the limit is Cap whatever the size (a source under *)
(*                       Cap days can lose everything)                      *)
(*  Fence=FALSE          a stale worker's plan commits                      *)
(***************************************************************************)

CONSTANTS Days, Cap, Staged, PerRun, QuietResets, ReviewIsOrdinaryMark, ByCount, ByDay,
          Reconfirm, SmallRule, Fence, MaxStg, MaxTakes, MaxReal, MaxQuiet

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
    delPair,   \* history: <<day, staging number>> pairs deleted on an approval
    apprHist,  \* history: every pair an approval ever named
    wrongDel,  \* history: days deleted while Discord still had them
    takes, real, quiets

vars == <<stored, held, gone, hw, cand, stages, appr, apprN, view, viewN, epoch, owner, plan,
          delPair, apprHist, wrongDel, takes, real, quiets>>

NONE == [epoch |-> 0, days |-> {}, cnt |-> 0]

Pairs(c) == {<<d, c[d]>> : d \in {x \in Days : c[x] > 0}}
Cands(c) == {d \in Days : c[d] > 0}

Init ==
    /\ stored = Days /\ held = {} /\ gone = {}
    /\ hw = Cardinality(Days)
    /\ cand = [d \in Days |-> 0] /\ stages = [d \in Days |-> 0]
    /\ appr = {} /\ apprN = 0 /\ view = {} /\ viewN = 0
    /\ epoch = 0 /\ owner = 0 /\ plan = [w \in Workers |-> NONE]
    /\ delPair = {} /\ apprHist = {} /\ wrongDel = {}
    /\ takes = 0 /\ real = 0 /\ quiets = 0

\* --- Discord and the lease ---------------------------------------------

RealDelete(d) ==
    /\ real < MaxReal /\ d \in stored /\ d \notin gone
    /\ gone' = gone \cup {d} /\ real' = real + 1
    /\ UNCHANGED <<stored, held, hw, cand, stages, appr, apprN, view, viewN, epoch, owner,
                   plan, delPair, apprHist, wrongDel, takes, quiets>>

\* A run starts: a new lease number (and a stale worker's plan is now stale).
\* ReviewIsOrdinaryMark: the hold is consumed here like an edit mark.
\* PerRun: the baseline is taken again from what is stored now.
Take(w) ==
    /\ takes < MaxTakes
    /\ epoch' = epoch + 1 /\ owner' = w /\ takes' = takes + 1
    /\ held' = IF ReviewIsOrdinaryMark THEN held \ Cands(cand) ELSE held
    /\ hw' = IF PerRun THEN Cardinality(stored) ELSE hw
    /\ plan' = [plan EXCEPT ![w] = NONE]
    /\ UNCHANGED <<stored, gone, cand, stages, appr, apprN, view, viewN, delPair,
                   apprHist, wrongDel, real, quiets>>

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

\* The worker reads a held day and Discord has it: the fresh copy is written, the
\* candidate (its approvals with it) and its hold go. The only way a held day shows again.
Restore(w, d) ==
    /\ owner = w
    /\ cand[d] > 0 /\ d \notin gone
    /\ cand' = [cand EXCEPT ![d] = 0]
    /\ held' = held \ {d}
    /\ UNCHANGED <<stored, gone, hw, stages, appr, apprN, view, viewN, epoch, owner, plan,
                   delPair, apprHist, wrongDel, takes, real, quiets>>

\* --- Settling: without an operator, within the limit --------------------

\* The worker reads what is held and how much is stored (one step) ...
PlanSettle(w) ==
    /\ owner = w
    /\ Cands(cand) # {}
    /\ plan' = [plan EXCEPT ![w] = [epoch |-> epoch, days |-> Cands(cand),
                                    cnt |-> Cardinality(stored)]]
    /\ UNCHANGED <<stored, held, gone, hw, cand, stages, appr, apprN, view, viewN,
                   epoch, owner, delPair, apprHist, wrongDel, takes, real, quiets>>

\* ... then commits (the fence: the lease's number is still its own, which in the code is
\* the UPDATE of the work row that the whole transaction starts with).
CommitSettle(w) ==
    LET p == plan[w]
        ds == IF Fence THEN p.days \cap Cands(cand) ELSE p.days \cap stored
        ok == IF Fence THEN Cardinality(stored \ ds) + Lim(hw) >= hw
                       ELSE p.cnt - Cardinality(p.days) + Lim(hw) >= hw
    IN /\ p.days # {} /\ ok
       /\ (~Fence \/ p.epoch = epoch)
       /\ stored' = stored \ ds
       /\ held' = held \ ds
       /\ cand' = [d \in Days |-> IF d \in ds THEN 0 ELSE cand[d]]
       /\ wrongDel' = wrongDel \cup {d \in ds \cap stored : d \notin gone}
       /\ plan' = [plan EXCEPT ![w] = NONE]
       /\ UNCHANGED <<gone, hw, stages, appr, apprN, view, viewN, epoch, owner, delPair,
                      apprHist, takes, real, quiets>>

\* --- The operator ------------------------------------------------------------

Review ==
    /\ Cands(cand) # {}
    /\ view' = Pairs(cand) /\ viewN' = Cardinality(Cands(cand))
    /\ UNCHANGED <<stored, held, gone, hw, cand, stages, appr, apprN, epoch, owner, plan,
                   delPair, apprHist, wrongDel, takes, real, quiets>>

Approve ==
    /\ view # {}
    /\ appr' = view /\ apprN' = viewN
    /\ apprHist' = apprHist \cup view
    /\ UNCHANGED <<stored, held, gone, hw, cand, stages, view, viewN, epoch, owner, plan,
                   delPair, wrongDel, takes, real, quiets>>

\* The worker settles an approval: each named candidate is read again; a day Discord still
\* has is written (restored); a day it no longer has is deleted, and the baseline falls by
\* those. ByCount: any candidates up to the count. ByDay: a candidate of the named day,
\* whatever its staging number. Reconfirm = FALSE: no fresh read.
Approved(w) ==
    /\ owner = w
    /\ (appr # {} \/ apprN > 0)
    /\ \E ds \in SUBSET Cands(cand) :
         /\ ds # {}
         /\ IF ByCount THEN Cardinality(ds) <= apprN
            ELSE IF ByDay THEN \A d \in ds : \E k \in 1..MaxStg : <<d, k>> \in appr
            ELSE \A d \in ds : <<d, cand[d]>> \in appr
         /\ LET dead == IF Reconfirm THEN ds \cap gone ELSE ds
            IN /\ stored' = stored \ dead
               /\ held' = held \ ds
               /\ cand' = [d \in Days |-> IF d \in ds THEN 0 ELSE cand[d]]
               /\ delPair' = delPair \cup {<<d, cand[d]>> : d \in dead}
               /\ wrongDel' = wrongDel \cup {d \in dead : d \notin gone}
               /\ hw' = hw - Cardinality(dead)
    /\ appr' = {} /\ apprN' = 0
    /\ UNCHANGED <<gone, stages, view, viewN, epoch, owner, plan, apprHist, takes, real, quiets>>

\* QuietResets only: after a quiet window with nothing held the baseline is taken anew.
Quiet ==
    /\ QuietResets /\ Cands(cand) = {} /\ quiets < MaxQuiet
    /\ hw' = Cardinality(stored) /\ quiets' = quiets + 1
    /\ UNCHANGED <<stored, held, gone, cand, stages, appr, apprN, view, viewN, epoch, owner, plan,
                   delPair, apprHist, wrongDel, takes, real>>

Next ==
    \/ \E d \in Days : RealDelete(d)
    \/ \E w \in Workers : Take(w)
    \/ \E w \in Workers, d \in Days : Stage(w, d)
    \/ \E w \in Workers, d \in Days : Restore(w, d)
    \/ \E w \in Workers : PlanSettle(w)
    \/ \E w \in Workers : CommitSettle(w)
    \/ Review \/ Approve
    \/ \E w \in Workers : Approved(w)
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

=============================================================================
