-------------------------- MODULE RoutineScheduler --------------------------
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS P1, P2, NoProcess, NoResult, Success, Error, Due, Pending, Done,
          Future, Null, Repair, CheckMarkers, FenceSkip

Processes == {P1, P2}
Answers == {"ack", "lost", "down"}
Changes == {"none", "rename", "erase", "pause", "owner", "return",
            "new", "time", "marker", "finish", "heal", "mark"}
Stages == {"idle", "claimed", "sent", "revoking", "cut", "revokeFailed",
           "grantExpired", "first", "between", "settled", "closed", "dead",
           "unstarted", "returned", "fallback"}

VARIABLES lockOwner, status, claimedBy, dispatches, result, slot, db, h
vars == <<lockOwner, status, claimedBy, dispatches, result, slot, db, h>>

EmptyRow ==
    [enabled |-> TRUE, rev |-> 1, owner |-> 1, agent |-> 1,
     claim |-> 0, claimedSlot |-> 0, next |-> 1,
     finish |-> 0, marker |-> 0, err |-> 0, preview |-> TRUE,
     skipped |-> 0, until |-> 0]

EmptyHistory ==
    [stage |-> "idle", first |-> "none", second |-> "none",
     change |-> "none", before |-> EmptyRow, at |-> 0,
     writes |-> 0, offers |-> 0, hit |-> FALSE,
     requested |-> FALSE, firstOffered |-> FALSE,
     releaseAnswer |-> "none", lockAtClaim |-> NoProcess]

Init ==
    /\ lockOwner = NoProcess
    /\ status = Due
    /\ claimedBy = NoProcess
    /\ dispatches = 0
    /\ result = NoResult
    /\ slot = 1
    /\ db = EmptyRow
    /\ h = EmptyHistory

Acquire(p) ==
    /\ lockOwner = NoProcess
    /\ p \in Processes
    /\ lockOwner' = p
    /\ UNCHANGED <<status, claimedBy, dispatches, result, slot, db, h>>

Release(p) ==
    /\ lockOwner = p
    /\ status # Pending
    /\ lockOwner' = NoProcess
    /\ UNCHANGED <<status, claimedBy, dispatches, result, slot, db, h>>

Claim(p, ok) ==
    /\ status = Due
    /\ lockOwner = p
    /\ db.enabled
    /\ db.next = 1
    /\ status' = Pending
    /\ claimedBy' = p
    /\ db' = [db EXCEPT !.claim = 1, !.claimedSlot = 1,
                          !.next = IF ok THEN 2 ELSE 0,
                          !.finish = 0, !.marker = 0]
    /\ h' = [h EXCEPT !.stage = "claimed", !.lockAtClaim = lockOwner]
    /\ UNCHANGED <<lockOwner, dispatches, result, slot>>

Send(p) ==
    /\ status = Pending
    /\ h.stage = "claimed"
    /\ claimedBy = p
    /\ lockOwner = p
    /\ dispatches' = dispatches + 1
    /\ h' = [h EXCEPT !.stage = "sent"]
    /\ UNCHANGED <<lockOwner, status, claimedBy, result, slot, db>>

Complete(r) ==
    /\ status = Pending
    /\ h.stage = "sent"
    /\ r \in {Success, Error, NoResult}
    /\ status' = Done
    /\ result' = r
    /\ db' = IF r = NoResult THEN db
             ELSE [db EXCEPT !.finish = 1, !.marker = db.claim,
                              !.err = IF r = Error THEN 2 ELSE 0,
                              !.preview = (r = Success)]
    /\ h' = [h EXCEPT !.stage = "closed"]
    /\ UNCHANGED <<lockOwner, claimedBy, dispatches, slot>>

DispatchSuccess == Complete(Success)
DispatchError == Complete(Error)
DispatchErrorRecordLost == Complete(NoResult)

Interrupt ==
    /\ status = Pending
    /\ h.stage = "sent"
    /\ h' = [h EXCEPT !.stage = "revoking"]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot, db>>

GrantExit ==
    /\ h.stage = "revoking"
    /\ \E nextStage \in {"cut", "revokeFailed", "grantExpired"} :
           h' = [h EXCEPT !.stage = nextStage]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot, db>>

CutRow(r, t) ==
    [r EXCEPT !.finish = t, !.marker = r.claim, !.preview = FALSE,
              !.err = IF r.err = 0 THEN 1 ELSE r.err]

FirstWrite(a) ==
    /\ h.stage \in {"cut", "revokeFailed", "grantExpired"}
    /\ a \in Answers
    /\ h.stage = "grantExpired" => a = "down"
    /\ db' = IF a = "down" THEN db ELSE CutRow(db, 1)
    /\ h' = [h EXCEPT !.stage = "first", !.first = a,
                       !.requested = (a # "ack"),
                       !.writes = @ + (IF a = "down" THEN 0 ELSE 1)]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot>>

FirstOffer ==
    /\ h.stage = "first"
    /\ h' = [h EXCEPT !.stage = "between",
                       !.firstOffered = (h.first = "ack"),
                       !.offers = @ + (IF h.first = "ack" THEN 1 ELSE 0)]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot, db>>

Other(p) == IF p = P1 THEN P2 ELSE P1

CompetingRow(k) ==
    CASE k = "rename" -> [db EXCEPT !.rev = 2]
      [] k = "erase" -> [db EXCEPT !.rev = 2, !.err = 0, !.preview = FALSE]
      [] k = "pause" -> [db EXCEPT !.rev = 2, !.enabled = FALSE, !.next = 0]
      [] k = "owner" -> [db EXCEPT !.owner = 2]
      [] k = "return" -> [db EXCEPT !.next = 1]
      [] k = "new" -> [db EXCEPT !.claim = 2, !.claimedSlot = 2,
                                  !.next = 3, !.finish = 0, !.marker = 0]
      [] k = "time" -> [db EXCEPT !.finish = 3]
      [] k = "marker" -> [db EXCEPT !.marker = 1]
      [] k = "finish" -> [db EXCEPT !.finish = 3, !.marker = 1,
                                     !.err = 2, !.preview = TRUE]
      [] k = "heal" -> [db EXCEPT !.agent = 2]
      [] k = "mark" -> [db EXCEPT !.next = 2]
      [] OTHER -> db

Compete(q, k) ==
    /\ h.stage = "between"
    /\ h.change = "none"
    /\ q = Other(claimedBy)
    /\ k \in Changes \ {"none"}
    /\ k = "new" => db.next = 2
    /\ k \in {"time", "marker", "finish"} => h.first = "down"
    /\ db' = CompetingRow(k)
    /\ lockOwner' = IF k = "new" THEN q ELSE lockOwner
    /\ h' = [h EXCEPT !.change = k]
    /\ UNCHANGED <<status, claimedBy, dispatches, result, slot>>

Moved(r) ==
    /\ r.enabled
    /\ r.rev = 1
    /\ r.claim = 1
    /\ r.claimedSlot = 1
    /\ r.next = 0 \/ r.next > 1

Captured(r) == r.rev = 1 /\ r.owner = 1
Missing(r) == r.finish = 0 /\ r.marker = 0

RepairMatches(r) ==
    /\ Repair
    /\ h.requested
    /\ Moved(r)
    /\ Captured(r)
    /\ (~CheckMarkers \/ Missing(r))

SkipMatches(r, t) ==
    /\ r.enabled
    /\ r.rev = 1
    /\ r.next > 0
    /\ r.next <= t
    /\ (~(Repair /\ h.requested /\ FenceSkip) \/ (Moved(r) /\ Captured(r)))

SkipRow(r, t) ==
    IF SkipMatches(r, t)
    THEN [r EXCEPT !.skipped = r.next, !.until = t, !.next = t + 1]
    ELSE r

Settle(a, t) ==
    /\ h.stage = "between"
    /\ a \in Answers
    /\ t \in 1..3
    /\ LET hit == RepairMatches(db)
           repaired == IF hit THEN CutRow(db, t + 3) ELSE db
           posted == SkipRow(repaired, t)
           durable == a # "down"
       IN /\ db' = IF durable THEN posted ELSE db
          /\ h' = [h EXCEPT !.stage = "settled",
                             !.before = db, !.at = t, !.second = a,
                             !.hit = hit,
                             !.writes = @ + (IF durable /\ hit THEN 1 ELSE 0)]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot>>

RecoveryOffer ==
    /\ h.stage = "settled"
    /\ h' = [h EXCEPT !.stage = "closed",
                       !.offers = @ + (IF h.hit /\ h.second = "ack" THEN 1 ELSE 0)]
    /\ status' = Done
    /\ result' = IF db.claim = 1 /\ db.marker = 1 /\ db.finish # 0
                 THEN Error ELSE NoResult
    /\ UNCHANGED <<lockOwner, claimedBy, dispatches, slot, db>>

Unstarted ==
    /\ h.stage = "claimed"
    /\ h' = [h EXCEPT !.stage = "unstarted"]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot, db>>

UnstartedSkip(a, t) ==
    /\ h.stage = "unstarted"
    /\ a \in Answers
    /\ t \in 1..3
    /\ db' = IF a = "down" THEN db ELSE SkipRow(db, t)
    /\ h' = [h EXCEPT !.stage = "returned"]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot>>

GiveBack(a) ==
    /\ h.stage = "returned"
    /\ a \in Answers
    /\ db' = IF a # "down" /\ Moved(db)
             THEN [db EXCEPT !.next = 1] ELSE db
    /\ h' = [h EXCEPT !.releaseAnswer = a,
                       !.stage = IF a = "ack" THEN "closed" ELSE "fallback"]
    /\ status' = IF a = "ack" THEN Done ELSE Pending
    /\ UNCHANGED <<lockOwner, claimedBy, dispatches, result, slot>>

Fallback(a) ==
    /\ h.stage = "fallback"
    /\ a \in Answers
    /\ LET hit == Moved(db)
           durable == hit /\ a # "down"
       IN /\ db' = IF durable THEN CutRow(db, 2) ELSE db
          /\ h' = [h EXCEPT !.stage = "closed",
                             !.writes = @ + (IF durable THEN 1 ELSE 0),
                             !.offers = @ + (IF hit /\ a = "ack" THEN 1 ELSE 0)]
          /\ result' = IF durable THEN Error ELSE NoResult
    /\ status' = Done
    /\ UNCHANGED <<lockOwner, claimedBy, dispatches, slot>>

Die ==
    /\ status = Pending
    /\ lockOwner' = IF lockOwner = claimedBy THEN NoProcess ELSE lockOwner
    /\ status' = Done
    /\ h' = [h EXCEPT !.stage = "dead"]
    /\ UNCHANGED <<claimedBy, dispatches, result, slot, db>>

RecoverNull(p) ==
    /\ status = Done
    /\ lockOwner = p
    /\ db.enabled
    /\ db.next = 0
    /\ db' = [db EXCEPT !.next = 2]
    /\ h' = [h EXCEPT !.second = "none"]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot>>

NextOccurrence ==
    /\ slot = 1
    /\ status = Done
    /\ db.next > 1
    /\ db.enabled
    /\ slot' = 2
    /\ status' = Due
    /\ claimedBy' = NoProcess
    /\ dispatches' = 0
    /\ result' = NoResult
    /\ db' = [EmptyRow EXCEPT !.err = db.err, !.preview = db.preview]
    /\ h' = EmptyHistory
    /\ UNCHANGED lockOwner

AcquireAny == \E p \in Processes : Acquire(p)
ReleaseAny == \E p \in Processes : Release(p)
ClaimAny == \E p \in Processes, ok \in BOOLEAN : Claim(p, ok)
SendAny == \E p \in Processes : Send(p)
RecoverAny == \E p \in Processes : RecoverNull(p)
FirstAny == \E a \in Answers : FirstWrite(a)
SettleAny == \E a \in Answers, t \in 1..3 : Settle(a, t)
CompeteAny == \E q \in Processes, k \in Changes : Compete(q, k)

DispatchAny ==
    \/ SendAny
    \/ DispatchSuccess
    \/ DispatchError
    \/ DispatchErrorRecordLost
    \/ Interrupt
    \/ GrantExit
    \/ FirstAny
    \/ FirstOffer
    \/ SettleAny
    \/ RecoveryOffer

Next ==
    \/ AcquireAny
    \/ ReleaseAny
    \/ ClaimAny
    \/ DispatchAny
    \/ Die
    \/ RecoverAny
    \/ NextOccurrence

CutNext ==
    \/ AcquireAny
    \/ ReleaseAny
    \/ ClaimAny
    \/ SendAny
    \/ Interrupt
    \/ GrantExit
    \/ FirstAny
    \/ FirstOffer
    \/ CompeteAny
    \/ SettleAny
    \/ RecoveryOffer
    \/ Unstarted
    \/ \E a \in Answers, t \in 1..3 : UnstartedSkip(a, t)
    \/ \E a \in Answers : GiveBack(a)
    \/ \E a \in Answers : Fallback(a)
    \/ Die

OverwriteState ==
    /\ h.change = "none"
    /\ h.first \in {"none", "lost"}

SkipState ==
    /\ h.change \in {"none", "owner"}
    /\ h.first \in {"none", "down"}

BeforeState ==
    /\ h.change = "none"
    /\ h.first \in {"none", "down"}

Spec == Init /\ [][Next]_vars
CutSpec == Init /\ [][CutNext]_vars

ProgressSpec ==
    /\ Spec
    /\ WF_vars(AcquireAny)
    /\ WF_vars(ReleaseAny)
    /\ WF_vars(ClaimAny)
    /\ WF_vars(DispatchAny)
    /\ SF_vars(RecoverAny)
    /\ WF_vars(NextOccurrence)

RowType ==
    [enabled : BOOLEAN, rev : 1..2, owner : 1..2, agent : 1..2,
     claim : 0..2, claimedSlot : 0..2, next : 0..4,
     finish : 0..6, marker : 0..2, err : 0..2, preview : BOOLEAN,
     skipped : 0..3, until : 0..3]

TypeOK ==
    /\ lockOwner \in Processes \cup {NoProcess}
    /\ claimedBy \in Processes \cup {NoProcess}
    /\ status \in {Due, Pending, Done}
    /\ result \in {NoResult, Success, Error}
    /\ slot \in 1..2
    /\ dispatches \in Nat
    /\ db \in RowType
    /\ h.stage \in Stages
    /\ h.first \in Answers \cup {"none"}
    /\ h.second \in Answers \cup {"none"}
    /\ h.releaseAnswer \in Answers \cup {"none"}
    /\ h.change \in Changes
    /\ h.before \in RowType
    /\ h.at \in 0..3
    /\ h.writes \in Nat
    /\ h.offers \in Nat
    /\ h.hit \in BOOLEAN
    /\ h.requested \in BOOLEAN
    /\ h.firstOffered \in BOOLEAN
    /\ h.lockAtClaim \in Processes \cup {NoProcess}

AtMostOneDispatchPerOccurrence == dispatches <= 1

OnlyClaimedWorkCanComplete ==
    status = Done => claimedBy \in Processes

TerminalResultConsistent ==
    result \in {Success, Error} => status = Done

ClaimRequiresSchedulerLock ==
    claimedBy # NoProcess => claimedBy = h.lockAtClaim

NoDuplicateCompletion ==
    h.writes <= 1

NoDuplicateOffer ==
    h.offers <= 1

InterruptedDispatchPreserved ==
    h.first # "none" => dispatches = 1

ConfirmedFirstNeverRepairs ==
    h.first = "ack" => ~h.requested /\ ~h.hit

DurableSettlement == h.second \in {"ack", "lost"}
RepairObligation ==
    /\ h.first = "down"
    /\ h.change \in {"none", "heal", "mark"}
    /\ DurableSettlement

MissingCompletionRecovered ==
    RepairObligation =>
        /\ db.finish = h.at + 3
        /\ db.marker = 1
        /\ db.err = IF h.before.err = 0 THEN 1 ELSE h.before.err
        /\ ~db.preview
        /\ h.writes = 1

Content(r) == <<r.finish, r.marker, r.err, r.preview>>
Schedule(r) == <<r.next, r.skipped, r.until>>
Identity(r) == <<r.enabled, r.rev, r.owner, r.agent, r.claim, r.claimedSlot>>

ExistingCompletionPreserved ==
    (DurableSettlement /\ (h.before.finish # 0 \/ h.before.marker # 0))
        => Content(db) = Content(h.before)

WinningChangePreserved ==
    (DurableSettlement /\ h.requested /\
     h.change \in {"rename", "erase", "pause", "owner", "return", "new"})
        => (Content(db) = Content(h.before) /\ Identity(db) = Identity(h.before))

WinningSchedulePreserved ==
    (DurableSettlement /\ h.requested /\
     h.change \in {"rename", "erase", "pause", "owner", "return", "new"})
        => Schedule(db) = Schedule(h.before)

EditCanEraseError ==
    (h.change = "erase" /\ h.second # "none")
        => (db.err = 0 /\ ~db.preview)

RollbackPreservesRow ==
    h.second = "down" => db = h.before

ElapsedScheduleAdvanced ==
    (DurableSettlement /\ h.change \in {"none", "heal", "mark",
                                       "time", "marker", "finish"} /\
     h.before.next > 0 /\ h.before.next <= h.at)
        => (db.skipped = h.before.next /\ db.until = h.at /\ db.next = h.at + 1)

FutureSchedulePreserved ==
    (DurableSettlement /\ h.before.next > h.at)
        => Schedule(db) = Schedule(h.before)

OfferRequiresConfirmation ==
    (h.first # "none" /\ h.offers > 0 /\ h.second # "none") =>
        (h.first = "ack" \/
         (h.first = "down" /\ h.second = "ack" /\
          h.change \in {"none", "heal", "mark"} /\ h.writes = 1))

ConfirmedRepairOffersNotice ==
    (h.stage = "closed" /\ RepairObligation /\ h.second = "ack")
        => h.offers = 1

UnstartedNeverDispatched ==
    h.releaseAnswer # "none" => dispatches = 0

ReturnedSlotNotRecorded ==
    (h.releaseAnswer \in {"ack", "lost"} /\ h.stage = "closed")
        => (db.next = 1 /\ h.writes = 0 /\ h.offers = 0)

GrantExitPreservesInterruption ==
    h.stage \in {"revoking", "cut", "revokeFailed", "grantExpired"} =>
        /\ status = Pending
        /\ dispatches = 1
        /\ result = NoResult
        /\ h.first = "none"
        /\ h.writes = 0
        /\ h.offers = 0
        /\ Missing(db)
        /\ Moved(db)

CommittedFallbackEnabled ==
    (h.stage = "fallback" /\ h.releaseAnswer = "down") =>
        /\ ENABLED (Fallback("ack")
                    /\ CutNext
                    /\ status' = Done
                    /\ result' = Error
                    /\ db' = CutRow(db, 2)
                    /\ h'.stage = "closed"
                    /\ h'.writes = 1
                    /\ h'.offers = 1)
        /\ ENABLED (Fallback("lost")
                    /\ CutNext
                    /\ status' = Done
                    /\ result' = Error
                    /\ db' = CutRow(db, 2)
                    /\ h'.stage = "closed"
                    /\ h'.writes = 1
                    /\ h'.offers = 0)

PendingEventuallyCompletes == status = Pending ~> status = Done
FirstOccurrenceAdvances == (slot = 1 /\ status = Done) ~> (slot = 2)
=============================================================================
