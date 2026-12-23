-------------------------- MODULE RoutineScheduler --------------------------
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS P1, P2, NoProcess, NoResult, Success, Error, Due, Pending, Done,
          Future, Null, Repair, CheckMarkers, FenceSkip

Processes == {P1, P2}
Answers == {"ack", "lost", "down"}
Changes == {"none", "rename", "erase", "pause", "owner", "return",
            "new", "time", "marker", "finish", "heal", "mark"}
Stages == {"idle", "claimed", "sent", "cut", "first", "between",
           "committed", "settled", "cleanup", "closed", "dead",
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
     releaseAnswer |-> "none", lockAtClaim |-> NoProcess,
     live |-> FALSE, ordinary |-> NoResult, late |-> FALSE,
     cleanupAnswer |-> "none", fallbackAnswer |-> "none",
     normalAnswer |-> "none", normalCancelled |-> FALSE, batch |-> FALSE]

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
    /\ h' = [h EXCEPT !.stage = "sent", !.live = TRUE]
    /\ UNCHANGED <<lockOwner, status, claimedBy, result, slot, db>>

Captured(r) == r.enabled /\ r.rev = 1 /\ r.owner = 1
Missing(r) == r.finish = 0 /\ r.marker = 0
CurrentClaim(r) ==
    /\ r.claim = 1
    /\ r.claimedSlot = 1
    /\ r.next # 1

AdvanceRow(r, t) ==
    [r EXCEPT !.skipped = r.next, !.until = t, !.next = t + 1]

AttemptAt(r, retire, lost, t, advance) ==
    /\ status = Pending
    /\ (h.stage = "sent" \/ (h.stage = "unstarted" /\ r # Success))
    /\ r \in {Success, Error, NoResult}
    /\ LET saved == r # NoResult /\ CurrentClaim(db) /\ Missing(db)
           finished == [db EXCEPT !.finish = t, !.marker = db.claim]
           content == [finished EXCEPT !.err = IF r = Error THEN 2 ELSE 0,
                                         !.preview = (r = Success)]
           elapsed == db.claimedSlot < db.next /\ db.next <= t
           success == IF advance /\ r = Success /\ elapsed
                      THEN AdvanceRow(content, t)
                      ELSE content
           row == IF saved THEN IF Captured(db) THEN success ELSE finished ELSE db
       IN /\ db' = row
          /\ h' = [h EXCEPT !.stage = "committed",
                             !.ordinary = IF lost THEN NoResult ELSE r,
                             !.before = row,
                             !.live = IF saved /\ retire THEN FALSE ELSE @,
                             !.writes = @ + (IF saved THEN 1 ELSE 0)]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot>>

Attempt(r, retire, lost) == AttemptAt(r, retire, lost, 1, TRUE)

Complete(r, retire) == Attempt(r, retire, FALSE)
DispatchSuccess == Complete(Success, TRUE)
DispatchError == Complete(Error, TRUE)
DispatchErrorRecordLost == Complete(NoResult, TRUE)

CutRow(r, t) ==
    LET finished == [r EXCEPT !.finish = t, !.marker = r.claim]
    IN IF Captured(r)
       THEN [finished EXCEPT !.preview = FALSE,
                             !.err = IF r.err = 0 THEN 1 ELSE r.err]
       ELSE finished

LateCancel(protect) ==
    /\ dispatches = 1
    /\ h.stage = "committed"
    /\ h.ordinary \in {Success, Error}
    /\ LET hit == ~protect \/ (db.finish = 0 /\ db.marker = 0)
       IN /\ db' = IF hit THEN CutRow(db, 2) ELSE db
          /\ h' = [h EXCEPT !.stage = "between", !.late = TRUE,
                             !.live = FALSE,
                             !.writes = @ + (IF hit THEN 1 ELSE 0),
                             !.offers = @ + (IF hit THEN 1 ELSE 0)]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot>>

Interrupt ==
    /\ status = Pending
    /\ h.stage = "sent"
    /\ h' = [h EXCEPT !.stage = "cut"]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot, db>>

FirstWrite(a, retire) ==
    /\ h.stage = "cut"
    /\ a \in Answers
    /\ db' = IF a = "down" THEN db ELSE CutRow(db, 1)
    /\ h' = [h EXCEPT !.stage = "first", !.first = a,
                       !.requested = (a # "ack"),
                       !.live = IF a # "down" /\ retire THEN FALSE ELSE @,
                       !.writes = @ + (IF a = "down" THEN 0 ELSE 1)]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot>>

FirstOffer ==
    /\ h.stage = "first"
    /\ LET offer == h.first = "ack" /\ Captured(db)
       IN h' = [h EXCEPT !.stage = "between",
                          !.firstOffered = offer,
                          !.offers = @ + (IF offer THEN 1 ELSE 0)]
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

ChangeRow(q, k) ==
    /\ h.change = "none"
    /\ h.late => k \in {"rename", "owner", "return", "new"}
    /\ q = Other(claimedBy)
    /\ k \in Changes \ {"none"}
    /\ k = "new" => db.next = 2
    /\ db' = CompetingRow(k)
    /\ lockOwner' = IF k = "new" THEN q ELSE lockOwner
    /\ h' = [h EXCEPT !.change = k]
    /\ UNCHANGED <<status, claimedBy, dispatches, result, slot>>

Compete(q, k) ==
    /\ (h.stage = "between" \/
        ((h.stage \in {"sent", "unstarted", "returned"} \/
          (h.stage = "fallback" /\ h.releaseAnswer = "down")) /\
         k \in {"rename", "pause"}))
    /\ k \in {"time", "marker", "finish"} => h.first = "down"
    /\ ChangeRow(q, k)

Moved(r) ==
    /\ r.enabled
    /\ r.rev = 1
    /\ r.claim = 1
    /\ r.claimedSlot = 1
    /\ r.next = 0 \/ r.next > 1

RepairMatches(r) ==
    /\ Repair
    /\ h.requested
    /\ CurrentClaim(r)
    /\ (~CheckMarkers \/ Missing(r))

InFlightDue(r, t) ==
    /\ r.next > 0
    /\ r.next <= t
    /\ (~FenceSkip \/ r.next # r.claimedSlot)

SkipMatches(r, t) ==
    /\ r.enabled
    /\ r.rev = 1
    /\ InFlightDue(r, t)
    /\ LET uncertain == h.stage = "committed" /\ h.ordinary = NoResult
       IN ~((h.requested \/ h.late \/ uncertain) /\ FenceSkip) \/
          (Moved(r) /\ Captured(r))

SkipRow(r, t) ==
    IF SkipMatches(r, t) THEN AdvanceRow(r, t) ELSE r

NormalExit(a, t, cancel, join) ==
    /\ h.stage = "committed"
    /\ a \in Answers
    /\ t \in 1..3
    /\ cancel \in BOOLEAN
    /\ LET durable == a # "down" /\ (~cancel \/ join)
           stamp == durable /\ Repair /\ h.ordinary = NoResult /\
                    CurrentClaim(db) /\ (~CheckMarkers \/ Missing(db))
           finished == IF stamp
                       THEN [db EXCEPT !.finish = t + 3, !.marker = db.claim]
                       ELSE db
           posted == IF h.batch THEN finished ELSE SkipRow(finished, t)
       IN /\ db' = IF durable THEN posted ELSE db
          /\ status' = IF durable THEN Done ELSE Pending
          /\ result' = IF durable THEN h.ordinary ELSE NoResult
          /\ h' = [h EXCEPT !.stage = IF durable THEN "closed" ELSE "cleanup",
                             !.before = db, !.at = t,
                             !.normalAnswer = a, !.normalCancelled = cancel,
                             !.writes = @ + (IF stamp THEN 1 ELSE 0),
                             !.live = IF durable THEN FALSE ELSE @]
    /\ UNCHANGED <<lockOwner, claimedBy, dispatches, slot>>

Settle(a, t, retire, advance) ==
    /\ h.stage = "between"
    /\ a \in Answers
    /\ t \in 1..3
    /\ LET hit == RepairMatches(db)
           repaired == IF hit THEN CutRow(db, t + 3) ELSE db
           posted == IF advance THEN SkipRow(repaired, t) ELSE repaired
           durable == a # "down"
       IN /\ db' = IF durable THEN posted ELSE db
          /\ h' = [h EXCEPT !.stage = IF durable THEN "settled" ELSE "cleanup",
                             !.before = db, !.at = t, !.second = a,
                             !.hit = hit,
                             !.live = IF durable /\ retire THEN FALSE ELSE @,
                             !.writes = @ + (IF durable /\ hit THEN 1 ELSE 0)]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot>>

FinalResult ==
    IF h.ordinary # NoResult THEN h.ordinary
    ELSE IF db.claim = 1 /\ db.marker = 1 /\ db.finish # 0
         THEN Error ELSE NoResult

Cleanup(a, retire) ==
    /\ h.stage = "cleanup"
    /\ a \in Answers
    /\ h' = [h EXCEPT !.stage = "closed", !.cleanupAnswer = a,
                       !.live = IF a # "down" /\ retire THEN FALSE ELSE @]
    /\ status' = Done
    /\ result' = FinalResult
    /\ UNCHANGED <<lockOwner, claimedBy, dispatches, slot, db>>

RecoveryOffer ==
    /\ h.stage = "settled"
    /\ h' = [h EXCEPT !.stage = "closed",
                       !.offers = @ + (IF h.hit /\ Captured(db) /\ h.second = "ack"
                                       THEN 1 ELSE 0)]
    /\ status' = Done
    /\ result' = FinalResult
    /\ UNCHANGED <<lockOwner, claimedBy, dispatches, slot, db>>

Unstarted ==
    /\ h.stage = "claimed"
    /\ \E issued \in BOOLEAN :
           h' = [h EXCEPT !.stage = "unstarted", !.live = issued]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot, db>>

UnstartedSkip(a, t) ==
    /\ h.stage = "unstarted"
    /\ a \in Answers
    /\ t \in 1..3
    /\ db' = IF a = "down" THEN db ELSE SkipRow(db, t)
    /\ h' = [h EXCEPT !.stage = "returned",
                       !.live = IF a = "down" THEN @ ELSE FALSE]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot>>

GiveBack(a, complete) ==
    /\ h.stage = "returned"
    /\ a \in Answers
    /\ LET open == CurrentClaim(db) /\ Missing(db)
           give == open /\ Moved(db) /\ Captured(db)
           stamp == a # "down" /\ open /\ ~give /\ complete
       IN /\ db' = IF a # "down" /\ give THEN [db EXCEPT !.next = 1]
                   ELSE IF stamp THEN CutRow(db, 2) ELSE db
          /\ h' = [h EXCEPT !.releaseAnswer = a, !.before = db,
                             !.writes = @ + (IF stamp THEN 1 ELSE 0),
                             !.live = IF a = "down" THEN @ ELSE FALSE,
                             !.stage = IF a = "ack" THEN "closed" ELSE "fallback"]
    /\ status' = IF a = "ack" THEN Done ELSE Pending
    /\ UNCHANGED <<lockOwner, claimedBy, dispatches, result, slot>>

Fallback(a) ==
    /\ h.stage = "fallback"
    /\ a \in Answers
    /\ LET hit == CurrentClaim(db) /\ Missing(db)
           durable == hit /\ a # "down"
           cleanup == a = "down" /\ h.live
           offer == hit /\ Captured(db) /\ a = "ack"
       IN /\ db' = IF durable THEN CutRow(db, 2) ELSE db
          /\ h' = [h EXCEPT !.stage = IF cleanup THEN "cleanup" ELSE "closed",
                             !.fallbackAnswer = a, !.before = db,
                             !.live = IF a = "down" THEN @ ELSE FALSE,
                             !.writes = @ + (IF durable THEN 1 ELSE 0),
                             !.offers = @ + (IF offer THEN 1 ELSE 0)]
          /\ result' = IF durable THEN Error ELSE NoResult
          /\ status' = IF cleanup THEN Pending ELSE Done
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
FirstAny == \E a \in Answers : FirstWrite(a, TRUE)
SettleAny == \E a \in Answers, t \in 1..3 : Settle(a, t, TRUE, TRUE)
CompeteAny == \E q \in Processes, k \in Changes : Compete(q, k)
NormalExitAny ==
    \E a \in Answers, t \in 1..3, cancel \in BOOLEAN :
        NormalExit(a, t, cancel, TRUE)
CleanupAny == \E a \in Answers : Cleanup(a, TRUE)

DispatchAny ==
    \/ SendAny
    \/ DispatchSuccess
    \/ DispatchError
    \/ (h.stage = "sent" /\ DispatchErrorRecordLost)
    \/ NormalExitAny
    \/ LateCancel(TRUE)
    \/ Interrupt
    \/ FirstAny
    \/ FirstOffer
    \/ SettleAny
    \/ RecoveryOffer
    \/ CleanupAny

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
    \/ DispatchAny
    \/ CompeteAny
    \/ Unstarted
    \/ \E a \in Answers, t \in 1..3 : UnstartedSkip(a, t)
    \/ \E a \in Answers : GiveBack(a, TRUE)
    \/ \E a \in Answers : Fallback(a)
    \/ Die

OverwriteState ==
    /\ h.change = "none"
    /\ h.first \in {"none", "lost"}

SkipState ==
    /\ ~h.late
    /\ h.change \in {"none", "owner"}
    /\ h.first \in {"none", "down"}

BeforeState ==
    /\ h.change = "none"
    /\ h.first \in {"none", "down"}

Spec == Init /\ [][Next]_vars
CutSpec == Init /\ [][CutNext]_vars

FirstGrantNext ==
    \/ CutNext
    \/ FirstWrite("ack", FALSE)

RecoveryGrantNext ==
    \/ CutNext
    \/ /\ h.first = "down"
       /\ h.change = "none"
       /\ Settle("ack", 1, FALSE, TRUE)

NormalGrantNext ==
    \/ CutNext
    \/ Complete(Success, FALSE)

LateOverwriteNext ==
    \/ CutNext
    \/ /\ h.ordinary = Success
       /\ LateCancel(FALSE)

LateSkipNext ==
    \/ CutNext
    \/ /\ h.late
       /\ h.ordinary = Success
       /\ h.change = "none"
       /\ db.next = 2
       /\ Settle("ack", 2, TRUE, FALSE)

CleanupGrantNext ==
    \/ CutNext
    \/ /\ h.first = "down"
       /\ h.second = "down"
       /\ h.change = "none"
       /\ h.live
       /\ Cleanup("ack", FALSE)

NormalAdvanceNext ==
    \/ CutNext
    \/ /\ h.ordinary = Success
       /\ h.change = "none"
       /\ db.next = 2
       /\ NormalExit("ack", 2, TRUE, FALSE)

UnstartedNext ==
    \/ CutNext
    \/ /\ h.change \in {"rename", "pause"}
       /\ GiveBack("ack", FALSE)

FirstGrantSpec == Init /\ [][FirstGrantNext]_vars
RecoveryGrantSpec == Init /\ [][RecoveryGrantNext]_vars
NormalGrantSpec == Init /\ [][NormalGrantNext]_vars
LateOverwriteSpec == Init /\ [][LateOverwriteNext]_vars
LateSkipSpec == Init /\ [][LateSkipNext]_vars
CleanupGrantSpec == Init /\ [][CleanupGrantNext]_vars
NormalAdvanceSpec == Init /\ [][NormalAdvanceNext]_vars
UnstartedSpec == Init /\ [][UnstartedNext]_vars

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
    /\ h.live \in BOOLEAN
    /\ h.ordinary \in {Success, Error, NoResult}
    /\ h.late \in BOOLEAN
    /\ h.batch \in BOOLEAN
    /\ h.normalAnswer \in Answers \cup {"none"}
    /\ h.normalCancelled \in BOOLEAN
    /\ h.fallbackAnswer \in Answers \cup {"none"}
    /\ h.cleanupAnswer \in Answers \cup {"none"}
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
     h.change \in {"rename", "erase", "pause", "owner", "return", "new"}) =>
        /\ db.err = h.before.err
        /\ db.preview = h.before.preview
        /\ Identity(db) = Identity(h.before)
        /\ (h.change \in {"return", "new"} => Content(db) = Content(h.before))

WinningSchedulePreserved ==
    (DurableSettlement /\ (h.requested \/ h.late \/ h.change = "return") /\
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

EditedClaimCompleted ==
    /\ ((h.stage = "committed" /\ h.ordinary \in {Success, Error} /\
         h.change \in {"rename", "pause"}) =>
            /\ db.finish = 1
            /\ db.marker = 1
            /\ db.err = 0
            /\ db.preview
            /\ h.writes = 1)
    /\ ((h.stage = "first" /\ h.first \in {"ack", "lost"} /\
         h.change \in {"rename", "pause"}) =>
            /\ db.finish = 1
            /\ db.marker = 1
            /\ db.err = 0
            /\ db.preview
            /\ h.writes = 1)
    /\ ((h.first = "down" /\ DurableSettlement /\
         h.change \in {"rename", "erase", "pause", "owner"}) =>
            /\ db.finish = h.at + 3
            /\ db.marker = 1
            /\ h.writes = 1
            /\ h.offers = 0)

NormalAdvance ==
    (h.normalAnswer \in {"ack", "lost"} /\
     ~h.batch /\ h.before.enabled /\ h.before.rev = 1 /\
     (h.ordinary # NoResult \/ (Moved(h.before) /\ Captured(h.before))) /\
     h.before.next > 0 /\ h.before.next <= h.at /\
     h.before.next # h.before.claimedSlot) =>
        /\ db.skipped = h.before.next
        /\ db.until = h.at
        /\ db.next = h.at + 1
        /\ h.stage = "closed"
        /\ ~h.live

UnstartedNeverDispatched ==
    h.releaseAnswer # "none" => dispatches = 0

ReturnedSlotNotRecorded ==
    (h.releaseAnswer \in {"ack", "lost"} /\ h.change = "none") =>
        /\ db.next = 1
        /\ Missing(db)
        /\ h.writes = 0
        /\ h.offers = 0

UnstartedCompletion ==
    (h.change \in {"rename", "pause"} /\
     (h.releaseAnswer \in {"ack", "lost"} \/ h.fallbackAnswer \in {"ack", "lost"})) =>
        /\ db.finish = 2
        /\ db.marker = 1
        /\ h.writes = 1
        /\ h.offers = 0
        /\ ~h.live
        /\ Schedule(db) = Schedule(h.before)
        /\ Identity(db) = Identity(h.before)
        /\ db.err = h.before.err
        /\ db.preview = h.before.preview

InterruptionPending ==
    h.stage = "cut" =>
        /\ status = Pending
        /\ dispatches = 1
        /\ result = NoResult
        /\ h.first = "none"
        /\ h.writes = 0
        /\ h.offers = 0
        /\ Missing(db)
        /\ (h.change = "none" => Moved(db))
        /\ db.claim = 1
        /\ db.claimedSlot = 1
        /\ h.live

FirstCommitRetiresGrant ==
    h.first \in {"ack", "lost"} => ~h.live

SettlementRetiresGrant ==
    DurableSettlement => ~h.live

NormalCommitRetiresGrant ==
    h.ordinary \in {Success, Error} => ~h.live

RecordedOutcomeRetiresGrant ==
    h.writes > 0 => ~h.live

ReturnedGrantRetired ==
    h.releaseAnswer \in {"ack", "lost"} => ~h.live

LateCancellationPreservesResult ==
    h.late =>
        /\ h.writes = 1
        /\ h.offers = 0
        /\ ~h.requested
        /\ (h.change = "none" => Content(db) = Content(h.before))
        /\ (h.stage = "closed" => result = h.ordinary)

CleanupRetiresGrant ==
    h.cleanupAnswer \in {"ack", "lost"} => ~h.live

CleanupPreservesMissingFinish ==
    (h.first = "down" /\ h.second = "down" /\ h.change = "none" /\
     h.cleanupAnswer # "none") =>
        /\ Missing(db)
        /\ h.writes = 0
        /\ h.offers = 0
        /\ db = h.before

NoUnexplainedLiveGrant ==
    (h.stage = "closed" /\ h.live) => h.cleanupAnswer = "down"

CommittedFallbackEnabled ==
    (h.stage = "fallback" /\ h.releaseAnswer = "down") =>
        /\ ENABLED (Fallback("ack")
                    /\ CutNext
                    /\ status' = Done
                    /\ result' = Error
                    /\ db' = CutRow(db, 2)
                    /\ h'.stage = "closed"
                    /\ h'.writes = 1
                    /\ h'.offers = (IF Captured(db) THEN 1 ELSE 0))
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

\* A focused exploration of an unconfirmed ordinary failure.
\* Start immediately after a claim, before or after dispatch. A batch
\* configuration failure has neither an execution grant nor a schedule skip.
FailureStart(stage, issued, batch, n) ==
    /\ lockOwner = P1
    /\ status = Pending
    /\ claimedBy = P1
    /\ dispatches = IF stage = "sent" THEN 1 ELSE 0
    /\ result = NoResult
    /\ slot = 1
    /\ db = [EmptyRow EXCEPT !.claim = 1, !.claimedSlot = 1, !.next = n]
    /\ h = [EmptyHistory EXCEPT !.stage = stage, !.live = issued,
                                 !.batch = batch, !.lockAtClaim = P1]

FailureInit ==
    \E n \in {0, 2} :
        \/ FailureStart("sent", TRUE, FALSE, n)
        \/ FailureStart("unstarted", TRUE, FALSE, n)
        \/ FailureStart("unstarted", FALSE, FALSE, n)
        \/ FailureStart("unstarted", FALSE, TRUE, n)

FailureCompete ==
    /\ h.stage \in {"sent", "unstarted", "committed"}
    /\ \E k \in Changes :
           /\ (k \in {"time", "marker", "finish"} => Missing(db))
           /\ ChangeRow(P2, k)

FailureAnswerLost ==
    /\ CurrentClaim(db)
    /\ Missing(db)
    /\ Attempt(Error, TRUE, TRUE)

FailureNext ==
    \/ DispatchErrorRecordLost
    \/ FailureAnswerLost
    \/ FailureCompete
    \/ NormalExitAny
    \/ CleanupAny
    \/ /\ h.stage = "closed"
       /\ UNCHANGED vars

FailureSpec == FailureInit /\ [][FailureNext]_vars

FailureCompleted ==
    (h.normalAnswer \in {"ack", "lost"} /\ h.ordinary = NoResult) =>
        /\ h.stage = "closed"
        /\ ~h.live
        /\ h.offers = 0
        /\ Identity(db) = Identity(h.before)
        /\ db.err = h.before.err
        /\ db.preview = h.before.preview
        /\ IF CurrentClaim(h.before) /\ Missing(h.before)
           THEN /\ db.finish = h.at + 3
                /\ db.marker = 1
                /\ h.writes = 1
           ELSE Content(db) = Content(h.before)

FailureSchedule ==
    (h.normalAnswer \in {"ack", "lost"} /\ h.ordinary = NoResult) =>
        IF ~h.batch /\ Captured(h.before) /\ Moved(h.before) /\
           h.before.next > 0 /\ h.before.next <= h.at
        THEN /\ db.skipped = h.before.next
             /\ db.until = h.at
             /\ db.next = h.at + 1
        ELSE Schedule(db) = Schedule(h.before)

FailureRollback ==
    h.normalAnswer = "down" => db = h.before

\* Each unsafe witness follows a single path to its first bad state.
FailureBeforeNext ==
    \/ /\ h.stage = "unstarted"
       /\ ChangeRow(P2, "rename")
    \/ /\ h.change = "rename"
       /\ DispatchErrorRecordLost
    \/ NormalExit("ack", 1, FALSE, TRUE)

FailureBeforeSpec ==
    FailureStart("unstarted", TRUE, FALSE, 2) /\ [][FailureBeforeNext]_vars

FailureSkipNext ==
    \/ DispatchErrorRecordLost
    \/ /\ h.stage = "committed"
       /\ ChangeRow(P2, "return")
    \/ /\ h.change = "return"
       /\ NormalExit("ack", 1, FALSE, TRUE)

FailureSkipSpec ==
    FailureStart("sent", TRUE, FALSE, 2) /\ [][FailureSkipNext]_vars

FailureOverwriteNext ==
    \/ FailureAnswerLost
    \/ NormalExit("ack", 1, FALSE, TRUE)

FailureOverwriteSpec ==
    FailureStart("sent", TRUE, FALSE, 2) /\ [][FailureOverwriteNext]_vars

\* A feature-read failure returns a claimed occurrence. The error write
\* may already have committed. A later tick snapshots the active revision
\* separately from its locking read. A return may commit between them.
ReturnStart(saved) ==
    /\ lockOwner = P1
    /\ status = Pending
    /\ claimedBy = P1
    /\ dispatches = 0
    /\ result = NoResult
    /\ slot = 1
    /\ db = [EmptyRow EXCEPT !.claim = 1, !.claimedSlot = 1, !.next = 2,
                              !.finish = IF saved THEN 1 ELSE 0,
                              !.marker = IF saved THEN 1 ELSE 0,
                              !.err = IF saved THEN 2 ELSE 0]
    /\ h = [saved |-> saved, first |-> "none", retry |-> "none",
            snapshot |-> 0, observed |-> 0]

ReturnInit == \E saved \in BOOLEAN : ReturnStart(saved)

ReturnDone == h.first = "ack" \/ h.retry # "none"

WasReturned ==
    h.first \in {"ack", "lost"} \/ h.retry \in {"ack", "lost"}

TryReturn(a) ==
    /\ ~ReturnDone
    /\ a \in Answers
    /\ LET give == a # "down" /\ Moved(db) /\ Captured(db)
       IN db' = IF give THEN [db EXCEPT !.next = db.claimedSlot] ELSE db
    /\ h' = IF h.first = "none"
            THEN [h EXCEPT !.first = a]
            ELSE [h EXCEPT !.retry = a]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot>>

SnapshotActive ==
    /\ ~ReturnDone
    /\ h.snapshot = 0
    /\ h' = [h EXCEPT !.snapshot = db.rev]
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot, db>>

ReadActive ==
    /\ h.snapshot # 0
    /\ h.observed = 0
    /\ h' = [h EXCEPT !.observed = db.next]
    /\ db' = IF db.enabled /\ db.rev = h.snapshot /\ InFlightDue(db, 2)
             THEN AdvanceRow(db, 2) ELSE db
    /\ UNCHANGED <<lockOwner, status, claimedBy, dispatches, result, slot>>

\* A later inactive tick claims and dispatches the returned occurrence.
ReclaimReturned ==
    /\ ReturnDone
    /\ h.observed # 0
    /\ dispatches = 0
    /\ db.enabled
    /\ db.next > 0
    /\ db.next <= 2
    /\ dispatches' = 1
    /\ db' = [db EXCEPT !.claim = 2, !.claimedSlot = db.next,
                          !.next = 3, !.finish = 0, !.marker = 0]
    /\ UNCHANGED <<lockOwner, status, claimedBy, result, slot, h>>

ReturnNext ==
    \/ \E a \in Answers : TryReturn(a)
    \/ SnapshotActive
    \/ ReadActive
    \/ ReclaimReturned
    \/ /\ ReturnDone
       /\ UNCHANGED vars

ReturnSpec == ReturnInit /\ [][ReturnNext]_vars

ReturnPreserved ==
    /\ (WasReturned /\ dispatches = 0 => db.next = 1)
    /\ db.skipped # 1
    /\ (h.observed = 2 => db.skipped = 2 /\ db.until = 2)
    /\ (h.observed = 1 => db.skipped = 0 /\ db.until = 0)
    /\ (dispatches = 0 =>
           /\ db.finish = IF h.saved THEN 1 ELSE 0
           /\ db.marker = IF h.saved THEN 1 ELSE 0)
    /\ (dispatches = 1 =>
           /\ WasReturned
           /\ db.claim = 2
           /\ db.claimedSlot = 1
           /\ db.next = 3
           /\ Missing(db))

\* First return rolls back, a tick snapshots the fire, the retry commits,
\* and the tick finally reads the row.
ReturnBeforeNext ==
    \/ /\ h.first = "none"
       /\ TryReturn("down")
    \/ /\ h.first = "down"
       /\ SnapshotActive
    \/ /\ h.snapshot # 0
       /\ TryReturn("ack")
    \/ /\ ReturnDone
       /\ ReadActive

ReturnBeforeSpec ==
    ReturnStart(FALSE) /\ [][ReturnBeforeNext]_vars

\* A confirmed first write has no recovery fence. Its ordinary settlement
\* must still exclude a returned slot.
ConfirmedReturnNext ==
    \/ Interrupt
    \/ FirstWrite("ack", TRUE)
    \/ FirstOffer
    \/ /\ h.stage = "between"
       /\ ChangeRow(P2, "return")
    \/ /\ h.change = "return"
       /\ Settle("ack", 2, TRUE, TRUE)

ConfirmedReturnSpec ==
    FailureStart("sent", TRUE, FALSE, 2) /\ [][ConfirmedReturnNext]_vars

\* The first result commits at 2, the next cron slot from its claim at 1.
\* After settlement returns or times out, the inactive tick can claim at 2.
TickElapsed ==
    /\ h.stage \in {"closed", "cleanup", "settled"}
    /\ dispatches = 1
    /\ db.enabled
    /\ db.next = 2
    /\ dispatches' = 2
    /\ UNCHANGED <<lockOwner, status, claimedBy, result, slot, db, h>>

SuccessfulCompletionNext(advance) ==
    \/ Acquire(P1)
    \/ Claim(P1, TRUE)
    \/ Send(P1)
    \/ \E lost \in BOOLEAN : AttemptAt(Success, TRUE, lost, 2, advance)
    \/ LateCancel(TRUE)
    \/ \E a \in Answers : NormalExit(a, 2, FALSE, TRUE)
    \/ \E a \in Answers : Settle(a, 2, TRUE, TRUE)
    \/ TickElapsed
    \/ UNCHANGED vars

SuccessfulCompletionSpec == Init /\ [][SuccessfulCompletionNext(TRUE)]_vars
SuccessfulCompletionBeforeSpec == Init /\ [][SuccessfulCompletionNext(FALSE)]_vars

NoExtraElapsedDispatch == dispatches <= 1

=============================================================================
