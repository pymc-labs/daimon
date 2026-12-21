--------------------------- MODULE GatewayWorker ---------------------------
EXTENDS GatewayHandover

CONSTANTS Histories, PriorReleased, LegacyRollback, InitiallyProven,
          GuardFirstReport, GuardPreBindLoss, GuardRetiredBind, GuardSocketEpoch,
          GuardRetiredChange, GuardLossAdmission, GuardVerifiedSubmission,
          GuardStopFence, GuardDiscardStop, GuardRetiredReceipt, GuardReadAcquisition,
          GuardWithdrawalOrder, GuardGrantOrder, GuardOrdinaryIndependence,
          WithdrawBeforeConfirm

VARIABLES producer, worker, facts, monitor, history, initialIssued

workerVars == <<vars, producer, worker, facts, monitor, history, initialIssued>>
extra == <<producer, worker, facts, monitor, history, initialIssued>>
protocol == {"handover", "startup", "progress", "bootstrap", "rollback"}
socketService == {"socket", "handover"}
reportService == {"socket", "submission", "loss", "handover"}
drainingHistory == protocol \cup {"shutdown", "discard"}
storeHistory == {"revocation", "recovery", "crash", "fallback", "discard", "discardAfterLoss"}
SuccessorService(p) == history # "handover" \/ p = New
CleanHistory == [violations |-> {}, witnesses |-> {}]

Proof(cert, owner, acquired, generation, scanAt, confirmedAt) ==
    [cert |-> cert, owner |-> owner, acquired |-> acquired, generation |-> generation,
     scanAt |-> scanAt, confirmedAt |-> confirmedAt]

NoProof == Proof(0, 0, 0, 0, 0, 0)
InitialProof == Proof(1, Old, 1, 1, 2, 2)
ActiveOld(p) == p = Old /\ ~LegacyOld
IsLegacy(p) == Legacy(p) \/ (LegacyRollback /\ p = New)
P(p) == producer[p]
W(p) == worker[p]
ConfigReady(p) == P(p).assigned = P(p).socket /\ P(p).ready = P(p).socket /\ P(p).socket # 0

InitialProducer(p) ==
    [retired |-> FALSE, preloss |-> FALSE, receiptLost |-> FALSE,
     binding |-> FALSE, bound |-> ActiveOld(p), first |-> IF ActiveOld(p) THEN "report" ELSE "none",
     startAttempted |-> ActiveOld(p), verified |-> ActiveOld(p),
     socket |-> IF ActiveOld(p) THEN 1 ELSE 0, assigned |-> IF ActiveOld(p) THEN 1 ELSE 0,
     ready |-> IF ActiveOld(p) THEN 1 ELSE 0, delayedReady |-> 0,
     disconnected |-> 0, intent |-> ~IsLegacy(p),
     observedConnected |-> ActiveOld(p), scheduleAttached |-> ActiveOld(p), stopRequested |-> FALSE,
     localAcquisition |-> IF ActiveOld(p) THEN 1 ELSE 0, releaseAck |-> FALSE,
     ownerUnlock |-> "none", ownerUnlockAck |-> FALSE, fallbackCommitAck |-> FALSE,
     intentSwapped |-> FALSE, discarded |-> FALSE, failedConnect |-> FALSE]

Applied(p) ==
    [connected |-> P(p).observedConnected, verified |-> P(p).verified, epoch |-> P(p).socket,
     acquisition |-> P(p).localAcquisition, intent |-> P(p).intent, lost |-> P(p).receiptLost]

InitialWorker(p) ==
    [life |-> IF ActiveOld(p) THEN "running" ELSE "not_started",
     threadAlive |-> ActiveOld(p), applied |-> Applied(p),
     pending |-> 0, selected |-> 0, submitted |-> {}, eligible |-> {},
     writer |-> FALSE, offer |-> FALSE, ticket |-> FALSE,
     highest |-> IF ActiveOld(p) /\ initialIssued THEN 1 ELSE 0,
     allocations |-> IF ActiveOld(p) /\ initialIssued THEN 1 ELSE 0,
     offeredCert |-> 0, scanSample |-> 0, publication |-> 0,
     renewable |-> IF ActiveOld(p) /\ initialIssued THEN InitialProof ELSE NoProof,
     stalled |-> FALSE, launchFailed |-> FALSE]

WorkerInit ==
    /\ InitWith(PriorReleased)
    /\ history \in Histories
    /\ (PriorReleased => LegacyOld)
    /\ initialIssued \in IF InitiallyProven /\ ~LegacyOld THEN BOOLEAN ELSE {FALSE}
    /\ producer = [p \in Procs |-> InitialProducer(p)]
    /\ worker = [p \in Procs |-> InitialWorker(p)]
    /\ facts = [ordinaryGeneration |-> 1, rawGeneration |-> 1, ordinaryComplete |-> TRUE,
                ordinaryFresh |-> TRUE, now |-> 2, acquiredAt |-> IF LegacyOld THEN 0 ELSE 1,
                row |-> IF initialIssued THEN InitialProof ELSE NoProof,
                positive |-> initialIssued,
                nextCert |-> IF initialIssued THEN 2 ELSE 1,
                received |-> NoProof, checking |-> NoProof, writerExit |-> "idle"]
    /\ monitor = CleanHistory

Max(a,b) == IF a >= b THEN a ELSE b
Mark(bad, seen) ==
    monitor' = [violations |-> monitor.violations \cup bad, witnesses |-> monitor.witnesses \cup seen]

Base(action) == action /\ UNCHANGED extra
Local(p, newProducer, newWorker) ==
    /\ UNCHANGED <<vars, facts, history, initialIssued>>
    /\ producer' = Set(producer,p,newProducer)
    /\ worker' = Set(worker,p,newWorker)

Retired(p) ==
    [P(p) EXCEPT !.retired = TRUE, !.observedConnected = FALSE]

Withdrawn(p) ==
    [W(p) EXCEPT !.life = IF @ = "running" THEN "withdrawn" ELSE @,
                 !.pending = Max(@, W(p).highest),
                 !.offer = FALSE, !.ticket = FALSE]

AliveWorker(p) == W(p).life \in {"running", "withdrawn"} /\ W(p).threadAlive
LocalService(p) == AliveWorker(p) /\ P(p).scheduleAttached /\ ~P(p).receiptLost
Continuity(p) == ~P(p).preloss /\ ~P(p).receiptLost
OrdinaryAvailable(p) == ~GuardOrdinaryIndependence => ~W(p).stalled /\ ~W(p).launchFailed

StartProcess(p) ==
    /\ history \in (protocol \cup {"shutdown"})
    /\ (history = "handover" /\ p > New =>
            phase[Old] = "exited" /\ facts.positive /\ facts.row.owner = New)
    /\ Base(StartNew(p))

BuildProcess(p) ==
    /\ history \in (protocol \cup {"shutdown"})
    /\ Build(p)
    /\ producer' = Set(producer, p, [P(p) EXCEPT !.verified = ~IsLegacy(p)])
    /\ UNCHANGED <<worker, facts, monitor, history, initialIssued>>

TakeLease(p) ==
    /\ history \in protocol
    /\ ~IsLegacy(p)
    /\ Take(p)
    /\ facts' = [facts EXCEPT !.acquiredAt = facts.now + 1, !.now = facts.now + 1]
    /\ UNCHANGED <<producer, worker, monitor, history, initialIssued>>

AcknowledgeTake(p) ==
    /\ history \in protocol
    /\ claim[p] = "taken" /\ P(p).localAcquisition = 0 /\ ~IsLegacy(p)
    /\ Local(p, [P(p) EXCEPT !.localAcquisition = acquisition[p]], W(p))
    /\ UNCHANGED monitor

LoseBeforeBind(p) ==
    /\ history = "startup" /\ phase[p] = "ready" /\ ~P(p).binding /\ ~P(p).bound
    /\ ~P(p).preloss /\ ~IsLegacy(p)
    /\ Local(p, [P(p) EXCEPT !.preloss = TRUE], W(p))
    /\ UNCHANGED monitor

BeginRetirement(p) ==
    /\ history \in {"socket","shutdown","discard","discardAfterLoss","revocation","handover"}
    /\ Running(p) /\ ~P(p).retired /\ ~IsLegacy(p)
    /\ Local(p, Retired(p), Withdrawn(p))
    /\ UNCHANGED monitor

DirectDrain(p) ==
    /\ history \in {"startup","shutdown","discard","revocation"} /\ Running(p) /\ ~draining[p] /\ ~IsLegacy(p)
    /\ draining' = Set(draining,p,TRUE)
    /\ UNCHANGED <<phase, gw, termed, drained, conn, graceOpen, ownerState, lockHolder,
                   leaseHolder, leaseRel, acquisition, claim, relStage, everConn, lossSeen, killSeen>>
    /\ producer' = Set(producer,p,Retired(p))
    /\ worker' = Set(worker,p,Withdrawn(p))
    /\ UNCHANGED <<facts, monitor, history, initialIssued>>

Bind(p) ==
    /\ history \in protocol /\ phase[p] = "ready" /\ ~termed[p] /\ ~IsLegacy(p)
    /\ P(p).localAcquisition > 0 /\ ~P(p).binding /\ ~P(p).bound /\ ~P(p).startAttempted
    /\ (~GuardPreBindLoss \/ ~P(p).preloss)
    /\ (~GuardRetiredBind \/ ~P(p).retired)
    /\ Local(p, [P(p) EXCEPT !.binding = TRUE], W(p))
    /\ Mark((IF P(p).retired THEN {"retiredBind"} ELSE {})
            \cup (IF P(p).preloss THEN {"prelossBind"} ELSE {}), {})

FirstReport(p) ==
    /\ P(p).binding /\ ~P(p).bound /\ ~P(p).retired
    /\ LET first == IF GuardFirstReport THEN "report" ELSE "gateway_changed"
       IN /\ Local(p, [P(p) EXCEPT !.binding = FALSE, !.bound = TRUE, !.first = first], W(p))
          /\ Mark(IF first = "report" THEN {} ELSE {"firstReport"}, {})

InitialClockFailure(p) ==
    /\ history = "startup" /\ P(p).binding
    /\ Local(p, [Retired(p) EXCEPT !.binding = FALSE, !.startAttempted = TRUE], W(p))
    /\ UNCHANGED monitor

Launch(p) ==
    /\ P(p).bound /\ ~P(p).retired /\ ~P(p).startAttempted /\ Continuity(p)
    /\ Local(p, [P(p) EXCEPT !.startAttempted = TRUE, !.scheduleAttached = TRUE],
                  [W(p) EXCEPT !.life = "running", !.threadAlive = TRUE])
    /\ Mark({}, {"beforeConnect"})

LaunchFailure(p) ==
    /\ history = "startup" /\ P(p).bound /\ ~P(p).startAttempted /\ ~P(p).retired
    /\ Local(p, [Retired(p) EXCEPT !.startAttempted = TRUE],
                  [W(p) EXCEPT !.launchFailed = TRUE])
    /\ UNCHANGED monitor

SkipStartup(p) ==
    /\ history = "startup" /\ phase[p] = "ready" /\ P(p).localAcquisition > 0
    /\ ~P(p).startAttempted /\ (P(p).retired \/ P(p).preloss)
    /\ Local(p, [Retired(p) EXCEPT !.startAttempted = TRUE, !.binding = FALSE], W(p))
    /\ Mark({}, IF P(p).retired /\ ~P(p).preloss THEN {"preBindRetirement"} ELSE {})

ConnectReference(p) ==
    history \in protocol /\ ConnectEligible(p) /\ P(p).startAttempted /\ ~P(p).failedConnect
    /\ ~IsLegacy(p)

ConnectWorker(p) ==
    /\ ConnectReference(p) /\ OrdinaryAvailable(p)
    /\ Connect(p)
    /\ UNCHANGED <<producer, worker, facts, history, initialIssued>>
    /\ Mark({}, (IF W(p).launchFailed THEN {"afterLaunchFailure"} ELSE {})
                \cup (IF p # Old /\ W(Old).threadAlive THEN {"oldThread"} ELSE {}))

ConnectFailure(p) ==
    /\ history = "startup" /\ ConnectReference(p)
    /\ Local(p, [Retired(p) EXCEPT !.failedConnect = TRUE], Withdrawn(p))
    /\ UNCHANGED monitor

LegacyConnect(p) ==
    /\ history = "rollback" /\ LegacyRollback /\ p = New
    /\ phase[p] = "ready" /\ ~termed[p]
    /\ phase' = Set(phase,p,"connected")
    /\ gw' = Set(gw,p,TRUE) /\ everConn' = Set(everConn,p,TRUE)
    /\ UNCHANGED <<draining, termed, drained, conn, graceOpen, ownerState, lockHolder,
                   leaseHolder, leaseRel, acquisition, claim, relStage, lossSeen, killSeen, extra>>

InstallSocket(p) ==
    /\ history \in socketService /\ gw[p] /\ P(p).bound /\ P(p).socket < 2
    /\ (history = "handover" => p = New /\ P(p).socket = 0)
    /\ Local(p, [P(p) EXCEPT !.socket = @ + 1, !.observedConnected = FALSE,
                             !.delayedReady = IF P(p).ready # 0
                                             THEN P(p).ready ELSE @], W(p))
    /\ UNCHANGED monitor

AssignSocket(p) ==
    /\ history \in socketService /\ gw[p] /\ P(p).assigned # P(p).socket /\ P(p).socket # 0
    /\ Local(p, [P(p) EXCEPT !.assigned = P(p).socket], W(p))
    /\ UNCHANGED monitor

Emit(p, genuinelyReady, proposed) ==
    LET positive == proposed /\ (~GuardRetiredChange \/ ~P(p).retired)
    IN /\ Local(p, [P(p) EXCEPT !.ready = genuinelyReady, !.observedConnected = positive], W(p))
       /\ Mark((IF positive /\ (genuinelyReady # P(p).socket
                                 \/ P(p).assigned # P(p).socket
                                 \/ P(p).socket = 0
                                 \/ P(p).disconnected = P(p).socket)
                THEN {"badEpoch"} ELSE {})
               \cup (IF positive /\ P(p).retired THEN {"retiredAdmission"} ELSE {}), {})

DisconnectSocket(p) ==
    /\ history = "socket" /\ gw[p] /\ LocalService(p) /\ ~P(p).retired
    /\ ConfigReady(p) /\ P(p).disconnected # P(p).socket
    /\ Local(p, [P(p) EXCEPT !.disconnected = P(p).socket,
                             !.delayedReady = P(p).socket,
                             !.ready = 0, !.observedConnected = FALSE], W(p))
    /\ UNCHANGED monitor

Ready(p) ==
    /\ history \in socketService /\ gw[p] /\ LocalService(p) /\ ~P(p).retired
    /\ P(p).assigned = P(p).socket /\ P(p).socket > 0 /\ P(p).ready # P(p).socket
    /\ P(p).disconnected # P(p).socket
    /\ Emit(p, P(p).socket, TRUE)

Resumed(p) == Ready(p)

DelayedReady(p, rejectDisconnected) ==
    /\ history = "socket" /\ gw[p] /\ LocalService(p) /\ ~P(p).retired
    /\ P(p).delayedReady # 0 /\ P(p).assigned = P(p).socket
    /\ LET same == P(p).delayedReady = P(p).socket
           ended == P(p).disconnected = P(p).delayedReady
           accept == (same \/ ~GuardSocketEpoch)
                     /\ (~same \/ ~ended \/ ~rejectDisconnected)
       IN IF accept
          THEN Emit(p, P(p).ready, TRUE)
          ELSE /\ Local(p, [P(p) EXCEPT !.delayedReady = 0], W(p))
               /\ UNCHANGED monitor

GatewayChanged(p) ==
    /\ history = "socket" /\ gw[p] /\ LocalService(p) /\ ConfigReady(p)
    /\ Emit(p, P(p).ready, TRUE)

SampleGateway(p) ==
    /\ history \in reportService /\ LocalService(p)
    /\ Emit(p, P(p).ready, ConfigReady(p) /\ ~P(p).retired)

ApplyReport(p) ==
    /\ history \in reportService /\ AliveWorker(p) /\ ~W(p).stalled /\ W(p).applied # Applied(p)
    /\ Local(p,P(p),[W(p) EXCEPT !.applied = Applied(p),
                                !.pending = IF Applied(p).verified THEN @ ELSE Max(@, W(p).highest)])
    /\ UNCHANGED monitor

Offer(p) ==
    /\ history \in {"loss","submission","handover"} /\ AliveWorker(p) /\ ~P(p).retired
    /\ SuccessorService(p)
    /\ Continuity(p) /\ ~W(p).offer /\ ~W(p).ticket /\ W(p).publication = 0
    /\ W(p).allocations < 2
    /\ W(p).applied.connected /\ W(p).applied.verified /\ ~W(p).applied.lost
    /\ facts.now < 7
    /\ worker' = Set(worker,p,[W(p) EXCEPT !.offer = TRUE,
                                             !.offeredCert = facts.nextCert,
                                             !.scanSample = facts.now + 1,
                                             !.allocations = @ + 1])
    /\ facts' = [facts EXCEPT !.now = @ + 1, !.nextCert = @ + 1]
    /\ UNCHANGED <<vars,producer,monitor,history,initialIssued>>

BeginWriter(p) ==
    /\ history \in {"handover","shutdown","commit"} /\ Running(p) /\ gw[p]
    /\ ~W(p).writer
    /\ (history = "commit" => p = Old /\ facts.writerExit = "idle")
    /\ Local(p,P(p),[W(p) EXCEPT !.writer = TRUE])
    /\ UNCHANGED monitor

FinishWriter(p) ==
    /\ history \in {"handover","shutdown","commit"} /\ W(p).writer /\ Running(p)
    /\ (history = "commit" => p = Old /\ facts.writerExit = "resolved")
    /\ Local(p,P(p),[W(p) EXCEPT !.writer = FALSE])
    /\ UNCHANGED monitor

BeginWriterExit(p) ==
    /\ history = "commit" /\ p = Old /\ W(p).writer /\ facts.writerExit = "idle"
    /\ facts' = [facts EXCEPT !.writerExit = "pending"]
    /\ UNCHANGED <<vars,producer,worker,monitor,history,initialIssued>>

CancelWriter(p, recordLoss) ==
    /\ history = "commit" /\ p = Old /\ W(p).writer /\ facts.writerExit = "pending"
    /\ Local(p, [P(p) EXCEPT !.receiptLost = IF recordLoss THEN TRUE ELSE @,
                             !.scheduleAttached = IF recordLoss THEN FALSE ELSE @],
                [W(p) EXCEPT !.writer = FALSE,
                             !.pending = IF recordLoss THEN Max(@,W(p).highest) ELSE @])
    /\ UNCHANGED monitor

ResolveWriterExit(p) ==
    /\ history = "commit" /\ p = Old /\ facts.writerExit = "pending"
    /\ facts' = [facts EXCEPT !.writerExit = "resolved",
                             !.ordinaryGeneration = @ + 1,
                             !.rawGeneration = @ + 1]
    /\ UNCHANGED <<vars,producer,worker,monitor,history,initialIssued>>

TakePositive(p) ==
    /\ history \in {"loss","submission","handover"} /\ AliveWorker(p) /\ ~P(p).retired /\ ConfigReady(p)
    /\ SuccessorService(p)
    /\ P(p).observedConnected /\ P(p).verified /\ P(p).intent
    /\ W(p).offer /\ ~W(p).applied.lost
    /\ (~GuardLossAdmission \/ Continuity(p))
    /\ Local(p,P(p),[W(p) EXCEPT !.offer = FALSE, !.ticket = TRUE])
    /\ Mark(IF Continuity(p) THEN {} ELSE {"lossAdmission"}, {})

ReplaceOrdinary(p) ==
    /\ history \in {"submission","handover"} /\ gw[p] /\ W(p).ticket
    /\ SuccessorService(p)
    /\ W(p).publication = 0 /\ facts.ordinaryGeneration < 3
    /\ facts' = [facts EXCEPT !.ordinaryGeneration = @+1, !.rawGeneration = @+1,
                             !.ordinaryComplete = TRUE, !.ordinaryFresh = TRUE]
    /\ worker' = Set(worker,p,[W(p) EXCEPT !.publication = facts.ordinaryGeneration + 1,
                                             !.ticket = FALSE])
    /\ UNCHANGED <<vars, producer, monitor, history, initialIssued>>

SubmissionReady(p) ==
    LET report == W(p).applied
    IN /\ report.connected /\ report.epoch = P(p).socket /\ ConfigReady(p)
       /\ report.intent /\ P(p).intent /\ report.acquisition = P(p).localAcquisition
       /\ P(p).localAcquisition > 0

VerifiedInputs(p) == P(p).verified /\ W(p).applied.verified

SubmissionReference(p) ==
    LET view == W(p).applied
    IN /\ P(p).verified /\ view.verified /\ ~view.lost
       /\ P(p).intent /\ view.intent
       /\ P(p).observedConnected /\ view.connected
       /\ P(p).socket # 0 /\ P(p).assigned = P(p).socket
       /\ P(p).ready = P(p).socket /\ P(p).disconnected # P(p).socket
       /\ view.epoch = P(p).socket
       /\ P(p).localAcquisition # 0
       /\ view.acquisition = P(p).localAcquisition

Submit(p, renewal) ==
    /\ history \in {"submission","handover"} /\ AliveWorker(p) /\ ~W(p).stalled
    /\ SuccessorService(p)
    /\ ~P(p).retired /\ Continuity(p) /\ ~W(p).writer
    /\ SubmissionReady(p)
    /\ (VerifiedInputs(p) \/ (~GuardVerifiedSubmission /\ ~W(p).applied.verified))
    /\ IF renewal THEN
          /\ W(p).renewable.cert # 0 /\ W(p).renewable.cert = W(p).highest
          /\ W(p).renewable.acquired = P(p).localAcquisition
          /\ W(p).renewable.generation = facts.ordinaryGeneration
          /\ facts.now > W(p).renewable.confirmedAt
          /\ ~(\E r \in W(p).submitted : r.renewal)
       ELSE /\ W(p).publication # 0 /\ W(p).offeredCert # 0
            /\ ~W(p).ticket /\ ~W(p).offer
    /\ LET previous == W(p).renewable
           cert == IF renewal THEN previous.cert ELSE W(p).offeredCert
           scan == IF renewal THEN previous.scanAt ELSE W(p).scanSample
           generation == IF renewal THEN previous.generation ELSE W(p).publication
           r == [proof |-> Proof(cert,p,P(p).localAcquisition,generation,scan,facts.now),
                 renewal |-> renewal]
       IN /\ worker' = Set(worker,p,[W(p) EXCEPT !.submitted = @ \cup {r},
                                                 !.highest = Max(@,cert),
                                                 !.publication = IF renewal THEN @ ELSE 0,
                                                 !.offeredCert = IF renewal THEN @ ELSE 0,
                                                 !.scanSample = IF renewal THEN @ ELSE 0])
          /\ Mark(IF SubmissionReference(p) THEN {} ELSE {"unverified"}, {})
    /\ UNCHANGED <<vars,producer,facts,history,initialIssued>>

RequiredLocks(p) == IF p \in Procs THEN conn[p] /\ lockHolder = p ELSE FALSE
LeaseMatches(p, scan) == leaseHolder = p /\ ~leaseRel /\ facts.acquiredAt < scan
GenerationMatches(g) ==
    facts.ordinaryComplete /\ facts.ordinaryGeneration = g /\ facts.rawGeneration = g /\ facts.ordinaryFresh

ProofTimeCurrent(r) == facts.now < r.confirmedAt + 2
ScanTimeCurrent(r) == facts.now < r.scanAt + 5
TimeCurrent(r) == r.scanAt <= r.confirmedAt /\ r.confirmedAt <= facts.now
                  /\ ProofTimeCurrent(r) /\ ScanTimeCurrent(r)
SameProof(a,b) == a = b

StoreCanConfirm(r) ==
    /\ r.cert # 0 /\ facts.positive /\ SameProof(facts.row,r)
    /\ RequiredLocks(r.owner) /\ LeaseMatches(r.owner,r.scanAt)
    /\ GenerationMatches(r.generation) /\ TimeCurrent(r)

CheckStatement(p, op) ==
    /\ op \in W(p).submitted \ W(p).eligible
    /\ LET r == op.proof
       IN /\ RequiredLocks(p) /\ LeaseMatches(p,r.scanAt) /\ GenerationMatches(r.generation)
          /\ TimeCurrent(r)
          /\ IF op.renewal THEN facts.positive /\ facts.row.cert = r.cert /\ ProofTimeCurrent(facts.row)
             ELSE TRUE
    /\ Local(p,P(p),[W(p) EXCEPT !.eligible = @ \cup {op}])
    /\ UNCHANGED monitor

CommitPositive(p, op) ==
    /\ op \in W(p).eligible
    /\ LET r == op.proof
           eligible ==
                IF op.renewal THEN facts.positive /\ facts.row.cert = r.cert
                                   /\ facts.row.confirmedAt < r.confirmedAt /\ ProofTimeCurrent(facts.row)
                ELSE (~GuardGrantOrder \/ facts.row.cert < r.cert)
       IN /\ facts' = IF eligible THEN [facts EXCEPT !.row = r, !.positive = TRUE] ELSE facts
          /\ Mark(IF eligible /\ facts.row.cert > r.cert THEN {"lowerGrant"} ELSE {}, {})
    /\ LET r == op.proof
           accepted == IF op.renewal
                       THEN facts.positive /\ facts.row.cert = r.cert
                            /\ facts.row.confirmedAt < r.confirmedAt /\ ProofTimeCurrent(facts.row)
                       ELSE ~GuardGrantOrder \/ facts.row.cert < r.cert
       IN worker' = Set(worker,p,[W(p) EXCEPT !.eligible = @ \ {op},
                                             !.submitted = @ \ {op},
                                             !.renewable =
                                                IF accepted /\ AliveWorker(p)
                                                   /\ r.cert = W(p).highest
                                                THEN r ELSE @])
    /\ UNCHANGED <<vars, producer, history, initialIssued>>

ReceiveRevocation(p) ==
    /\ history \in {"revocation","shutdown"} /\ AliveWorker(p) /\ gw[p]
    /\ facts.received.cert = 0 /\ facts.positive /\ facts.row.owner = p
    /\ LET delivered == GuardRetiredReceipt \/ ~P(p).retired
       IN /\ facts' = [facts EXCEPT !.received = facts.row]
          /\ worker' = IF delivered THEN
                              Set(worker,p,[W(p) EXCEPT !.pending = Max(@, W(p).highest)])
                        ELSE worker
          /\ Mark(IF delivered THEN {} ELSE {"deaf"},
                  IF delivered /\ P(p).retired /\ draining[p] THEN {"drainReceipt"} ELSE {})
    /\ UNCHANGED <<vars, producer, history, initialIssued>>

LoseAfterBind(p) ==
    /\ history = "loss" /\ P(p).bound /\ AliveWorker(p) /\ ~P(p).receiptLost
    /\ Local(p,[P(p) EXCEPT !.receiptLost = TRUE, !.scheduleAttached = FALSE],
               [W(p) EXCEPT !.pending = Max(@,W(p).highest)])
    /\ UNCHANGED monitor

SelectWithdrawal(p) ==
    /\ history \in {"revocation","handover","shutdown","loss","discard","discardAfterLoss"}
    /\ AliveWorker(p) /\ ~W(p).stalled /\ W(p).selected = 0 /\ W(p).pending # 0
    /\ IF WithdrawBeforeConfirm THEN
            /\ facts' = IF facts.row.cert <= W(p).pending
                         THEN [facts EXCEPT !.row = Proof(W(p).pending,0,0,0,0,0), !.positive = FALSE]
                         ELSE facts
            /\ worker' = Set(worker,p,[W(p) EXCEPT !.pending = 0])
       ELSE /\ worker' = Set(worker,p,[W(p) EXCEPT !.selected = W(p).pending])
            /\ UNCHANGED facts
    /\ UNCHANGED <<vars, producer, monitor, history, initialIssued>>

CommitWithdrawal(p) ==
    /\ W(p).selected # 0
    /\ LET through == W(p).selected
           eligible == ~GuardWithdrawalOrder \/ facts.row.cert <= through
       IN /\ facts' = IF eligible
                      THEN [facts EXCEPT !.row = Proof(through,0,0,0,0,0), !.positive = FALSE]
                      ELSE facts
          /\ Mark(IF eligible /\ facts.row.cert > through THEN {"lowerWithdrawal"} ELSE {}, {})
    /\ worker' = Set(worker,p,[W(p) EXCEPT !.selected = 0,
                                         !.pending = IF @ <= W(p).selected THEN 0 ELSE @])
    /\ UNCHANGED <<vars, producer, history, initialIssued>>

TermWorker(p) ==
    /\ history \in (protocol \cup {"shutdown"}) /\ Term(p)
    /\ producer' = Set(producer,p,Retired(p))
    /\ worker' = Set(worker,p,Withdrawn(p))
    /\ UNCHANGED <<facts, monitor, history, initialIssued>>

StopStandby(p) ==
    /\ history = "startup" /\ p # Old /\ phase[p] = "ready" /\ ~termed[p]
    /\ termed' = Set(termed,p,TRUE) /\ draining' = Set(draining,p,TRUE)
    /\ drained' = Set(drained,p,TRUE)
    /\ UNCHANGED <<phase, gw, conn, graceOpen, ownerState, lockHolder,
                   leaseHolder, leaseRel, acquisition, claim, relStage, everConn, lossSeen, killSeen>>
    /\ producer' = Set(producer,p,[Retired(p) EXCEPT !.startAttempted = TRUE, !.binding = FALSE,
                                                  !.scheduleAttached = FALSE])
    /\ worker' = Set(worker,p,Withdrawn(p))
    /\ UNCHANGED <<facts, monitor, history, initialIssued>>

DrainReference(p) == history \in drainingHistory /\ DrainDoneEligible(p)
DrainWorker(p) == DrainReference(p) /\ OrdinaryAvailable(p) /\ Base(DrainDone(p))

CloseReference(p) == history \in drainingHistory /\ CloseEligible(p)
CloseWorker(p) ==
    /\ CloseReference(p) /\ OrdinaryAvailable(p) /\ CloseGw(p)
    /\ producer' = Set(producer,p,Retired(p)) /\ worker' = Set(worker,p,Withdrawn(p))
    /\ UNCHANGED <<facts, monitor, history, initialIssued>>

ReleaseReference(p) == history \in (protocol \cup {"shutdown"}) /\ ReleaseEligible(p)
ReleaseWorker(p) == ReleaseReference(p) /\ OrdinaryAvailable(p) /\ Base(WriteReleased(p))

UnlockWorker(p, observed) ==
    /\ history \in (protocol \cup {"shutdown"}) /\ Unlock(p)
    /\ producer' = Set(producer,p,[P(p) EXCEPT !.releaseAck = observed])
    /\ UNCHANGED <<worker, facts, monitor, history, initialIssued>>

ReleaseFailure(p) ==
    /\ history = "shutdown" /\ ~P(p).releaseAck /\ relStage[p] = 1
    /\ UnlockWorker(p,FALSE)

OwnerUnlock(p, result) ==
    /\ history = "shutdown" /\ P(p).retired /\ ~gw[p] /\ P(p).ownerUnlock = "none"
    /\ result \in {"true","false","failed"}
    /\ (result = "true" => conn[p])
    /\ conn' = IF result = "true" THEN Set(conn,p,FALSE) ELSE conn
    /\ graceOpen' = IF result = "true" THEN Set(graceOpen,p,FALSE) ELSE graceOpen
    /\ producer' = Set(producer,p,[P(p) EXCEPT !.ownerUnlock = result])
    /\ UNCHANGED <<phase, gw, draining, termed, drained, ownerState, lockHolder,
                   leaseHolder, leaseRel, acquisition, claim, relStage, everConn, lossSeen,
                   killSeen, worker, facts, monitor, history, initialIssued>>

OwnerUnlockCommit(p, observed) ==
    /\ P(p).ownerUnlock = "true"
    /\ Local(p,[P(p) EXCEPT !.ownerUnlock = "committed", !.ownerUnlockAck = observed],W(p))
    /\ UNCHANGED monitor

Discard(p) ==
    /\ P(p).retired /\ ~P(p).discarded
    /\ Local(p,[P(p) EXCEPT !.discarded = TRUE, !.verified = FALSE],W(p))
    /\ Mark({}, IF RequiredLocks(p) /\ ~P(p).stopRequested THEN {"discardWithLocks"} ELSE {})

CleanupReference(p) == (ExitEligible(p) \/ (P(p).retired /\ ~gw[p])) /\ P(p).scheduleAttached
EndScheduling(p) ==
    /\ CleanupReference(p) /\ OrdinaryAvailable(p)
    /\ Local(p,[P(p) EXCEPT !.scheduleAttached = FALSE],W(p))
    /\ Mark({}, IF P(p).failedConnect THEN {"failedConnect"} ELSE {})

ObservedStopPermission(p) ==
    \/ P(p).releaseAck
    \/ P(p).ownerUnlockAck
    \/ (P(p).fallbackCommitAck /\ P(p).intentSwapped)

RequestStop(p) ==
    /\ history \in {"shutdown","handover","fallback","discard","discardAfterLoss"}
    /\ AliveWorker(p) /\ P(p).retired /\ ~P(p).stopRequested
    /\ (~GuardStopFence \/ ObservedStopPermission(p) \/ (~GuardDiscardStop /\ P(p).discarded))
    /\ LET early == facts.row.owner = p /\ StoreCanConfirm(facts.row)
       IN /\ Local(p,[P(p) EXCEPT !.stopRequested = TRUE, !.scheduleAttached = FALSE],
                    [W(p) EXCEPT !.life = "stopped"])
          /\ Mark((IF early THEN {"earlyStop","deaf"} ELSE {})
                  \cup (IF ObservedStopPermission(p) THEN {} ELSE {"unobservedStop"}),
                  IF P(p).fallbackCommitAck /\ P(p).intentSwapped THEN {"bulkStop"} ELSE {})

ThreadExit(p) ==
    /\ W(p).threadAlive /\ W(p).life = "stopped"
    /\ Local(p,P(p),[W(p) EXCEPT !.threadAlive = FALSE])
    /\ UNCHANGED monitor

ConnectionLoss(p) ==
    /\ history \in {"recovery","progress","shutdown","bootstrap","discard","discardAfterLoss"}
    /\ ConnLoss(p)
    /\ UNCHANGED <<producer, worker, facts, history, initialIssued>>
    /\ Mark({}, IF P(p).verified /\ ~ObservedStopPermission(p) THEN {"unobservedLoss"} ELSE {})

ProbeWorker(p) ==
    /\ history \in {"recovery","progress","shutdown","bootstrap","discard"}
    /\ Probe(p)
    /\ producer' = Set(producer,p,[P(p) EXCEPT !.verified = FALSE])
    /\ UNCHANGED <<worker, facts, monitor, history, initialIssued>>

TransportProbeFailure(p) ==
    /\ history = "submission" /\ AliveWorker(p) /\ P(p).verified /\ conn[p]
    /\ Local(p,[P(p) EXCEPT !.verified = FALSE],W(p))
    /\ UNCHANGED monitor

Advance(p) ==
    /\ AdvanceAcquisition(p)
    /\ facts' = [facts EXCEPT !.acquiredAt = facts.now + 1, !.now = facts.now + 1]
    /\ UNCHANGED <<producer,worker,history, initialIssued>>
    /\ Mark({}, {"advanceBeforeRecovery"})

RecoverWorker(p) ==
    /\ Recover(p)
    /\ producer' = Set(producer,p,[P(p) EXCEPT !.verified = ~IsLegacy(p),
                                             !.localAcquisition = acquisition[p]])
    /\ worker' = Set(worker,p,[W(p) EXCEPT !.offer = FALSE, !.ticket = FALSE,
                                           !.offeredCert = 0, !.scanSample = 0,
                                           !.publication = 0, !.renewable = NoProof])
    /\ UNCHANGED <<facts,monitor,history, initialIssued>>

GiveUpWorker(p) ==
    /\ GiveUp(p)
    /\ producer' = Set(producer,p,Retired(p))
    /\ worker' = Set(worker,p,Withdrawn(p))
    /\ UNCHANGED <<facts,monitor,history, initialIssued>>

FallbackBegin(p) ==
    /\ history = "fallback" /\ AliveWorker(p) /\ P(p).intent /\ ~P(p).retired
    /\ Local(p,[Retired(p) EXCEPT !.intent = FALSE],Withdrawn(p))
    /\ UNCHANGED monitor

FallbackCommit(p) ==
    /\ history = "fallback" /\ P(p).retired /\ ~P(p).intent /\ ~P(p).fallbackCommitAck
    /\ producer' = Set(producer,p,[P(p) EXCEPT !.fallbackCommitAck = TRUE])
    /\ facts' = [facts EXCEPT !.ordinaryGeneration = @+1, !.ordinaryComplete = FALSE]
    /\ UNCHANGED <<vars,worker,monitor,history, initialIssued>>

FallbackSwap(p) ==
    /\ P(p).fallbackCommitAck /\ ~P(p).intentSwapped
    /\ Local(p,[P(p) EXCEPT !.intentSwapped = TRUE],W(p))
    /\ UNCHANGED monitor

FallbackFailure(p) ==
    /\ history = "fallback" /\ P(p).retired /\ ~P(p).intent /\ ~P(p).fallbackCommitAck
    /\ ~P(p).failedConnect
    /\ Local(p,[P(p) EXCEPT !.failedConnect = TRUE],W(p))
    /\ UNCHANGED monitor

CrashWorker(p) ==
    /\ AliveWorker(p)
    /\ (history = "crash" \/
        (history = "submission" /\ facts.row = NoProof /\ W(p).eligible # {}))
    /\ Local(p,[P(p) EXCEPT !.scheduleAttached = FALSE],
               [W(p) EXCEPT !.life = "crashed", !.threadAlive = FALSE])
    /\ UNCHANGED monitor

StallWorker(p) ==
    /\ history = "shutdown" /\ W(p).life = "withdrawn" /\ ~W(p).stalled
    /\ Local(p,P(p),[W(p) EXCEPT !.stalled = TRUE])
    /\ UNCHANGED monitor

ProcessExit(p, action) ==
    /\ action
    /\ producer' = Set(producer,p,[Retired(p) EXCEPT !.scheduleAttached = FALSE])
    /\ worker' = Set(worker,p,[W(p) EXCEPT !.threadAlive = FALSE,
                               !.life = IF @ \in {"running","withdrawn"} THEN "crashed" ELSE @])
    /\ UNCHANGED <<facts,monitor,history, initialIssued>>

ServerDisconnect(p) ==
    /\ (P(p).discarded \/ phase[p] = "exited" \/ P(p).ownerUnlock = "committed")
    /\ (conn[p] \/ lockHolder = p)
    /\ conn' = Set(conn,p,FALSE) /\ lockHolder' = Drop(p)
    /\ UNCHANGED <<phase, gw, draining, termed, drained, graceOpen, ownerState, leaseHolder,
                   leaseRel, acquisition, claim, relStage, everConn, lossSeen, killSeen, extra>>

Expire ==
    /\ history \in {"recovery","revocation","crash","discard","submission"}
    /\ \/ /\ facts.now < 7
          /\ facts' = [facts EXCEPT !.now = @+1]
       \/ /\ facts.ordinaryFresh
          /\ facts' = [facts EXCEPT !.ordinaryFresh = FALSE]
    /\ UNCHANGED <<vars,producer,worker,monitor,history, initialIssued>>

CheckReadOwner(r) ==
    /\ r.cert # 0 /\ RequiredLocks(r.owner)
    /\ facts.checking = NoProof
    /\ facts' = [facts EXCEPT !.checking = r]
    /\ UNCHANGED <<vars,producer,worker,monitor,history, initialIssued>>

FinishEarlierRead ==
    /\ facts.checking # NoProof
    /\ LET r == facts.checking
       IN Mark({}, IF facts.positive /\ SameProof(facts.row,r)
                      /\ LeaseMatches(r.owner,r.scanAt) /\ GenerationMatches(r.generation)
                      /\ TimeCurrent(r) /\ ~RequiredLocks(r.owner)
                   THEN {"earlierReadAfterLockLoss"} ELSE {})
    /\ facts' = [facts EXCEPT !.checking = NoProof]
    /\ UNCHANGED <<vars,producer,worker,history, initialIssued>>

Confirm(r) ==
    /\ r.cert # 0 /\ facts.positive /\ SameProof(facts.row,r)
    /\ RequiredLocks(r.owner) /\ leaseHolder = r.owner /\ ~leaseRel
    /\ (~GuardReadAcquisition \/ facts.acquiredAt < r.scanAt)
    /\ GenerationMatches(r.generation) /\ TimeCurrent(r)
    /\ (~WithdrawBeforeConfirm \/ facts.received # r)
    /\ UNCHANGED <<vars,producer,worker,facts,history, initialIssued>>
    /\ Mark((IF facts.acquiredAt >= r.scanAt /\ acquisition[r.owner] > r.acquired
             THEN {"crossAcquisition"} ELSE {})
            \cup (IF facts.received = r THEN {"revokedRead"} ELSE {}),
            IF W(r.owner).life = "crashed" THEN {"crashRow"} ELSE {})

OrdinaryNext(p) ==
    \/ StartProcess(p) \/ BuildProcess(p)
    \/ (history \in protocol /\ ~IsLegacy(p) /\ Base(PollLock(p) \/ ReadLease(p) \/ Recheck(p)))
    \/ TakeLease(p) \/ AcknowledgeTake(p)
    \/ ConnectWorker(p) \/ ConnectFailure(p) \/ LegacyConnect(p)
    \/ TermWorker(p) \/ StopStandby(p) \/ DrainWorker(p) \/ CloseWorker(p) \/ ReleaseWorker(p)
    \/ UnlockWorker(p,TRUE) \/ ReleaseFailure(p)
    \/ (history \in protocol /\ ProcessExit(p,ExitWith(p,FALSE)))
    \/ ProcessExit(p,HardExitWith(p,FALSE))
    \/ (history \in {"progress","bootstrap","rollback"}
        /\ ProcessExit(p,KillWith(p,FALSE)))
    \/ ServerDisconnect(p) \/ (history \in protocol /\ Base(GraceElapsed(p)))
    \/ ConnectionLoss(p) \/ ProbeWorker(p)
    \/ Base(AcquireOwner(p) \/ Retake(p) \/ Revalidate(p) \/ RecoveryFailed(p))
    \/ Advance(p) \/ RecoverWorker(p) \/ GiveUpWorker(p)

WorkerStep(rejectDisconnected, recordExitLoss) ==
    \/ \E p \in Procs :
       \/ OrdinaryNext(p)
       \/ LoseBeforeBind(p) \/ BeginRetirement(p) \/ DirectDrain(p)
       \/ Bind(p) \/ InitialClockFailure(p) \/ FirstReport(p)
       \/ Launch(p) \/ LaunchFailure(p) \/ SkipStartup(p)
       \/ InstallSocket(p) \/ AssignSocket(p) \/ Ready(p) \/ Resumed(p)
       \/ DisconnectSocket(p) \/ DelayedReady(p,rejectDisconnected)
       \/ SampleGateway(p) \/ GatewayChanged(p) \/ ApplyReport(p) \/ Offer(p)
       \/ BeginWriter(p) \/ FinishWriter(p)
       \/ BeginWriterExit(p) \/ CancelWriter(p,recordExitLoss) \/ ResolveWriterExit(p)
       \/ TakePositive(p) \/ ReplaceOrdinary(p)
       \/ Submit(p,FALSE) \/ Submit(p,TRUE)
       \/ (\E op \in W(p).submitted : CheckStatement(p,op) \/ CommitPositive(p,op))
       \/ ReceiveRevocation(p) \/ LoseAfterBind(p) \/ SelectWithdrawal(p) \/ CommitWithdrawal(p)
       \/ (\E result \in {"true","false","failed"} : OwnerUnlock(p,result))
       \/ OwnerUnlockCommit(p,TRUE) \/ OwnerUnlockCommit(p,FALSE)
       \/ ((history = "discard" \/ (history = "discardAfterLoss" /\ lossSeen)) /\ Discard(p))
       \/ EndScheduling(p) \/ RequestStop(p) \/ ThreadExit(p)
       \/ TransportProbeFailure(p) \/ FallbackBegin(p) \/ FallbackCommit(p)
       \/ FallbackSwap(p) \/ FallbackFailure(p) \/ CrashWorker(p) \/ StallWorker(p)
    \/ Expire
    \/ (history = "submission" /\ W(Old).life = "crashed" /\ Confirm(facts.row))
    \/ (history \in storeHistory
        /\ ( \/ ((history # "revocation" \/ facts.received = NoProof
                   \/ (\E p \in Procs : W(p).selected # 0))
                  /\ (Confirm(facts.row) \/ Confirm(InitialProof) \/ Confirm(facts.received)))
             \/ CheckReadOwner(facts.row)
             \/ FinishEarlierRead))

WorkerNext == WorkerStep(TRUE,TRUE)
BackoffBugNext == WorkerStep(FALSE,TRUE)
WriterExitBugNext == WorkerStep(TRUE,FALSE)

BackoffBugSpec == WorkerInit /\ [][BackoffBugNext]_workerVars
WriterExitBugSpec == WorkerInit /\ [][WriterExitBugNext]_workerVars

WorkerSpec == WorkerInit /\ [][WorkerNext]_workerVars

\* A shared lifetime slice. OrdinaryNext retains the actual lease protocol.
\* No worker completion is a prerequisite for ordinary progress.
TransferStep(p) ==
    \/ OrdinaryNext(p)
    \/ Bind(p) \/ FirstReport(p) \/ Launch(p)
    \/ EndScheduling(p) \/ RequestStop(p) \/ ThreadExit(p)

\* Old can select its withdrawal before New takes the lease, and resolve it
\* after a higher grant. Only New needs the certification pipeline here.
HandoverNext ==
    \/ \E p \in Procs :
          \/ TransferStep(p)
          \/ BeginWriter(p) \/ FinishWriter(p)
    \/ (leaseHolder = Old /\ SelectWithdrawal(Old))
    \/ CommitWithdrawal(Old)
    \/ InstallSocket(New) \/ AssignSocket(New)
    \/ Ready(New) \/ Resumed(New) \/ ApplyReport(New)
    \/ Offer(New) \/ TakePositive(New) \/ ReplaceOrdinary(New)
    \/ Submit(New,FALSE)
    \/ \E op \in W(New).submitted :
          \/ CheckStatement(New,op)
          \/ CommitPositive(New,op)

HandoverInit ==
    /\ WorkerInit
    /\ (history = "handover" => initialIssued)

HandoverOrSubmission ==
    IF history = "handover" THEN HandoverNext ELSE WorkerNext

HandoverSpec ==
    HandoverInit /\ [][HandoverOrSubmission]_workerVars

\* This witness concerns an actual cleanup thread after voluntary stop.
\* A process exit cannot stand in for the missing ThreadExit transition.
LateExitNext ==
    \E p \in Procs :
        /\ TransferStep(p)
        /\ ((~gw[New] /\ gw'[New]) =>
               (P(Old).stopRequested /\ phase[Old] # "exited"))

LateExitSpec ==
    WorkerInit /\ [][LateExitNext]_workerVars

WorkerFairSpec ==
    /\ WorkerSpec
    /\ \A p \in Procs : WF_workerVars(OrdinaryNext(p) \/ Bind(p) \/ FirstReport(p) \/ Launch(p))
    /\ WF_workerVars(TermWorker(Old))

FirstBoundNoticeIsReport == "firstReport" \notin monitor.violations
NoBindingAcrossLoss == "prelossBind" \notin monitor.violations
NoBindingAfterRetirement == "retiredBind" \notin monitor.violations
ConnectedOnlyOnReadyEpoch == "badEpoch" \notin monitor.violations
WriterExitCovered ==
    facts.writerExit = "pending" => W(Old).writer \/ P(Old).receiptLost
NoPositiveAdmissionAfterRetirement == "retiredAdmission" \notin monitor.violations
NoPositiveAdmissionAfterLoss == "lossAdmission" \notin monitor.violations
VerifiedPositiveSubmission == "unverified" \notin monitor.violations
NoEarlyStop == "earlyStop" \notin monitor.violations
NoUnobservedStop == "unobservedStop" \notin monitor.violations
NoVoluntaryDeafness == "deaf" \notin monitor.violations
NoConfirmationAcrossAcquisition == "crossAcquisition" \notin monitor.violations
HigherCertificationSurvivesWithdrawal == "lowerWithdrawal" \notin monitor.violations
HigherCertificationSurvivesGrant == "lowerGrant" \notin monitor.violations
OrdinaryProgressIndependent ==
    \A p \in Procs :
        /\ (ConnectReference(p) => ENABLED ConnectWorker(p))
        /\ (DrainReference(p) => ENABLED DrainWorker(p))
        /\ (CloseReference(p) => ENABLED CloseWorker(p))
        /\ (ReleaseReference(p) => ENABLED ReleaseWorker(p))
        /\ (CleanupReference(p) => ENABLED EndScheduling(p))

NoRunningBeforeConnect == "beforeConnect" \notin monitor.witnesses
NoConnectAfterLaunchFailure == "afterLaunchFailure" \notin monitor.witnesses
NoReceiptDuringDrain == "drainReceipt" \notin monitor.witnesses
NoOldThreadAtNewConnect == "oldThread" \notin monitor.witnesses
NoRetiredFailedConnect == "failedConnect" \notin monitor.witnesses
NoAcquisitionAdvanceBeforeRecovery == "advanceBeforeRecovery" \notin monitor.witnesses
NoStopAfterBulkRetirement == "bulkStop" \notin monitor.witnesses
NoConfirmableRowAfterWorkerCrash == "crashRow" \notin monitor.witnesses
NoRetirementBeforeBind == "preBindRetirement" \notin monitor.witnesses
NoDiscardWithLiveLocks == "discardWithLocks" \notin monitor.witnesses
NoUnobservedServerLoss == "unobservedLoss" \notin monitor.witnesses
ImmediateRevocation == "revokedRead" \notin monitor.violations

\* Safety configurations using HandoverSpec only.
\* Submission retains every field. In handover only an unretired New
\* can submit, and it can submit grants only. Other writer changes
\* are invisible to these invariants and to ordinary enabledness.
HandoverSafetyView ==
    IF history = "handover"
    THEN LET visibleWorker ==
                 [p \in Procs |->
                     [W(p) EXCEPT
                         !.writer = IF p = New /\ ~P(p).retired
                                    THEN @ ELSE FALSE,
                         !.renewable = NoProof]]
         IN <<vars, producer, visibleWorker, facts, monitor, history, initialIssued>>
    ELSE workerVars
=============================================================================
