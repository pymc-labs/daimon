------------------------- MODULE GatewayHandover -------------------------
\* Discord gateway lease handover between overlapping adapter processes.
\* Process 1 (Old) starts connected and holding the lease; process 2 (New) is
\* started by the deploy; optional process 3 is a later restart.
EXTENDS Naturals, FiniteSets

CONSTANTS Procs,
          StopFirst,         \* today's deploy: Old is stopped before New starts
          WaitReady,         \* designed deploy waits until New has built its runtime before SIGTERM to Old
          UnlockBeforeClose, \* rejected design: release the lease before closing the gateway
          TrustLockOnly,     \* rejected design: connect as soon as the lock is held
          ClearOnTake,       \* the new holder resets released_at when it takes the lease
          ShortGrace,        \* heartbeat grace may elapse before a disconnected holder has stopped
          AllowLoss,         \* one owner-connection loss on a connected process
          AllowKill,         \* one SIGKILL after SIGTERM
          LegacyOld,         \* Old is pre-lease code: connected, owner lock + heartbeat, never takes the lease
          BootstrapRule      \* wait for every other live legacy owner

Old == 1
New == 2

VARIABLES phase,       \* off | building | ready | connected | exited
          gw,          \* connected to the Discord gateway (handling events)
          draining,    \* bot.draining: new mentions rejected
          termed,      \* SIGTERM received
          drained,     \* in-flight work finished (or grace elapsed)
          conn,        \* owner connection alive in PostgreSQL (owner lock + gateway lock live on it)
          graceOpen,   \* discord_worker_heartbeats row still inside OWNER_LOSS_GRACE_S
          ownerState,  \* process's belief: ok | retry | lost
          lockHolder,  \* holder of the GATEWAY_KEY advisory lock (0 = free)
          leaseHolder, \* lease row: last recorded holder
          leaseRel,    \* lease row: released_at set
          acquisition, \* committed acquisition ordinal per process
          claim,       \* none | held | wait | go | taken
          relStage,    \* 0 none, 1 released_at written, 2 unlocked
          everConn,    \* has connected to Discord (history)
          lossSeen, killSeen  \* history: unclean events happened

vars == <<phase, gw, draining, termed, drained, conn, graceOpen, ownerState, lockHolder,
          leaseHolder, leaseRel, claim, relStage, acquisition, everConn, lossSeen, killSeen>>

Running(p) == phase[p] \in {"ready", "connected"}
Legacy(p) == LegacyOld /\ p = Old
Alive(p) == conn[p] \/ graceOpen[p]            \* owner_is_alive: lock held OR heartbeat unexpired
Drop(p) == IF lockHolder = p THEN 0 ELSE lockHolder
Set(f, p, v) == [f EXCEPT ![p] = v]

InitWith(released) ==
        /\ phase = [p \in Procs |-> IF p = Old THEN "connected" ELSE "off"]
        /\ gw = [p \in Procs |-> p = Old]
        /\ draining = [p \in Procs |-> FALSE]
        /\ termed = [p \in Procs |-> FALSE]
        /\ drained = [p \in Procs |-> FALSE]
        /\ conn = [p \in Procs |-> p = Old]
        /\ graceOpen = [p \in Procs |-> p = Old]
        /\ ownerState = [p \in Procs |-> "ok"]
        /\ lockHolder = IF LegacyOld THEN 0 ELSE Old
        /\ leaseHolder = IF LegacyOld /\ ~released THEN 0 ELSE Old
        /\ leaseRel = released
        /\ acquisition = [p \in Procs |-> IF p = Old /\ ~LegacyOld THEN 1 ELSE 0]
        /\ claim = [p \in Procs |-> IF p = Old THEN "taken" ELSE "none"]
        /\ relStage = [p \in Procs |-> 0]
        /\ everConn = [p \in Procs |-> p = Old]
        /\ lossSeen = FALSE
        /\ killSeen = FALSE

Init == InitWith(FALSE)

\* ---- New process start-up (no lock, no gateway) ----
StartNew(p) == /\ phase[p] = "off"
               /\ (p = New => (StopFirst => phase[Old] = "exited"))
               /\ (p > New => phase[New] # "off")
               /\ phase' = Set(phase, p, "building")
               /\ UNCHANGED <<gw, draining, termed, drained, conn, graceOpen, ownerState, lockHolder,
                              leaseHolder, leaseRel, claim, relStage, acquisition, everConn, lossSeen, killSeen>>

\* build_runtime finished: owner connection, owner lock, heartbeat (runtime.py:50-110, 245-262)
Build(p) == /\ phase[p] = "building"
            /\ phase' = Set(phase, p, "ready")
            /\ conn' = Set(conn, p, TRUE)
            /\ graceOpen' = Set(graceOpen, p, TRUE)
            /\ UNCHANGED <<gw, draining, termed, drained, ownerState, lockHolder, leaseHolder,
                           leaseRel, claim, relStage, acquisition, everConn, lossSeen, killSeen>>

\* ---- Acquire path (designed) ----
PollLock(p) == /\ phase[p] = "ready" /\ conn[p] /\ ~termed[p]
               /\ lockHolder = 0 /\ claim[p] = "none"
               /\ lockHolder' = p
               /\ claim' = Set(claim, p, IF TrustLockOnly THEN "go" ELSE "held")
               /\ UNCHANGED <<phase, gw, draining, termed, drained, conn, graceOpen, ownerState,
                              leaseHolder, leaseRel, relStage, acquisition, everConn, lossSeen, killSeen>>

LegacyOwnersClear(p) ==
    ~BootstrapRule \/ (\A q \in Procs \ {p} : Legacy(q) => ~Alive(q))

RecordedOwnerClear(p) ==
    IF leaseHolder = 0 THEN TRUE ELSE leaseRel \/ leaseHolder = p \/ ~Alive(leaseHolder)

ClearToGo(p) == LegacyOwnersClear(p) /\ RecordedOwnerClear(p)

ReadLease(p) == /\ claim[p] = "held" /\ lockHolder = p
                /\ claim' = Set(claim, p, IF ClearToGo(p) THEN "go" ELSE "wait")
                /\ UNCHANGED <<phase, gw, draining, termed, drained, conn, graceOpen, ownerState,
                               lockHolder, leaseHolder, leaseRel, relStage, acquisition, everConn, lossSeen, killSeen>>

Recheck(p) == /\ claim[p] = "wait" /\ lockHolder = p /\ ClearToGo(p)
              /\ claim' = Set(claim, p, "go")
              /\ UNCHANGED <<phase, gw, draining, termed, drained, conn, graceOpen, ownerState,
                             lockHolder, leaseHolder, leaseRel, relStage, acquisition, everConn, lossSeen, killSeen>>

TakeEligible(p) == claim[p] = "go" /\ lockHolder = p /\ ~termed[p] /\ ~TrustLockOnly

Take(p) == /\ TakeEligible(p)
           /\ leaseHolder' = p
           /\ leaseRel' = IF ClearOnTake THEN FALSE ELSE leaseRel
           /\ acquisition' = Set(acquisition, p, 1)
           /\ claim' = Set(claim, p, "taken")
           /\ UNCHANGED <<phase, gw, draining, termed, drained, conn, graceOpen, ownerState,
                          lockHolder, relStage, everConn, lossSeen, killSeen>>

ConnectEligible(p) == /\ phase[p] = "ready" /\ ~termed[p] /\ lockHolder = p
                      /\ (claim[p] = "taken" \/ (TrustLockOnly /\ claim[p] = "go"))

Connect(p) == /\ ConnectEligible(p)
              /\ gw' = Set(gw, p, TRUE)
              /\ phase' = Set(phase, p, "connected")
              /\ everConn' = Set(everConn, p, TRUE)
              /\ UNCHANGED <<draining, termed, drained, conn, graceOpen, ownerState, lockHolder,
                             leaseHolder, leaseRel, acquisition, claim, relStage, lossSeen, killSeen>>

\* ---- Shutdown path ----
Term(p) == /\ Running(p) /\ ~termed[p]
           /\ (p = Old => (~StopFirst => (phase[New] # "off"
                   /\ (WaitReady => phase[New] \in {"ready", "connected", "exited"}))))
           /\ (p > Old => everConn[p])
           /\ termed' = Set(termed, p, TRUE)
           /\ draining' = Set(draining, p, TRUE)
           /\ drained' = Set(drained, p, ~gw[p])
           /\ UNCHANGED <<phase, gw, conn, graceOpen, ownerState, lockHolder, leaseHolder, leaseRel,
                          claim, relStage, acquisition, everConn, lossSeen, killSeen>>

DrainDoneEligible(p) == Running(p) /\ (termed[p] \/ draining[p]) /\ gw[p] /\ ~drained[p]

DrainDone(p) == /\ DrainDoneEligible(p)
                /\ drained' = Set(drained, p, TRUE)
                /\ UNCHANGED <<phase, gw, draining, termed, conn, graceOpen, ownerState, lockHolder,
                               leaseHolder, leaseRel, claim, relStage, acquisition, everConn, lossSeen, killSeen>>

CloseEligible(p) == /\ gw[p] /\ drained[p]
                    /\ (UnlockBeforeClose => (relStage[p] = 2 \/ ~conn[p]))

CloseGw(p) == /\ CloseEligible(p)
              /\ gw' = Set(gw, p, FALSE)
              /\ UNCHANGED <<phase, draining, termed, drained, conn, graceOpen, ownerState, lockHolder,
                             leaseHolder, leaseRel, claim, relStage, acquisition, everConn, lossSeen, killSeen>>

ReleaseEligible(p) == /\ Running(p) /\ termed[p] /\ drained[p] /\ everConn[p]
                      /\ (UnlockBeforeClose \/ ~gw[p])
                      /\ ~Legacy(p) /\ conn[p] /\ ownerState[p] = "ok"
                      /\ lockHolder = p /\ relStage[p] = 0

WriteReleased(p) == /\ ReleaseEligible(p)
                    /\ leaseHolder' = p /\ leaseRel' = TRUE
                    /\ relStage' = Set(relStage, p, 1)
                    /\ UNCHANGED <<phase, gw, draining, termed, drained, conn, graceOpen, ownerState,
                                   lockHolder, claim, acquisition, everConn, lossSeen, killSeen>>

Unlock(p) == /\ relStage[p] = 1 /\ conn[p] /\ lockHolder = p
             /\ lockHolder' = 0
             /\ relStage' = Set(relStage, p, 2)
             /\ UNCHANGED <<phase, gw, draining, termed, drained, conn, graceOpen, ownerState,
                            leaseHolder, leaseRel, claim, acquisition, everConn, lossSeen, killSeen>>

\* Graceful runtime teardown: heartbeat row deleted and owner lock released if the connection is alive.
ExitEligible(p) == /\ Running(p) /\ ~gw[p]
                   /\ (termed[p] \/ ownerState[p] = "lost")
                   /\ (~everConn[p] \/ Legacy(p) \/ relStage[p] = 2
                       \/ ~conn[p] \/ ownerState[p] = "lost")

ExitWith(p, serverGone) ==
           /\ ExitEligible(p)
           /\ phase' = Set(phase, p, "exited")
           /\ graceOpen' = Set(graceOpen, p, IF serverGone /\ conn[p] THEN FALSE ELSE graceOpen[p])
           /\ conn' = (IF serverGone THEN Set(conn, p, FALSE) ELSE conn)
           /\ lockHolder' = (IF serverGone THEN Drop(p) ELSE lockHolder)
           /\ UNCHANGED <<gw, draining, termed, drained, ownerState, leaseHolder, leaseRel, claim,
                          relStage, acquisition, everConn, lossSeen, killSeen>>

Exit(p) == ExitWith(p, TRUE)

\* os._exit after ownership_lost (__main__.py:37–46).
HardExitWith(p, serverGone) ==
               /\ Running(p) /\ ownerState[p] = "lost"
               /\ phase' = Set(phase, p, "exited")
               /\ gw' = Set(gw, p, FALSE)
               /\ conn' = (IF serverGone THEN Set(conn, p, FALSE) ELSE conn)
               /\ lockHolder' = (IF serverGone THEN Drop(p) ELSE lockHolder)
               /\ UNCHANGED <<draining, termed, drained, graceOpen, ownerState, leaseHolder, leaseRel,
                              claim, relStage, acquisition, everConn, lossSeen, killSeen>>

HardExit(p) == HardExitWith(p, TRUE)

\* docker stop timeout (95 s) then SIGKILL (`--timeout 95` in scripts/ci/refresh_workers.sh).
KillWith(p, serverGone) ==
           /\ AllowKill /\ ~killSeen /\ Running(p) /\ termed[p]
           /\ phase' = Set(phase, p, "exited")
           /\ gw' = Set(gw, p, FALSE)
           /\ conn' = (IF serverGone THEN Set(conn, p, FALSE) ELSE conn)
           /\ lockHolder' = (IF serverGone THEN Drop(p) ELSE lockHolder)
           /\ killSeen' = TRUE
           /\ UNCHANGED <<draining, termed, drained, graceOpen, ownerState, leaseHolder, leaseRel,
                          claim, relStage, acquisition, everConn, lossSeen>>

Kill(p) == KillWith(p, TRUE)

\* ---- Owner connection loss on a connected process (runtime.py:130-166) ----
ConnLoss(p) == /\ AllowLoss /\ ~lossSeen /\ Running(p) /\ gw[p] /\ conn[p]
               /\ conn' = Set(conn, p, FALSE)
               /\ lockHolder' = Drop(p)
               /\ lossSeen' = TRUE
               /\ UNCHANGED <<phase, gw, draining, termed, drained, graceOpen, ownerState, leaseHolder,
                              leaseRel, claim, relStage, acquisition, everConn, killSeen>>

Probe(p) == /\ Running(p) /\ ownerState[p] = "ok" /\ ~conn[p]
            /\ ownerState' = Set(ownerState, p, "retry")
            /\ UNCHANGED <<phase, gw, draining, termed, drained, conn, graceOpen, lockHolder,
                           leaseHolder, leaseRel, claim, relStage, acquisition, everConn, lossSeen, killSeen>>

\* The acquisition advance commits before the replacement retakes the gateway lock.
\* discord_gateway_lease.py:157–188 and runtime.py:105–122.
AcquireOwner(p) == /\ Running(p) /\ ownerState[p] = "retry" /\ graceOpen[p]
                   /\ conn' = Set(conn, p, TRUE)
                   /\ ownerState' = Set(ownerState, p, "owner_locked")
                   /\ UNCHANGED <<phase, gw, draining, termed, drained, graceOpen, lockHolder,
                                  leaseHolder, leaseRel, claim, relStage, acquisition, everConn, lossSeen, killSeen>>

RecoveryLeaseMatches(p) == leaseHolder = p /\ ~leaseRel

AdvanceAcquisition(p) == /\ ownerState[p] = "owner_locked" /\ ~Legacy(p)
                         /\ RecoveryLeaseMatches(p) /\ acquisition[p] = 1
                         /\ acquisition' = Set(acquisition, p, 2)
                         /\ ownerState' = Set(ownerState, p, "advanced")
                         /\ UNCHANGED <<phase, gw, draining, termed, drained, conn, graceOpen,
                                        lockHolder, leaseHolder, leaseRel, claim, relStage,
                                        everConn, lossSeen, killSeen>>

Retake(p) == /\ ownerState[p] = "advanced" /\ conn[p] /\ lockHolder = 0
             /\ lockHolder' = p
             /\ ownerState' = Set(ownerState, p, "retaken")
             /\ UNCHANGED <<phase, gw, draining, termed, drained, conn, graceOpen, leaseHolder,
                            leaseRel, claim, relStage, acquisition, everConn, lossSeen, killSeen>>

Revalidate(p) == /\ ownerState[p] = "retaken" /\ conn[p] /\ lockHolder = p
                 /\ RecoveryLeaseMatches(p) /\ acquisition[p] = 2
                 /\ ownerState' = Set(ownerState, p, "revalidated")
                 /\ UNCHANGED <<phase, gw, draining, termed, drained, conn, graceOpen, lockHolder,
                                leaseHolder, leaseRel, claim, relStage, acquisition, everConn, lossSeen, killSeen>>

Recover(p) == /\ conn[p]
              /\ (ownerState[p] = "revalidated" \/ (Legacy(p) /\ ownerState[p] = "owner_locked"))
              /\ ownerState' = Set(ownerState, p, "ok")
              /\ UNCHANGED <<phase, gw, draining, termed, drained, conn, graceOpen, lockHolder,
                             leaseHolder, leaseRel, claim, relStage, acquisition, everConn, lossSeen, killSeen>>

RecoveryFailed(p) == /\ \/ (ownerState[p] = "owner_locked" /\ ~Legacy(p) /\ ~RecoveryLeaseMatches(p))
                        \/ (ownerState[p] = "advanced" /\ lockHolder # 0)
                        \/ (ownerState[p] = "retaken" /\ ~RecoveryLeaseMatches(p))
                     /\ ownerState' = Set(ownerState, p, "failed")
                     /\ conn' = Set(conn, p, FALSE)
                     /\ lockHolder' = Drop(p)
                     /\ UNCHANGED <<phase, gw, draining, termed, drained, graceOpen, leaseHolder,
                                    leaseRel, claim, relStage, acquisition, everConn, lossSeen, killSeen>>

GiveUp(p) == /\ Running(p) /\ ownerState[p] \in {"retry", "failed"}
             /\ ownerState' = Set(ownerState, p, "lost")
             /\ draining' = Set(draining, p, TRUE)
             /\ UNCHANGED <<phase, gw, termed, drained, conn, graceOpen, lockHolder, leaseHolder,
                            leaseRel, claim, relStage, acquisition, everConn, lossSeen, killSeen>>

\* Heartbeat age passes OWNER_LOSS_GRACE_S. Sound only because the holder stops within it (assumption A5).
GraceElapsed(p) == /\ graceOpen[p] /\ ~conn[p] /\ (ShortGrace \/ phase[p] = "exited")
                   /\ graceOpen' = Set(graceOpen, p, FALSE)
                   /\ UNCHANGED <<phase, gw, draining, termed, drained, conn, ownerState, lockHolder,
                                  leaseHolder, leaseRel, claim, relStage, acquisition, everConn, lossSeen, killSeen>>

Next == \E p \in Procs :
          \/ StartNew(p) \/ Build(p) \/ PollLock(p) \/ ReadLease(p) \/ Recheck(p) \/ Take(p)
          \/ Connect(p) \/ Term(p) \/ DrainDone(p) \/ CloseGw(p) \/ WriteReleased(p) \/ Unlock(p)
          \/ Exit(p) \/ HardExit(p) \/ Kill(p) \/ ConnLoss(p) \/ Probe(p)
          \/ AcquireOwner(p) \/ AdvanceAcquisition(p) \/ Retake(p) \/ Revalidate(p)
          \/ Recover(p) \/ RecoveryFailed(p)
          \/ GiveUp(p) \/ GraceElapsed(p)

Spec == Init /\ [][Next]_vars

\* Weak fairness on every protocol step and on the deploy's SIGTERM to Old; the
\* unclean events (loss, kill) are bounded to one each and stay unfair.
Fair == /\ \A p \in Procs : WF_vars(StartNew(p) \/ Build(p) \/ PollLock(p) \/ ReadLease(p) \/ Recheck(p)
                                   \/ Take(p) \/ Connect(p) \/ DrainDone(p) \/ CloseGw(p)
                                   \/ WriteReleased(p) \/ Unlock(p) \/ Exit(p) \/ HardExit(p)
                                   \/ Probe(p) \/ AcquireOwner(p) \/ AdvanceAcquisition(p) \/ Retake(p)
                                   \/ Revalidate(p) \/ Recover(p) \/ RecoveryFailed(p)
                                   \/ GiveUp(p) \/ GraceElapsed(p))
        /\ WF_vars(Term(Old))
FairSpec == Spec /\ Fair

\* ---- Properties ----
TypeOK == /\ phase \in [Procs -> {"off", "building", "ready", "connected", "exited"}]
          /\ lockHolder \in Procs \cup {0}
          /\ leaseHolder \in Procs \cup {0}
          /\ acquisition \in [Procs -> 0..2]

\* (a) never two processes on the gateway at once
AtMostOneHandler == Cardinality({p \in Procs : gw[p]}) <= 1
\* weaker: never two processes accepting new work (a draining process rejects new mentions, bot.py:809)
AtMostOneAccepting == Cardinality({p \in Procs : gw[p] /\ ~draining[p]}) <= 1

\* (b) graceful run: once Old has closed and nobody is connected, New has already built its runtime
GapBounded == (~lossSeen /\ ~killSeen /\ (\A p \in Procs : ~gw[p]) /\ ~everConn[New])
                 => phase[New] = "ready"

\* witnesses: each is meant to be violated
NoUncleanHandover == ~(lossSeen /\ everConn[New])
NoKillHandover == ~(killSeen /\ everConn[New])
NoRecovery ==
    ~( /\ lossSeen
       /\ acquisition[Old] = 2
       /\ ownerState[Old] = "ok"
       /\ Running(Old) /\ gw[Old] /\ conn[Old]
       /\ lockHolder = Old /\ leaseHolder = Old /\ ~leaseRel )
NoWaiting == claim[New] # "wait"

NewEventuallyConnects == <>(everConn[New])
==========================================================================
