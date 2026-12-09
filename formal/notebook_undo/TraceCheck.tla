------------------------------ MODULE TraceCheck ------------------------------
(* Replays real runs of the notebook host (apps/notebook-host/tests/         *)
(* test_take_back.py) through NotebookUndo. Each run is a sequence of the    *)
(* model's steps with what the host answered, recorded where the host makes *)
(* them. A step the model does not allow, or an answer it does not give,    *)
(* leaves the run stuck: TLC reports a deadlock at that run (k) and step     *)
(* (i). No deadlock: every run accepted.                                     *)
EXTENDS NotebookUndo, Sequences

CONSTANT Traces

VARIABLES k, i
tvars == <<vars, k, i>>

E == Traces[k][i]
Stay == UNCHANGED vars
Daimon == <<pubRow, undoRow, pph, pans, told, adminPub, adminDel, hcrash, dcrash,
            committed1, prunedLive, lostEarlier, dlate, lostAnswer, lateSettle>>

Step ==
    CASE E.a = "Admit" -> Admit(E.t)
      [] E.a = "CommitStart" -> CommitStart(E.t)
      [] E.a = "CommitSwap" -> CommitSwap(E.t)
      [] E.a = "CommitEnd" -> CommitEnd(E.t)
      [] E.a = "CommitFail" -> CommitFail(E.t)
      [] E.a = "CommitReject" -> CommitReject(E.t)
      [] E.a = "AdminPublish" -> AdminPublish
      [] E.a = "AdminDelete" -> AdminDelete
      [] E.a = "LazyStart" -> LazyStart
      [] E.a = "Restart" -> Restart
      [] E.a = "Expire" -> Expire(E.t)
      [] E.a = "Age" -> Age(E.t)
      [] E.a = "Forget" -> Forget(E.t)
      [] E.a = "DataAdmit" -> DataAdmit
      [] E.a = "DataWrite" -> DataWrite /\ dup' = E.r
      [] E.a = "DExpire" -> DExpire
      [] E.a = "TakeBack" -> TakeBackAnswer = E.ans /\ HostTakeBack /\ UNCHANGED Daimon
      [] E.a = "TakeBackCut" -> TakeBackAnswer = E.ans /\ HostTakeBackCut
                                /\ UNCHANGED <<pubRow, undoRow, pph, pans, told, adminPub,
                                               adminDel, dcrash, committed1, prunedLive,
                                               dlate, lostAnswer, lateSettle>>
      [] E.a = "Ack" -> HostAck
      [] E.a = "Says" -> lock = None /\ HostSays = E.s /\ Stay
      [] E.a = "See" -> (IF E.g = "none" THEN Visible = {} ELSE Visible = {E.g}) /\ Stay

TInit == Init /\ k \in DOMAIN Traces /\ i = 1
TNext ==
    \/ i <= Len(Traces[k]) /\ Step /\ i' = i + 1 /\ UNCHANGED k
    \/ i > Len(Traces[k]) /\ UNCHANGED tvars
TSpec == TInit /\ [][TNext]_tvars
===============================================================================
