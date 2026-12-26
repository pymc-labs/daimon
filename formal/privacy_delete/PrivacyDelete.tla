-------------------- MODULE PrivacyDelete --------------------
EXTENDS Naturals

CONSTANT DurableCommit
VARIABLES phase, queued, pending, gone, live, crashed, failures,
          oaiSaved, oaiGone, oaiFails
vars == <<phase, queued, pending, gone, live, crashed, failures,
          oaiSaved, oaiGone, oaiFails>>

\* The conversations kept at OpenAI: `oaiSaved` is their entry in the work item's JSON map,
\* written in the local transaction itself; `oaiGone` is OpenAI no longer having them.

Init ==
    /\ phase = "before"
    /\ queued = FALSE
    /\ pending = FALSE
    /\ gone = FALSE
    /\ live = TRUE
    /\ crashed = FALSE
    /\ failures = 0
    /\ oaiSaved = FALSE
    /\ oaiGone = FALSE
    /\ oaiFails = 0

\* The local purge and queue insert share one database transaction.
CommitLocal ==
    /\ phase = "before"
    /\ phase' = "local"
    /\ queued' = DurableCommit
    /\ oaiSaved' = DurableCommit
    /\ UNCHANGED <<pending, gone, live, crashed, failures, oaiGone, oaiFails>>

\* Death can also happen after MA deletion or after its local acknowledgement.
Crash ==
    /\ phase # "before" /\ phase # "done" /\ ~crashed /\ live
    /\ live' = FALSE
    /\ crashed' = TRUE
    /\ phase' = "local"
    /\ UNCHANGED <<queued, pending, gone, failures, oaiSaved, oaiGone, oaiFails>>

Restart ==
    /\ ~live
    /\ live' = TRUE
    /\ UNCHANGED <<phase, queued, pending, gone, crashed, failures, oaiSaved, oaiGone, oaiFails>>

EnumerationFailure ==
    /\ phase = "local" /\ queued /\ live /\ failures = 0
    /\ failures' = 1
    /\ UNCHANGED <<phase, queued, pending, gone, live, crashed, oaiSaved, oaiGone, oaiFails>>

Enumerate ==
    /\ phase = "local" /\ queued /\ live
    /\ phase' = "found"
    /\ UNCHANGED <<queued, pending, gone, live, crashed, failures, oaiSaved, oaiGone, oaiFails>>

Remember ==
    /\ phase = "found" /\ live /\ ~gone
    /\ pending' = TRUE
    /\ phase' = "deleting"
    /\ UNCHANGED <<queued, gone, live, crashed, failures, oaiSaved, oaiGone, oaiFails>>

\* A saved ID is retried after a crash; MA's 404 is treated as success.
RetryPending ==
    /\ phase = "found" /\ live /\ pending
    /\ phase' = "deleting"
    /\ UNCHANGED <<queued, pending, gone, live, crashed, failures, oaiSaved, oaiGone, oaiFails>>

\* After acknowledgement, re-enumeration sees no live session.
NoSessions ==
    /\ phase = "found" /\ live /\ gone /\ ~pending
    /\ phase' = "acknowledged"
    /\ UNCHANGED <<queued, pending, gone, live, crashed, failures, oaiSaved, oaiGone, oaiFails>>

DeleteFailure ==
    /\ phase = "deleting" /\ live /\ failures = 0
    /\ failures' = 1
    /\ phase' = "local"
    /\ UNCHANGED <<queued, pending, gone, live, crashed, oaiSaved, oaiGone, oaiFails>>

DeleteSuccess ==
    /\ phase = "deleting" /\ live
    /\ gone' = TRUE
    /\ phase' = "deleted"
    /\ UNCHANGED <<queued, pending, live, crashed, failures, oaiSaved, oaiGone, oaiFails>>

Acknowledge ==
    /\ phase = "deleted" /\ live
    /\ pending' = FALSE
    /\ phase' = "acknowledged"
    /\ UNCHANGED <<queued, gone, live, crashed, failures, oaiSaved, oaiGone, oaiFails>>

Finish ==
    /\ phase = "acknowledged" /\ live /\ gone /\ ~pending
    /\ oaiGone /\ ~oaiSaved
    /\ queued' = FALSE
    /\ phase' = "done"
    /\ UNCHANGED <<pending, gone, live, crashed, failures, oaiSaved, oaiGone, oaiFails>>

\* The sweep deletes the OpenAI conversations on its own, whatever happened to the rest.
\* A conversation OpenAI no longer has counts as gone, so a retry after a crash is the same step.
OaiDeleteFailure ==
    /\ phase # "before" /\ live /\ oaiSaved /\ ~oaiGone /\ oaiFails = 0
    /\ oaiFails' = 1
    /\ UNCHANGED <<phase, queued, pending, gone, live, crashed, failures, oaiSaved, oaiGone>>

OaiDelete ==
    /\ phase # "before" /\ live /\ oaiSaved /\ ~oaiGone
    /\ oaiGone' = TRUE
    /\ UNCHANGED <<phase, queued, pending, gone, live, crashed, failures, oaiSaved, oaiFails>>

OaiAcknowledge ==
    /\ phase # "before" /\ live /\ oaiSaved /\ oaiGone
    /\ oaiSaved' = FALSE
    /\ UNCHANGED <<phase, queued, pending, gone, live, crashed, failures, oaiGone, oaiFails>>

Next == CommitLocal \/ Crash \/ Restart \/ EnumerationFailure \/ Enumerate
        \/ Remember \/ RetryPending \/ NoSessions \/ DeleteFailure
        \/ DeleteSuccess \/ Acknowledge \/ Finish
        \/ OaiDeleteFailure \/ OaiDelete \/ OaiAcknowledge
Spec == Init /\ [][Next]_vars
Progress == Spec /\ WF_vars(CommitLocal) /\ WF_vars(Restart)
            /\ WF_vars(Enumerate) /\ WF_vars(Remember)
            /\ WF_vars(RetryPending) /\ WF_vars(NoSessions)
            /\ WF_vars(DeleteSuccess) /\ WF_vars(Acknowledge) /\ WF_vars(Finish)
            /\ WF_vars(OaiDelete) /\ WF_vars(OaiAcknowledge)

TypeOK ==
    /\ phase \in {"before", "local", "found", "deleting", "deleted", "acknowledged", "done"}
    /\ queued \in BOOLEAN /\ pending \in BOOLEAN /\ gone \in BOOLEAN
    /\ live \in BOOLEAN /\ crashed \in BOOLEAN /\ failures \in 0..1
    /\ oaiSaved \in BOOLEAN /\ oaiGone \in BOOLEAN /\ oaiFails \in 0..1

LocalDeletionTracked ==
    /\ (phase # "before" /\ ~gone) => queued
    /\ (phase # "before" /\ ~oaiGone) => (queued /\ oaiSaved)
NoPrematureFinish == (phase = "done") => (gone /\ oaiGone)
EventuallyGone == <>(gone /\ oaiGone)
===============================================================
