-------------------- MODULE PrivacyDelete --------------------
EXTENDS Naturals

\* DoneMark: `finish_work` also waits for the mark that Anthropic's step sets after a complete
\* listing. FALSE is the code before the mark, where either step could clear the row once no
\* key held anything: before the listing, nothing is held.
\* OaiFinishAtomic: removing the last OpenAI entry calls `finish_work` in the same transaction,
\* and the sweep finishes a row that is already complete. FALSE is the code before that: the
\* call came in a second transaction, so a crash between them stranded the row.
CONSTANTS DurableCommit, DoneMark, OaiFinishAtomic
VARIABLES phase, queued, pending, gone, live, crashed, failures,
          oaiSaved, oaiGone, oaiFails, sessionsDone, finished, fin
vars == <<phase, queued, pending, gone, live, crashed, failures,
          oaiSaved, oaiGone, oaiFails, sessionsDone, finished, fin>>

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
    /\ sessionsDone = FALSE
    /\ finished = FALSE
    /\ fin = FALSE

\* The local purge and queue insert share one database transaction.
CommitLocal ==
    /\ phase = "before"
    /\ phase' = "local"
    /\ queued' = DurableCommit
    /\ oaiSaved' = DurableCommit
    /\ UNCHANGED <<pending, gone, live, crashed, failures, oaiGone, oaiFails, sessionsDone, finished, fin>>

\* Death can also happen after MA deletion or after its local acknowledgement.
Crash ==
    /\ phase # "before" /\ ~finished /\ ~crashed /\ live
    /\ live' = FALSE
    /\ fin' = FALSE
    /\ crashed' = TRUE
    /\ phase' = "local"
    /\ UNCHANGED <<queued, pending, gone, failures, oaiSaved, oaiGone, oaiFails, sessionsDone, finished>>

Restart ==
    /\ ~live
    /\ live' = TRUE
    /\ UNCHANGED <<phase, queued, pending, gone, crashed, failures, oaiSaved, oaiGone, oaiFails, sessionsDone, finished, fin>>

EnumerationFailure ==
    /\ phase = "local" /\ queued /\ live /\ failures = 0
    /\ failures' = 1
    /\ UNCHANGED <<phase, queued, pending, gone, live, crashed, oaiSaved, oaiGone, oaiFails, sessionsDone, finished, fin>>

Enumerate ==
    /\ phase = "local" /\ queued /\ live
    /\ ~sessionsDone  \* the sweep skips conversations already marked done
    /\ phase' = "found"
    /\ UNCHANGED <<queued, pending, gone, live, crashed, failures, oaiSaved, oaiGone, oaiFails, sessionsDone, finished, fin>>

Remember ==
    /\ phase = "found" /\ live /\ ~gone
    /\ pending' = TRUE
    /\ phase' = "deleting"
    /\ UNCHANGED <<queued, gone, live, crashed, failures, oaiSaved, oaiGone, oaiFails, sessionsDone, finished, fin>>

\* A saved ID is retried after a crash; MA's 404 is treated as success.
RetryPending ==
    /\ phase = "found" /\ live /\ pending
    /\ phase' = "deleting"
    /\ UNCHANGED <<queued, pending, gone, live, crashed, failures, oaiSaved, oaiGone, oaiFails, sessionsDone, finished, fin>>

\* After acknowledgement, re-enumeration sees no live session.
NoSessions ==
    /\ phase = "found" /\ live /\ gone /\ ~pending
    /\ phase' = "acknowledged"
    /\ UNCHANGED <<queued, pending, gone, live, crashed, failures, oaiSaved, oaiGone, oaiFails, sessionsDone, finished, fin>>

DeleteFailure ==
    /\ phase = "deleting" /\ live /\ failures = 0
    /\ failures' = 1
    /\ phase' = "local"
    /\ UNCHANGED <<queued, pending, gone, live, crashed, oaiSaved, oaiGone, oaiFails, sessionsDone, finished, fin>>

DeleteSuccess ==
    /\ phase = "deleting" /\ live
    /\ gone' = TRUE
    /\ phase' = "deleted"
    /\ UNCHANGED <<queued, pending, live, crashed, failures, oaiSaved, oaiGone, oaiFails, sessionsDone, finished, fin>>

Acknowledge ==
    /\ phase = "deleted" /\ live
    /\ pending' = FALSE
    /\ phase' = "acknowledged"
    /\ UNCHANGED <<queued, gone, live, crashed, failures, oaiSaved, oaiGone, oaiFails, sessionsDone, finished, fin>>

\* Anthropic's step marks its conversations done after a complete listing with no failure.
\* `set_sessions_gone` calls `finish_work` in the same transaction.
MarkSessionsDone ==
    /\ phase = "acknowledged" /\ live /\ queued /\ gone /\ ~pending
    /\ sessionsDone' = TRUE
    /\ IF ~oaiSaved
          THEN queued' = FALSE /\ finished' = TRUE
          ELSE UNCHANGED <<queued, finished>>
    /\ UNCHANGED <<phase, pending, gone, live, crashed, failures, oaiSaved, oaiGone, oaiFails, fin>>

\* `finish_work`: no key holds anything, and with the mark, the conversations were listed.
\* Without the mark, a row not yet listed holds nothing.
CanFinish == queued /\ ~pending /\ ~oaiSaved /\ (sessionsDone \/ ~DoneMark)

\* The call that came in a second transaction after the last OpenAI entry was removed.
FinishAfterWrite ==
    /\ fin /\ live
    /\ fin' = FALSE
    /\ IF CanFinish THEN queued' = FALSE /\ finished' = TRUE ELSE UNCHANGED <<queued, finished>>
    /\ UNCHANGED <<phase, pending, gone, live, crashed, failures, oaiSaved, oaiGone, oaiFails, sessionsDone>>

\* The sweep finishes a row that is already complete, as no step would find work in it.
SweepFinish ==
    /\ OaiFinishAtomic /\ live /\ CanFinish
    /\ queued' = FALSE /\ finished' = TRUE
    /\ UNCHANGED <<phase, pending, gone, live, crashed, failures, oaiSaved, oaiGone, oaiFails, sessionsDone, fin>>

\* The sweep deletes the OpenAI conversations on its own, whatever happened to the rest.
\* A conversation OpenAI no longer has counts as gone, so a retry after a crash is the same step.
OaiDeleteFailure ==
    /\ phase # "before" /\ live /\ oaiSaved /\ ~oaiGone /\ oaiFails = 0
    /\ oaiFails' = 1
    /\ UNCHANGED <<phase, queued, pending, gone, live, crashed, failures, oaiSaved, oaiGone, sessionsDone, finished, fin>>

OaiDelete ==
    /\ phase # "before" /\ live /\ oaiSaved /\ ~oaiGone
    /\ oaiGone' = TRUE
    /\ UNCHANGED <<phase, queued, pending, gone, live, crashed, failures, oaiSaved, oaiFails, sessionsDone, finished, fin>>

OaiAcknowledge ==
    /\ phase # "before" /\ live /\ oaiSaved /\ oaiGone
    /\ oaiSaved' = FALSE
    /\ IF OaiFinishAtomic
          THEN /\ IF queued /\ ~pending /\ (sessionsDone \/ ~DoneMark)
                     THEN queued' = FALSE /\ finished' = TRUE
                     ELSE UNCHANGED <<queued, finished>>
               /\ UNCHANGED fin
          ELSE /\ fin' = TRUE
               /\ UNCHANGED <<queued, finished>>
    /\ UNCHANGED <<phase, pending, gone, live, crashed, failures, oaiGone, oaiFails, sessionsDone>>

Next == CommitLocal \/ Crash \/ Restart \/ EnumerationFailure \/ Enumerate
        \/ Remember \/ RetryPending \/ NoSessions \/ DeleteFailure
        \/ DeleteSuccess \/ Acknowledge \/ MarkSessionsDone
        \/ FinishAfterWrite \/ SweepFinish
        \/ OaiDeleteFailure \/ OaiDelete \/ OaiAcknowledge
Spec == Init /\ [][Next]_vars
Progress == Spec /\ WF_vars(CommitLocal) /\ WF_vars(Restart)
            /\ WF_vars(Enumerate) /\ WF_vars(Remember)
            /\ WF_vars(RetryPending) /\ WF_vars(NoSessions)
            /\ WF_vars(DeleteSuccess) /\ WF_vars(Acknowledge) /\ WF_vars(MarkSessionsDone)
            /\ WF_vars(FinishAfterWrite) /\ WF_vars(SweepFinish)
            /\ WF_vars(OaiDelete) /\ WF_vars(OaiAcknowledge)

TypeOK ==
    /\ phase \in {"before", "local", "found", "deleting", "deleted", "acknowledged"}
    /\ queued \in BOOLEAN /\ pending \in BOOLEAN /\ gone \in BOOLEAN
    /\ live \in BOOLEAN /\ crashed \in BOOLEAN /\ failures \in 0..1
    /\ oaiSaved \in BOOLEAN /\ oaiGone \in BOOLEAN /\ oaiFails \in 0..1
    /\ sessionsDone \in BOOLEAN /\ finished \in BOOLEAN /\ fin \in BOOLEAN

LocalDeletionTracked ==
    /\ (phase # "before" /\ ~gone) => queued
    /\ (phase # "before" /\ ~oaiGone) => (queued /\ oaiSaved)
NoPrematureFinish == finished => (gone /\ oaiGone)
\* Everything is deleted and the row is finished, whatever crashed on the way.
EventuallyFinished == <>(gone /\ oaiGone /\ finished)
===============================================================
