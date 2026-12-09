------------------------------ MODULE Lifecycle ------------------------------
EXTENDS Integers, FiniteSets, TLC

(***************************************************************************)
(* A copied source's lifecycle against the copy's lease: retire, resume,    *)
(* purge, publish, a reader and two workers. Two days; each has a version  *)
(* in Discord.                                                              *)
(*                                                                          *)
(* `life` is the source's state (`data.sources.publication`): started       *)
(* (copying), published, retired, purging, purged. `lgen` is the lifecycle  *)
(* generation (`data.sources.lifecycle_gen`); it only goes up. `epoch` and  *)
(* `holder` are the lease (`data.source_work.lease_epoch`). A worker takes  *)
(* the lease, reads a day (its version in Discord at that moment), then     *)
(* writes it under the fence. A write that lands while the source is        *)
(* retired, purging or purged, or by a worker that took its lease before a  *)
(* retire, even once the source is resumed, is `bad`; one that stores an    *)
(* older version than is stored is `staleOver`. `owed` is the set of days   *)
(* a mark or a copy from the start still owes: the worker reads only those. *)
(* A purge deletes stored days one at a time (a batch of one); its state is *)
(* durable, so a retry continues it.                                        *)
(*                                                                          *)
(* Which rooms a published source shows, and that a resumed one shows no    *)
(* word changed while it was retired, is the reader's contract              *)
(* (`formal/data_copy/ReadReady.tla`, `NoUnmarkedSeen`); here publication   *)
(* is only the lifecycle's word.                                            *)
(*                                                                          *)
(* The design: the lease number moves at retire, take and fence check the   *)
(* state, the generation is not in the fence, and every other flag is TRUE. *)
(* Rejected designs, as constants:                                          *)
(*   RetireInvalidatesLease = FALSE   retire leaves the lease number        *)
(*   TakeChecksLife = FALSE           the lease is taken with no state check *)
(*   FenceChecksLife = FALSE          the fence checks the lease alone       *)
(*   FenceChecksGen = TRUE            the generation is checked in the fence *)
(*                                    (not the design: it adds nothing)     *)
(*   PurgeTerminal = FALSE            resume is allowed from purging         *)
(*   PublishChecksLife = FALSE        publish's UPDATE has no state guard    *)
(*   ConfirmGen = FALSE               purge checks the state, not the        *)
(*                                    generation the operator was shown      *)
(*   ReadChecksLife = FALSE           a read starts on a retired source      *)
(*   ExpireOnlyDead = TRUE (liveness only) a lease lapses only when its      *)
(*                                    holder is gone: a live worker renews it *)
(***************************************************************************)

CONSTANTS MaxVer, MaxOps, MaxEpoch, MaxCrashes, ExpireOnlyDead,
          RetireInvalidatesLease, TakeChecksLife, FenceChecksLife, FenceChecksGen,
          PurgeTerminal, PublishChecksLife, ConfirmGen, ReadChecksLife

Days == {"d1", "d2"}
Workers == {"w1", "w2"}
Live == {"started", "published"}
Dead == {"retired", "purging", "purged"}
NoOne == "none"
Idle == [d |-> "none", v |-> -1]

VARIABLES life, lgen, epoch, holder, disc, stored, owed, pc, wep, wlg, wrd, rd, seen,
          ops, crashes,
          bad, staleOver, readAfterRetire, purgeUnseen, everPurged, purgeResumed

vars == <<life, lgen, epoch, holder, disc, stored, owed, pc, wep, wlg, wrd, rd, seen,
          ops, crashes, bad, staleOver, readAfterRetire, purgeUnseen,
          everPurged, purgeResumed>>

Init ==
  /\ life = "started" /\ lgen = 0 /\ epoch = 0 /\ holder = NoOne
  /\ disc = [d \in Days |-> 0] /\ stored = [d \in Days |-> -1] /\ owed = Days
  /\ pc = [w \in Workers |-> "idle"] /\ wep = [w \in Workers |-> 0]
  /\ wlg = [w \in Workers |-> 0] /\ wrd = [w \in Workers |-> Idle]
  /\ rd = "none" /\ seen = -1 /\ ops = 0 /\ crashes = 0
  /\ bad = FALSE /\ staleOver = FALSE /\ readAfterRetire = FALSE
  /\ purgeUnseen = FALSE /\ everPurged = FALSE /\ purgeResumed = FALSE

Discord(d) ==
  /\ disc[d] < MaxVer
  /\ disc' = [disc EXCEPT ![d] = @ + 1]
  \* the chat process writes a mark for a source that copies; a retired one gets none
  /\ owed' = IF life \in Live THEN owed \cup {d} ELSE owed
  /\ UNCHANGED <<life, lgen, epoch, holder, stored, pc, wep, wlg, wrd, rd, seen, ops, crashes,
                 bad, staleOver, readAfterRetire, purgeUnseen, everPurged, purgeResumed>>

Take(w) ==
  /\ pc[w] = "idle" /\ holder = NoOne /\ epoch < MaxEpoch
  /\ (TakeChecksLife => life \in Live)
  /\ epoch' = epoch + 1 /\ holder' = w
  /\ wep' = [wep EXCEPT ![w] = epoch + 1] /\ wlg' = [wlg EXCEPT ![w] = lgen]
  /\ pc' = [pc EXCEPT ![w] = "leased"]
  /\ UNCHANGED <<life, lgen, disc, stored, owed, wrd, rd, seen, ops, crashes,
                 bad, staleOver, readAfterRetire, purgeUnseen, everPurged, purgeResumed>>

Expire ==
  /\ holder # NoOne /\ (ExpireOnlyDead => pc[holder] = "idle") /\ holder' = NoOne
  /\ UNCHANGED <<life, lgen, epoch, disc, stored, owed, pc, wep, wlg, wrd, rd, seen, ops, crashes,
                 bad, staleOver, readAfterRetire, purgeUnseen, everPurged, purgeResumed>>

Fence(w) ==
  /\ holder = w /\ epoch = wep[w]
  /\ (FenceChecksLife => life \in Live)
  /\ (FenceChecksGen => lgen = wlg[w])

\* A worker that finds its fence failing stops (LeaseLost); it holds nothing.
Lost(w) ==
  /\ pc[w] # "idle" /\ ~Fence(w)
  /\ pc' = [pc EXCEPT ![w] = "idle"] /\ wrd' = [wrd EXCEPT ![w] = Idle]
  /\ UNCHANGED <<life, lgen, epoch, holder, disc, stored, owed, wep, wlg, rd, seen, ops, crashes,
                 bad, staleOver, readAfterRetire, purgeUnseen, everPurged, purgeResumed>>

Crash(w) ==
  /\ pc[w] # "idle" /\ crashes < MaxCrashes
  /\ crashes' = crashes + 1
  /\ pc' = [pc EXCEPT ![w] = "idle"] /\ wrd' = [wrd EXCEPT ![w] = Idle]
  /\ UNCHANGED <<life, lgen, epoch, holder, disc, stored, owed, wep, wlg, rd, seen, ops,
                 bad, staleOver, readAfterRetire, purgeUnseen, everPurged, purgeResumed>>

Read(w, d) ==
  /\ pc[w] = "leased" /\ d \in owed
  /\ pc' = [pc EXCEPT ![w] = "read"] /\ wrd' = [wrd EXCEPT ![w] = [d |-> d, v |-> disc[d]]]
  /\ UNCHANGED <<life, lgen, epoch, holder, disc, stored, owed, wep, wlg, rd, seen, ops, crashes,
                 bad, staleOver, readAfterRetire, purgeUnseen, everPurged, purgeResumed>>

Write(w) ==
  /\ pc[w] = "read" /\ Fence(w)
  /\ LET d == wrd[w].d v == wrd[w].v IN
     /\ stored' = [stored EXCEPT ![d] = v]
     /\ owed' = IF v = disc[d] THEN owed \ {d} ELSE owed
     /\ staleOver' = (staleOver \/ stored[d] > v)
  \* closed now, or the lifecycle moved since the take: a retire came between, resumed or not
  /\ bad' = (bad \/ life \in Dead \/ wlg[w] # lgen)
  /\ pc' = [pc EXCEPT ![w] = "leased"] /\ wrd' = [wrd EXCEPT ![w] = Idle]
  /\ UNCHANGED <<life, lgen, epoch, holder, disc, wep, wlg, rd, seen, ops, crashes,
                 readAfterRetire, purgeUnseen, everPurged, purgeResumed>>

Retire ==
  /\ life \in Live /\ ops < MaxOps
  /\ life' = "retired" /\ lgen' = lgen + 1 /\ ops' = ops + 1
  /\ IF RetireInvalidatesLease
       THEN epoch' = epoch + 1 /\ holder' = NoOne
       ELSE UNCHANGED <<epoch, holder>>
  /\ UNCHANGED <<disc, stored, owed, pc, wep, wlg, wrd, rd, seen, crashes,
                 bad, staleOver, readAfterRetire, purgeUnseen, everPurged, purgeResumed>>

\* Resume copies again from the start: nothing marked what changed while retired.
Resume ==
  /\ (IF PurgeTerminal THEN life = "retired" ELSE life \in {"retired", "purging"})
  /\ ops < MaxOps
  /\ life' = "started" /\ lgen' = lgen + 1 /\ ops' = ops + 1
  /\ owed' = Days
  /\ purgeResumed' = (purgeResumed \/ life = "purging")
  /\ UNCHANGED <<epoch, holder, disc, stored, pc, wep, wlg, wrd, rd, seen, crashes,
                 bad, staleOver, readAfterRetire, purgeUnseen, everPurged>>

\* The operator is shown the retired source, with its generation, and then confirms it.
Confirm ==
  /\ seen' = lgen
  /\ UNCHANGED <<life, lgen, epoch, holder, disc, stored, owed, pc, wep, wlg, wrd, rd, ops, crashes,
                 bad, staleOver, readAfterRetire, purgeUnseen, everPurged, purgeResumed>>

PurgeStart ==
  /\ life = "retired" /\ ops < MaxOps
  /\ (ConfirmGen => seen = lgen)
  /\ purgeUnseen' = (purgeUnseen \/ seen # lgen)
  /\ life' = "purging" /\ lgen' = lgen + 1 /\ ops' = ops + 1
  /\ owed' = {} /\ everPurged' = TRUE
  /\ UNCHANGED <<epoch, holder, disc, stored, pc, wep, wlg, wrd, rd, seen, crashes,
                 bad, staleOver, readAfterRetire, purgeResumed>>

PurgeBatch(d) ==
  /\ life = "purging" /\ stored[d] # -1
  /\ stored' = [stored EXCEPT ![d] = -1]
  /\ UNCHANGED <<life, lgen, epoch, holder, disc, owed, pc, wep, wlg, wrd, rd, seen, ops, crashes,
                 bad, staleOver, readAfterRetire, purgeUnseen, everPurged, purgeResumed>>

PurgeDone ==
  /\ life = "purging" /\ \A d \in Days : stored[d] = -1
  /\ life' = "purged"
  /\ UNCHANGED <<lgen, epoch, holder, disc, stored, owed, pc, wep, wlg, wrd, rd, seen, ops, crashes,
                 bad, staleOver, readAfterRetire, purgeUnseen, everPurged, purgeResumed>>

\* Publication is the lifecycle's word only: each room then reads once its own copy has ended.
Publish ==
  /\ (PublishChecksLife => life = "started")
  /\ life # "published"
  /\ life' = "published"
  /\ UNCHANGED <<lgen, epoch, holder, disc, stored, owed, pc, wep, wlg, wrd, rd, seen, ops, crashes,
                 bad, staleOver, readAfterRetire, purgeUnseen, everPurged, purgeResumed>>

ReadStart ==
  /\ rd = "none" /\ (ReadChecksLife => life = "published")
  /\ rd' = "open" /\ readAfterRetire' = (readAfterRetire \/ life # "published")
  /\ UNCHANGED <<life, lgen, epoch, holder, disc, stored, owed, pc, wep, wlg, wrd, seen, ops, crashes,
                 bad, staleOver, purgeUnseen, everPurged, purgeResumed>>

ReadFinish ==
  /\ rd = "open" /\ rd' = "none"
  /\ UNCHANGED <<life, lgen, epoch, holder, disc, stored, owed, pc, wep, wlg, wrd, seen, ops, crashes,
                 bad, staleOver, readAfterRetire, purgeUnseen, everPurged, purgeResumed>>

Next ==
  \/ \E d \in Days : Discord(d)
  \/ \E w \in Workers : Take(w) \/ Lost(w) \/ Crash(w) \/ Write(w) \/ \E d \in Days : Read(w, d)
  \/ Expire \/ Retire \/ Resume \/ Confirm \/ PurgeStart \/ PurgeDone \/ Publish
  \/ \E d \in Days : PurgeBatch(d)
  \/ ReadStart \/ ReadFinish

Spec == Init /\ [][Next]_vars

\* Liveness assumptions: a live worker keeps running; the operator's retry of a purge keeps
\* going until it is done; a worker that lost its lease stops; the lease expires.
Fair ==
  /\ \A w \in Workers : WF_vars(Take(w)) /\ WF_vars(Write(w)) /\ WF_vars(Lost(w))
                        /\ \A d \in Days : WF_vars(Read(w, d))
  /\ WF_vars(Expire) /\ WF_vars(Publish)
  /\ \A d \in Days : WF_vars(PurgeBatch(d))
  /\ WF_vars(PurgeDone)
LiveSpec == Spec /\ Fair

TypeOK ==
  /\ life \in Live \cup Dead /\ holder \in Workers \cup {NoOne}
  /\ stored \in [Days -> -1..MaxVer] /\ owed \subseteq Days

\* ---- the invariants -----------------------------------------------------------------
NoWriteAfterRetireOrPurge == ~bad
PurgedIsEmpty == life = "purged" => \A d \in Days : stored[d] = -1
PurgeCannotRepublish == everPurged => life \in {"purging", "purged"}
PurgeIsTerminal == ~purgeResumed
NoStaleOverwrite == ~staleOver
ReadsStartOnlyWhenReadable == ~readAfterRetire
PurgeOfWhatWasShown == ~purgeUnseen
\* witness: an authorised read may finish after retire (the read's narrow promise)
ReadSpansRetire == ~(rd = "open" /\ life = "retired")

\* ---- liveness -------------------------------------------------------------------------
PurgeCompletes == (life = "purging") ~> (life = "purged")
CanRepublish == (life = "started" /\ ops = MaxOps) ~> (life = "published")
=============================================================================
