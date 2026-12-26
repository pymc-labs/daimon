------------------------------ MODULE VaultSlot ------------------------------
(***************************************************************************)
(* One person's per-(account, agent) MA vault and the credential slot for   *)
(* one external MCP server URL X. MA keeps at most one credential per URL   *)
(* in a vault: a second create at X is a 409, and update/delete of an id    *)
(* that is gone is a 404. Writers:                                          *)
(*   Ensure  - ensure_agent_mcp_vault get-or-create (advisory lock, SYNC-01)*)
(*   Mirror  - mirror_credentials_into_vault: the agent's shared token for X*)
(*             (every turn; under the lock since #239). It reads the stored *)
(*             token under that lock; when none is stored it deletes the    *)
(*             stamped copy (mirror_grants_into_vault)                      *)
(*   OAuth   - mirror_grants_into_vault, a person's own sign-in for X:      *)
(*             list, delete whatever holds X, create mcp_oauth              *)
(*   Remove  - the stored token goes, as when its server becomes a          *)
(*             connection. The model also clears the copy at once; the code *)
(*             leaves that to the next mirror                               *)
(* Each MA call is one atomic step; list results are snapshots.             *)
(*                                                                         *)
(* Source: packages/core/daimon/core/mcp_vault.py,                          *)
(* packages/core/daimon/core/agent_mcp_credentials.py.                      *)
(***************************************************************************)
EXTENDS Naturals, TLC

CONSTANTS
    EnsureActors,       \* concurrent session creates bootstrapping the vault
    Mirrors,            \* concurrent mirrors of the agent's shared token
    WithOAuth,          \* a consumed OAuth callback writes its grant
    InitSlot,           \* "empty" | "static_old" | "static_new" | "oauth", or "any":
                        \* each of these and "static_unstamped", a copy from before stamps
    VaultLock,          \* 2cbe69e: get-or-create under pg_advisory_xact_lock
    MirrorSkipsGrant,   \* 39450e8: a URL held by an mcp_oauth grant is left alone
    MirrorCatches409,   \* 39450e8: a create that loses to a concurrent writer is fine
    RotateInPlace,      \* dc2d866: a stale stamp is updated in place
    MirrorRetries404,   \* #230 (merged): an update whose id vanished re-reads the slot
    OAuthRetries,       \* #230 (merged): the grant write re-reads and replaces on 404/409
    OAuthLocked,        \* #239 (merged): grant write and mirror under the vault lock
    MaxTries,
    WithRemoval,        \* someone removes the agent's shared token for X
    Refusable,          \* what MA may refuse a removal, or a mirror's delete: "list", "delete"
    MirrorDropsCopy     \* the mirror deletes a stamped copy whose stored token is gone

None == "none"
DbVer == "new"   \* the agent's stored token (agent_mcp_credentials.updated_at), while stored
Slot(k, v, i) == [kind |-> k, ver |-> v, id |-> i]
InitialSlot ==
    CASE InitSlot = "empty" -> Slot("empty", "na", 0)
      [] InitSlot = "static_old" -> Slot("static", "old", 1)
      [] InitSlot = "static_new" -> Slot("static", "new", 1)
      [] InitSlot = "oauth" -> Slot("oauth", "na", 1)
InitialSlots ==
    IF InitSlot = "any"
       THEN {Slot("empty", "na", 0), Slot("static", "old", 1), Slot("static", "new", 1),
             Slot("static", "unstamped", 1), Slot("oauth", "na", 1)}
       ELSE {InitialSlot}
Stamped(s) == s.kind = "static" /\ s.ver # "unstamped"
Actors == EnsureActors \cup Mirrors \cup {"oauth", "removal"}

VARIABLES
    vaults,    \* vaults carrying this (account, agent)'s display name
    slot,      \* credential at X in the canonical vault
    nextId,
    lock,      \* holder of the per-(account, agent) advisory lock
    pcE, snapE,
    pcM, snapM, doneSlot,
    pcO, snapO, tries,
    row,       \* the agent's stored token for X: "stored" | "gone"
    rowM,      \* what each mirror read of it
    pcR, snapR,
    answer     \* what the removal tells the person: "clear" | "wait" | "may_remain"

removal == <<row, pcR, snapR, answer>>
vars == <<vaults, slot, nextId, lock, pcE, snapE, pcM, snapM, doneSlot, pcO, snapO, tries,
          removal, rowM>>

Init ==
    /\ vaults = IF EnsureActors = {} THEN 1 ELSE 0
    /\ slot \in InitialSlots
    /\ nextId = 2
    /\ lock = None
    /\ pcE = [e \in EnsureActors |-> "idle"]
    /\ snapE = [e \in EnsureActors |-> 0]
    /\ pcM = [m \in Mirrors |-> "idle"]
    /\ snapM = [m \in Mirrors |-> slot]
    /\ doneSlot = [m \in Mirrors |-> slot]
    /\ pcO = IF WithOAuth THEN "idle" ELSE "done"
    /\ snapO = slot
    /\ tries = 0
    /\ row = "stored"
    /\ rowM = [m \in Mirrors |-> "stored"]
    /\ pcR = IF WithRemoval THEN "idle" ELSE "done"
    /\ snapR = slot
    /\ answer = "na"

Acquire(a) == IF lock = None THEN lock' = a ELSE FALSE
Release(a) == lock' = IF lock = a THEN None ELSE lock

(* ---- Ensure: list vaults by name, create when none ---- *)
EnsureStart(e) ==
    /\ pcE[e] = "idle"
    /\ IF VaultLock THEN Acquire(e) ELSE UNCHANGED lock
    /\ pcE' = [pcE EXCEPT ![e] = "locked"]
    /\ UNCHANGED <<vaults, slot, nextId, snapE, pcM, snapM, doneSlot, pcO, snapO, tries, removal, rowM>>

EnsureList(e) ==
    /\ pcE[e] = "locked"
    /\ snapE' = [snapE EXCEPT ![e] = vaults]
    /\ pcE' = [pcE EXCEPT ![e] = "listed"]
    /\ UNCHANGED <<vaults, slot, nextId, lock, pcM, snapM, doneSlot, pcO, snapO, tries, removal, rowM>>

EnsureCreate(e) ==
    /\ pcE[e] = "listed"
    /\ vaults' = IF snapE[e] = 0 THEN vaults + 1 ELSE vaults
    /\ pcE' = [pcE EXCEPT ![e] = "done"]
    /\ Release(e)
    /\ UNCHANGED <<slot, nextId, snapE, pcM, snapM, doneSlot, pcO, snapO, tries, removal, rowM>>

(* ---- Mirror: read the stored token, list, then create / update / skip / delete ---- *)
\* The code reads the stored token first and lists after it. One step is enough: under the
\* lock the slot can't change in between, and a removal of the row there is the same as
\* one just after the list.
MirrorStart(m) ==
    /\ pcM[m] = "idle"
    /\ vaults >= 1
    /\ IF OAuthLocked THEN Acquire(m) ELSE UNCHANGED lock
    /\ snapM' = [snapM EXCEPT ![m] = slot]
    /\ pcM' = [pcM EXCEPT ![m] = "listed"]
    /\ rowM' = [rowM EXCEPT ![m] = row]
    /\ UNCHANGED <<vaults, slot, nextId, pcE, snapE, doneSlot, pcO, snapO, tries, removal>>

\* `observed` is the slot state the mirror's decision rests on: its own write,
\* the winner of a 409, or the listed snapshot when it chose to do nothing.
MirrorFinish(m, result, observed) ==
    /\ pcM' = [pcM EXCEPT ![m] = result]
    /\ doneSlot' = [doneSlot EXCEPT ![m] = observed]
    /\ IF OAuthLocked THEN Release(m) ELSE UNCHANGED lock

MirrorCreate(m) ==
    IF slot.kind = "empty"
       THEN /\ slot' = Slot("static", DbVer, nextId)
            /\ nextId' = nextId + 1
            /\ MirrorFinish(m, "done", Slot("static", DbVer, nextId))
       ELSE /\ UNCHANGED <<slot, nextId>>
            /\ MirrorFinish(m, IF MirrorCatches409 THEN "done" ELSE "failed409", slot)

\* No stored token at X: a stamped copy goes, and everything else stays. A refused
\* delete fails the turn, so it does not run with the removed token.
MirrorUnstored(m) ==
    LET s == snapM[m] IN
    /\ pcM[m] = "listed"
    /\ rowM[m] = "gone"
    /\ UNCHANGED nextId
    /\ IF Stamped(s) /\ MirrorDropsCopy
          THEN \/ /\ slot.id = s.id
                  /\ slot' = Slot("empty", "na", 0)
                  /\ MirrorFinish(m, "done", Slot("empty", "na", 0))
               \/ /\ slot.id # s.id
                  /\ UNCHANGED slot
                  /\ MirrorFinish(m, "failed404", slot)
               \/ /\ "delete" \in Refusable
                  /\ UNCHANGED slot
                  /\ MirrorFinish(m, "refused", slot)
          ELSE UNCHANGED slot /\ MirrorFinish(m, "done", s)
    /\ UNCHANGED <<vaults, pcE, snapE, pcO, snapO, tries, snapM, removal, rowM>>

MirrorAct(m) ==
    LET s == snapM[m] IN
    /\ pcM[m] = "listed"
    /\ rowM[m] = "stored"
    /\ CASE s.kind = "oauth" /\ MirrorSkipsGrant ->
                /\ UNCHANGED <<slot, nextId>> /\ MirrorFinish(m, "done", s)
         [] (s.kind = "oauth" /\ ~MirrorSkipsGrant) \/ s.kind = "empty" ->
                MirrorCreate(m)
         [] s.kind = "static" /\ s.ver = DbVer ->
                /\ UNCHANGED <<slot, nextId>> /\ MirrorFinish(m, "done", s)
         [] s.kind = "static" /\ s.ver # DbVer /\ ~RotateInPlace ->
                /\ UNCHANGED <<slot, nextId>> /\ MirrorFinish(m, "done", s)
         [] s.kind = "static" /\ s.ver # DbVer /\ RotateInPlace ->
                IF slot.id = s.id
                   THEN /\ slot' = [slot EXCEPT !.ver = DbVer]
                        /\ UNCHANGED nextId
                        /\ MirrorFinish(m, "done", [slot EXCEPT !.ver = DbVer])
                   ELSE IF MirrorRetries404
                      THEN \* NotFound: re-read the slot and decide again
                           /\ UNCHANGED <<slot, nextId, doneSlot>>
                           /\ pcM' = [pcM EXCEPT ![m] = "relist"]
                           /\ UNCHANGED lock
                      ELSE /\ UNCHANGED <<slot, nextId>>
                           /\ MirrorFinish(m, "failed404", slot)
    /\ UNCHANGED <<vaults, pcE, snapE, pcO, snapO, tries, snapM, removal, rowM>>

MirrorRelist(m) ==
    /\ pcM[m] = "relist"
    /\ snapM' = [snapM EXCEPT ![m] = slot]
    /\ pcM' = [pcM EXCEPT ![m] = "listed"]
    /\ UNCHANGED <<vaults, slot, nextId, lock, pcE, snapE, doneSlot, pcO, snapO, tries,
                   removal, rowM>>

(* ---- OAuth grant write: list, delete what holds X, create mcp_oauth ---- *)
OAuthList ==
    /\ pcO \in {"idle", "retry"}
    /\ vaults >= 1
    /\ IF OAuthLocked /\ pcO = "idle" THEN Acquire("oauth") ELSE UNCHANGED lock
    /\ snapO' = slot
    /\ pcO' = "listed"
    /\ UNCHANGED <<vaults, slot, nextId, pcE, snapE, pcM, snapM, doneSlot, tries, removal, rowM>>

OAuthFail ==
    IF OAuthRetries /\ tries < MaxTries
       THEN /\ pcO' = "retry" /\ tries' = tries + 1 /\ UNCHANGED lock
       ELSE /\ pcO' = "lost" /\ UNCHANGED tries
            /\ IF OAuthLocked THEN Release("oauth") ELSE UNCHANGED lock

OAuthDelete ==
    /\ pcO = "listed"
    /\ IF snapO.kind = "empty"
          THEN /\ pcO' = "deleted" /\ UNCHANGED <<slot, tries, lock>>
          ELSE IF slot.id = snapO.id
             THEN /\ slot' = Slot("empty", "na", 0)
                  /\ pcO' = "deleted"
                  /\ UNCHANGED <<tries, lock>>
             ELSE /\ UNCHANGED slot /\ OAuthFail   \* 404 on delete
    /\ UNCHANGED <<vaults, nextId, pcE, snapE, pcM, snapM, doneSlot, snapO, removal, rowM>>

OAuthCreate ==
    /\ pcO = "deleted"
    /\ IF slot.kind = "empty"
          THEN /\ slot' = Slot("oauth", "na", nextId)
               /\ nextId' = nextId + 1
               /\ pcO' = "done"
               /\ UNCHANGED tries
               /\ IF OAuthLocked THEN Release("oauth") ELSE UNCHANGED lock
          ELSE /\ UNCHANGED <<slot, nextId>> /\ OAuthFail   \* 409 on create
    /\ UNCHANGED <<vaults, pcE, snapE, pcM, snapM, doneSlot, snapO, removal, rowM>>

(* ---- Remove: the stored token, then the vaults, then this vault under its lock ---- *)
others == <<vaults, nextId, pcE, snapE, pcM, snapM, doneSlot, pcO, snapO, tries, rowM>>

RemoveRow ==   \* its own transaction; the vault lock is not held
    /\ pcR = "idle"
    /\ row' = "gone"
    /\ pcR' = "row_gone"
    /\ UNCHANGED <<slot, lock, snapR, answer, others>>

RemoveListVaults ==   \* "unread": the list was refused, so no vault is visited
    /\ pcR = "row_gone"
    /\ \/ pcR' = "vaults" /\ UNCHANGED answer
       \/ "list" \in Refusable /\ pcR' = "unread" /\ answer' = "may_remain"
    /\ UNCHANGED <<slot, lock, row, snapR, others>>

RemoveListSlot ==
    /\ pcR = "vaults"
    /\ lock = None
    /\ \/ /\ lock' = "removal"
          /\ snapR' = slot
          /\ pcR' = "listed"
          /\ UNCHANGED answer
       \/ /\ "list" \in Refusable   \* what the vault holds is not known; the lock is released
          /\ pcR' = "done"
          /\ answer' = "may_remain"
          /\ UNCHANGED <<lock, snapR>>
    /\ UNCHANGED <<slot, row, others>>

RemoveDelete ==   \* only a static copy, by its id; an id that is gone counts as cleared
    /\ pcR = "listed"
    /\ \/ /\ slot' = IF snapR.kind = "static" /\ slot.id = snapR.id
                       THEN Slot("empty", "na", 0) ELSE slot
          /\ answer' = "clear"
       \/ /\ "delete" \in Refusable /\ snapR.kind = "static"
          /\ answer' = IF Stamped(snapR) THEN "wait" ELSE "may_remain"
          /\ UNCHANGED slot
    /\ pcR' = "done"
    /\ Release("removal")
    /\ UNCHANGED <<row, snapR, others>>

Quiescent ==
    /\ \A e \in EnsureActors : pcE[e] = "done"
    /\ \A m \in Mirrors : pcM[m] \in {"done", "failed409", "failed404", "refused"}
    /\ pcO \in {"done", "lost"}
    /\ pcR \in {"done", "unread"}
    /\ UNCHANGED vars

Next ==
    \/ \E e \in EnsureActors : EnsureStart(e) \/ EnsureList(e) \/ EnsureCreate(e)
    \/ \E m \in Mirrors : MirrorStart(m) \/ MirrorAct(m) \/ MirrorUnstored(m) \/ MirrorRelist(m)
    \/ OAuthList \/ OAuthDelete \/ OAuthCreate
    \/ RemoveRow \/ RemoveListVaults \/ RemoveListSlot \/ RemoveDelete
    \/ Quiescent

Spec == Init /\ [][Next]_vars

SlotType == [kind : {"empty", "static", "oauth"}, ver : {"na", "old", "new", "unstamped"}, id : 0..10]
TypeOK ==
    /\ vaults \in 0..3
    /\ slot \in SlotType
    /\ lock \in Actors \cup {None}
    /\ pcO \in {"idle", "retry", "listed", "deleted", "done", "lost"}
    /\ tries \in 0..MaxTries
    /\ row \in {"stored", "gone"}
    /\ pcR \in {"idle", "row_gone", "vaults", "unread", "listed", "done"}
    /\ answer \in {"na", "clear", "wait", "may_remain"}

\* 2cbe69e: one vault per (account, agent).
NoDuplicateVault == vaults <= 1
\* 39450e8: mirroring the shared token never fails a turn on a URL the grant holds.
MirrorNeverFails409 == \A m \in Mirrors : pcM[m] # "failed409"
\* dc2d866: a finished mirror that read a stored token leaves the grant or that token at X.
MirrorLeavesCurrent ==
    \A m \in Mirrors : pcM[m] = "done" /\ rowM[m] = "stored" =>
        (doneSlot[m].kind = "oauth" \/ (doneSlot[m].kind = "static" /\ doneSlot[m].ver = DbVer))
\* T2 reverse: an update never 404s because the grant write replaced the credential.
MirrorNever404 == \A m \in Mirrors : pcM[m] # "failed404"
\* T2: a consumed sign-in is never lost to a concurrent static writer, and the
\* grant it stored is not overwritten afterwards.
SignInNeverLost == pcO # "lost"
GrantSurvives == pcO = "done" => slot.kind = "oauth"
\* A turn whose mirror found no stored token has no stamped copy to use.
MirrorDropsRemovedCopy ==
    \A m \in Mirrors : pcM[m] = "done" /\ rowM[m] = "gone" => ~Stamped(doneSlot[m])
\* After the removal has ended, however it ended, one such mirror is enough for good.
MirroredSinceRemoval ==
    pcR \in {"done", "unread"} /\ \E m \in Mirrors : pcM[m] = "done" /\ rowM[m] = "gone"
NoStampedCopyAfterRemoval == MirroredSinceRemoval => ~Stamped(slot)
\* Once the removal has been through the vault, no mirror still acts on the token it read
\* before. With the invariant above: a mirror that finishes after that leaves no stamped
\* copy. A removal whose vault list was refused ("unread") waits for no mirror.
RemovalOutlastsOldReads ==
    WithRemoval /\ pcR = "done" =>
        \A m \in Mirrors : pcM[m] \in {"listed", "relist"} => rowM[m] = "gone"
\* What the person reads stays true: "clear" means no copy, "wait" only a stamped one.
AnswerIsTrue ==
    /\ answer = "clear" => slot.kind # "static"
    /\ (answer = "wait" /\ slot.kind = "static") => Stamped(slot)
\* Only a new sign-in ever replaces a person's own sign-in.
SignInKept == [][slot.kind = "oauth" /\ slot' # slot => pcO = "listed"]_vars
\* NOT guaranteed (RemovalUnstampedCopy): a copy from before stamps goes only with the
\* removal itself. When that delete is refused, no later mirror clears it.
NoCopyAtAllAfterRemoval == MirroredSinceRemoval => slot.kind # "static"
=============================================================================
