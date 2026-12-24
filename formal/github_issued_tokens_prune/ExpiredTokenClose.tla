------------------------ MODULE ExpiredTokenClose ------------------------
\* close_expired_tokens marks a stored or delivered row revoked one hour after
\* expires_at, without a GitHub call. Can that lose a live token, close a row
\* twice, make the revoke sweep call GitHub for a closed row, or leave a session
\* unable to rotate? One token, from its mint to its deletion, and the one
\* session that holds it. Each action is one transaction or one network call.
EXTENDS Naturals

CONSTANTS
    CloseGrace,       \* TRUE: close 1 h after expires_at (code). FALSE: at expires_at.
    ClosePending,     \* TRUE: the closer also takes pending rows (rejected).
    CloseRecheck,     \* TRUE: one statement selects, locks and updates (code). FALSE: select ids, then update by id.
    RotationFix,      \* TRUE: a rotation that finds no old token refreshes every installation (code).
    StallBounded,     \* TRUE: a minter stores and delivers within the grace.
    ClocksAgree,      \* TRUE: the scheduler's clock is not so far ahead that the hour ends before the token does.
    ClosedOnTime,     \* TRUE: a row is closed before it is 7 days old. FALSE: the first run's backlog.
    LateRevokeCanFail \* TRUE: the DELETE of a token that missed its row may fail (5xx).

VARIABLES
    m,        \* the minter: created -> minted -> stored -> done
    row, gh,  \* the issued-token row; the token at GitHub
    age,      \* the row's age, see Tick
    sweep,    \* the scheduler's revoke sweep; not idle means it holds the row lock
    pick,     \* CloseRecheck = FALSE only: the closer has selected this row
    closer,   \* revoke_session_tokens, which holds no row lock
    rot,      \* an idle session's rotation from several installations to one
    old,      \* the rotation read an old token
    closes,   \* writes that set status = revoked
    by,       \* who made the last of them
    deletes,  \* DELETE calls GitHub accepted
    bad       \* what a caller tripped over, for the properties
vars == <<m, row, gh, age, sweep, pick, closer, rot, old, closes, by, deletes, bad>>

Statuses == {"pending", "stored", "delivered", "revoked", "deleted"}
Tracked == row \in {"stored", "delivered"}
Unlocked == sweep = "idle"
Inc(n) == IF n < 2 THEN n + 1 ELSE n

TypeOK ==
    /\ m \in {"created", "minted", "missed", "stored", "keeping", "done", "failed", "crashed", "lost"}
    /\ row \in Statuses /\ gh \in {"none", "live", "dead"} /\ age \in 0..3
    /\ sweep \in {"idle", "locked", "called"} /\ pick \in BOOLEAN
    /\ closer \in {"idle", "listed", "called", "done"}
    /\ rot \in {"idle", "read", "swapped", "superseding", "done", "stuck", "archived"}
    /\ by \in {"none", "sweep", "expiry", "caller"} /\ old \in BOOLEAN /\ closes \in 0..2 /\ deletes \in 0..2
    /\ bad \subseteq {"deliver", "reopened", "missing", "deadCall"}

Init ==
    /\ m = "created" /\ row = "pending" /\ gh = "none" /\ age = 0
    /\ sweep = "idle" /\ pick = FALSE /\ closer = "idle" /\ rot = "idle" /\ old = FALSE
    /\ closes = 0 /\ by = "none" /\ deletes = 0 /\ bad = {}

\* ---- The minter: prepare_app_access, finish_app_delivery ----
Mint ==
    /\ m = "created" /\ m' = "minted" /\ gh' = "live"
    /\ UNCHANGED <<row, age, sweep, pick, closer, rot, old, closes, by, deletes, bad>>

Store ==
    /\ m = "minted"
    /\ IF row = "pending" THEN m' = "stored" /\ row' = "stored"
                          ELSE m' = "missed" /\ row' = row
    /\ UNCHANGED <<gh, age, sweep, pick, closer, rot, old, closes, by, deletes, bad>>

RevokeLate ==
    /\ m = "missed" /\ m' = "failed"
    /\ \/ gh' = "dead" /\ deletes' = Inc(deletes)
       \/ LateRevokeCanFail /\ gh' = gh /\ deletes' = deletes
    /\ UNCHANGED <<row, age, sweep, pick, closer, rot, old, closes, by, bad>>

\* mark_delivered locks the row and refuses one that is not stored.
Deliver ==
    /\ m = "stored" /\ Unlocked
    /\ IF row = "stored" THEN m' = "done" /\ row' = "delivered" /\ bad' = bad
                         ELSE m' = "failed" /\ row' = row /\ bad' = bad \union {"deliver"}
    /\ UNCHANGED <<gh, age, sweep, pick, closer, rot, old, closes, by, deletes>>

\* The process dies. After the store the row is stored for good unless the closer
\* takes it. Before it ("lost") the row stays pending and holds no token.
Crash ==
    /\ m \in {"created", "minted", "stored"}
    /\ m' = IF m = "stored" THEN "crashed" ELSE "lost"
    /\ UNCHANGED <<row, gh, age, sweep, pick, closer, rot, old, closes, by, deletes, bad>>

\* keep_failed_rotation_tokens reads the row with no lock, then writes delivered by id.
KeepRead ==
    /\ m = "stored" /\ row = "stored" /\ m' = "keeping"
    /\ UNCHANGED <<row, gh, age, sweep, pick, closer, rot, old, closes, by, deletes, bad>>

KeepWrite ==
    /\ m = "keeping" /\ Unlocked
    /\ IF row = "deleted" THEN row' = row /\ m' = "failed" /\ bad' = bad \union {"missing"}
       ELSE row' = "delivered" /\ m' = "done"
            /\ bad' = IF row = "revoked" THEN bad \union {"reopened"} ELSE bad
    /\ UNCHANGED <<gh, age, sweep, pick, closer, rot, old, closes, by, deletes>>

\* ---- Scheduler sweep: recheck under FOR UPDATE, DELETE at GitHub, mark, commit ----
\* Which rows are due (lost access, superseded) is left open: any tracked row may be.
\* The session fence keeps it apart from revoke_session_tokens. The sweep taking a
\* row from a minter whose access was just removed happens with or without the
\* closer and is left out, so every minter failure here is the closer's doing.
SweepLock ==
    /\ Unlocked /\ Tracked /\ m \notin {"stored", "keeping"} /\ closer \in {"idle", "done"} /\ sweep' = "locked"
    /\ UNCHANGED <<m, row, gh, age, pick, closer, rot, old, closes, by, deletes, bad>>

SweepCall ==
    /\ sweep = "locked" /\ gh = "live"
    /\ \/ sweep' = "called" /\ gh' = "dead" /\ deletes' = Inc(deletes)
       \/ sweep' = "idle" /\ UNCHANGED <<gh, deletes>>   \* 5xx: record_revoke_attempt
    /\ bad' = IF Tracked THEN bad ELSE bad \union {"deadCall"}
    /\ UNCHANGED <<m, row, age, pick, closer, rot, old, closes, by>>

SweepMark ==
    /\ sweep = "called" \/ (sweep = "locked" /\ gh # "live")
    /\ sweep' = "idle" /\ row' = "revoked" /\ closes' = Inc(closes) /\ by' = "sweep"
    /\ UNCHANGED <<m, gh, age, pick, closer, rot, old, deletes, bad>>

\* ---- close_expired_tokens ----
Closable ==
    /\ Tracked \/ (ClosePending /\ row = "pending")
    /\ age >= IF CloseGrace THEN 2 ELSE 1

\* FOR UPDATE SKIP LOCKED: a row the sweep holds is left for the next tick.
Close ==
    /\ CloseRecheck /\ Closable /\ Unlocked
    /\ row' = "revoked" /\ closes' = Inc(closes) /\ by' = "expiry"
    /\ UNCHANGED <<m, gh, age, sweep, pick, closer, rot, old, deletes, bad>>

\* The rejected design. A plain UPDATE by id waits for the lock, then overwrites.
ClosePick ==
    /\ ~CloseRecheck /\ Closable /\ ~pick /\ pick' = TRUE
    /\ UNCHANGED <<m, row, gh, age, sweep, closer, rot, old, closes, by, deletes, bad>>

CloseById ==
    /\ pick /\ Unlocked /\ pick' = FALSE
    /\ IF row = "deleted" THEN UNCHANGED <<row, closes, by>>
                          ELSE row' = "revoked" /\ closes' = Inc(closes) /\ by' = "expiry"
    /\ UNCHANGED <<m, gh, age, sweep, closer, rot, old, deletes, bad>>

\* ---- prune_closed_tokens ----
Prune ==
    /\ Unlocked
    /\ (row = "revoked" /\ age = 3) \/ (row = "pending" /\ age >= 2)
    /\ row' = "deleted"
    /\ UNCHANGED <<m, gh, age, sweep, pick, closer, rot, old, closes, by, deletes, bad>>

\* ---- revoke_session_tokens: list, DELETE, mark_revoked, three separate steps ----
CloserList ==
    /\ closer = "idle" /\ m = "done" /\ Unlocked /\ rot \in {"idle", "done", "archived"}
    /\ closer' = IF Tracked THEN "listed" ELSE "done"
    /\ UNCHANGED <<m, row, gh, age, sweep, pick, rot, old, closes, by, deletes, bad>>

CloserCall ==
    /\ closer = "listed" /\ closer' = "called"
    /\ gh' = "dead" /\ deletes' = Inc(deletes)
    /\ UNCHANGED <<m, row, age, sweep, pick, rot, old, closes, by, bad>>

\* mark_revoked leaves a revoked row alone and raises on a missing one.
CloserMark ==
    /\ closer = "called" /\ closer' = "done"
    /\ row' = IF Tracked THEN "revoked" ELSE row
    /\ closes' = IF Tracked THEN Inc(closes) ELSE closes
    /\ by' = IF Tracked THEN "caller" ELSE by
    /\ bad' = IF row = "deleted" THEN bad \union {"missing"} ELSE bad
    /\ UNCHANGED <<m, gh, age, sweep, pick, rot, old, deletes>>

\* ---- An idle session that had several installations and now has one rotates ----
Rot(next) ==
    /\ rot' = next
    /\ UNCHANGED <<m, row, gh, age, sweep, pick, closer, closes, by, deletes>>

\* _current_app_access: the old token counts only while its row is delivered.
RotRead ==
    /\ rot = "idle" /\ m = "done" /\ closer \in {"idle", "done"}
    /\ Rot("read") /\ old' = (row = "delivered") /\ bad' = bad

\* With no old token the saved mode reads as "one installation", so the unfixed
\* check asks for a partial refresh and _combine_app_access refuses it.
RotMint ==
    /\ rot = "read"
    /\ Rot(IF old \/ RotationFix THEN "swapped" ELSE "stuck") /\ UNCHANGED <<old, bad>>

\* mark_session_tokens_superseded selects delivered rows, then updates them by id.
RotSupersedeRead ==
    /\ rot = "swapped"
    /\ Rot(IF row = "delivered" THEN "superseding" ELSE "done") /\ UNCHANGED <<old, bad>>

RotSupersedeWrite ==
    /\ rot = "superseding" /\ Unlocked
    /\ Rot("done") /\ old' = old
    /\ bad' = IF row = "deleted" THEN bad \union {"missing"} ELSE bad

\* A failure after the swap restores the old token and the next turn retries,
\* unless no old token is left, closed before the read or meanwhile: then the
\* idle session is archived and the next turn replaces it.
RotFail ==
    /\ rot = "swapped"
    /\ Rot(IF old /\ Tracked THEN "idle" ELSE "archived") /\ old' = FALSE /\ bad' = bad

\* ---- Time ----
GitHubExpiry ==
    /\ gh = "live" /\ age >= 1 /\ gh' = "dead"
    /\ UNCHANGED <<m, row, age, sweep, pick, closer, rot, old, closes, by, deletes, bad>>

\* age 0: before expires_at. 1: within the hour after it. 2: past the hour. 3: past 7 days.
Tick ==
    /\ age < 3 /\ age' = age + 1
    /\ age = 0 => m # "created"
    /\ age = 1 => /\ ClocksAgree => gh # "live"
                  /\ StallBounded => m \notin {"minted", "missed", "stored", "keeping"}
    /\ age = 2 => /\ closer \notin {"listed", "called"} /\ rot # "superseding"
                  /\ ClosedOnTime => ~Tracked
    /\ UNCHANGED <<m, row, gh, sweep, pick, closer, rot, old, closes, by, deletes, bad>>

Next ==
    \/ Mint \/ Store \/ RevokeLate \/ Deliver \/ Crash \/ KeepRead \/ KeepWrite
    \/ SweepLock \/ SweepCall \/ SweepMark
    \/ Close \/ ClosePick \/ CloseById \/ Prune
    \/ CloserList \/ CloserCall \/ CloserMark
    \/ RotRead \/ RotMint \/ RotSupersedeRead \/ RotSupersedeWrite \/ RotFail
    \/ GitHubExpiry \/ Tick

Spec == Init /\ [][Next]_vars

\* A token that still works at GitHub has a stored or delivered row, unless its
\* minter is still working on it or died before it could store it.
NoLiveTokenLost ==
    (gh = "live" /\ m \notin {"minted", "missed", "lost"}) => Tracked

\* A row is closed once, and GitHub is asked to end a token once.
ClosedOnce == closes <= 1
DeletedOnce == deletes <= 1
SweepNeverCallsForClosedRow == "deadCall" \notin bad

\* A session can always get a new token. The second form counts only the closer:
\* rows the revoke sweep closed lead to the same dead end without it.
SessionCanRotate == rot # "stuck"
SessionCanRotateAfterClose == ~(rot = "stuck" /\ by = "expiry")

\* A healthy mint finds its row: at the store and at the delivery.
DeliveryFindsRow == "deliver" \notin bad
MinterFindsRow == m # "missed" /\ DeliveryFindsRow
ClosedStaysClosed == "reopened" \notin bad

\* Holds only when rows are closed on time: a caller's row is not deleted under it.
NoRowMissing == "missing" \notin bad

\* Witnesses, violated on purpose.
NeverClosedThenPruned == ~(row = "deleted" /\ by = "expiry")
NeverArchivedByClose == ~(rot = "archived" /\ by = "expiry")
==========================================================================
