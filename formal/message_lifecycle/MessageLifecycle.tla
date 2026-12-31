-------------------------- MODULE MessageLifecycle --------------------------
(***************************************************************************)
(* How one admitted chat message ends under one rule: decide (one          *)
(* conditional write on the row), act (the visible thing), confirm (record *)
(* that the act happened); recovery finishes whichever step is missing.    *)
(* One platform thread; processes of this design in detail, old-release    *)
(* processes as an abstraction of the code that runs today.                *)
(*                                                                         *)
(* Question: across every interleaving of arrival, duplicate delivery,     *)
(* queue drain, offers to a running reply, the card, release, shutdown,    *)
(* crash, the periodic pass and releases taking turns, is each admitted    *)
(* message handed to a reply or its author told, never answered twice, and *)
(* never both answered and told of a failure, outside the stated leftovers?*)
(*                                                                         *)
(* An action is what the code does between two awaits.  Faults are their   *)
(* own actions.  README.md maps actions to code and states the bounds.     *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Msgs,      \* admitted messages of one thread
    Order,     \* release of each process, in boot order: "old" (before this design),
               \* "dark" (this design's code, switch off: a reader), "new" (switch on: a writer)
    Platform,  \* "discord" | "slack" | "teams"
    ReplayOn,  \* Discord: startup replay enabled
    Steer,     \* the running reply accepts offers (self-hosted, with delivered-input events)
    Probe,     \* card recovery can tell whether an unrecorded card was posted
    MaxCards, MaxCrash, MaxFault, MaxDup,
    Overlap,   \* a process may lose its lock and keep running beside its successor
    Off        \* design elements switched off (ablations); {} is the design

Procs == 1..Len(Order)
Cards == 1..MaxCards
New(p) == p \in Procs /\ Order[p] = "new"
Dark(p) == p \in Procs /\ Order[p] = "dark"
Plan(p) == New(p) \/ Dark(p)      \* runs this design's code, switch on or off
On(x) == x \notin Off
Replays == Platform = "teams"

VARIABLES
    row,      \* durable, per message: [st, owner, ending, off, shown, card]
    cst,      \* durable, per card intent: none | prepared | posted | delivering | done | retired
    cown,     \* durable: the process that committed the card intent
    ncard,
    cvis,     \* truth on the platform, per card: none | working | answer | failed | interrupted
    tend,     \* truth at the backend: the reply behind this card is over
    tookIn,   \* truth at the backend: the card whose reply consumed the message (0: none)
    offq,     \* truth at the backend: the message was offered to this card's reply
    started, alive, draining, lockLost,
    hold,     \* memory: tokens per message (the pass skips a message with a token)
    claiming, \* arrival handlers between their token and their claim
    claimed,  \* arrival handlers between their claim and the queue
    pending,  \* the thread's waiting list
    fly,      \* the in-flight batch: off the waiting list, not yet a turn
    cur,      \* the messages of the current turn
    ccard, phase,
    rel,      \* the queue is settling after an error or for shutdown
    owe,      \* decided, notice not yet sent
    conf,     \* notice sent, confirmation not yet written
    rt,       \* the retry list: live failures told (2) or not told (1) whose record is not written yet;
              \* 3, only without "sametx": recorded, but not yet as shown
    jr,       \* taken inputs the event pump has processed this turn
    ohold,    \* an old-release process's memory of a message
    arrived,
    led,      \* history per message: what its author saw
    crashes, nfault, ndup

durable == <<row, cst, cown, ncard>>
truth == <<cvis, tend, tookIn, offq>>
procs == <<started, alive, draining, lockLost>>
intake == <<claiming, claimed>>
queue == <<pending, fly, cur, ccard, phase, rel, jr>>
notes == <<owe, conf, rt>>
hist == <<arrived, led>>
budget == <<crashes, nfault, ndup>>
vars == <<durable, truth, procs, hold, intake, queue, notes, ohold, hist, budget>>

Range(s) == {s[i] : i \in DOMAIN s}
NoRow == [st |-> "none", owner |-> 0, ending |-> "-", off |-> 0, shown |-> FALSE, card |-> 0]
NoLed == [ans |-> 0, ansn |-> 0, fail |-> 0, unk |-> 0, gap |-> 0, onote |-> 0, old |-> FALSE, bad |-> FALSE,
          adopted |-> FALSE, ci |-> 0, run |-> 0, blind |-> FALSE, norec |-> FALSE,
          jmiss |-> FALSE, jrep |-> FALSE]

Init ==
    /\ row = [m \in Msgs |-> NoRow]
    /\ cst = [c \in Cards |-> "none"] /\ cown = [c \in Cards |-> 0] /\ ncard = 0
    /\ cvis = [c \in Cards |-> "none"] /\ tend = [c \in Cards |-> FALSE]
    /\ tookIn = [m \in Msgs |-> 0] /\ offq = [m \in Msgs |-> 0]
    /\ started = [p \in Procs |-> p = 1] /\ alive = [p \in Procs |-> p = 1]
    /\ draining = [p \in Procs |-> FALSE] /\ lockLost = [p \in Procs |-> FALSE]
    /\ hold = [p \in Procs |-> [m \in Msgs |-> 0]]
    /\ claiming = [p \in Procs |-> {}] /\ claimed = [p \in Procs |-> {}]
    /\ pending = [p \in Procs |-> <<>>] /\ fly = [p \in Procs |-> {}] /\ cur = [p \in Procs |-> {}]
    /\ ccard = [p \in Procs |-> 0] /\ phase = [p \in Procs |-> "idle"]
    /\ rel = [p \in Procs |-> FALSE] /\ jr = [p \in Procs |-> {}]
    /\ owe = [p \in Procs |-> {}] /\ conf = [p \in Procs |-> {}]
    /\ rt = [p \in Procs |-> [m \in Msgs |-> 0]]
    /\ ohold = [p \in Procs |-> {}]
    /\ arrived = {} /\ led = [m \in Msgs |-> NoLed]
    /\ crashes = 0 /\ nfault = 0 /\ ndup = 0

---------------------------------------------------------------------------
\* Helpers

Waiting(m) == row[m].st = "waiting"
Mine(p, m) == Waiting(m) /\ row[m].owner = p
\* The fence: every write that decides or takes work also checks, in the same statement, that
\* this process's registration is still live by the database's clock.  A process judged dead
\* can record what happened (taken, shown) and nothing else.
May(p) == ~(lockLost[p] /\ On("fence"))
Dead(q) == q \in Procs /\ (~alive[q] \/ lockLost[q])
TakenIn(c) == {m \in Msgs : tookIn[m] = c}
Without(s, m) == SelectSeq(s, LAMBDA x : x # m)

\* Tokens.  The design counts them; the "tokens" ablation keeps a bare set.
Give(p, S) == [hold EXCEPT ![p] = [m \in Msgs |->
    IF m \in S THEN (IF On("tokens") THEN hold[p][m] + 1 ELSE 1) ELSE hold[p][m]]]
Drop(p, S) == [hold EXCEPT ![p] = [m \in Msgs |->
    IF m \in S THEN (IF On("tokens") /\ hold[p][m] > 0 THEN hold[p][m] - 1 ELSE 0) ELSE hold[p][m]]]

Rows(S, r(_)) == [m \in Msgs |-> IF m \in S THEN r(m) ELSE row[m]]
Decided(m, e) == [row[m] EXCEPT !.st = "decided", !.ending = e]

Spend == nfault < MaxFault /\ nfault' = nfault + 1 /\ UNCHANGED <<crashes, ndup>>

LedAns(S) == [m \in Msgs |-> IF m \in S
    THEN [led[m] EXCEPT !.ans = @ + 1, !.ansn = @ + 1,
                        !.bad = @ \/ led[m].ansn >= 1 \/ (led[m].fail >= 1 /\ ~led[m].norec)] ELSE led[m]]
LedNote(m, e) == [led EXCEPT ![m] =
    IF e = "failed" THEN [@ EXCEPT !.fail = @ + 1, !.bad = @ \/ led[m].ansn >= 1]
    ELSE [@ EXCEPT !.unk = @ + 1]]
\* A reply started working on the message: its turn began with it, or its backend took it.
LedRun(S) == [m \in Msgs |-> IF m \in S THEN [led[m] EXCEPT !.run = @ + 1] ELSE led[m]]
LedCi(S) == [m \in Msgs |-> IF m \in S THEN [led[m] EXCEPT !.ci = @ + 1] ELSE led[m]]
\* The row of a taken message is recorded: a record that was missing (`jmiss`) no longer is.
LedTaken(m) == [led EXCEPT ![m].jmiss = FALSE, ![m].jrep = @ \/ led[m].jmiss]
Linked(c) == {m \in Msgs : row[m].card = c}
LedGap(S) == [m \in Msgs |-> IF m \in S THEN [led[m] EXCEPT !.gap = @ + 1] ELSE led[m]]

---------------------------------------------------------------------------
\* Intake (new release)

\* The handler takes its token before it awaits the claim.
Handle(p, m) ==
    /\ New(p) /\ alive[p] /\ May(p) /\ m \notin claiming[p] \cup claimed[p]
    /\ claiming' = [claiming EXCEPT ![p] = @ \cup {m}]
    /\ hold' = Give(p, {m})
    /\ UNCHANGED <<durable, truth, procs, claimed, queue, notes, ohold, led, crashes, nfault>>

Arrive(p, m) == m \notin arrived /\ arrived' = arrived \cup {m} /\ ndup' = ndup /\ Handle(p, m)
Redeliver(p, m) ==
    m \in arrived /\ ndup < MaxDup /\ ndup' = ndup + 1 /\ arrived' = arrived /\ Handle(p, m)

\* A fenced process admits nothing: the delivery is not acknowledged, so the platform
\* delivers it again (assumption A8).
Claim(p, m) ==
    /\ alive[p] /\ m \in claiming[p]
    /\ claiming' = [claiming EXCEPT ![p] = @ \ {m}]
    /\ IF row[m].st = "none" /\ May(p)
       THEN /\ row' = [row EXCEPT ![m] = [NoRow EXCEPT !.st = "waiting", !.owner = p]]
            /\ claimed' = [claimed EXCEPT ![p] = @ \cup {m}]
            /\ hold' = hold /\ arrived' = arrived
       ELSE /\ hold' = Drop(p, {m})          \* a duplicate, or refused: this handler leaves
            /\ arrived' = IF row[m].st = "none" THEN arrived \ {m} ELSE arrived
            /\ UNCHANGED <<row, claimed>>
    /\ UNCHANGED <<cst, cown, ncard, truth, procs, queue, notes, ohold, led, budget>>

Enqueue(p, m) ==
    /\ alive[p] /\ m \in claimed[p]
    /\ claimed' = [claimed EXCEPT ![p] = @ \ {m}]
    /\ IF draining[p]
       THEN hold' = Drop(p, {m}) /\ pending' = pending
       ELSE hold' = hold /\ pending' = [pending EXCEPT ![p] = Append(@, m)]
    /\ UNCHANGED <<durable, truth, procs, claiming, fly, cur, ccard, phase, rel, jr, notes, ohold,
                   hist, budget>>

HandlerCancel(p, m) ==
    /\ alive[p] /\ m \in claiming[p] \cup claimed[p] /\ Spend
    /\ claiming' = [claiming EXCEPT ![p] = @ \ {m}]
    /\ claimed' = [claimed EXCEPT ![p] = @ \ {m}]
    /\ hold' = Drop(p, {m})
    /\ UNCHANGED <<durable, truth, procs, queue, notes, ohold, hist>>

---------------------------------------------------------------------------
\* The queue

\* The whole waiting list becomes the in-flight batch in one step.
Select(p) ==
    /\ alive[p] /\ ~draining[p] /\ ~rel[p] /\ phase[p] = "idle" /\ fly[p] = {} /\ pending[p] # <<>>
    /\ fly' = [fly EXCEPT ![p] = Range(pending[p])]
    /\ pending' = [pending EXCEPT ![p] = <<>>]
    /\ UNCHANGED <<durable, truth, procs, hold, intake, cur, ccard, phase, rel, jr, notes, ohold,
                   hist, budget>>

\* A message that was offered to a reply is looked up before it may run.
Look(p, m) ==
    /\ alive[p] /\ ~rel[p] /\ phase[p] = "idle" /\ m \in fly[p] /\ Mine(p, m) /\ row[m].off # 0
    /\ LET c == row[m].off IN
       \/ /\ tookIn[m] = c /\ On("takenretry")                \* processed: record it
          /\ row' = [row EXCEPT ![m] = [Decided(m, "taken") EXCEPT !.card = c]]
          /\ fly' = [fly EXCEPT ![p] = @ \ {m}] /\ hold' = Drop(p, {m}) /\ led' = LedTaken(m)
       \/ /\ tookIn[m] # c /\ tend[c]                         \* the reply is over without it
          /\ row' = [row EXCEPT ![m].off = 0]
          /\ UNCHANGED <<fly, hold, led>>
       \/ /\ (tookIn[m] # c /\ ~tend[c]) \/ (tookIn[m] = c /\ ~On("takenretry"))
                                                              \* undecided: leave it to the pass
          /\ fly' = [fly EXCEPT ![p] = @ \ {m}] /\ hold' = Drop(p, {m})
          /\ row' = row /\ led' = led
    /\ UNCHANGED <<cst, cown, ncard, truth, procs, intake, pending, cur, ccard, phase, rel, jr,
                   notes, ohold, arrived, budget>>

AskFail(p, m) ==
    /\ alive[p] /\ ~rel[p] /\ phase[p] = "idle" /\ m \in fly[p] /\ Mine(p, m) /\ row[m].off # 0
    /\ Spend
    /\ fly' = [fly EXCEPT ![p] = @ \ {m}] /\ hold' = Drop(p, {m})
    /\ UNCHANGED <<durable, truth, procs, intake, pending, cur, ccard, phase, rel, jr, notes,
                   ohold, hist>>

Compose(p) ==
    /\ alive[p] /\ ~draining[p] /\ ~rel[p] /\ phase[p] = "idle" /\ fly[p] # {}
    /\ \A m \in fly[p] : ~(Mine(p, m) /\ row[m].off # 0)
    /\ cur' = [cur EXCEPT ![p] = fly[p]] /\ fly' = [fly EXCEPT ![p] = {}]
    /\ phase' = [phase EXCEPT ![p] = "prep"]
    /\ UNCHANGED <<durable, truth, procs, hold, intake, pending, ccard, rel, jr, notes, ohold,
                   hist, budget>>

\* decide_at_card: in the card-intent transaction, all keys or none.
CommitCard(p) ==
    /\ alive[p] /\ phase[p] = "prep" /\ ncard < MaxCards
    /\ LET c == ncard + 1
           W == {m \in cur[p] : Waiting(m) /\ row[m].owner = p /\ row[m].off = 0 /\ May(p)}
           go == IF On("allornone") THEN W = cur[p] ELSE W # {}
       IN IF go
          THEN /\ row' = Rows(W, LAMBDA m : [Decided(m, "card") EXCEPT !.card = c])
               /\ cst' = [cst EXCEPT ![c] = "prepared"] /\ cown' = [cown EXCEPT ![c] = p]
               /\ ncard' = c
               /\ ccard' = [ccard EXCEPT ![p] = c]
               /\ phase' = [phase EXCEPT ![p] = "committed"]
               /\ UNCHANGED <<cur, hold>>
          ELSE /\ cur' = [cur EXCEPT ![p] = W] /\ hold' = Drop(p, cur[p] \ W)
               /\ phase' = [phase EXCEPT ![p] = IF W = {} THEN "idle" ELSE "prep"]
               /\ UNCHANGED <<durable, ccard>>
    /\ UNCHANGED <<truth, procs, intake, pending, fly, rel, jr, notes, ohold, hist, budget>>

PostCard(p) ==
    /\ alive[p] /\ phase[p] = "committed"
    /\ cvis' = [cvis EXCEPT ![ccard[p]] = "working"]
    /\ phase' = [phase EXCEPT ![p] = "posting"]
    /\ UNCHANGED <<durable, tend, tookIn, offq, procs, hold, intake, pending, fly, cur, ccard, rel,
                   jr, notes, ohold, hist, budget>>

PostFail(p) ==
    /\ alive[p] /\ phase[p] = "committed" /\ Spend
    /\ phase' = [phase EXCEPT ![p] = "postfail"]
    /\ UNCHANGED <<durable, truth, procs, hold, intake, pending, fly, cur, ccard, rel, jr, notes,
                   ohold, hist>>

\* The post times out: it may or may not have landed.  The intent stays prepared for card recovery.
\* With "cardplan" on, a timed-out post is left to the lookup.  With it off, as in every
\* config, the owner treats it as failed, as the code does today (its card may still have
\* landed and then stays as it is).
PostTimeout(p) ==
    /\ alive[p] /\ phase[p] = "committed" /\ Spend
    /\ \E landed \in BOOLEAN : cvis' = [cvis EXCEPT ![ccard[p]] = IF landed THEN "working" ELSE @]
    /\ IF On("cardplan")
       THEN /\ hold' = Drop(p, cur[p])
            /\ cur' = [cur EXCEPT ![p] = {}] /\ ccard' = [ccard EXCEPT ![p] = 0]
            /\ phase' = [phase EXCEPT ![p] = "idle"]
       ELSE /\ phase' = [phase EXCEPT ![p] = "postfail"] /\ UNCHANGED <<hold, cur, ccard>>
    /\ UNCHANGED <<durable, tend, tookIn, offq, procs, intake, pending, fly, rel, jr, notes, ohold, hist>>

\* Recording the card id is conditional on the intent still being prepared.  If card
\* recovery got there first (this process was judged dead), the turn stops before it runs
\* and removes its card.  This is stricter than `record_turn_card_message` today, which does
\* not check that the process still counts as alive (May) and accepts the same id again.
RecordPost(p) ==
    /\ alive[p] /\ phase[p] = "posting"
    /\ IF (cst[ccard[p]] = "prepared" /\ May(p)) \/ ~On("recordcond")
       THEN /\ cst' = [cst EXCEPT ![ccard[p]] = "posted"]
            /\ phase' = [phase EXCEPT ![p] = "running"] /\ led' = LedRun(cur[p])
            /\ UNCHANGED <<cvis, hold, cur, ccard>>
       ELSE /\ cvis' = [cvis EXCEPT ![ccard[p]] =          \* lost the intent: it removes its card;
                         IF cst[ccard[p]] # "prepared" /\ @ = "working" THEN "none" ELSE @]  \* fenced: hands off
            /\ hold' = Drop(p, cur[p])
            /\ cur' = [cur EXCEPT ![p] = {}] /\ ccard' = [ccard EXCEPT ![p] = 0]
            /\ phase' = [phase EXCEPT ![p] = "idle"] /\ cst' = cst /\ led' = led
    /\ UNCHANGED <<row, cown, ncard, tend, tookIn, offq, procs, intake, pending, fly, rel, jr,
                   notes, ohold, arrived, budget>>

\* The owner knows its card was never posted: retire it and decide the rows failed, one transaction.
PostFailSettle(p) ==
    /\ On("cardplan")
    /\ alive[p] /\ phase[p] = "postfail" /\ cst[ccard[p]] = "prepared" /\ May(p)
    /\ cst' = [cst EXCEPT ![ccard[p]] = "retired"]
    /\ row' = Rows(cur[p], LAMBDA m : [Decided(m, "failed") EXCEPT !.card = 0])
    /\ owe' = [owe EXCEPT ![p] = @ \cup cur[p]]
    /\ cur' = [cur EXCEPT ![p] = {}] /\ ccard' = [ccard EXCEPT ![p] = 0]
    /\ phase' = [phase EXCEPT ![p] = "idle"]
    /\ UNCHANGED <<cown, ncard, truth, procs, hold, intake, pending, fly, rel, jr, conf, rt, ohold,
                   hist, budget>>

\* ... or that transaction fails: the intent stays prepared for card recovery.
PostSettleFail(p) ==
    /\ On("cardplan")
    /\ alive[p] /\ phase[p] = "postfail" /\ (Spend \/ ((cst[ccard[p]] # "prepared" \/ ~May(p)) /\ UNCHANGED budget))
    /\ hold' = Drop(p, cur[p])
    /\ cur' = [cur EXCEPT ![p] = {}] /\ ccard' = [ccard EXCEPT ![p] = 0]
    /\ phase' = [phase EXCEPT ![p] = "idle"]
    /\ UNCHANGED <<durable, truth, procs, intake, pending, fly, rel, jr, notes, ohold, hist>>

\* The commit of the hand-over raises: the handler cannot know whether it committed.
UnsureCommit(p) ==
    /\ ~On("cardplan") /\ On("unsure") /\ alive[p] /\ phase[p] = "prep" /\ ncard < MaxCards /\ Spend
    /\ LET c == ncard + 1
           W == {m \in cur[p] : Waiting(m) /\ row[m].owner = p /\ row[m].off = 0 /\ May(p)}
       IN \/ /\ W = cur[p]                                  \* it did commit
             /\ row' = Rows(W, LAMBDA m : [Decided(m, "card") EXCEPT !.card = c])
             /\ cst' = [cst EXCEPT ![c] = "prepared"] /\ cown' = [cown EXCEPT ![c] = p]
             /\ ncard' = c /\ ccard' = [ccard EXCEPT ![p] = c]
          \/ UNCHANGED <<durable, ccard>>                   \* it did not
    /\ phase' = [phase EXCEPT ![p] = "unsure"]
    /\ UNCHANGED <<truth, procs, hold, intake, pending, fly, cur, rel, jr, notes, ohold, hist>>

\* What the live-failure call may end for this process: its own `card` rows
\* (`card_not_posted`, a record of what happened, so not fenced) and its own waiting,
\* unmarked rows (`decide`, fenced), which exist only when the hand-over did not commit.
CallEnds(p, m) ==
    \/ row[m].st = "decided" /\ row[m].ending = "card" /\ row[m].owner = p
    \/ Waiting(m) /\ row[m].owner = p /\ row[m].off = 0 /\ May(p)

\* The live owner's turn failed between the hand-over and its card.  While the owner lives,
\* card recovery leaves that row alone, so the person is told first, where the code tells
\* today (or that telling fails), and the record follows from the retry list.
\* Two cases cannot assert failure, because someone else may still answer: a process that
\* may already be judged dead, and, where messages are replayed, a hand-over in doubt.
\* They say "may not have been handled" instead.
LiveTell(p) ==
    /\ ~On("cardplan") /\ alive[p] /\ phase[p] \in {"postfail", "unsure"}
    /\ LET uncertain == \/ lockLost[p] /\ On("staleword")
                        \/ Replays /\ phase[p] = "unsure" /\ On("unsureword")
       IN \E told \in BOOLEAN :
          /\ IF told THEN UNCHANGED budget ELSE Spend
          /\ led' = IF told
                    THEN [m \in Msgs |-> IF m \in cur[p]
                            THEN (IF uncertain
                                  THEN [led[m] EXCEPT !.unk = @ + 1, !.gap = @ + 1, !.blind = TRUE, !.norec = TRUE]
                                  ELSE [led[m] EXCEPT !.fail = @ + 1, !.gap = @ + 1, !.blind = TRUE, !.norec = TRUE,
                                                      !.bad = @ \/ led[m].ansn >= 1])
                            ELSE led[m]]
                    ELSE led
          /\ rt' = [rt EXCEPT ![p] = [m \in Msgs |-> IF m \in cur[p] THEN (IF told THEN 2 ELSE 1) ELSE @[m]]]
    /\ cur' = [cur EXCEPT ![p] = {}] /\ ccard' = [ccard EXCEPT ![p] = 0]
    /\ phase' = [phase EXCEPT ![p] = "idle"]
    /\ UNCHANGED <<durable, truth, procs, hold, intake, pending, fly, rel, jr, owe, conf, ohold, arrived>>

\* The record call, first right after the telling and then once per pass round until it
\* answers.  What it decides is confirmed with it when the person was told, and left to the
\* ordinary notice when the telling failed.  Told and recorded is no longer a lost confirmation.
\* The store has no call that does both: its record leaves the notice unshown, so a caller that
\* told the person must confirm in the same transaction.  That is this one step.  Without
\* "sametx" the record commits alone and ConfirmLate follows, with room to stop in between.
Reconcile(p, m) ==
    /\ alive[p] /\ rt[p][m] \in {1, 2}
    /\ LET told == rt[p][m] = 2
           late == told /\ CallEnds(p, m) /\ ~On("sametx")
       IN /\ IF CallEnds(p, m)
             THEN /\ row' = [row EXCEPT ![m] = [Decided(m, "failed") EXCEPT !.shown = told /\ ~late]]
                  /\ owe' = IF told THEN owe ELSE [owe EXCEPT ![p] = @ \cup {m}]
                  /\ hold' = IF told /\ ~late THEN Drop(p, {m}) ELSE hold
                  /\ led' = [led EXCEPT ![m].norec = FALSE,       \* the telling now has its record
                                         ![m].gap = IF told /\ @ > 0 THEN @ - 1 ELSE @]
             ELSE /\ hold' = Drop(p, {m}) /\ UNCHANGED <<row, owe, led>>
          /\ rt' = [rt EXCEPT ![p][m] = IF late THEN 3 ELSE 0]
    /\ UNCHANGED <<cst, cown, ncard, truth, procs, intake, queue, conf, ohold, arrived, budget>>

\* The broken caller's second transaction ("sametx" off; never enabled in the design).
ConfirmLate(p, m) ==
    /\ alive[p] /\ rt[p][m] = 3
    /\ row' = IF row[m].owner = p THEN [row EXCEPT ![m].shown = TRUE] ELSE row
    /\ hold' = Drop(p, {m}) /\ rt' = [rt EXCEPT ![p][m] = 0]
    /\ UNCHANGED <<cst, cown, ncard, truth, procs, intake, queue, owe, conf, ohold, hist, budget>>

---------------------------------------------------------------------------
\* Offers to the running reply

Reserve(p, m) ==
    /\ Steer /\ On("reserve") /\ alive[p] /\ phase[p] = "running" /\ m \in Range(pending[p])
    /\ Mine(p, m) /\ May(p) /\ row[m].off = 0 /\ offq[m] = 0 /\ tookIn[m] = 0
    /\ row' = [row EXCEPT ![m].off = ccard[p]]
    /\ UNCHANGED <<cst, cown, ncard, truth, procs, hold, intake, queue, notes, ohold, hist, budget>>

Offer(p, m) ==
    /\ Steer /\ alive[p] /\ phase[p] = "running" /\ m \in Range(pending[p])
    /\ offq[m] = 0 /\ tookIn[m] = 0
    /\ IF On("reserve") THEN row[m].off = ccard[p] ELSE Mine(p, m)
    /\ offq' = [offq EXCEPT ![m] = ccard[p]]
    /\ UNCHANGED <<durable, cvis, tend, tookIn, procs, hold, intake, queue, notes, ohold, hist,
                   budget>>

BackendTake(m) ==
    /\ offq[m] # 0 /\ tookIn[m] = 0 /\ ~tend[offq[m]]
    /\ tookIn' = [tookIn EXCEPT ![m] = offq[m]] /\ led' = LedRun({m})
    /\ UNCHANGED <<durable, cvis, tend, offq, procs, hold, intake, queue, notes, ohold, arrived, budget>>

\* The event pump sees the delivered input and records it before anything later in the stream.
Journal(p, m) ==
    /\ On("journal") /\ alive[p] /\ phase[p] = "running" /\ tookIn[m] = ccard[p] /\ m \notin jr[p]
    /\ IF Waiting(m) /\ (row[m].off = ccard[p] \/ ~On("reserve"))
       THEN /\ row' = [row EXCEPT ![m] = [Decided(m, "taken") EXCEPT !.card = ccard[p]]]
            /\ led' = LedTaken(m)
       ELSE UNCHANGED <<row, led>>
    /\ jr' = [jr EXCEPT ![p] = @ \cup {m}]
    /\ pending' = [pending EXCEPT ![p] = Without(@, m)]
    /\ hold' = IF m \in Range(pending[p]) THEN Drop(p, {m}) ELSE hold
    /\ UNCHANGED <<cst, cown, ncard, truth, procs, intake, fly, cur, ccard, phase, rel, notes,
                   ohold, arrived, budget>>

\* The same, but the record fails (one fault).  The pump makes one attempt and goes on, so the
\* answer may still be shown.  The row stays waiting and marked, and the message stays where
\* it is: the drain (Look) or the periodic pass (PassOffered) repeats the record.
JournalMiss(p, m) ==
    /\ On("journal") /\ alive[p] /\ phase[p] = "running" /\ tookIn[m] = ccard[p] /\ m \notin jr[p]
    /\ Spend
    /\ jr' = [jr EXCEPT ![p] = @ \cup {m}]
    /\ led' = [led EXCEPT ![m].jmiss = TRUE]
    /\ UNCHANGED <<durable, truth, procs, hold, intake, pending, fly, cur, ccard, phase, rel, notes,
                   ohold, arrived>>

StopTurn(p) ==
    /\ hold' = Drop(p, cur[p])
    /\ cur' = [cur EXCEPT ![p] = {}] /\ ccard' = [ccard EXCEPT ![p] = 0]
    /\ phase' = [phase EXCEPT ![p] = "idle"] /\ jr' = [jr EXCEPT ![p] = {}]

\* Before anything final goes on the card, the reply must win the intent: posted -> delivering.
\* If recovery won it first, the reply shows nothing.
AnswerDecide(p) ==
    /\ alive[p] /\ phase[p] = "running"
    /\ On("journal") => TakenIn(ccard[p]) \subseteq jr[p]
    /\ tend' = [tend EXCEPT ![ccard[p]] = TRUE]
    /\ IF (cst[ccard[p]] = "posted" /\ May(p)) \/ ~On("intentdecide")
       THEN /\ cst' = [cst EXCEPT ![ccard[p]] = IF @ = "posted" THEN "delivering" ELSE @]
            /\ phase' = [phase EXCEPT ![p] = "delivering"]
            /\ UNCHANGED <<hold, cur, ccard, jr>>
       ELSE /\ StopTurn(p) /\ cst' = cst
    /\ UNCHANGED <<row, cown, ncard, cvis, tookIn, offq, procs, intake, pending, fly, rel, notes,
                   ohold, hist, budget>>

AnswerSend(p) ==
    /\ alive[p] /\ phase[p] = "delivering"
    /\ cvis' = [cvis EXCEPT ![ccard[p]] = "answer"]
    /\ led' = LedAns(cur[p] \cup TakenIn(ccard[p]))
    /\ phase' = [phase EXCEPT ![p] = "sent"]
    /\ UNCHANGED <<durable, tend, tookIn, offq, procs, hold, intake, pending, fly, cur, ccard, rel,
                   jr, notes, ohold, arrived, budget>>

AnswerDone(p) ==
    /\ alive[p] /\ phase[p] = "sent"
    /\ cst' = [cst EXCEPT ![ccard[p]] = IF @ = "delivering" THEN "done" ELSE @]
    /\ StopTurn(p)
    /\ UNCHANGED <<row, cown, ncard, truth, procs, intake, pending, fly, rel, notes, ohold, hist,
                   budget>>

\* The turn fails after its card is up.  Same rule: it shows the failure only if it wins the intent.
FailTurn(p) ==
    /\ alive[p] /\ phase[p] = "running" /\ Spend
    /\ tend' = [tend EXCEPT ![ccard[p]] = TRUE]
    /\ IF cst[ccard[p]] = "posted" /\ May(p)
       THEN /\ cvis' = [cvis EXCEPT ![ccard[p]] = "failed"]
            /\ cst' = [cst EXCEPT ![ccard[p]] = "done"]
            /\ led' = LedCi(Linked(ccard[p]))
       ELSE UNCHANGED <<cvis, cst, led>>
    /\ StopTurn(p)
    /\ UNCHANGED <<row, cown, ncard, tookIn, offq, procs, intake, pending, fly, rel, notes, ohold,
                   arrived>>

---------------------------------------------------------------------------
\* Release: an error in the drain, or shutdown

ToFly(p) == fly[p] \cup Range(pending[p]) \cup (IF phase[p] = "prep" THEN cur[p] ELSE {})

Error(p) ==
    /\ alive[p] /\ ~draining[p] /\ ~rel[p] /\ phase[p] \in {"idle", "prep"} /\ ToFly(p) # {}
    /\ Spend
    /\ rel' = [rel EXCEPT ![p] = TRUE]
    /\ fly' = [fly EXCEPT ![p] = ToFly(p)] /\ pending' = [pending EXCEPT ![p] = <<>>]
    /\ cur' = [cur EXCEPT ![p] = IF phase[p] = "prep" THEN {} ELSE @]
    /\ phase' = [phase EXCEPT ![p] = "idle"]
    /\ UNCHANGED <<durable, truth, procs, hold, intake, ccard, jr, notes, ohold, hist>>

Shutdown(p) ==
    /\ alive[p] /\ ~draining[p] /\ p < Len(Order)
    /\ draining' = [draining EXCEPT ![p] = TRUE]
    /\ rel' = [rel EXCEPT ![p] = TRUE]
    /\ fly' = [fly EXCEPT ![p] = ToFly(p)] /\ pending' = [pending EXCEPT ![p] = <<>>]
    /\ cur' = [cur EXCEPT ![p] = IF phase[p] = "prep" THEN {} ELSE @]
    /\ phase' = [phase EXCEPT ![p] = IF phase[p] = "prep" THEN "idle" ELSE @]
    /\ UNCHANGED <<durable, truth, started, alive, lockLost, hold, intake, ccard, jr, notes, ohold,
                   hist, budget>>

\* Shutdown cancels the running turn; its card is left for card recovery.
Cancel(p) ==
    /\ alive[p] /\ draining[p]
    /\ phase[p] \in {"committed", "posting", "postfail", "running", "delivering", "sent"}
    /\ hold' = Drop(p, cur[p])
    /\ cur' = [cur EXCEPT ![p] = {}] /\ ccard' = [ccard EXCEPT ![p] = 0]
    /\ phase' = [phase EXCEPT ![p] = "idle"] /\ jr' = [jr EXCEPT ![p] = {}]
    /\ UNCHANGED <<durable, truth, procs, intake, pending, fly, rel, notes, ohold, hist, budget>>

Decidable(p, m) == Mine(p, m) /\ row[m].off = 0 /\ ~(draining[p] /\ Replays)

SettleOne(p, m) ==
    /\ alive[p] /\ rel[p] /\ m \in fly[p]
    /\ fly' = [fly EXCEPT ![p] = @ \ {m}]
    /\ IF Decidable(p, m) /\ May(p)
       THEN /\ row' = [row EXCEPT ![m] = Decided(m, "failed")]
            /\ owe' = [owe EXCEPT ![p] = @ \cup {m}] /\ hold' = hold
       ELSE /\ hold' = Drop(p, {m}) /\ UNCHANGED <<row, owe>>   \* offered, lost, or held for replay
    /\ UNCHANGED <<cst, cown, ncard, truth, procs, intake, pending, cur, ccard, phase, rel, jr,
                   conf, rt, ohold, hist, budget>>

\* The deciding write fails: the token is still released ("release" ablation: it leaks).
SettleFail(p, m) ==
    /\ alive[p] /\ rel[p] /\ m \in fly[p] /\ Decidable(p, m) /\ Spend
    /\ fly' = [fly EXCEPT ![p] = @ \ {m}]
    /\ hold' = IF On("release") THEN Drop(p, {m}) ELSE hold
    /\ UNCHANGED <<durable, truth, procs, intake, pending, cur, ccard, phase, rel, jr, notes,
                   ohold, hist>>

RelDone(p) ==
    /\ alive[p] /\ rel[p] /\ ~draining[p] /\ fly[p] = {}
    /\ rel' = [rel EXCEPT ![p] = FALSE]
    /\ UNCHANGED <<durable, truth, procs, hold, intake, pending, fly, cur, ccard, phase, jr, notes,
                   ohold, hist, budget>>

---------------------------------------------------------------------------
\* Act and confirm

Send(p, m) ==
    /\ alive[p] /\ m \in owe[p]
    /\ led' = LedNote(m, row[m].ending)
    /\ owe' = [owe EXCEPT ![p] = @ \ {m}] /\ conf' = [conf EXCEPT ![p] = @ \cup {m}]
    /\ UNCHANGED <<durable, truth, procs, hold, intake, queue, rt, ohold, arrived, budget>>

SendFail(p, m) ==
    /\ alive[p] /\ m \in owe[p] /\ Spend
    /\ owe' = [owe EXCEPT ![p] = @ \ {m}] /\ hold' = Drop(p, {m})
    /\ UNCHANGED <<durable, truth, procs, intake, queue, conf, rt, ohold, hist>>

Confirm(p, m) ==
    /\ alive[p] /\ m \in conf[p]
    /\ conf' = [conf EXCEPT ![p] = @ \ {m}] /\ hold' = Drop(p, {m})
    /\ row' = IF row[m].owner = p THEN [row EXCEPT ![m].shown = TRUE] ELSE row
    /\ UNCHANGED <<cst, cown, ncard, truth, procs, intake, queue, owe, rt, ohold, hist, budget>>

ConfirmFail(p, m) ==
    /\ alive[p] /\ m \in conf[p] /\ Spend
    /\ conf' = [conf EXCEPT ![p] = @ \ {m}] /\ hold' = Drop(p, {m})
    /\ led' = LedGap({m})
    /\ UNCHANGED <<durable, truth, procs, intake, queue, owe, rt, ohold, arrived>>

---------------------------------------------------------------------------
\* The periodic pass (new release).  It takes a token before its own write.

Passes(p) == Plan(p) /\ alive[p] /\ ~draining[p] /\ May(p)
Contained(p, m) == m \in Range(pending[p]) \cup fly[p] \cup cur[p]

\* Waiting and not offered.  A writer's row follows this design; any other row
\* follows the code of today (Teams reclaim, Discord startup replay).  A mark under a
\* non-writer is void.  A dark process fails a writer's row with a notice; it replays only
\* rows that no writer owns, the way the code does today.
PassWaiting(p, m) ==
    /\ Passes(p) /\ Waiting(m) /\ hold[p][m] = 0
    /\ LET o == row[m].owner
           mine == o = p /\ New(p) /\ On("passself")
           deadNew == New(o) /\ o # p /\ Dead(o) /\ On("recover")
           deadOld == o \in Procs /\ ~New(o) /\ o # p /\ Dead(o)
           asNew == mine \/ deadNew \/ (deadOld /\ ~On("workers"))
       IN /\ row[m].off = 0 \/ (deadOld /\ On("void"))
          /\ \/ /\ (New(p) /\ (mine \/ deadNew \/ deadOld)) \/ (Dark(p) /\ deadOld /\ On("readold"))
                /\ Replays \/ (Platform = "discord" /\ ReplayOn)
                /\ ~Contained(p, m) /\ m \notin ohold[p]
                /\ row' = [row EXCEPT ![m].owner = p, ![m].off = 0]
                /\ IF New(p)
                   THEN /\ pending' = [pending EXCEPT ![p] = Append(@, m)]
                        /\ hold' = Give(p, {m}) /\ UNCHANGED <<ohold, led>>
                   ELSE /\ ohold' = [ohold EXCEPT ![p] = @ \cup {m}]
                        /\ led' = [led EXCEPT ![m].old = TRUE]
                        /\ UNCHANGED <<pending, hold>>
                /\ owe' = owe
             \/ /\ asNew /\ (~Replays \/ Dark(p))      \* a reader never runs a writer's message
                /\ row' = [row EXCEPT ![m] = [Decided(m, "failed") EXCEPT !.owner = p]]
                /\ owe' = [owe EXCEPT ![p] = @ \cup {m}] /\ hold' = Give(p, {m})
                /\ UNCHANGED <<pending, ohold, led>>
    /\ UNCHANGED <<cst, cown, ncard, truth, procs, intake, fly, cur, ccard, phase, rel, jr, conf, rt,
                   arrived, budget>>

\* Waiting and offered to a reply: evidence, or "may not have been handled".
PassOffered(p, m) ==
    /\ Passes(p) /\ Waiting(m) /\ row[m].off # 0 /\ New(row[m].owner) /\ hold[p][m] = 0
    /\ LET c == row[m].off
           o == row[m].owner
       IN \/ /\ o = p /\ tookIn[m] = c /\ On("takenretry")
             /\ row' = [row EXCEPT ![m] = [Decided(m, "taken") EXCEPT !.card = c]]
             /\ led' = LedTaken(m) /\ UNCHANGED <<owe, hold>>
          \/ /\ o = p /\ tookIn[m] # c /\ tend[c]
             /\ row' = [row EXCEPT ![m].off = 0]
             /\ UNCHANGED <<owe, hold, led>>
          \/ /\ o # p /\ Dead(o) /\ On("recover")
             /\ row' = [row EXCEPT ![m] = [Decided(m, "unknown") EXCEPT !.owner = p]]
             /\ owe' = [owe EXCEPT ![p] = @ \cup {m}] /\ hold' = Give(p, {m}) /\ led' = led
    /\ UNCHANGED <<cst, cown, ncard, truth, procs, intake, queue, conf, rt, ohold, arrived, budget>>

\* Decided, the act is a notice, not confirmed: adopt it and send.
PassOwed(p, m) ==
    /\ Passes(p) /\ On("confirm") /\ hold[p][m] = 0
    /\ row[m].st = "decided" /\ row[m].ending \in {"failed", "unknown"} /\ ~row[m].shown
    /\ Plan(row[m].owner) /\ (row[m].owner = p \/ Dead(row[m].owner))
    /\ row' = [row EXCEPT ![m].owner = p]
    /\ owe' = [owe EXCEPT ![p] = @ \cup {m}] /\ hold' = Give(p, {m})
    /\ led' = IF row[m].owner # p THEN [led EXCEPT ![m].adopted = TRUE] ELSE led
    /\ UNCHANGED <<cst, cown, ncard, truth, procs, intake, queue, conf, rt, ohold, arrived, budget>>

\* Card recovery.  It must win the intent before it touches the card (one step here: the
\* reply checks the intent before its own final act).  An intent that is being delivered is
\* left alone while its owner may still be sending.
PassCard(p, c) ==
    /\ On("cardplan") /\ Passes(p) /\ cst[c] \in {"prepared", "posted", "delivering"}
    /\ IF cst[c] = "delivering" /\ On("intentdecide") THEN ~alive[cown[c]] \/ ~On("waitdelivering")
       ELSE (cown[c] # p /\ Dead(cown[c])) \/ (cown[c] = p /\ ccard[p] # c)   \* never its own running turn
    /\ LET L == {m \in Msgs : row[m].card = c /\ row[m].ending = "card"} IN
       \/ /\ Probe /\ cvis[c] \in {"answer", "failed", "interrupted"}   \* an ending was delivered
          /\ cst' = [cst EXCEPT ![c] = "done"] /\ UNCHANGED <<cvis, row, led>>
       \/ /\ Probe /\ cvis[c] = "working"                          \* up, and no answer: interrupted
          /\ cvis' = [cvis EXCEPT ![c] = "interrupted"]
          /\ cst' = [cst EXCEPT ![c] = "done"] /\ row' = row /\ led' = LedCi(Linked(c))
       \/ /\ Probe /\ cvis[c] = "none"                             \* proven never posted: reopen
          /\ cst' = [cst EXCEPT ![c] = "retired"] /\ UNCHANGED <<cvis, led>>
          /\ row' = IF On("cardlink")
                    THEN Rows(L, LAMBDA m : [NoRow EXCEPT !.st = "waiting", !.owner = row[m].owner])
                    ELSE row
       \/ /\ ~Probe                                                \* cannot be told: card left as it is
          /\ cst' = [cst EXCEPT ![c] = "retired"] /\ UNCHANGED <<cvis, led>>
          /\ row' = IF On("cardlink")
                    THEN Rows(Linked(c), LAMBDA m : [Decided(m, "unknown") EXCEPT !.owner = p, !.card = 0,
                                                                                 !.shown = FALSE])
                    ELSE row
    /\ UNCHANGED <<cown, ncard, tend, tookIn, offq, procs, hold, intake, queue, notes, ohold, arrived,
                   budget>>

\* An approximation of today's card recovery, run by a process of this design.  Discord
\* reopens the rows of every dead owner's intent whose card id was never recorded; the code
\* searches first, and records and edits a card that did land.  Teams edits a card whose id
\* it knows without looking, and here does nothing for one whose id was never recorded; the
\* code can find that card by its Cancel key and interrupt it.  Slack reads the card first.
\* Neither Teams nor Slack touches the rows.
MainCard(p, c) ==
    /\ ~On("cardplan") /\ Plan(p) /\ alive[p] /\ ~draining[p]
    /\ cst[c] \in {"prepared", "posted", "delivering"} /\ cown[c] # p /\ Dead(cown[c])
    /\ LET known == cst[c] # "prepared"                 \* the card's id was recorded
           edit == IF Platform = "teams" THEN known /\ cvis[c] \in {"working", "answer"}
                   ELSE cvis[c] = "working" /\ (known \/ Platform = "slack")
           reopen == Platform = "discord" /\ ~known
       IN /\ cvis' = [cvis EXCEPT ![c] = IF edit THEN "interrupted" ELSE @]
          /\ led' = IF edit THEN LedCi(Linked(c)) ELSE led
          /\ cst' = [cst EXCEPT ![c] = IF edit \/ cvis[c] = "answer" THEN "done" ELSE "retired"]
          /\ row' = IF reopen
                    THEN Rows({m \in Msgs : row[m].card = c /\ row[m].ending = "card"},
                              LAMBDA m : [row[m] EXCEPT !.st = "waiting"])
                    ELSE row
    /\ UNCHANGED <<cown, ncard, tend, tookIn, offq, procs, hold, intake, queue, notes, ohold, arrived,
                   budget>>

---------------------------------------------------------------------------
\* Processes

Die(p) ==
    /\ alive' = [alive EXCEPT ![p] = FALSE]
    /\ hold' = [hold EXCEPT ![p] = [m \in Msgs |-> 0]]
    /\ claiming' = [claiming EXCEPT ![p] = {}] /\ claimed' = [claimed EXCEPT ![p] = {}]
    /\ pending' = [pending EXCEPT ![p] = <<>>] /\ fly' = [fly EXCEPT ![p] = {}]
    /\ cur' = [cur EXCEPT ![p] = {}] /\ ccard' = [ccard EXCEPT ![p] = 0]
    /\ phase' = [phase EXCEPT ![p] = "idle"] /\ rel' = [rel EXCEPT ![p] = FALSE]
    /\ jr' = [jr EXCEPT ![p] = {}]
    /\ owe' = [owe EXCEPT ![p] = {}] /\ conf' = [conf EXCEPT ![p] = {}]
    /\ rt' = [rt EXCEPT ![p] = [m \in Msgs |-> 0]]
    /\ ohold' = [ohold EXCEPT ![p] = {}]
    \* A notice sent and not yet recorded as sent is a lost confirmation.
    /\ led' = LedGap(conf[p])
    /\ UNCHANGED <<durable, truth, started, draining, lockLost, arrived>>

Exit(p) == alive[p] /\ draining[p] /\ Die(p) /\ UNCHANGED budget
Crash(p) ==
    /\ alive[p] /\ p < Len(Order) /\ crashes < MaxCrash
    /\ crashes' = crashes + 1 /\ UNCHANGED <<nfault, ndup>> /\ Die(p)

\* Judged dead by the others (lock gone, heartbeat lapsed) while still running.  It knows by
\* its own clock: it starts nothing new and winds down like a shutdown.
LoseLock(p) ==
    /\ Overlap /\ alive[p] /\ ~lockLost[p] /\ ~draining[p] /\ p < Len(Order)
    /\ lockLost' = [lockLost EXCEPT ![p] = TRUE]
    /\ IF On("deathrule")
       THEN /\ draining' = [draining EXCEPT ![p] = TRUE]
            /\ rel' = [rel EXCEPT ![p] = TRUE]
            /\ fly' = [fly EXCEPT ![p] = ToFly(p)] /\ pending' = [pending EXCEPT ![p] = <<>>]
            /\ cur' = [cur EXCEPT ![p] = IF phase[p] = "prep" THEN {} ELSE @]
            /\ phase' = [phase EXCEPT ![p] = IF phase[p] = "prep" THEN "idle" ELSE @]
       ELSE UNCHANGED <<draining, rel, fly, pending, cur, phase>>      \* stalled: it does not notice
    /\ UNCHANGED <<durable, truth, started, alive, hold, intake, ccard, jr, notes, ohold, hist,
                   budget>>

Boot(p) ==
    /\ p > 1 /\ ~started[p] /\ started[p - 1] /\ (~alive[p - 1] \/ lockLost[p - 1])
    /\ started' = [started EXCEPT ![p] = TRUE] /\ alive' = [alive EXCEPT ![p] = TRUE]
    /\ UNCHANGED <<durable, truth, draining, lockLost, hold, intake, queue, notes, ohold, hist,
                   budget>>

---------------------------------------------------------------------------
\* An old-release process, as an abstraction of today's code: it may answer, notify
\* or lose a message, with or without closing the row, and never looks at
\* the new columns.

OArrive(p, m) ==
    /\ p \in Procs /\ ~New(p) /\ alive[p] /\ m \notin arrived
    /\ arrived' = arrived \cup {m}
    /\ row' = [row EXCEPT ![m] = IF Platform = "slack"
                 THEN [NoRow EXCEPT !.st = "decided", !.ending = "legacy"]
                 ELSE [NoRow EXCEPT !.st = "waiting", !.owner = p]]
    /\ ohold' = [ohold EXCEPT ![p] = @ \cup {m}]
    /\ led' = [led EXCEPT ![m].old = TRUE]
    /\ UNCHANGED <<cst, cown, ncard, truth, procs, hold, intake, queue, notes, budget>>

OTake(p, m) ==
    /\ p \in Procs /\ ~Plan(p) /\ alive[p] /\ m \notin ohold[p]
    /\ Platform = "teams" \/ (Platform = "discord" /\ ReplayOn)
    /\ Waiting(m) /\ Dead(row[m].owner)
    /\ row' = [row EXCEPT ![m].owner = p]
    /\ ohold' = [ohold EXCEPT ![p] = @ \cup {m}]
    /\ led' = [led EXCEPT ![m].old = TRUE]
    /\ UNCHANGED <<cst, cown, ncard, truth, procs, hold, intake, queue, notes, arrived, budget>>

OEnd(p, m, kind, close) ==
    /\ p \in Procs /\ ~New(p) /\ alive[p] /\ m \in ohold[p]
    /\ led[m].ans + led[m].onote < 2
    /\ ohold' = [ohold EXCEPT ![p] = @ \ {m}]
    /\ row' = IF close /\ row[m].st # "none" THEN [row EXCEPT ![m] = Decided(m, "old")] ELSE row
    /\ led' = [led EXCEPT ![m] =
                 IF kind = "answer" THEN [@ EXCEPT !.ans = @ + 1]
                 ELSE IF kind = "notice" THEN [@ EXCEPT !.onote = @ + 1] ELSE @]
    /\ UNCHANGED <<cst, cown, ncard, truth, procs, hold, intake, queue, notes, arrived, budget>>

\* An old release's card recovery: Teams and Slack retire an unposted card and leave
\* its messages as they are; Discord sets them waiting again without clearing anything.
ORetire(p, c) ==
    /\ p \in Procs /\ ~Plan(p) /\ alive[p] /\ cst[c] \in {"prepared", "posted"} /\ ~alive[cown[c]]
    /\ IF cvis[c] = "working"
       THEN /\ cvis' = [cvis EXCEPT ![c] = "interrupted"] /\ cst' = [cst EXCEPT ![c] = "done"]
            /\ row' = row /\ led' = LedCi(Linked(c))
       ELSE /\ cst' = [cst EXCEPT ![c] = "retired"] /\ cvis' = cvis /\ led' = led
            /\ row' = IF Platform = "discord"
                      THEN Rows({m \in Msgs : row[m].card = c /\ row[m].ending = "card"},
                                LAMBDA m : [row[m] EXCEPT !.st = "waiting"])
                      ELSE row
    /\ UNCHANGED <<cown, ncard, tend, tookIn, offq, procs, hold, intake, queue, notes, ohold, arrived,
                   budget>>

---------------------------------------------------------------------------

\* Steps the design must take when it can (no fault, no outside choice).
Prog ==
    \/ \E p \in Procs :
          \/ Select(p) \/ Compose(p) \/ CommitCard(p) \/ PostCard(p) \/ RecordPost(p)
          \/ PostFailSettle(p) \/ LiveTell(p) \/ AnswerDecide(p) \/ AnswerSend(p) \/ AnswerDone(p) \/ Cancel(p) \/ RelDone(p) \/ Exit(p) \/ Boot(p)
          \/ \E m \in Msgs :
                \/ Arrive(p, m) \/ Claim(p, m) \/ Enqueue(p, m) \/ Look(p, m) \/ Journal(p, m)
                \/ SettleOne(p, m) \/ Send(p, m) \/ Confirm(p, m) \/ Reconcile(p, m) \/ ConfirmLate(p, m)
                \/ PassWaiting(p, m) \/ PassOffered(p, m) \/ PassOwed(p, m)
          \/ \E c \in Cards : PassCard(p, c) \/ MainCard(p, c)

Other ==
    \/ \E m \in Msgs : BackendTake(m)
    \/ \E p \in Procs :
          \/ PostFail(p) \/ PostTimeout(p) \/ PostSettleFail(p) \/ UnsureCommit(p) \/ (\E c \in Cards : ORetire(p, c)) \/ FailTurn(p) \/ Error(p) \/ Shutdown(p)
          \/ Crash(p) \/ LoseLock(p)
          \/ \E m \in Msgs :
                \/ Redeliver(p, m) \/ HandlerCancel(p, m) \/ AskFail(p, m) \/ JournalMiss(p, m) \/ Reserve(p, m)
                \/ Offer(p, m) \/ SettleFail(p, m) \/ SendFail(p, m) \/ ConfirmFail(p, m)
                \/ OArrive(p, m) \/ OTake(p, m)
                \/ \E k \in {"answer", "notice", "drop"}, cl \in BOOLEAN : OEnd(p, m, k, cl)

Next == Prog \/ Other
Spec == Init /\ [][Next]_vars /\ WF_vars(Prog)

---------------------------------------------------------------------------
\* Properties

In(S, m) == IF m \in S THEN 1 ELSE 0
Tokens(p, m) == In(claiming[p], m) + In(claimed[p], m) + In(Range(pending[p]), m) + In(fly[p], m)
                + In(cur[p], m) + In(owe[p], m) + In(conf[p], m) + (IF rt[p][m] # 0 THEN 1 ELSE 0)

RowOK(r) ==
    /\ r.st \in {"none", "waiting", "decided"} /\ r.owner \in 0..Len(Order)
    /\ r.ending \in {"-", "card", "taken", "failed", "unknown", "legacy", "old"}
    /\ r.off \in 0..MaxCards /\ r.shown \in BOOLEAN /\ r.card \in 0..MaxCards

TypeOK ==
    /\ \A m \in Msgs : RowOK(row[m]) /\ tookIn[m] \in 0..MaxCards /\ offq[m] \in 0..MaxCards
    /\ \A c \in Cards : /\ cst[c] \in {"none", "prepared", "posted", "delivering", "done", "retired"}
                        /\ cvis[c] \in {"none", "working", "answer", "failed", "interrupted"}
    /\ \A p \in Procs : /\ phase[p] \in {"idle", "prep", "unsure", "committed", "posting", "postfail",
                                         "running", "delivering", "sent"}
                        /\ \A m \in Msgs : rt[p][m] \in 0..3
                        /\ Len(pending[p]) <= Cardinality(Msgs)
                        /\ \A m \in Msgs : hold[p][m] \in 0..3
    /\ \A m \in Msgs : led[m].ans \in 0..3 /\ led[m].fail \in 0..4 /\ led[m].unk \in 0..4 /\ led[m].ci \in 0..4 /\ led[m].run \in 0..6
                       /\ led[m].jmiss \in BOOLEAN /\ led[m].jrep \in BOOLEAN

\* A token exists exactly while a handler or one of the queue's containers has the message.
TokenTruth ==
    \A p \in Procs, m \in Msgs : Plan(p) /\ alive[p] => hold[p][m] = Tokens(p, m)

Strict(m) == ~led[m].old
\* What the author saw, counted when it happened: answers, failure notices, uncertainty
\* notices, and cards that ended as failed or interrupted while the message was linked.
\* A message recorded as taken into a card that had already ended badly is covered by that card.
TakenSeen(m) == IF row[m].ending = "taken" /\ led[m].ci = 0 /\ row[m].card # 0
                   /\ cvis[row[m].card] \in {"failed", "interrupted"} THEN 1 ELSE 0
Endings(m) == led[m].ans + led[m].fail + led[m].unk + led[m].ci + TakenSeen(m)
Resolved(m) == Endings(m) >= 1

NoDoubleAnswer == \A m \in Msgs : Strict(m) => led[m].ans <= 1
\* No message is worked on twice: a reply that may have started on it is never followed by another.
NoRerun == \A m \in Msgs : Strict(m) => led[m].run <= 1
\* A live failure told before its record is written, and not recorded since (`norec`), is
\* the one stated exception: `NeverBlindThenAnswer` pins that leftover in its own configs.
\* Once `Reconcile` has recorded it the exemption ends.  These properties test that two
\* things both happened, not which came first.
NoAnswerAndFail == \A m \in Msgs : Strict(m) /\ ~led[m].norec => ~(led[m].ans >= 1 /\ led[m].fail >= 1)
NeverBlindThenAnswer == \A m \in Msgs : ~(led[m].norec /\ led[m].ans >= 1)
\* Without any exemption; holds where nothing reopens a `card` row (Teams, Slack).
NeverFailThenAnswer == \A m \in Msgs : Strict(m) => ~(led[m].fail >= 1 /\ led[m].ans >= 1)
\* At most one ending seen, plus one per lost confirmation.  Not used by any config.
OneEnding == \A m \in Msgs : Strict(m) =>
    Endings(m) <= 1 + led[m].gap + (IF led[m].jmiss /\ led[m].ans >= 1 /\ led[m].unk >= 1 THEN 1 ELSE 0)
\* The same without the "may not have been handled" notice.  Not used by any config.
OneEndingOrUnknown ==
    \A m \in Msgs : Strict(m) => led[m].ans + led[m].fail + led[m].ci <= 1 + led[m].gap

EndingTruth ==
    \A m \in Msgs :
        /\ row[m].ending = "taken" => row[m].card # 0 /\ tookIn[m] = row[m].card
        /\ row[m].st = "decided" /\ row[m].ending = "card"
              => row[m].card # 0 /\ cst[row[m].card] \in {"prepared", "posted", "delivering", "done"}
        /\ row[m].shown => led[m].fail + led[m].unk >= 1

\* --- The message's own record; what a card shows afterwards is not checked ------------
EndingTruthA ==
    \A m \in Msgs :
        /\ row[m].ending = "taken" => row[m].card # 0 /\ tookIn[m] = row[m].card
        /\ row[m].shown => led[m].fail + led[m].unk >= 1
\* Never both an answer and a notice of either kind.  While the record of a taken message is
\* missing (`jmiss`) an uncertainty notice does not count; a failure notice always does.
NoAnswerAndNotice ==
    \A m \in Msgs : Strict(m) /\ ~led[m].norec =>
        ~(led[m].ans >= 1 /\ led[m].fail + (IF led[m].jmiss THEN 0 ELSE led[m].unk) >= 1)
\* The exempted pair itself, pinned as a leftover in its own config.
NeverMissThenUnknown == \A m \in Msgs : ~(led[m].jmiss /\ led[m].ans >= 1 /\ led[m].unk >= 1)
\* When the design has no step left, no record of a taken message is still missing.  Only
\* for one process that never stops: a stop before the retry loses the record.
MissRecorded == (~ENABLED Prog) => \A m \in Msgs : ~led[m].jmiss
\* At most one notice, plus one for each lost confirmation.
NoticeOnce == \A m \in Msgs : Strict(m) => led[m].fail + led[m].unk <= 1 + led[m].gap
\* When the design has no step left, every message it answers for was handed to a reply
\* (its turn's card, or the reply that took it), or its author was told.
Handed(m) == row[m].st = "decided" /\ row[m].ending \in {"card", "taken"}
Told(m) == led[m].ans + led[m].fail + led[m].unk >= 1

\* With no fault, crash, shutdown or lost lock, nobody is told anything went wrong.
NoFault ==
    /\ nfault = 0 /\ crashes = 0
    /\ \A p \in Procs : ~draining[p] /\ ~lockLost[p] /\ (started[p] => alive[p])
Healthy == NoFault => \A m \in Msgs : led[m].fail = 0 /\ led[m].unk = 0 /\ led[m].ci = 0

\* Whatever old releases did, the processes of this design between them never answer a
\* message twice, never send a failure notice after their own answer, never answer after a
\* failure notice that has its record, and send at most one notice plus one for each lost
\* confirmation.  An answer after a failure told without a record (`norec`) is not counted.
NewNoHarm == \A m \in Msgs : ~led[m].bad /\ led[m].fail + led[m].unk <= 1 + led[m].gap
\* Its first conjunct alone: everything above except the limit on notices.
NoFailAfterAnswer == \A m \in Msgs : ~led[m].bad

\* The messages this design answers for: admitted, never held by an old release or a dark
\* process, with a process of this design available and no old release running.
\* NoSilentEnd, which asks for an ending the author saw, is not used by any config;
\* HandedOrTold is the narrower check that is.
Answerable(m) ==
    /\ row[m].st # "none" /\ Strict(m)        \* admitted: it has a row
    /\ \E p \in Procs : alive[p] /\ Plan(p) /\ ~lockLost[p] /\ ~draining[p]
    /\ \A p \in Procs : alive[p] => Plan(p)
NoSilentEnd == (~ENABLED Prog) => \A m \in Msgs : Answerable(m) => Resolved(m)
HandedOrTold == (~ENABLED Prog) => \A m \in Msgs : Answerable(m) => Handed(m) \/ Told(m)
LiveA == \A m \in Msgs : (row[m].st # "none") ~> (Handed(m) \/ Told(m))

\* Where messages are replayed (Teams, Discord with startup replay), when no step is left, a
\* process of this design is available and no old release runs, nothing stays waiting under
\* a dead owner, whoever owned it.  Written the other way round (while something does, a step
\* is left), so that TLC works out ENABLED only in the states where it matters.
NoStranded ==
    ((Replays \/ (Platform = "discord" /\ ReplayOn))
        /\ (\E p \in Procs : alive[p] /\ Plan(p) /\ ~lockLost[p] /\ ~draining[p])
        /\ (\A p \in Procs : alive[p] => Plan(p))
        /\ \E m \in Msgs : Waiting(m) /\ Dead(row[m].owner))
    => ENABLED Prog

\* Once a reader has started and before any writer has: no notice of this design was sent, and
\* no row has an ending, a mark or a confirmation of this design.
ReaderLeavesOldRows ==
    ((\E p \in Procs : Dark(p) /\ started[p]) /\ (\A p \in Procs : started[p] => ~New(p)))
    => \A m \in Msgs : /\ led[m].fail = 0 /\ led[m].unk = 0
                       /\ row[m].ending \in {"-", "legacy", "old"} /\ row[m].off = 0 /\ ~row[m].shown

\* Where nothing replays, old and new releases together send at most one notice, plus one
\* for each lost confirmation.
MixedOneNotice ==
    (~Replays /\ ~(Platform = "discord" /\ ReplayOn))
    => \A m \in Msgs : led[m].onote + led[m].fail + led[m].unk <= 1 + led[m].gap

\* NoSilentEnd as a temporal property.  Not used by any config; the live configs use LiveA.
Live == \A m \in Msgs : (row[m].st # "none") ~> Resolved(m)

\* Witnesses: each must be violated, showing the state is reachable.
WitnessTaken == \A m \in Msgs : row[m].ending # "taken"
\* A record that failed once, and the row still ends as taken.
WitnessMissRepeated == \A m \in Msgs : ~(led[m].jrep /\ row[m].ending = "taken")
WitnessUnknown == \A m \in Msgs : led[m].unk = 0
WitnessReopened == ~\E c \in Cards : cst[c] = "retired" /\ \E m \in Msgs : led[m].ans >= 1
WitnessAdopted == ~\E m \in Msgs : led[m].adopted /\ row[m].shown
WitnessAllAnswered == ~\A m \in Msgs : led[m].ans = 1
WitnessRepeat == \A m \in Msgs : led[m].fail <= 1
WitnessReconciled == ~\E m \in Msgs : led[m].blind /\ row[m].shown /\ row[m].ending = "failed"
WitnessReconciledWaiting ==
    ~\E m \in Msgs : led[m].blind /\ row[m].shown /\ row[m].ending = "failed" /\ row[m].card = 0
=============================================================================
