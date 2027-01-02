# Teams restarts

What happens to running and waiting messages when Daimon's Teams service stops,
and how to have Daimon follow up on those that got no answer.

## Restart behaviour

Running turns get 60 seconds on shutdown, so give the container a 90-second stop
grace (see [operations](operations.md#deploy-without-dropping-turns)). The next
boot marks the card of each turn cut off as interrupted.

The next process runs waiting messages, and asks the senders of those 10 minutes
to 24 hours old to resend, where Daimon may post. A turn that had started is
never rerun, but a follow-up that a running reply had taken can be answered
twice if the process is cut off. Messages sent to 1:1 chats meanwhile are lost.

A reply that Daimon reads back after a restart answers only workflow questions
asked before it was sent. One sent at the same moment as a question may not
count; the question stays open.

Unless a clean stop was recorded, the next process takes over about three
minutes after the old one's last heartbeat, at its next 30-second check, once
the database has released the old lock. A process without its database for 140
seconds stops; a forced exit 100 seconds later is the fallback. Its supervisor
must restart it.

## Message recovery

[`DAIMON_FEATURES__TEAMS_MESSAGE_LIFECYCLE=on`](features.md)
makes Daimon record how the messages it stored from channels and group chats
ended. It is off by default and does not cover 1:1 chats. Thirty seconds after
each look, Daimon looks again for messages that nobody is working on. Where it
has a usable address and may still post, it tries this:

- It answers one that never started, also after a crash. If it is more than 10
  minutes old, it asks the sender to send it again.
- It posts a notice about one whose reply failed before its card appeared,
  unless the sender was told already.
- It posts a notice about one that a running reply may or may not have read.

Daimon tries not to answer a message meant for a [workflow](workflows.md) as
chat after a restart. If it arrived during the stop, or Daimon cannot tell
whether a workflow wants it, its sender is asked to send it again. That works if
the workflow still listens and the person may start it. A plain answer to a
workflow's question, without a mention, gets no such notice: the question stays
open.

Daimon cannot always know. A message whose workflow had started is answered as
chat, or starts another workflow, if the record of it was lost and that workflow
was switched off since. Someone can be asked to send a message again although its
workflow started, if Daimon was cut off before it recorded that.

Forms submitted in a channel or group chat are kept the same way. A notice that
cannot be posted runs out about 10 minutes after Daimon first looked at the
message this way, however long ago it arrived.

A notice can appear twice: when Teams delivered it but did not confirm that in
time, when Teams accepted it and the database failed to record that, or when a
process that was counted as stopped was still sending it. It can also
come beside a card marked as interrupted, when a stop cut the reply while Teams
was still taking its card. A notice about a message that only Daimon could see
is never posted for everyone.

A command such as `/new` that was already recorded as decided when a stop or
crash came is neither run again nor reported. If Daimon crashes in the moment between
recording that a reply starts and posting its card, the sender sees neither.

Before you turn it on, run the same release on every Daimon service. Change it
with a restart, and do not run processes with and without it side by side. When
you turn it off, people whose messages were still waiting are asked to send them
again.

To go back to an older release, first run this one without the setting until
this count of open messages is 0:

```sql
SELECT count(*) FROM teams_message_admissions
WHERE kind IS DISTINCT FROM 'personal' AND user_id IS NOT NULL
  AND (handled IS FALSE
       OR (shown_at IS NULL AND ending IN ('failed', 'unknown', 'refused')));
```

An older release would answer those messages instead, even a follow-up that a
reply had already taken, and send no notice that is still due. It also does not
know the setting and refuses to start with it, whatever its value: leave the
variable out entirely, rather than `off`, while an older release shares the
environment.
