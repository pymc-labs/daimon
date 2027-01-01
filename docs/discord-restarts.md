# Discord restarts

What happens to waiting messages when Daimon's Discord service stops, and how to
have Daimon follow up on those that got no answer.

## Restart behaviour

A restart leaves an answer that is already shown. It puts an answer that was
finished but not shown onto the card, and marks any other running turn as
interrupted. A message that was waiting when Daimon stopped, or whose card was
not up yet, can end without a word. With
[startup replay](operations.md#deploy-without-dropping-turns), the next process
answers those that it finds inside the replay window.

## Message recovery

[`DAIMON_FEATURES__DISCORD_MESSAGE_LIFECYCLE=on`](features.md) makes Daimon
record how a message ended, and try to tell the people it did not answer. It is
off by default and being tried out.

It covers mentions, and replies to Daimon, from the moment Daimon has stored
them until their progress card is up. That includes follow-ups that wait behind
a reply in their thread. Direct messages are not covered. When a process stopped
just as a card went up, and the next one cannot look for that card, the sender
gets a notice as well.

### The notice

The notice asks the person to send the message again and pings nobody.

- When a reply fails while Daimon runs, the notice is sent at once, into the
  thread if one is open. If that fails, a check that runs every 30 seconds tries
  again. The check always replies in public where the message was written. For a
  mention that was to open a thread, that is the parent channel.
- After a clean stop the notice comes about 30 seconds after the next process is
  connected to Discord; after a crash, about three minutes. Startup replay can
  add up to five minutes, and a long backlog takes longer.
- The check tries a notice for about 10 minutes, counted from its first look at
  the message. Before that it waits up to 10 minutes when it cannot tell whether
  it may post there. It does not post where a rule forbids it.
- In rare cases, such as a lost connection to Discord, a notice appears twice.

### Stops and startup replay

- With startup replay on, the next process answers the messages it finds and can
  take over, and sends a notice for the rest. When the reply before a follow-up
  may have read it, the notice says that Daimon is not sure.
- With replay off, a stop tries to send the notices for queued messages itself.
  The next process does what is left.
- Daimon tries to keep chat mentions that arrive while it finishes its running
  turns. It leaves out those that a workflow may take, and stores nothing in the
  last seconds of a stop.
- The waits of a stop add up to 88 seconds, and closing the connection to
  Discord comes on top. Allow at least 95 seconds before the container is
  killed.

### Turn it on and off

Upgrade every Daimon process that shares the environment first. An older release
refuses to start while the variable is set, also when it says `off`. A change
applies after a restart.

To go back to a release without this setting:

1. Turn it `off` and restart Discord. This release goes on sending the notices
   that are owed. Count the messages that are still open:

   ```sql
   SELECT count(*) FROM discord_message_admissions
   WHERE handled IS FALSE
      OR (shown_at IS NULL AND ending IN ('failed', 'unknown', 'refused'));
   ```

   Messages that are being handled count too. At 0 nobody is owed anything. An
   older release sends none of these notices, and no waiting time makes a higher
   count safe.
2. Remove the variable from every Daimon process that shares the environment.
3. Start the older release.

Only one process at a time is connected to Discord. While an old and a new
release run side by side, both can end up waiting for the other. If neither has
connected after three minutes, restart the older one.
