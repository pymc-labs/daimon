# Recover Slack messages after a restart

Normally a Slack message that waited when Daimon stopped, or that had no
progress card yet when Daimon crashed, can end without a word. Set
`DAIMON_FEATURES__SLACK_MESSAGE_LIFECYCLE=on` and restart Slack to have Daimon
record how a message ends and try to tell the people it did not answer. This is
off by default and being tried out.

It covers @mentions in channels, from the moment Daimon has stored them until
their progress card is up. That includes follow-ups that wait behind a reply in
their thread. Direct messages are not covered, and neither is a mention that
Daimon could not store, for example because Slack or the database did not
answer.

A turn whose card is up gets no such notice. As without this setting, the next
start looks for the card and marks it as interrupted. That look is limited, so
in a very busy thread a card can keep saying that Daimon is working, and nobody
is told.

## What people see

- The notice asks the person to send the message again. Daimon never runs the
  message again by itself. The notice is a reply in the message's thread, which
  everybody in the channel can read, and mentions nobody by name.
- When Daimon stops, it tries to tell the people whose messages still wait.
  The next process tries to tell the rest soon after it starts, or about three
  and a half minutes after a crash. A long backlog takes longer.
- A notice is not certain. Daimon tries for about 10 minutes, and a round that
  is under way then can still send one later. Before that, a message can wait
  up to 10 minutes more while the channel's rules can't be read. A crash in the
  moment before the progress card appears can still end a message without a
  word.
- The same notice can appear twice, for example when the connection to Slack
  or the database broke before Daimon heard that the first one arrived.
- When the database does not accept a mention, Daimon tries once to say so, as
  it does with the setting off. Nothing repeats that notice.
- Daimon reads the channel's rules again before a notice, and sends nothing when
  they say that it may not post. When it can't read them, the process that took
  the mention still tries to send its notice, because posting was allowed then.
  The check for messages that were left behind waits until the rules can be
  read. It skips workspaces that removed Daimon.
- When Slack asks Daimon to send a notice again later, Daimon does not read the
  channel's rules a second time. Both tries together take at most 30 seconds.
- When two Slack processes run at once and one of them is stopping, a person
  can be asked to repeat a message that already started a workflow.
- Mentions that arrive while Daimon finishes its running turns are stored, and
  the next process asks their senders to send them again. Not stored are those
  that a workflow may have, those whose storing fails, and all that come in the
  last seconds of a stop.
- A turn that has no card yet when the stop begins is not started any more, and
  Daimon tries to tell its sender.
- A turn that waits for a free slot has its card already. When it gets its slot
  after the stop began, it does not start and the card says that Daimon
  restarted. When its wait ends in another way, the card says why, as always.
- The **Hand over** button only says, in private, that Daimon picks the agent.
  That answer is not repeated.
- A stop is planned to take at most 86 seconds. Keep the
  [95-second timeout](operations.md#deploy-without-dropping-turns), and give
  other hosts at least 90 seconds.

## Turn it on and off

Every Daimon process that reads these variables must run a release that has
this setting. An older one refuses to start while the variable is set, also
when it says `off`. Add it only after all of them are upgraded, the scheduler
too: an older scheduler deletes old messages without looking whether a notice
is owed.

After you turn it off again, the next process still tries to send the notices
that were owed, and records no new ones.

### Go back to an older release

Let this release finish first:

1. Set it to `off` and restart Slack. No Slack process that had it on may still
   run.
2. Keep one Slack process of this release and the scheduler running until this
   query returns no workspace that Daimon still serves:

   ```sql
   SELECT team_id, count(*)
   FROM slack_event_dedup
   WHERE NOT handled
      OR (ending IN ('failed', 'unknown', 'refused') AND shown_at IS NULL)
   GROUP BY team_id;
   ```

   A workspace that is archived or has no stored bot token gets no notice, so
   its rows can stay for a week or longer. This lists the ones you need not
   wait for. Uninstalling the app deletes a workspace's rows.

   ```sql
   SELECT DISTINCT e.team_id, t.archived_at, t.retired_at,
          b.team_id IS NULL AS no_token
   FROM slack_event_dedup e
   LEFT JOIN tenants t ON t.platform = 'slack' AND t.external_id = e.team_id
   LEFT JOIN slack_bot_tokens b ON b.team_id = e.team_id
   WHERE t.id IS NULL OR t.archived_at IS NOT NULL
      OR t.retired_at IS NOT NULL OR b.team_id IS NULL;
   ```
3. Stop Slack and the scheduler, remove the variable from every process, and
   start the older release.
