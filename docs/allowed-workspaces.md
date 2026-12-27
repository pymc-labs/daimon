# Allowed workspaces

By default anyone can add Daimon to a Discord server, Slack workspace or Teams
organisation. To limit that, list the workspaces this installation may set up or
bring back, one list for each platform:
[`DAIMON_ALLOWED_WORKSPACES__DISCORD`](configuration.md#daimon_allowed_workspaces__discord),
[`DAIMON_ALLOWED_WORKSPACES__SLACK`](configuration.md#daimon_allowed_workspaces__slack) and
[`DAIMON_ALLOWED_WORKSPACES__TEAMS`](configuration.md#daimon_allowed_workspaces__teams).
A list that is not set allows every workspace of its platform. A list with no
entry stops startup; unset the variable instead.

## What a list does

A workspace that is not on a list is never set up. An archived one is never
brought back by a restart, a mention, a reinstall or any Teams activity.

A live workspace that is not on the list keeps working until it is archived, so
turning a list on takes nothing from anyone. Archiving on removal works for every
workspace.

## What people see

Nothing from a workspace that is archived, retired or unknown and not listed is
handled: no reply, card, reaction, saved name, workflow run or alert. Each platform
checks once, where events come in, so a feature added later is covered.

Posts that no event starts, such as wakes, request expiry notices, connect notices,
budget alerts, workflow runs and reminders, and channel listing, skip any archived
workspace, with or without a list. A waiting post goes out if the workspace is
restored (a connect notice is dropped after 24 hours). The rest of an answer
recovered after a restart is dropped.

- **Discord.** The bot stays silent, with one exception: a command, button or form
  from that server gets the notice an unregistered server gets, because Discord shows
  an error to anyone who gets no answer. `/privacy` and the panel it opens still work.
  It logs `guild_not_allowed` once for each start.
- **Slack.** Slack's install page says who can install, and its callback says that
  this Daimon does not take new workspaces. A workspace archived by
  `daimon tenants retire` keeps its token, and Slack still sends its events. They are
  acknowledged and dropped.
- **Teams.** An organisation that is not listed gets no welcome, no alert and no
  reply. A database that cannot be read counts as a refusal for an organisation that
  is not listed.

The check reads the database only when a list is set for that platform and the
workspace is not on it. It reads afresh for every event, so a retire takes effect at
the next one. A listed workspace never waits on a read.

## Make the bot leave a server

Archiving a workspace does not remove the bot from its Discord server. To remove
it, list the servers you keep and leave the server out. Restart the bot with that
list first, then run the command with the same list in its environment. A bot that
runs without the list sets the server up again if someone invites it:

```bash
daimon tenants leave discord SERVER_ID
```

Compare the list with `daimon tenants list` before you leave servers: a workspace you keep
but left out of the list works until its next removal, and then stays removed until you add it.

The command works by id, not by name. It refuses a server that is on the list,
and it refuses when no list is set. It shows the server's name, id, balance,
routines and last use, then asks you to type the id. `--confirm-id SERVER_ID`
answers that question in a script. It then removes the bot and archives the
workspace. A server whose bot already left is archived too.
