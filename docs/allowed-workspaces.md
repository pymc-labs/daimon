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

In an archived Discord server that is not listed, the bot stays silent: no
welcome, no signup credit, no notice, and its commands answer as in an unregistered
server. Only `/privacy` still works there. It logs `guild_not_allowed` once for each
start. Slack's install page says who can install, and its callback says that this
Daimon does not take new workspaces. A Teams organisation that is not listed gets no
welcome.

## Make the bot leave a server

Archiving a workspace does not remove the bot from its Discord server. To remove
it, list the servers you keep and leave the server out. Restart the bot with that
list first, then run the command with the same list in its environment. A bot that
runs without the list sets the server up again if someone invites it:

```bash
daimon tenants leave discord SERVER_ID
```

The command works by id, not by name. It refuses a server that is on the list,
and it refuses when no list is set. It shows the server's name, id, balance,
routines and last use, then asks you to type the id. `--confirm-id SERVER_ID`
answers that question in a script. It then removes the bot and archives the
workspace. A server whose bot already left is archived too.
