# Rooms with outside people

How Daimon treats Discord rooms that people outside your organisation can view,
and rooms that block someone by name. It applies when the **Rooms with outside
people** feature is on ([Features](features.md)). In Report only mode nothing
changes; Daimon only logs what it would do.

## Contained and narrow rooms

Daimon sorts each room by who can view it. A room that an outsider can view is
**contained**: it gets no internal data, unless an admin made it a
[team room](#team-rooms). An agent in a contained room has no repos: no repo on its
cloud computer, no GitHub token and no GitHub tools, while its skills stay. While Daimon
checks a room, a conversation with repos waits, and its card offers **Start fresh without
repos**. A room is
**narrow** when it is limited to the people inside it.

A room is narrow in these cases:

- three or more team members cannot read it;
- a member overwrite on it denies View Channel or Read Message History to an
  internal person who cannot read it by any other route. This is seal by name;
- it is a private thread;
- Daimon does not know who can view it. An unknown room counts as contained
  and narrow until the next check. That happens after a restart, after a
  change that opens a room, or after one Daimon could not apply at once. A new turn, an answer, a routine's
  delivery or an agent's post then waits up to about 20 seconds for that check.
  A new turn then goes on with what it has; an answer that still finds the room
  unknown is not posted, and its card says why.

Admins and owners never count. A person with no internal role is an outsider,
so a block on that person makes no room narrow. A public thread and a forum
post follow their parent room, also in the first seconds before the check has
listed them; a private thread is narrow until then. A change to a role or an overwrite makes Daimon
check the server again. A change that only makes rooms contained or narrow updates them at once.
A change that opens a room makes every room of the server unknown until that check.

## Team rooms

Some rooms hold people with no internal role who work as part of your team, such
as a supplier. An admin can make such a room a team room, so it is not contained.

1. In the room, open **Who answers where**, then **Permissions**.
2. Press **Count everyone here as team**.

In a team room Daimon answers your internal people as in any team room. A question
from a person with no internal role stays inside that room, and everyone there keeps
the agent's repos. Outside team rooms, a person with no internal role gets no repos. The choice covers the
room and its public threads. A private thread, a DM and every other room keep
their own rules.

Only a text channel can be a team room, and never one with "client" in its name.
**Stop counting everyone as team** undoes it. Operators can do the same:

```bash
daimon channels team-room set GUILD_ID CHANNEL_ID
daimon channels team-room clear GUILD_ID CHANNEL_ID
daimon channels team-room list GUILD_ID
```

A release without team rooms cannot read a server's settings while one is set. Set
the first team room when every service runs a release with them. Before you go back
to an older release, run `clear` with `--all` in place of the channel id.

## A client room's own agent

A contained room can have an agent built for the people in it, with repos they work on.
An operator can let that agent keep its repos there:

```bash
daimon channels repo-agent set GUILD_ID CHANNEL_ID AGENT_NAME
daimon channels repo-agent clear GUILD_ID CHANNEL_ID
daimon channels repo-agent list GUILD_ID
```

`set` lists the agent's repos and asks before it saves. Everyone who can view the room,
outside people included, can then use those repos through that agent, also repos given
to it later. It applies only while the agent is the room's own agent and is the one
answering. A helper, a thread bound to another agent and the server's default agent get
no repos there. Before you go back to an older release, run `clear` with `--all`.

## Read a narrow room from your own DM

Only people inside a narrow room can read it through Daimon. On Discord, a routine that
posts to a narrow room, or to a thread in it, also reads that room, as a chat there does. It
reads no other narrow room. A routine with no destination, one that reports to a DM, or one
on another platform gets only the exception below. That exception: in
your own DM, Daimon reads a narrow room for you when Discord lets you view it
and read its history. This covers your DM chats and your own DM routines.

Daimon checks your access on every read, so a removed person loses it at once.
Private threads need membership. Watches, timers, helpers, agent keys and Slack
get no exception.

<!-- knowledge: web -->
Web chat gets no exception either.
<!-- /knowledge -->

The exception covers only rooms that this feature made narrow. A room whose
readers an admin limited by hand ([Permissions](permissions.md)) keeps its rule:
only conversations inside it read it.

## After a narrow read

For the rest of a turn that read a narrow room this way, Daimon:

- posts in no channel, and sends a direct message only to you;
- saves no routine and no timer, because a later run would carry what it read.

The reply and the content stay in your DM chat. Other tools keep their own
rules, as for a turn inside the room. A watch needs your approval on a card.
Publishing and connector writes follow the agent's tool rules, and a run that
nobody watches follows the [unattended rules](unattended.md). The limit does
not seal the content: a person who can read a room can carry it out.

A turn that you start later is your own act and has no such limit. DM memory
stays read-only, so a narrow room's content does not enter shared memory.
