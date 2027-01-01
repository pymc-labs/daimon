# Rooms with outside people

How Daimon treats Discord rooms that people outside your organisation can view,
and rooms that block someone by name. It applies when the **Rooms with outside
people** feature is on ([Features](features.md)). In Report only mode nothing
changes; Daimon only logs what it would do.

## Contained and narrow rooms

Daimon sorts each room by who can view it. A room that an outsider can view is
**contained**: it gets no internal data, unless an admin made it a
[team room](#team-rooms). A room is **narrow** when it is limited to the people
inside it.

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
from a person with no internal role stays inside that room. The choice covers the
room and its public threads. A private thread, a DM and every other room keep
their own rules.

When Rooms with outside people is on, signed-identity tool servers close some rooms.
They offer no tools in a room that outside people can see, or whose readers are
not known. That holds with Spaces Off too. With Spaces On, marked team rooms also
have no tools from these servers. A thread
uses its parent room for this check. Staff can use the data server under the
[Space rules](#data-servers-in-rooms).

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

<!-- knowledge: web -->
## The web app

With Rooms with outside people on, Discord members without an internal role keep
their chats, files, credit and shared pages. They cannot create or change
agents, even ones they own. If Daimon cannot check their roles, the web app
explains how to get help.

Their agents keep answering, and existing coding keys keep working. An admin can
change an agent or give its owner an internal role on Discord. An admin without an
internal role still manages agents, channels and workspace settings.

The same setup restriction applies when Slack records someone as belonging to
another workspace, even with this setting off.
<!-- /knowledge -->

## Signed servers on other providers

An agent on OpenAI, Gemini or a self-hosted model uses a
[signed server](mcp-servers.md#let-a-server-verify-who-is-calling) while the
`mcp_connector_relay` feature is on. Daimon checks the reply's own credential and signs
inside Daimon, so no provider, harness or model gets the signature. Claude's rules
apply, and these are stricter:

- The server must name the agent in `agents`. Without a list it stays closed there.
- Daimon must be able to prove the caller: a person's own message, a queued turn in its own
  thread, or a live routine or workflow step that posts in a room.
- A held reply, a shared thread, a helper and a run into a private chat are refused.
- An agent with a server left at `channel_scoped: true` is held in every room, so there its
  signed servers open in private chats only. Set `channel_scoped: false` on a server that
  checks each person itself, and it opens in rooms too.
- A write waits for Daimon's Approve card. The approved call is signed as the person who
  asked, in that place; every rule is checked again when it runs. An unattended run makes
  only the calls its rules allow.

`daimon mcp signed-pairs` lists each agent and server, and whether the pair opens off
Claude, or in private chats only. It only reads.

## Data servers in rooms

With Spaces On, a staff member of the one fitting Space can use its data server, a
[connection](connections.md), with a typed mention in a public thread. A room routine on
Claude, OpenAI or Gemini can read on behalf of its owner, who must also be a staff member of
that Space and able to view the room. A workflow's Agent step in a room reads under the same
rules, for whoever published the workflow. In a room only the team
can read, it can also
[change data](workflow-access.md#company-data-in-a-step) with the tools its publisher allowed.

If a Space lists rooms, it fits only those rooms and every viewer must hold a member
or guest role of the Space. If it lists no rooms, it fits rooms pinned to no named Space
when every viewer holds both a member role and an internal role. Assigning these Discord
roles can grant access to data.

Everything listed for a guest room can reach its guests, including progress text.
Writes and staff-only tools stay closed in rooms with outside viewers.
After taking away someone's Space role, also remove their view of the room and start new
threads there, since an open thread can still show earlier messages to its viewers.

If the fitting Space changes during an answer, Daimon stops posting it. The next
request starts a clean conversation for the room's current Space. A conversation
with no Space recorded keeps its earlier work and takes the room's current Space
on its next turn. While room facts are unavailable, Daimon keeps that conversation;
its usual checks still decide whether a read or post may finish.

Data that Daimon fetches from an attached server is checked twice: before the request
and before the result reaches the agent. Daimon's own reads of Discord messages are
checked once, before the read.

A routine's result is not posted in a room that Daimon knows has another Space, or none.
While the room's facts are unavailable, the result is posted. A result with
no Space recorded is posted only while the room has no known Space facts. A withheld
result shows as skipped, with the reason, in `/routines`. The same rule covers work that
one agent hands to another. Workflow posts, and messages an
agent sends with its own tools, have no Space check.

Contained rooms cannot use these servers. Data-server reads use the definition of narrow
above when checking memory access.

## Read a limited room from your own DM

A limited room is a narrow room, or one an admin set to `readers: inside`. Daimon repeats
a limited room only inside it, and on Discord also in a private chat to a person who can
open it.

On Discord, a routine that posts to a narrow room, or to a thread in it, also reads that
room, as a chat there does. It reads no other narrow room. A routine with no destination,
one that reports to a DM, or one on another platform gets only the exception below.

The exception is your own DM chat on Discord. There Daimon reads a limited room for
you when Discord lets you view it and read its history. The same holds for a room
pinned to a Space, and for the chat history Daimon copies into your private answers.
Your own DM routines read only rooms that Discord's permissions made narrow.

Live reads check your access each time. Copied history follows Daimon's stored view
of the server, so a person who loses a room loses its copy within 60 seconds. A room
the bot cannot read is left out of the copy, and the rest stays.

Rooms kept to their own agents (`readers: own`) stay shut. An excluded room, or a thread
under one, is never copied into history, and a limit set by hand is not lifted for it.
A narrow room that is also excluded is read live as before. The copied history of a
private thread stays shut; a live read of one needs membership. Watches, timers, helpers, agent keys, clients and Slack
get no exception.

<!-- knowledge: web -->
Web chat gets no exception either.
<!-- /knowledge -->

## After a limited read

For the rest of a turn that read a limited room live this way, Daimon:

- posts in no channel, and sends a direct message only to you;
- saves no routine and no timer, because a later run would carry what it read.

The reply and the content stay in your DM chat. Other tools keep their own
rules, as for a turn inside the room. A watch needs your approval on a card.
Publishing and connector writes follow the agent's tool rules, and a run that
nobody watches follows the [unattended rules](unattended.md). The limit does
not seal the content: a person who can read a room can carry it out.

A turn that you start later is your own act and has no such limit. DM memory
stays read-only, so a limited room's content does not enter shared memory.
