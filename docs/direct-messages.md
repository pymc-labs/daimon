# Direct messages

How people talk to Daimon in direct messages, and what an operator turns on for it.
Read [isolation](isolation.md#direct-messages) for what a DM can see and
[Slack](slack.md#use-private-conversations) for Slack's own setup.

There are three ways into a DM:

| Way in | Platforms | Starts with |
| --- | --- | --- |
| `/dm-me` in a channel | Discord, Slack | that channel's recent text and a link back |
| A cold DM to the bot | Discord, Slack, Teams | an empty conversation with the agent chosen below |
| A routine or watch that reports by DM | Discord | a fresh private turn per run |

All three need the server's DMs on and a recipient policy that allows the person.
DMs are on by default; an admin turns them off with `/dm-me disable`, or
`daimon features set direct_messages off`.

## Set up cold DMs

A cold DM is a first message sent straight to the bot, with no `/dm-me`. It needs
the server's DMs on and an agent that has DMs on and admits the person, chosen
as [below](#choose-who-may-dm-which-agent). Until the server has a rule or a
narrower grant, only the default agent answers a first message.

```bash
daimon dm --guild GUILD_ID default AGENT_NAME     # who answers by default
daimon dm --guild GUILD_ID default                # show it; --clear unsets it
```

An admin can do the same in Discord with
`/dm-me action:agent agent_name:AGENT_NAME` (`clear-agent` unsets it). The
default agent is one value for cold DMs, `/dm-me`, the picker and agent-sent
notices. The CLI, Discord and MCP all set it through one writer that checks the
name and audits the change.

<!-- knowledge: web -->
The web app sets it through the same writer.
<!-- /knowledge -->
 Once the server has rules or
narrower grants, clearing it does not stop cold DMs. On Discord, a member can
also still start a chat there through **Change**. To stop private chats, turn DMs
off.

A Slack or Teams DM belongs to one workspace, so a cold DM there starts at
once with the agent chosen below. An admin can turn DMs off on any platform. With no default, rules or narrower grants, Slack sends the
`/dm-me` guidance and a Teams personal chat is answered by the chat's own agent.

Upgrade every Discord process first, since older ones do
not recognise a conversation with no source channel. The bot token must be set
on the scheduler and MCP processes too, for the membership checks below.

## Choose who may DM which agent

Each agent has a DM grant, and each server has a default agent, ordered rules
and, per person, an optional pick. Until the server has a rule or a grant other
than `members`, only the default agent starts a private conversation, if it
admits the person. After that, it starts with the first agent that has DMs on
and admits them, chosen like this:

1. **Grants.** An agent admits `members` (the default: every member), only
   those `listed`, or everyone `excluded` (all but those listed). A grant
   lists people and groups: Discord roles, Slack user groups, or Teams teams
   the app is installed in. If a group lookup fails, the agent is treated as
   closed for that person.
2. **Rules.** The first rule that matches the person (by user, group or
   everyone) names an agent. A **locked** rule decides alone: the person's pick
   is ignored, and if its agent is unavailable to them they are refused.
3. **Pick, rule agent, default.** Otherwise the first available of the person's
   pick, the rule's agent and the server default. When several agents remain, a
   picker (a dropdown, or buttons on Teams) lets the person choose, and the choice is
   remembered for the next conversation. On Discord, **Change** in the DM offers every
   agent they may DM, also before the server has a rule. Messages sent before the choice wait for
   it, up to five minutes, and are answered in one turn. A refused choice ends the
   wait at once.

`/dm-me` in a channel follows the same rules and refuses a locked-out person
with a private note. Handing a DM to another agent in the conversation is
held to the same grant. Agents that send a DM by themselves (the
`send_direct_message` tool, watches, routines and budget notices) are held to
the sending agent's grant only; locks do not apply.

```bash
daimon features --guild GUILD_ID set direct_messages off  # or on; `default` clears it
daimon dm --guild GUILD_ID default AGENT                  # the default agent
daimon dm --guild GUILD_ID access AGENT --mode listed --user 123 --group 456
daimon dm --guild GUILD_ID rule add --group 456 --agent AGENT --locked
daimon dm --guild GUILD_ID rule list | move | remove
daimon dm --guild GUILD_ID explain 123   # who would answer, and why (groups read live)
daimon dm import-policies --dry-run      # DAIMON_DIRECT_MESSAGE_POLICIES as stored access
```

`--guild GUILD_ID` (or `--tenant TENANT_UUID`) picks the server and goes after
`dm` or `features`, before the command; without it the CLI's own tenant is used. An
unknown agent name is refused, and each change is in the audit log, under the CLI's
local user. Erasing a person removes their pick,
their unlocked personal rules and their entry in any listed grant. Locked rules
and exclusions stay, so erasing someone never lifts a restriction.

`DAIMON_DIRECT_MESSAGE_POLICIES` is deprecated. While it is set it applies with
the stored access to Discord DMs and every message an agent sends, `dm explain`
and "Check a person" included, so the stricter wins; the Discord service logs a
warning. `daimon dm import-policies` stores it: an allowlist becomes a listed
grant on every agent and `disabled` turns DMs off. The setting can then be removed.

A notice no agent sends, such as a budget notice, is held to the default agent's
grant, so an allowlist is not imported until a default agent is set (`daimon dm
default`). An agent created after the import has no grant, so it admits every
member: list people on it too.

## What a person sees

When someone DMs the bot, Daimon looks for servers where they are a current
member, pass the invoker policy and have an agent that admits them.

- **One server** starts a conversation and answers the message.
- **Several servers** ask "Who should answer?" with every agent they may DM. The
  question holds their messages for five minutes and checks access again on the
  pick. It then becomes the card below, or says that nothing was answered.
- **None** runs no turn. A member refused by the invoker policy, a locked rule
  or the default agent is told they may not DM Daimon. Anyone else gets the
  `/dm-me` guidance, which names no server: for example a person no agent
  admits, or a server with DMs off or no agent to route to.

If Daimon can answer their DMs in several servers, a card names the agent and
server when a conversation starts. It comes back with a reply after four quiet
hours, at most once per 20 messages or 24 hours.

**Change** turns the card into a form with the agents they may DM in every
server, also one with no default agent. They can filter by server and, past 25
agents, search by name. A pick switches at once, and the form becomes the new
agent's card. **Cancel**, a message or five minutes without a press also close
it. `/dm-settings` opens the same form.

If a reply is running, a pick stops it and the chosen agent answers those
messages instead. `/new`, or **New conversation** in the form, starts an empty
conversation with the same agent, or the one routing picks if that agent is
closed to them. When workspace admins
[monitor](admins.md#read-monitored-conversations) the agent, Daimon does not say
so in the conversation.

A cold conversation starts with no history and no channel access. Changing
agent or starting a new one never carries the old history across. Messages
stay in the open conversation until the person changes it. If a change fails
after it stopped a reply, Daimon asks the person to send the message again.

## Settings for direct messages

Each setting is a [feature](features.md), set with `daimon features set` or in

| Feature | Default | Effect |
| --- | --- | --- |
| `dm_approvals` | Off | A DM follows its agent's [Approvals](approvals.md#approvals-in-direct-messages) value. |
| `dm_completion_pings` | Off | A DM follows Completion pings, so the person is pinged when a long answer ends. |
| `dm_debounce_seconds` | 3 | Waits up to five seconds for the next message, and ten in all, so a burst gets one reply. 0 answers each at once. |
| `dm_memory_read_only` | Writable | A DM reply reads the agent's memory but cannot change it. |
| `dm_history_depth` | 12 | How many earlier DMs each reply carries, up to 100. |
| `thread_new` | On | `/new` works in threads Daimon started, as it does in a DM (Discord). |

## Inside a Discord DM

- **Progress card.** A DM turn shows the same card as a thread, with Stop,
  and the answer lands in the card. If Daimon restarts, the card ends and asks
  the person to check what was done before they ask again.
- **Approvals.** A write that needs approval posts its card in the DM, and
  only the sender can answer. Slack and Teams DMs do the same. See [Approvals](approvals.md#approvals-in-direct-messages).
- **Files.** Files the agent saves are attached to the answer, under Discord's
  10 MB DM limit. A larger file stays in the session with a notice.
- **Cost line.** The answer ends with the usual summary line unless an admin
  hid it under Cost footer in `/settings`.

Before every card update, output chunk and file, Daimon checks the person may
still receive the answer. That check applies the server's DM switch, the
recipient policy and the agent's rules, with no admin exemption. The first
refusal ends delivery silently for that turn. When access ended before the reply
began, a card says the agent can't answer and offers **Change**. When the lookup
fails, Daimon says that the answer's files were not sent.

## Membership checks

Discord access is checked against current server membership and role ids,
using `DAIMON_DISCORD__BOT_TOKEN`. The bot must be in the server and able to
read members, roles and server details.

A positive answer is cached for at most 30 seconds and a negative one for
five. Private delivery always does a live lookup. A failed or slow lookup
never grants access; discovery asks the person to send the message again instead.

Slack user groups need the `usergroups:read` scope, so reinstall the app
after adding it. Teams teams are read from the team's roster. A group lookup
is fresh when a conversation starts and cached for 60 seconds after.

The stock Discord service does not request the privileged Server Members
intent, so it relies on that short cache. A gateway that turns the intent on
gets role changes and departures at once.

## Limits

- Finding a server, opening **Change** and starting a new conversation share
  three attempts per person, refilling one every 20 seconds. A press or command
  over the limit is told to try again; a message gets no answer.
- A picker carries its own expiry: a late pick is refused, and the person sends
  a new message. A process that stops while a pick is open says the held
  messages were not sent, except on Teams, which takes them up after the restart.
- Discord DMs reach one process. On Slack and Teams, a pick made on another
  process is found within seconds; if two processes each offer a picker, the
  first pick wins. A pick refused on another process ends the wait only when the
  picker expires.
- Routine and watch reports never pick a server or join the active
  conversation's history.
- Turning DMs off stops new turns and, on Discord, the delivery of answers
  still running.
