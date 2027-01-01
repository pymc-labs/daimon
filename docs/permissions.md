# Permissions

Two rules say what reaches whom. A **channel rule** says whose turns may read a
channel and who may write in it. An **agent rule** says where an agent may run.
Who owns what is on
[isolation.md](isolation.md); who counts as an admin on
[admins.md](admins.md).

## Channel rules

| Field | Value | Meaning |
| --- | --- | --- |
| `readers` | `any` | any turn, from anywhere (platform permissions still apply) |
| | `inside` | Daimon repeats it only inside the channel, and in a Discord private chat to a person who can open it |
| | `own` | only the channel's own agents, inside it |
| `writers` | `any` | any agent answers and posts |
| | `own` | only the channel's own agents answer and post |
| | `none` | no turn starts and nothing posts, admins and Daimon's notices included |

A channel's **own agents** are those whose agent rule names it alone, while its
readers are `own`. That channel is their **home**. A caller with no agent, such
as the CLI or an operator token, may still post where `writers` is `own`. The
readers rule keeps that input inside.

A rule sits on a channel or a Discord category, and a thread follows both. A
category only takes `writers: none`. Chat and the Permissions screens set
channel rules only. The operator can set
`readers: inside` on one Slack or Discord thread with
`daimon channels rule set --thread <id> --readers inside`. A
thread takes the strictest of its own, its channel's and its category's rule.

On Discord, a direct @mention in a `writers: none` channel gets a lock
reaction and a DM naming the rule, so "not allowed here" does not look like
"Daimon is down". It sends at most one per person per channel within
[the cooldown](https://pymc-labs.github.io/daimon/configuration/#daimon_discord__protected_channel_notice_cooldown_min).

## What a channel rule limits

| Limit | `readers: inside` | `readers: own` | `writers: none` |
| --- | --- | --- | --- |
| Turns start | yes | own agents only | no |
| Agents that answer and post | any | own | none |
| Read from outside (channel, copied history) | your own Discord DM chat only, if you can open it | no | yes |
| Sessions read and continued by | turns inside | own agents inside | anyone allowed |
| Memory writable | no | own agents only | yes |
| Content kept inside | no | yes | no |
| Agents listed there | all | own only | all |
| Default agent | any | own only; never cleared | any |
| Charged to its budget | its turns | its turns and its own agents' calls | its turns |

**Content kept inside** means a call from a turn in the channel, whatever agent
runs it, reads only the channel and the conversations that ran there. It posts
only inside it, sends no direct messages and creates no agents. A call by the
channel's own agent is held the same way, wherever it runs. Routines saved there
post only there and never DM their results. Only the channel's setup thread may
still configure its own agent.

**Publishing** puts content behind a link that whoever holds it opens. From a
channel whose content is kept inside, or by an agent with a rule, it waits for the
requester's [Approve](#publishing).

**Listed** covers agents, their skills, environments, routines, timers and
defaults. From outside, a channel's own agents are hidden everywhere.

A thread whose channel is unknown fails closed while any channel's readers are
`own`, since it may lie in one.

## Agent rules

`runs_in` lists the only channels an agent runs in, threads included. It is
unset for an agent that runs wherever the [config cascade](architecture.md)
sends it, and empty for one that runs nowhere. A rule on any name the agent
carries applies, so an agent with rules under two names runs only where both
allow.

| | no rule | `runs_in` | own agent (home) |
| --- | --- | --- | --- |
| Runs | where the cascade sends it, outside `readers: own` channels | inside `runs_in`, outside `readers: own` channels | inside its home |
| Posts | where it runs and `writers` allow, and the requester's own DM | the same | inside its home only |
| Direct messages | anyone | the requester only | none |
| Publishes | yes | once the requester approves | once the requester approves |
| Creates agents | yes | yes | no |
| Copied (fork) | by an admin | never | never |
| Listed | outside `readers: own` channels | the same | inside its home only |
| Memory writable | where `readers` is `any` | the same | also in its home |
| Charged to | the channel it runs in | the same | its home |

## Agent tool rules

Only a current human admin can set or edit `allow`, `ask` or `deny` for one third-party
MCP tool on one agent:

```bash
daimon agents tool-rules --help
```

Each edit is audited. The
`set_agent_tool_rule` MCP tool takes an exact `server/tool` key, bound to the
agent and server URL. Renaming the server or changing its URL breaks the match. Enable
[`DAIMON_TOOL_SAFETY__AGENT_RULES`](https://pymc-labs.github.io/daimon/configuration/#daimon_tool_safety__agent_rules)
to use agent rules. Tool safety defaults on. Agent rules default off; a connection's
`ask` and `deny` always count.

- **Scope.** Channel rules cover the channel and its threads. `deny` beats
  `ask`, which beats `allow`. The operator's deny list beats all.
- **Chat versus routines.** `chat` is the default scope. An `allow` reaches
  unattended routines only with `chat_and_routines`. `ask` asks in chat even
  for a read and refuses unattended outside
  [workflows](workflows.md#grants-and-the-rule-of-two). `deny` always refuses.
- **Always allow.** With both settings on, a card for a third-party write also
  shows **Always allow**. Any current admin can press it to save an agent-wide
  `allow` for chat. A non-admin's click leaves the card pending.

Daimon's tools take rules under `daimon-mcp/<tool>`. An older tool's rule binds any
newer tool's call that could do its job. An agent-wide `deny` on `daimon-mcp/*`,
the one wildcard, denies the agent every Daimon tool, later ones included.
Operator tokens and agent keys are exempt.

The rule must name the agent's own Daimon endpoint. If the server cannot read
the rules, it refuses the call. The tool part of the key allows letters,
digits, `_`, `.` and `-`, up to 128 characters. Other names are refused on
save; stored ones are ignored and logged. An agent whose Daimon toolset
enables tools by name sees only those. With tool safety on, `call_tool` brings
`make_change` and `use_my_connections`.

A third-party tool is a read or a write by its name, unless
[`DAIMON_TOOL_SAFETY__EFFECTS`](https://pymc-labs.github.io/daimon/configuration/#daimon_tool_safety__effects)
pins it. For a server listed in
[`DAIMON_TOOL_SAFETY__TRUSTED_ANNOTATIONS`](https://pymc-labs.github.io/daimon/configuration/#daimon_tool_safety__trusted_annotations),
the server's own read-only and destructive hints decide instead.

A rule on a publish tool makes it ask in every channel, named or not, and refuse
in routines.

> **Note:** On OpenAI and Gemini, an `ask` rule on a Daimon tool posts an
> Approve card, as on Claude, and so does a self-hosted agent's. Agent-wide
> `deny` rules always apply. With the `host_call_gate` feature off, an OpenAI or
> Gemini turn whose agent has an `ask` rule is refused, and the operator log
> records `turn.backend_unsupported`.

### Rooms pinned to a Space

The room's agent pin answers internal members. A Space's agent answers outside
roles, even in existing threads. The Space holds the agent's keys and rules for
pinned rooms.

Unpin the agent before moving a room. Apply, then pin it again, even after a
refusal. The default agent may answer while the pin is unset.
[Switch-day steps](switch-day.md#8-store-the-reviewed-permissions).

Before changing Spaces, check one person's or every role's answer, and access to
the chosen agent.

```bash
daimon who-answers --guild GUILD_ID --room ROOM_ID --user USER_ID
daimon who-answers --guild GUILD_ID --room ROOM_ID --all-roles
```

Before archiving an agent or channel copy, change any Space it answers for.
If access settings can't be read, ask an admin.

## Approval overrides

Admins choose whether attended chat asks before a third-party MCP write, for the
workspace, an agent, a channel or a thread. The most specific choice wins, and an
inherited default asks. [Approvals](approvals.md) covers the values, per-agent
settings, direct messages and who may change them. They apply while tool safety is on.

An override relaxes only a third-party write. Deny and `ask` rules still apply,
and Daimon's own confirmed actions and permission changes always ask.
[Publishing](#publishing) still asks in restricted sessions.
Allow writes covers chat replies only. A DM ignores it unless
[`dm_approvals`](approvals.md#approvals-in-direct-messages) is on, and routines and
watches follow the
[unattended rule](unattended.md#how-tool-calls-are-decided). An
unreadable setting asks.

> **Warning:** Older builds cannot read a policy with saved overrides and
> refuse that server's turns. Before rolling back, set every saved override to
> **Inherit**, or restore a policy backup.

## Change agent setup

Admins may change an agent's setup, and so may the agent's
**owners**. The first owner is the person who created or forked the agent. A
channel's own copy keeps that agent's owner. Nobody from another organisation
can be an owner, and agents created before owners existed have none and stay
admin-only. Manage owners with:

```bash
daimon agents owner set <agent> <person>
daimon agents owner add <agent> <person>
daimon agents owner remove <agent> <person>
daimon agents owner show <agent>
```

`daimon agents fork <agent> <new-name>` copies an agent without its MCP
credentials.

A co-owner can do everything the primary owner can. An owner may manage
GitHub repos for their own agent only:

| | Admin | Owner of the agent | Anyone else |
| --- | --- | --- | --- |
| Connect repos to the agent | yes | yes | asks an admin |
| Remove any repo from the agent | yes | yes | no |
| Choose the agent's working repo | yes | yes | no |
| Connect a repo for every agent on the server | yes | no | no |
| Installation notices, new-repo cards, approvals | yes | no | no |
| Add or remove owners | yes | no | no |

Owners cannot change what the whole workspace shares: the provider
allowlist, channel budgets, server-wide repos, deleting a skill from the
workspace, archiving or copying the agent, and its tool rules stay with
admins.

When approval cards are off, a skill add needs a preview followed by the
requester's next message of `yes` in that thread. A newer preview replaces it.

## Use coding keys

Open **Details → Use from your coding tools** to connect Claude Code or another
coding tool to one agent. Server admins can create keys for any agent (90 days),
owners for their agents (30 days). Teams requires an admin.

A key grants only agent-chat tools, with its creator's permissions, account and
spending cap. An operator's `daimon mcp mint-agent-token --for-owner` makes one
for the agent's owner, with theirs.

Demotion or removal stops the key on the next request. Leaving the server alone doesn't revoke access.
An admin must remove ownership. Running sessions keep their one-hour credential.

**Details → Coding keys** lists live keys. Owners can view and revoke their own;
admins manage all. Copy each token when shown; it appears once.
Archiving an agent or channel copy revokes its keys.

After a [workspace move](operations.md#move-to-another-anthropic-workspace),
MCP uses `workspace_move_map` to recognize keys issued before the agent was
copied. Keep your client configuration. Expiry and channel limits still apply.
Replace keys from two moves ago.

## Publishing

A turn whose admission would refuse publishing gets its publish tools set to
ask first, on an [Approve card](approvals.md#when-daimon-asks). Agent keys, runs
nobody watches and sessions without the card are refused, so a failure refuses
rather than publishes.

## Held turns

A turn is **held** to the channel it was asked in when the requester belongs to
another organisation than the one that added Daimon (a *client*), or when the
channel is shared with another organisation. A requester whose organisation the
platform cannot determine is treated as a client for that turn only.

A held turn reads and posts only inside its channel and its threads, and reads
only sessions that ran there. It cannot send direct messages, save routines,
create agents or start workers. Publishing needs the requester's Approve. No
admin exemption applies. A client also cannot change any agent, channel, budget
or rule, and cannot start a turn in a DM, hub, routine or agent chat. Daimon
answers them in the channel they share.

A person verified as belonging to another organisation is marked foreign, and
the mark is never cleared. Every later turn in a channel found shared is held.
The default agent and agents bound to several channels still run inside a held
channel.

## Exemptions

- **Admins** are exempt where the output reaches them alone: their own DM and
  hub turns. Platform admins also read hub sessions inside limited channels.
  Admins configure agents with rules from anywhere and see every agent listed.
  Agent rules and `readers: own` still hold for them in channels, threads,
  routines, handoffs and Discord DMs. Nothing writes where `writers` is
  `none`.
- A **setup thread** under a `readers: own` channel answers as the built-in
  agent.

Agent keys and tokens with no person behind them are never exempt, and no
exemption applies to a held turn. The [trust model](architecture.md#trust-model)
has the full table.

## Warn about outsiders

On Discord and Slack, `/here` and a channel's Permissions screen warn when
people outside the organisation can view a channel whose readers are not
`own`. Admins can press **Make confidential** to set readers to `own`, or on
Discord make it a [team room](outside-people.md#team-rooms).

On Discord, admins press **Name your internal roles** on the Permissions screen.
The warning shows when a person with none of them can view the channel; without
them it is not made. **Name your team roles** picks the team. Operators set
them:

```bash
daimon tenants access-policy set discord GUILD_ID --internal-role ROLE_ID
daimon tenants access-policy set discord GUILD_ID --team-role ROLE_ID
daimon tenants access-policy set discord GUILD_ID --clear-internal-roles
```

**Rooms with outside people** (`audience_hold`, Discord only) decides what
Daimon does there. Off changes nothing. Report only logs what On would do. On
holds turns in a room while an outsider can see it or Daimon cannot tell, and
offers an internal asker a private answer by DM.

With this setting On, outside people who run `/agent-setup` are directed to
`/here`. They can still use `/github home`. If Daimon cannot check your
membership, try again in a minute. If it cannot read the access settings, ask an
admin to fix them.

Set it, or see facts:

```bash
daimon features set audience_hold on --tier workspace
daimon tenants audience-report discord GUILD_ID
```

On Slack the warning follows the channel's sharing flags, read fresh each
time. Slack guests are never checked, so the screen always says so when readers
are not `own`. If Slack cannot answer, it says **Outsider check skipped**.

## Change the rules

Channel and agent rules are admins' calls. Set them from:

- chat: `set_channel_rule` and `set_agent_rule` ([MCP tools](https://pymc-labs.github.io/daimon/mcp-tools/));
- panels: a channel's **Permissions** screen, from Who answers where in the
  Discord and Slack setup panels, and the Channel settings dialog on Teams;
- the CLI.

```bash
daimon channels rule set --help
daimon agents rule set --help
daimon tenants access-policy rules <platform> <workspace-id> --json
```

The last command lists every channel, category and agent rule, and each
agent's home. To list Discord channels where Daimon may answer:

```bash
daimon channels answerable discord GUILD_ID --expect handed-over.txt --json
```

It writes nothing. With `--expect`, a file of channel ids one per line, any
difference exits 1. Use it when another bot hands channels to Daimon.

Setting `readers: own` makes the channel's default agent its own, or copies an
agent for it (`copy_from`). Moving readers off `own` keeps its agents' rules, so
they still run only there, unless `release_agents` drops them. A write that no
rule would enforce is refused.

The [invoker allowlist](admins.md#who-may-start-a-turn), read-only DM memory,
environments, budgets and operator tokens are not channel or agent rules.
