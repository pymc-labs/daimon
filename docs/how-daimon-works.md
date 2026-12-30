# How Daimon works

Give two agents access to one team calculation and you can change the calculation in one place.
Daimon checks where the agents can work. Your tool decides which records to return.

## Check the same report in two places

1. Choose one definition of sales. For example, count completed orders and exclude cancellations.
2. Expose that calculation through an [MCP server](mcp-servers.md). MCP is a standard for calling tools.
3. Connect the tool to each agent. Ask both to use it for the same dates, time zone and permitted records.
4. Check which tool each agent actually called. Compare the returned totals before comparing the explanations.

Connecting a tool leaves an agent free to choose another route. If the calculation must run every time,
use a [workflow](workflows.md) with an explicit tool step. Restrict other routes separately.

Anyone with a valid Daimon publication link can open it. For restricted reports, use a service that checks each reader when they open the link. A message already posted in a channel can be seen by the channel’s audience.

Ask the same question from two channels with different permissions. Check that the server withholds records each audience is not allowed to see. For a tool with an [agent-wide `ask` rule](permissions.md#agent-tool-rules), check that chat asks for confirmation and an unattended routine cannot call it.

## Test a two-person approval

Use a sample report and an isolated publishing destination. In a [workflow](workflows.md#asks-in-chat), put an Approval step before publication. List yourself and two colleagues as reviewers. Set `min_approvals` to `2` and `allow_self_approval` to `false`. Only the approved path should publish. Stop on rejection or timeout.

Publish the workflow version and start a live run yourself. Test mode sends every question to the tester and skips real writes, so it cannot demonstrate independent approval.

1. Try to approve your own run. The step should still need two approvals.
2. Have one colleague approve. The step should still need one approval, even if the same person tries again.
3. Have the other colleague reject the request and give a reason. Check that the destination received nothing.
4. Start a fresh run and have both colleagues approve. Check that the destination received the report once.

Use [`daimon workflows verify`](workflows.md#cli) to check the run record. The destination’s own records tell you whether publication succeeded.

## Workspace

A **workspace** is one Discord server, Slack workspace or Microsoft 365
organisation. Agents, channels, keys, memory, credit and settings all belong to
one workspace, and one workspace never reads another's. People in it are members
or **admins**. See [Isolation](isolation.md) for what each scope owns and
[Admins](admins.md) for who counts as an admin.

## Agents

An **agent** is a model with a prompt, tools, skills and connected servers. A
workspace is seeded with a `default` agent, and admins add or fork more. Each agent has
**owners** who may change its setup.

An agent runs on one model provider: Claude, OpenAI, Gemini or a self-hosted
harness. The provider decides some limits. See [Defaults](defaults.md) for the seeded
agents, [Model providers](providers.md) for the backends and
[Permissions](permissions.md#change-agent-setup) for who may change an agent.

## Channels, threads and direct messages

Mention an agent in a channel and it answers in a **thread**. By default each person has a session in the thread. A shared thread can use one session for its participants. A **channel rule** can limit who reads and writes in a channel, and an
**agent rule** can keep an agent to some channels.

A **direct message** (DM) is a private conversation between one person and an agent.
It has its own session, and an admin decides who may DM which agent. See
[Permissions](permissions.md), [Direct messages](direct-messages.md),
[Slack](slack.md) and [Microsoft Teams](teams.md).

## Skills

A **skill** is a folder of instructions and files the agent reads when a task
matches. Skills come from the seeded defaults, a library, a GitHub repo an agent
follows, a connected server or a channel. Admins and owners attach them to an agent;
a channel can add its own.

Each skill feature (platform, agent and channel skills) is On, Dynamic or Off, as are
artifacts, notebooks, Microsoft 365 and workflows. With Dynamic, an agent in a chat is told
the skills' names and loads one only when a task needs it. Built-in skills stay attached,
and a capability keeps its tools. Moving a capability between On and Dynamic reaches
running conversations; the skill features wait for a new one.

Loading a skill with other files gives a command that saves them to disk. A Gemini or
OpenAI agent gets it only in a sandbox Daimon set up whose network reaches Daimon. If the
command fails, the agent works from the skill's text and loads its other files one at a
time. Binary files and files over 200,000 bytes load only through the command.

Claude, Gemini and OpenAI agents load every kind. A conversation that can't load skills
runs Dynamic as On: a routine, a workflow step or a shared thread. So does an agent whose
Daimon tools are picked one by one, or ruled out. A pinned Gemini or OpenAI agent, a
channel's own deployment, or a template without Daimon's tools runs it as On too. These carry no platform or capability skills, and Off leaves the agent's own in
place.

A self-hosted agent opens every skill only when a task needs it, On or Dynamic, and takes
up to 200 in a conversation.

Elsewhere a conversation attaches at most 50 skills. Dynamic ones take no slot, so a
channel whose conversations load them can add up to 200. A conversation that can't load skills attaches
the first 50, and a Claude, Gemini or OpenAI agent is told which it left out. An agent's
own skills stay at 50.

See [Defaults](defaults.md#skills), [GitHub](github.md) and
[MCP skills](mcp-skills.md#add-a-skill-a-server-serves).

## Memory

Memory is what an agent keeps between conversations. **Shared** memory belongs to
the agent, and everyone who talks to it can read it. **Personal** memory belongs to one
person and agent, and only that person's sessions mount it. A restricted channel
keeps **channel** memory of its own.

**Repository memory** holds notes about a GitHub repo that every agent working on
it shares. See [Isolation](isolation.md#agent-memory) and
[Repository memory](context.md#what-it-holds).

## Keys and MCP servers

A **key** is a secret an agent uses for a service, such as a token for a data API.
A shared key can let multiple people use the same service account. Check its scope before connecting it. A **coding key** lets Claude Code talk to one agent.

An **MCP server** gives an agent more tools, such as Notion or Linear. A server
that signs people in lets each person connect their own account. See
[Isolation](isolation.md#keys-and-credentials), [MCP servers](mcp-servers.md),
[Permissions](permissions.md#use-coding-keys) and the [Claude Code plugin](plugin.md).

## Routines, timers and watches

A **routine** is a recurring task: a schedule, an agent and a prompt. It runs with
nobody watching and may post its result to a channel, thread or DM. A **timer** fires
once, and a **watch** polls a source and wakes the agent only when it changes.

Both run as an [unattended turn](unattended.md). See [Routines](routines.md) and
[Watches](watches.md).

## Helper agents and handoffs

An agent may ask any other agent the person may use for help inside one turn, and a person can
ask an agent to hand a thread to another agent. Agents can also be asked from outside
chat, with an agent key. See [Helpers and handoffs](helpers.md).

## Approvals and permissions

A [permission](permissions.md) decides whether a request may proceed.
When a call requires [approval](approvals.md), the requester reviews it in chat.
An unattended run cannot press a button. Check [unattended rules](unattended.md)
before scheduling work.

## Features and their levels

A **feature** is anything a person or operator may want on or off, such as watches,
long jobs or direct messages. Each is set at one or more **levels**: deployment,
workspace, agent, channel and thread. A level set to Default inherits from the level
above, and an admin may lock a value so lower levels cannot change it.
A switch locked by the deployment applies to an existing chat conversation at its next message.

Set features with `/settings` in chat, the `change_setting` tool or the CLI:

```bash
daimon features set watches off --tier workspace
```

See [Features](features.md) for every feature, its levels and its page.

<!-- knowledge: web -->
The web app also sets features, in its Settings section.
<!-- /knowledge -->

## Knows Daimon

**Knows Daimon** (`self_knowledge`) lets an agent answer questions about Daimon
itself. It gives the agent four read-only tools, `read_daimon_docs`,
`search_daimon_docs`, `read_daimon_source` and `search_daimon_source`, that serve these
pages and the source of the running release. The agent then answers "how does Daimon
work" and "how do I do this" from the release it runs on, not from memory.

It is on by default and can be set at any level. An agent's owner or an admin turns it off
for that agent in its settings, with `/settings`, or from the CLI:

```bash
daimon features set self_knowledge off --tier agent --agent NAME
```

<!-- knowledge: web -->
## The web app

The **web app** is a browser front end for the same agents. People chat with agents,
members manage their own routines, and admins manage people, channels, credit,
integrations and settings. It has its own sign-in and its own sections, which admins can
switch off per workspace. See [Web app](web.md).

An agent whose Web app feature is Off is not shown this section or any other text about
the web app.
<!-- /knowledge -->
