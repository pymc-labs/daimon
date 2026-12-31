# Helpers and handoffs

How agents work together: an agent asks helpers inside one turn, a program asks an
agent from outside chat, and a person hands a thread to another agent. Every path
keeps the requester's rules, budget and approvals. For the single-agent picture, start
with [How Daimon works](how-daimon-works.md).

## Ask other agents

An agent may ask any other agent the person may use in that place, with no admin
step: the channel's agent, agents kept to that channel and the person's own agents. An
admin may also ask agents no channel uses. It uses four tools, on every model provider:

| Tool | What it does |
| --- | --- |
| `list_helpers` | Lists who it may ask, this turn's asks and the shared folder's commands. |
| `ask_helper` | Gives a helper a task or another message, and returns its reply. |
| `wait_for_helpers` | Waits for the first reply or for all, for about a minute at a time. |
| `stop_helper` | Stops one helper and returns what it had written and saved so far. |

Admins turn **Ask other agents** (`ask_agents`) off or on for the workspace, an agent
or a channel; it is on by default. When it is off, the agent asks no other agents and
starts no temporary helpers. An agent set up to ask copies of itself keeps its copies.

A helper runs for the same person, in the same channel and thread, as if that person
had asked it there. Its tools, keys, rules, budget and approval cards all apply, and
it runs on its own model provider, which may differ from its asker's. An agent on a
self-hosted model may ask a Claude agent too, unless this install has no Anthropic key.

A saved agent keeps its own conversation per thread; a temporary helper or a copy starts
fresh with each message to the asking agent. A helper posts nothing: its last message is
the reply to the asking agent, and the person never sees it.

## Temporary helpers

A question for another model needs no saved agent. "Ask Astra what it thinks" makes the
agent start the helper `new` on that model, with instructions written for the job.
Daimon saves no agent, and the helper ends with the turn.

A temporary helper is a stripped copy of the asking agent, so it can never do more than
that agent or the person. It starts with an empty sandbox and the shared folder. The
agent may add web search, web pages, a connection or Daimon's own tools, but only ones it
has itself. The helper gets no keys, repositories, skills or memory.

It runs on the asking agent's model unless the person names another. They can name any
model they could switch that thread to. Another one is refused, never swapped, and the
agent is told some they can pick. An agent that leads other agents on Claude can't start
a temporary helper on Claude; one that leads only copies of itself can.

The shared folder and temporary helpers need Daimon's public address
([`DAIMON_MCP__PUBLIC_URL`](configuration.md#daimon_mcp__public_url)).

## Agents made in the turn

A lasting agent is made only when the person asks for one. While it helps in the turn
that made it, it has only its maker's tools and connections, and no keys or
repositories. Its maker's time limits, history depth and daily model limit hold for it
too. For a lasting copy on another model, the agent calls `fork_agent` with `as_helper`
set: switching that copy's model never moves the conversation to it.

It also goes without a server that is limited for its maker, by a tool switched off or a
[tool rule](permissions.md#agent-tool-rules) that refuses or asks first. Daimon's own
tools stay behind when a feature is switched off, set to ask or given a lower limit for
its maker alone. Shared connections still come along, unless the limit is on them or its
maker is kept to some channels. On another provider than Claude, connected servers come
along only together with Daimon's own tools.

An agent that got a tool or connection during the turn, which its asker lacks, can't be
asked until the person's next message.

## Work together

An agent and its helpers share one folder for the turn, on any model provider. Each copies
the whole folder in or out with one command while it works, sends one file or deletes one.
Sending the whole folder back never brings back an older version or a deleted file. When a
helper finishes or is cut short, Daimon adds the files it saved, and its full reply when
that is too long to pass on.

The agent can message a helper again by its ask id, and the helper keeps its
conversation. A message to a busy helper waits until its current reply ends. To redirect
it at once, the agent stops it and asks it again.

The progress card shows one line per helper: its name, its job, and whether it waits,
works, is done, failed or was stopped. Copies and subagents that Claude or a self-hosted
model runs inside the reply have a line too, on Claude with only a name. An approval card
says when a helper or a copy asks, and which one.

The cost on a reply includes its helpers. It reads "(estimate)" while a helper's cost is
not known yet, and Daimon corrects it once it is.

## Run helpers in parallel

Pass `wait=false` to `ask_helper` to start a helper and ask others before waiting. An
agent set up to ask copies of itself also has the helper `self` on OpenAI and Gemini: a
fresh copy of it for each ask, so one agent can fan out.

Limits keep a turn bounded:

- Three helpers run at once, and one turn makes at most 20 asks.
- A helper answers one message at a time; more messages to it wait their turn.
- The folder holds 200 MB and 1,000 files, at most 24 MB a file. Deleting files makes room.
- Helpers end a few minutes before the asking turn's time limit, so the agent can still
  answer. A saved agent whose own [answer time limit](features.md#answer-time-limit) is
  shorter ends at that. The folder ends with the turn.
- A helper asks no helpers of its own.
- Copies of self, temporary helpers and agents made in the turn share a $10 budget per
  turn, counted while they run. When it is spent, they all stop. A helper whose provider
  never reports its cost counts as $1.
- A helper cut short by a limit says which one, and hands over what it had written and
  saved.
- Copies and subagents that Claude or a self-hosted model runs inside the reply are billed
  as part of it, outside that budget. Those a helper runs count as its own cost.
- An agent whose environment has a limited network can open the folder only if that network
  allows Daimon's address. Without it, a helper on Claude still gets the files it is shown,
  and what it saves comes back.
- A temporary helper on another provider keeps its channel's network limit. It is refused
  where the limit can't hold.

Only a person's own message or a handoff starts a turn that may serve helpers or
workers. A routine, a watch or a relay turn asks none. A helper's write skips its
approval card only when both the asking agent's and the helper's Approvals settings allow writes
([Approvals](approvals.md#approvals-per-agent)).

## Agent-to-agent requests

A program, or another agent, can ask a Daimon agent outside chat with an **agent
key**. The agent-chat tools `ask`, `start_turn` and `continue_turn` start or continue
a conversation. The key holder sees those tools and the agent's own file and credential
tools, and no others, so Knows Daimon's tools are not offered to it. The turn runs
[unattended](unattended.md#which-turns-are-unattended): a write that needs a card is
refused, and `unattended_time_limit` bounds the run.

A key acts as the person who made it, with that person's budget and rules. See
[Permissions](permissions.md#use-coding-keys).

## Handoffs

A person can move a thread to another agent without opening a new thread. They ask
the agent, which calls `hand_off_task`, or press **Switch to agent** when a channel's
agent changes. The new agent answers at once when the person's own message asked for
it, and otherwise at the next message.

The destination must be allowed in that channel, and channel admins hand threads only to
agents of theirs. The conversation and files carry over while the agent stays on its
provider. After a provider move, the new agent gets a summary instead. The new agent
answers everyone in the thread from then on. See
[Architecture](architecture.md#same-thread-handoff).

## Turn origins

Every turn has an **origin** that says what started it: `chat`, `routine`, `relay`,
`handoff` or `helper`. Daimon adds a short instruction for the origin before the
person's message. A helper is told another agent is asking and that its last message
is the reply.

An agent may replace or extend the instruction for each origin with
`context_fragments`; see
[Defaults](defaults.md#add-invocation-context-fragments). A tool that acts on a
conversation also needs the turn's own signed grant, so knowing another turn's
id grants nothing ([Unattended turns](unattended.md#origins)).
