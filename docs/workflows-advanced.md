# Advanced workflows

Post to chat, start runs from mentions, messages and polls, save state between runs, and
follow runs on a board. Each is a field of the workflow spec.

## Post to chat

A Post step sends a message and carries on. A Finish step posts the same way.
`to` is `home`, `owner`, `run_as`, `origin`, a channel or thread id, or a template.
`origin` is the thread a mention, a message or a chat card started the run in.

```yaml
nodes:
  announce:
    kind: post
    to: "${{ inputs.channel }}"
    thread: "Weekly digest ${{ run.date }}"
    mention: ["person:slack:U123"]
    message: "${{ steps.draft.output.text }}"
```

`react` goes on a Post or Finish step, in place of `message`. It puts an emoji, or a template
that renders to one, on the message that started the run. It takes `to: origin` alone, on a
Discord run that a mention or message trigger started. The reaction carries no files, thread,
`also`, `mention` or `as_agent`.

```yaml
deliver:
  to: origin
  react: "${{ inputs.away ? '🏖️' : '🐢' }}"
```

A templated target must be one of the spec's `destinations`, a thread under a listed
channel, the run's `origin`, or a thread this run opened. A templated person in `to` or
`also` may also be someone an ask of the run sent a DM. Anything else is refused and
the step fails. A test run posts to the tester only. A post that fails before any of it
lands is sent again under the step's `retry`.

`thread` finds the thread with exactly that title under a channel, or creates it. A
post step can run inside a For each, once per item. Its output holds the `status`,
`channel`, `thread`, `message` and `link` of the post.

On Discord, a titled post also finds a thread by name. Slack and Teams threads
are found only from Daimon's own record. A person is `person:<account id>` or a chat user
id like `person:discord:<id>`; a rendered value can drop the `person:`. An id with no
linked account is left out and the run says so. An approval left unable to reach
enough people fails; `tolerate_failures` keeps a For each going. A `role:` mention is named but never
pinged, and a Teams post has no link. An ask in a thread tags the people it asks.

The files a step makes stay available to later posts and to the run page until its run
leaves the history. A post or finish attaches only files the run's own steps made, ten at
most; the rest are dropped and the run says so.

A post or ask is markdown in chat, and an ask's title is its heading. A post's files go on
its message on Discord and after it on Slack. On Teams they follow the message: saved to the channel's
Files tab where channel files are on, or offered to the person in a 1:1 chat to save to their OneDrive. A file that
is too big, or that Daimon cannot read or send, is named in the post, which still goes.

## Ask each item

An Approval inside a For each asks each item's people on its own. Its templates read
`item` and `index`. Each item waits for its own answers, days apart if need be, until
its timeout or the run's deadline. While its items only wait, the run reads waiting and
lists who answered and who is still asked.

```yaml
ask_releases:
  kind: for_each
  items: ${{ steps.list.output.releases }}
  concurrency: 50
  do:
    kind: approval
    approvers: ["${{ item.a }}", "${{ item.b }}"]
    min_approvals: 2
    show: "Sign off on ${{ item.name }}?"
    timeout: {after: 5d, route: reject}
```

Each item's output is its answer, as an Approval step's output, and the For each lists them
in item order. A reject or a timeout is an answer. A timeout `route: fail` fails the item.
An item has no steps to go to, so `routes`, `binds` and `otherwise` are refused. A choice
lists its answers in `options`. Approval items may run up to 200 at once, other items
10.

## Retry a For each

A retried For each keeps the items that visit started with and runs only the ones that did
not succeed. If its list was never built, the retry builds it.

To build the list again, start a new run from the step that makes it. That is the For each
itself when `items` reads saved state or the clock, or the earlier step whose output it
reads. The new run includes the items that succeeded before and can repeat their writes.

## Mentions

A mention trigger starts a run when someone tags Daimon in one of its `channels`, or in
a message that passes its `match` expression. The run is for that person, and its
inputs are untrusted. A direct message never starts one. `spend_cap_usd` sets the
trigger's own daily spend limit.

A redelivered message starts no second run. A message that starts nothing, such as a
held concurrency key, stays an ordinary chat message.

## Messages

A message trigger starts a run on each new message a person writes, with no tag of Daimon
needed. It is Discord only, and the chat goes on as usual. A trigger takes `channels`,
threads included, or a `match` expression, and needs one of the two. Without `channels` it
listens in every channel.

The run is for the person who published the workflow, and only where that person can read.
A message that does not match is not recorded. A channel kept to its own agents gives no
`text` or `files`.

`message` holds `text`, `author`, `files`, `link` and `mentions`. Each mention has an `id`
and `away`, which is `away`, `limited` or null. Daimon gives `away` only in rooms that people
without an internal role cannot view, as [Away reactions](away.md) does.

```yaml
triggers:
  - id: tagged
    kind: message
    match: message.mentions.exists(p, p.away != null)
    inputs:
      away: ${{ message.mentions.exists(p, p.away == 'away') }}
inputs:
  type: object
  required: [away]
  properties:
    away: {type: boolean}
nodes:
  react:
    kind: finish
    deliver:
      to: origin
      react: "${{ inputs.away ? '🏖️' : '🐢' }}"
```

A trigger takes 60 messages a minute. The message and webhook triggers of one workspace take
600 a minute together. Daimon drops the rest. A workflow that runs no agent, code or other
workflow costs nothing, so an empty balance or daily limit does not stop it.

## Polls

A poll trigger calls another service's read tool every `every`, from 1 minute to 1 day.
Each new row starts a run, found by its `key`. The first check only records what is
there. With `rule: updated` and `watch`, a change to a watched field starts a run for
each change, or one ever with `once`. The first poll pins the tool. A tool that changed since then pauses the
trigger until you publish again, which clears the pin.

A Wait step can also `poll`: it calls a read tool every `every` until `until` holds, or
its `timeout` route runs. A poll wait's result is untrusted input. While `workflow_polls` is
Off, nothing polls and no poll run starts.

## Schedules and durations

A schedule with `every_weeks` and an `anchor` date fires on its cron every
that many weeks. A schedule with `at` fires once, even late, then never again. A
schedule and a daily spend limit use the workflow's `timezone`.

A duration like `2bd` counts business days, Monday to Friday, in the workflow's
`timezone`. Use it in waits and approvals.

## Saved state

A live run's Finish step can save `state`. The keys merge into the workflow's state
and a null value deletes a key. Later runs read it as `${{ workflow.state.key }}`.

`${{ workflow.last_run }}` is the latest succeeded live run, with its `number`,
`started_at`, `ended_at`, `output` and `posted` links. `${{ run.date }}` is the day the
run started in the workflow's timezone. `last(list, n)` takes a list's final items.

A test run or a failed run saves nothing. State over 64 KiB fails the run and
changes nothing. State is untrusted input: publish warns of a step that reads it and writes.

```bash
daimon workflows state show <workflow> --tenant <id>
daimon workflows state clear <workflow> --tenant <id>
```

`state show` prints what the runs saved. `state clear` forgets it.

<!-- knowledge: web -->
In the web app, viewers see the State tab and editors clear it.
<!-- /knowledge -->

## Code step data

A code step's inputs and result hold up to 4 MiB each, set by
`DAIMON_WORKFLOWS__CODE_IO_MAX_BYTES`. A run's step results hold up to 64 MiB in all, set
by `DAIMON_WORKFLOWS__RUN_OUTPUT_MAX_BYTES`; a step past it fails.

Code runs in Anthropic's sandbox whichever provider answers, so a workspace needs an
Anthropic key and at least one agent on Claude.

## Read a chat window

An Action with `tool: daimon-mcp/read_window` reads Discord as the person the run acts as.
No chat sees this tool; [a routine's run](routines.md#read-a-whole-period) does. It returns
permitted messages in up to 20 `channels`, and their public threads unless `threads: false`,
from `since` up to but not including `until`, oldest first.

Private threads, sealed thread notices and forwarded text are left out. `exclude` leaves
out threads, or channels with their threads. An unreadable channel or public thread fails the
window. Over 5,000 messages or 4 MiB, or without the bot's message content access, it fails
and returns nothing. Its result is outside input.

A workflow with such an Action publishes only where `DAIMON_MCP__PUBLIC_URL` and
`DAIMON_MCP__JWT_SECRET` are set.

## Steps for admins

Two Actions are for admins. `tool: daimon-actions/company_emails` lists the work emails the
team has linked, as `people`: each address with the Discord user id it belongs to. An address
that more than one person holds is left out, and a team with none linked fails the step.
`tool: daimon-mcp/replace_away_statuses` saves the
[away list](away.md#send-statuses-from-another-system) from its `source` and `statuses`.

Both run as the person who published the workflow, and only while that person is an admin.
Publish refuses the workflow from anyone else, on that step. Where the chat platform cannot
answer, publish warns and each run checks again. Everyone who can open a shared workflow sees
the emails its listing step returns, and publish warns of it. That list is Daimon's own data,
not outside input. The save step publishes only where `DAIMON_MCP__PUBLIC_URL` and
`DAIMON_MCP__JWT_SECRET` are set.

## Sealed workflows

A private workflow with `sealed: true` runs only as its owner, and only its owner publishes
it. A run's inputs, outputs and messages show only to the person it ran as, so a later owner
sees none of them. Others see each step's status, timings and error class. Only that person
can rerun or fork a sealed run.

A sealed workflow stays private, has no `label`, `card` or saved `state`, and no workflow can
call it. It may call an unsealed workflow, whose runs follow that workflow's own visibility.
Its `retention_days` keeps finished runs for fewer days than the deployment does, at least 1.
A [page lock](imports.md#lock-a-page) can pin one sealed version, whose runs' `artifact_db_write`
Actions then write the locked page. Such Actions get data back, `{revision, deleted}` from a
write and `{revision, documents}` from `artifact_db_query`, and it is outside input.

`daimon workflows show-run <run> --tenant <id> --outputs` prints each step's input and output
as JSON. An operator acting `--as` the person a sealed run ran as sees its data.

## Contained steps

An Agent step that reads content which must not spread declares `contained:` with a
`profile`. It holds the tools it lists, starts fresh for each For each item, takes
that item alone, needs its own `untrusted_waiver` and leaves `builtins` unset. Publish
accepts only tools built for the profile.

- `profile: closed` has no built-in tools and gets its skills as text. It is never
  continued or nudged, and runs only on Managed Agents. Its run history leaves out what it
  reads, says and sends. Its item is stored like any For each item, with its label in the
  run's events: give an id, not content.
- `profile: lookup` may use web search and web fetch its place has on. It takes an item
  of one field, an id, no skills, and may be nudged once. It too runs only on Managed
  Agents.

A lookup step's turn holds its agent's instructions, its brief, its listed tools and
those web tools. The brief is the workflow's goal and step map, the step's instructions and
the item's id. No skill, memory or repository instructions are added. Its agent's files are
there, but no tool it has opens them. A web tool switched off during the step stays on for
the follow-up. Only `closed` leaves what it reads and says out of run history.

A lookup step stopped by a spending limit can continue its earlier conversation when
retried, if still open.
With `at: origin` on another provider, the run starts, then the step fails.

A version published before `contained` keeps running as it did on every provider. A
step unchanged from any published version publishes without the field; a new or changed one
needs it, and its waiver.

Do not save a draft with the field, test-run one or publish one until every worker and
server runs a release that knows it and that release is past its rollback window. The
previous release cannot read a stored workflow or run that has the field.

## Board and calendar

Give steps a `stage` and the spec a `card` of `fields`, with `date` naming one of them.
The Runs tab then shows a board with a column for each stage, then Done and Failed.
With a `date`, it shows a calendar of the runs by that date.

```bash
daimon workflows runs --tenant <id> --workflow <workflow> --view board
daimon workflows runs --tenant <id> --workflow <workflow> --view calendar --month 2026-11
```
